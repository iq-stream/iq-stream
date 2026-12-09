//! Many streams at once on a multi-thread runtime: every subscriber, early, late, resuming or slow,
//! receives every frame exactly once and in order, then one terminal event, and afterwards every
//! stream slot, subscriber and byte is back (see docs/delivery-guarantees.md).

mod common;

use std::fmt::Debug;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use bytes::Bytes;
use common::{STATS_KEY, mint, publish, send, server};
use http_body::Body;
use http_body_util::{BodyExt, Empty};
use hyper::Request;
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use iq_stream::auth::Scope;
use iq_stream::stream::{
    Answer, Limits, OwnLimits, PublishSession, Registry, RegistryConfig, SubscriberBody,
    Subscription,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinHandle;

const APP: &str = "app";
const HOUR: Duration = Duration::from_secs(3600);
const RETRY: &str = "retry: 2000\n\n";
const STREAMS: usize = 50;
const FRAMES: u64 = 2000;
const TCP_STREAMS: usize = 10;
const TCP_FRAMES: u64 = 500;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    /// Connects at once and reads as fast as it can; its connection drops right after the last
    /// frame, before or after the close, and it resumes from there.
    Early,
    /// Connects once half of the stream was published.
    Late,
    /// Its connection drops after a quarter, a half and three quarters of the frames, and it
    /// resumes each time with the last id it received.
    Resuming,
    /// Reads one batch, then nothing until the stream closed, then a batch a millisecond.
    Slow,
}

const ROLES: [Role; 4] = [Role::Early, Role::Late, Role::Resuming, Role::Slow];

/// What a stream's publisher and subscribers wait for from each other.
struct Cues {
    half_published: Semaphore,
    /// A permit per subscriber once it made the connections that must come before the close.
    connected: Semaphore,
    closed: Semaphore,
    /// What its subscribers' bodies yielded: the pieces (retry fields, frames, terminal events),
    /// the terminal events among them, and the bytes.
    pieces: AtomicU64,
    terminals: AtomicU64,
    bytes: AtomicU64,
}

fn cues() -> Arc<Cues> {
    Arc::new(Cues {
        half_published: Semaphore::new(0),
        connected: Semaphore::new(0),
        closed: Semaphore::new(0),
        pieces: AtomicU64::new(0),
        terminals: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
    })
}

fn data(s: usize, i: u64) -> String {
    format!("stream {s} token {i}{}", " lorem".repeat(i as usize % 24))
}

fn frame(s: usize, i: u64) -> String {
    format!("id: {i}\ndata: {}\n\n", data(s, i))
}

fn body(s: usize, frames: u64) -> Vec<u8> {
    (1..=frames)
        .map(|i| format!("{{\"data\":\"{}\"}}\n", data(s, i)))
        .collect::<String>()
        .into_bytes()
}

/// What stream `s`'s frames cost against the memory limits: 64 each, plus the arenas they fill,
/// 4 KiB doubling to 64 KiB.
fn cost(s: usize, frames: u64) -> u64 {
    let (mut total, mut spare, mut next) = (0, 0, 4096);
    for i in 1..=frames {
        let len = frame(s, i).len() as u64;
        if len > spare {
            (total, spare, next) = (total + next, next, (next * 2).min(65536));
        }
        (total, spare) = (total + 64, spare - len);
    }
    total
}

/// Even streams end, odd ones fail.
fn ends(s: usize) -> bool {
    s.is_multiple_of(2)
}

fn close_line(s: usize) -> &'static [u8] {
    if ends(s) {
        b"{\"close\":\"end\"}\n"
    } else {
        b"{\"close\":\"fail\"}\n"
    }
}

fn terminal(s: usize, frames: u64) -> String {
    let event = match ends(s) {
        true => format!("event: iq:end\ndata: {{\"lastEventId\":{frames}}}"),
        false => {
            format!("event: iq:fail\ndata: {{\"reason\":\"publisher\",\"lastEventId\":{frames}}}")
        }
    };
    format!("id: closed\n{event}\n\n")
}

fn expected(s: usize, frames: u64) -> String {
    (1..=frames).map(|i| frame(s, i)).collect::<String>() + &terminal(s, frames)
}

/// The size of every frame of `streams` streams of `frames` frames.
fn bytes_in(streams: usize, frames: u64) -> u64 {
    let stream = |s| (1..=frames).map(|i| frame(s, i).len() as u64).sum::<u64>();
    (0..streams).map(stream).sum()
}

/// The sum of a JSON object's counts.
fn sum(counts: &Value) -> u64 {
    let counts = counts.as_object().unwrap().values();
    counts.map(|count| count.as_u64().unwrap()).sum()
}

fn closed_answer(id: &str, s: usize, frames: u64) -> Value {
    match ends(s) {
        true => json!({"stream": id, "lastEventId": frames, "closed": true, "outcome": "end"}),
        false => json!({
            "stream": id, "lastEventId": frames, "closed": true,
            "outcome": "fail", "reason": "publisher"
        }),
    }
}

/// A publish body cut into pieces of 1 to 160 bytes, lines split anywhere.
fn pieces(body: &[u8], s: usize) -> Vec<&[u8]> {
    let (mut pieces, mut rest) = (Vec::new(), body);
    while !rest.is_empty() {
        let (piece, tail) = rest.split_at((1 + (pieces.len() * 37 + s * 11) % 160).min(rest.len()));
        pieces.push(piece);
        rest = tail;
    }
    pieces
}

/// The complete events of one connection's text, its retry field left out.
fn complete(text: &str) -> &str {
    let end = text.rfind("\n\n").map_or(0, |at| at + 2);
    text[..end].strip_prefix(RETRY).unwrap_or_default()
}

/// The id of the last data event.
fn last_id(events: &str) -> Option<u64> {
    events
        .rsplit("id: ")
        .find_map(|event| event.split('\n').next()?.parse().ok())
}

/// One subscriber of a stream of `frames` frames, as `role` behaves, over the connections
/// `connect` opens with the last id it received: what it received, the retry fields left out.
async fn subscriber<B, F>(
    role: Role,
    frames: u64,
    cues: &Cues,
    connect: impl Fn(Option<u64>) -> F,
) -> String
where
    F: Future<Output = B>,
    B: Body<Data = Bytes> + Unpin,
    B::Error: Debug,
{
    let mut drops = match role {
        Role::Early => vec![frames],
        Role::Resuming => vec![frames / 4, frames / 2, frames * 3 / 4],
        _ => Vec::new(),
    };
    if role == Role::Late {
        drop(cues.half_published.acquire().await.unwrap());
    }
    let (mut received, mut text, mut connected) = (String::new(), String::new(), false);
    let mut body = connect(None).await;
    loop {
        // Only the resume after the last frame may come after the close.
        if !connected && drops.iter().all(|at| *at == frames) {
            connected = true;
            cues.connected.add_permits(1);
        }
        let Some(chunk) = body.frame().await else {
            break;
        };
        let chunk = chunk.unwrap().into_data().unwrap();
        let chunk = std::str::from_utf8(&chunk).unwrap();
        let starts = |line: &&str| line.starts_with("id: ") || line.starts_with("retry: ");
        let pieces = chunk.split('\n').filter(starts).count() as u64;
        let terminals = chunk
            .split('\n')
            .filter(|line| *line == "id: closed")
            .count() as u64;
        cues.pieces.fetch_add(pieces, Relaxed);
        cues.terminals.fetch_add(terminals, Relaxed);
        cues.bytes.fetch_add(chunk.len() as u64, Relaxed);
        text.push_str(chunk);
        let events = complete(&text);
        let last = last_id(events);
        if last.is_some_and(|last| drops.first().is_some_and(|at| last >= *at)) {
            drops.retain(|at| Some(*at) > last);
            // The connection drops before anything after the last data event arrives.
            received.push_str(&events[..events.find("id: closed").unwrap_or(events.len())]);
            drop(body);
            body = connect(last).await;
            text.clear();
        }
        if role == Role::Slow {
            drop(cues.closed.acquire().await.unwrap());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    received + text.strip_prefix(RETRY).expect("the retry field first")
}

fn assert_received(who: &str, got: &str, want: &str) {
    let at = got
        .bytes()
        .zip(want.bytes())
        .take_while(|(a, b)| a == b)
        .count();
    let around = |text: &str| text[at..text.len().min(at + 120)].to_owned();
    assert!(
        got == want,
        "{who}: differs at byte {at} of {}: got {:?}, want {:?}",
        want.len(),
        around(got),
        around(want)
    );
}

async fn assert_all_received(subscribers: Vec<(usize, Role, JoinHandle<String>)>, frames: u64) {
    for (s, role, received) in subscribers {
        assert_received(
            &format!("stream {s}, {role:?}"),
            &received.await.unwrap(),
            &expected(s, frames),
        );
    }
}

/// Exactly as many streams, subscribers and bytes as the run takes.
fn config(bytes: u64, flush_interval: Option<Duration>) -> RegistryConfig {
    RegistryConfig {
        max_streams: STREAMS as u64,
        max_total_bytes: bytes,
        defaults: Limits {
            max_streams: STREAMS as u64,
            max_bytes: bytes,
            max_stream_subscribers: Some((STREAMS * ROLES.len()) as u64),
            max_stream_bytes: bytes,
            max_subscribers_per_stream: ROLES.len() as u64 + 1,
            max_frame_bytes: 1024,
            max_stream_duration: HOUR,
            pending_timeout: HOUR,
            stream_idle_timeout: HOUR,
            publish_read_timeout: HOUR,
        },
        retry_ms: 2000,
        heartbeat_interval: HOUR,
        send_timeout: HOUR,
        retention: HOUR,
        shutdown_grace: HOUR,
        flush_interval,
        max_loop_lag: HOUR,
    }
}

fn events(subscription: Subscription) -> Result<SubscriberBody, Answer> {
    match subscription {
        Subscription::Events(body) => Ok(body),
        Subscription::Refused(answer) => Err(answer),
        Subscription::NoContent => panic!("204"),
    }
}

fn parse(answer: &Answer) -> Value {
    serde_json::from_slice(&answer.body).unwrap()
}

fn refusal<T>(result: Result<T, Answer>) -> (u16, Value) {
    let answer = result.err().expect("refused");
    (answer.status, parse(&answer))
}

/// Publishes stream `s` in small pieces, then closes it once every subscriber is connected.
async fn publish_in_pieces(mut session: PublishSession, s: usize, cues: Arc<Cues>) -> Answer {
    let body = body(s, FRAMES);
    let pieces = pieces(&body, s);
    for (k, piece) in pieces.iter().enumerate() {
        assert!(session.push(piece).is_none());
        if k == pieces.len() / 2 {
            cues.half_published.add_permits(1);
        }
        tokio::task::yield_now().await;
    }
    drop(
        cues.connected
            .acquire_many(ROLES.len() as u32)
            .await
            .unwrap(),
    );
    assert!(session.push(close_line(s)).is_none());
    let answer = session.finish();
    cues.closed.add_permits(1);
    answer
}

async fn many_streams_at_once(flush_interval: Option<Duration>) {
    let bytes = (0..STREAMS).map(|s| cost(s, FRAMES)).sum();
    let registry = Registry::new(config(bytes, flush_interval));
    let own = OwnLimits::default();
    let cut: Arc<Notify> = Arc::default();
    let (mut publishers, mut subscribers) = (Vec::new(), Vec::new());
    let (connects, all_cues) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(parking_lot::Mutex::new(Vec::new())),
    );
    // A reader all along: no total ever goes down.
    let done = Arc::new(AtomicBool::new(false));
    let reader = tokio::spawn({
        let (registry, done) = (registry.clone(), done.clone());
        async move {
            let mut last = Value::Null;
            while !done.load(Relaxed) {
                let totals = registry.stats(None).json()["apps"][0]["totals"].clone();
                if !last.is_null() {
                    for key in [
                        "streams",
                        "publishes",
                        "frames",
                        "bytesIn",
                        "subscribers",
                        "framesOut",
                        "bytesOut",
                    ] {
                        assert!(
                            totals[key].as_u64() >= last[key].as_u64(),
                            "{key} went down"
                        );
                    }
                    assert!(sum(&totals["left"]) >= sum(&last["left"]));
                }
                last = totals;
                tokio::task::yield_now().await;
            }
        }
    });
    for s in 0..STREAMS {
        // Every stream opens before any frame is published, so none meets the memory check.
        let session = registry
            .publish(APP, &own, &format!("stream-{s}"), None)
            .unwrap();
        let cues = cues();
        all_cues.lock().push(cues.clone());
        publishers.push(tokio::spawn(publish_in_pieces(session, s, cues.clone())));
        for role in ROLES {
            let (registry, cues, cut) = (registry.clone(), cues.clone(), cut.clone());
            let connects = connects.clone();
            let connect = move |resume: Option<u64>| {
                connects.fetch_add(1, Relaxed);
                let resume = resume.map(|id| id.to_string());
                let subscription = registry.subscribe(
                    APP,
                    &OwnLimits::default(),
                    &format!("stream-{s}"),
                    resume.as_deref(),
                    &cut,
                );
                std::future::ready(events(subscription).unwrap())
            };
            subscribers.push((
                s,
                role,
                tokio::spawn(async move { subscriber(role, FRAMES, &cues, connect).await }),
            ));
        }
    }
    for (s, publisher) in publishers.into_iter().enumerate() {
        assert_eq!(
            parse(&publisher.await.unwrap()),
            closed_answer(&format!("stream-{s}"), s, FRAMES)
        );
    }
    assert_all_received(subscribers, FRAMES).await;
    done.store(true, Relaxed);
    reader.await.unwrap();

    // The stats count every frame in and out exactly once.
    let stats = registry.stats(None).json();
    let app = &stats["apps"][0];
    let totals = &app["totals"];
    let streams = STREAMS as u64;
    let bytes_in = bytes_in(STREAMS, FRAMES);
    assert_eq!(
        app["now"],
        json!({"streams": 0, "subscribers": 0, "bytes": 0, "largestStreamBytes": 0})
    );
    assert_eq!(
        (&totals["streams"], &totals["publishes"]),
        (&json!(streams), &json!(streams))
    );
    assert_eq!(
        (&totals["frames"], &totals["bytesIn"]),
        (&json!(streams * FRAMES), &json!(bytes_in))
    );
    assert_eq!(
        (&totals["closed"]["end"], &totals["closed"]["publisher"]),
        (&json!(streams / 2), &json!(streams / 2))
    );
    let joined = totals["subscribers"].as_u64().unwrap();
    assert_eq!(sum(&totals["left"]), joined);
    let (mut pieces, mut terminals, mut bytes) = (0, 0, 0);
    for cues in all_cues.lock().iter() {
        pieces += cues.pieces.load(Relaxed);
        terminals += cues.terminals.load(Relaxed);
        bytes += cues.bytes.load(Relaxed);
    }
    // An answer given at once is one write, of a retry field and a terminal event. A subscriber
    // that ended counts one terminal event: when the stream closed if it had every frame then,
    // taken or not, else in the write that caught it up.
    let stream_closed = totals["left"]["stream_closed"].as_u64().unwrap();
    assert_eq!(
        totals["framesOut"].as_u64().unwrap(),
        pieces - terminals + stream_closed
    );
    // So the bytes are those taken, and those of the terminal events never taken: `iq:end` or
    // `iq:fail`, as their stream closed.
    let once = connects.load(Relaxed) - joined;
    let untaken = stream_closed - (terminals - once);
    let extra = totals["bytesOut"].as_u64().unwrap() - bytes;
    let (end, fail) = (
        terminal(0, FRAMES).len() as u64,
        terminal(1, FRAMES).len() as u64,
    );
    let fits = (0..=untaken).any(|ends| ends * end + (untaken - ends) * fail == extra);
    assert!(
        fits,
        "{extra} bytes more than taken, for {untaken} terminal events"
    );

    // Every stream slot, subscriber and byte came back: the run fits again, exactly, and no more.
    let mut sessions: Vec<PublishSession> = (0..STREAMS)
        .map(|s| {
            registry
                .publish(APP, &own, &format!("again-{s}"), None)
                .unwrap()
        })
        .collect();
    assert_eq!(
        refusal(registry.publish(APP, &own, "one-too-many", None)),
        (503, json!({"error": "unavailable"}))
    );
    let _subscribers: Vec<SubscriberBody> = (0..STREAMS * ROLES.len())
        .map(|n| {
            events(registry.subscribe(APP, &own, &format!("again-{}", n % STREAMS), None, &cut))
                .unwrap()
        })
        .collect();
    assert_eq!(
        refusal(events(registry.subscribe(APP, &own, "again-0", None, &cut))),
        (429, json!({"error": "app_limit"}))
    );
    for (s, session) in sessions.iter_mut().enumerate() {
        assert!(
            session.push(&body(s, FRAMES)).is_none(),
            "stream {s} refused"
        );
    }
    let full = sessions[0]
        .push(b"{\"data\":\"one more\"}\n")
        .expect("refused");
    assert_eq!(
        (full.status, parse(&full)["reason"].clone()),
        (409, json!("server_full"))
    );
}

/// A task that fails or a wakeup that is lost leaves the others waiting: the run fails instead.
async fn within_a_minute(run: impl Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("the run hangs: see the panic above, if any");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_streams_at_once_deliver_every_frame_once_in_order_and_give_everything_back() {
    within_a_minute(many_streams_at_once(None)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_with_a_flush_interval() {
    within_a_minute(many_streams_at_once(Some(Duration::from_millis(5)))).await;
}

/// A subscription on its own HTTP/1.1 connection, resumed after `resume`.
async fn get(addr: SocketAddr, id: String, resume: Option<u64>) -> Incoming {
    let tcp = TcpStream::connect(addr).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
        .await
        .unwrap();
    tokio::spawn(connection);
    let mut request =
        Request::get(format!("/{id}?token={}", mint(Scope::Subscribe, &id))).header("host", "x");
    if let Some(last) = resume {
        request = request.header("last-event-id", last);
    }
    let response = sender
        .send_request(request.body(Empty::<Bytes>::new()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), 200, "{id} after {resume:?}");
    response.into_body()
}

/// Publishes stream `s` in small HTTP chunks, then closes it once every subscriber is connected.
async fn publish_over_tcp(addr: SocketAddr, id: String, s: usize, cues: Arc<Cues>) -> String {
    let chunk =
        |piece: &[u8]| [format!("{:x}\r\n", piece.len()).as_bytes(), piece, b"\r\n"].concat();
    let mut tcp = TcpStream::connect(addr).await.unwrap();
    let head = publish(
        &id,
        &mint(Scope::Publish, &id),
        "Transfer-Encoding: chunked\r\n",
        "",
    );
    tcp.write_all(head.replace("Content-Length: 0\r\n", "").as_bytes())
        .await
        .unwrap();
    let body = body(s, TCP_FRAMES);
    let pieces = pieces(&body, s);
    for (k, piece) in pieces.iter().enumerate() {
        tcp.write_all(&chunk(piece)).await.unwrap();
        if k == pieces.len() / 2 {
            cues.half_published.add_permits(1);
        }
        tokio::task::yield_now().await;
    }
    drop(
        cues.connected
            .acquire_many(ROLES.len() as u32)
            .await
            .unwrap(),
    );
    tcp.write_all(&[chunk(close_line(s)), b"0\r\n\r\n".to_vec()].concat())
        .await
        .unwrap();
    let mut answer = String::new();
    tcp.read_to_string(&mut answer).await.unwrap();
    cues.closed.add_permits(1);
    answer
}

/// Opens a stream with an empty publish, giving the server up to 5 s to let go of the old ones:
/// it may notice a connection a subscriber dropped only when it next writes to it.
async fn open(addr: SocketAddr, id: &str) -> String {
    for _ in 0..100 {
        let answer = send(addr, publish(id, &mint(Scope::Publish, id), "", "")).await;
        if !answer.starts_with("HTTP/1.1 503") {
            return answer;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no room for {id}");
}

async fn over_tcp() {
    let settings = [
        ("MAX_STREAMS", "10"),
        ("HEARTBEAT_INTERVAL_MS", "600000"),
        ("MAX_LOOP_LAG_MS", "60000"),
        ("STATS_KEY", STATS_KEY),
    ];
    let addr = server(&settings).await;
    let (mut publishers, mut subscribers) = (Vec::new(), Vec::new());
    for s in 0..TCP_STREAMS {
        let id = format!("tcp-stream-{s:05}");
        let cues = cues();
        publishers.push(tokio::spawn(publish_over_tcp(
            addr,
            id.clone(),
            s,
            cues.clone(),
        )));
        for role in ROLES {
            let (id, cues) = (id.clone(), cues.clone());
            let connect = move |resume| get(addr, id.clone(), resume);
            subscribers.push((
                s,
                role,
                tokio::spawn(async move { subscriber(role, TCP_FRAMES, &cues, connect).await }),
            ));
        }
    }
    for (s, publisher) in publishers.into_iter().enumerate() {
        let answer = publisher.await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert_eq!(
            common::json(&answer),
            closed_answer(&format!("tcp-stream-{s:05}"), s, TCP_FRAMES)
        );
    }
    assert_all_received(subscribers, TCP_FRAMES).await;

    // Once the server saw every connection go, every stream and subscriber counted once.
    let stats = async {
        loop {
            let request = format!(
                "GET /stats HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {STATS_KEY}\r\nConnection: close\r\n\r\n"
            );
            let stats = common::json(&send(addr, request).await);
            let app = &stats["apps"][0];
            // A read takes the totals before the counters now: both settled, every leave counts.
            if app["now"]["streams"] == 0
                && app["now"]["subscribers"] == 0
                && sum(&app["totals"]["left"]) == app["totals"]["subscribers"]
            {
                return stats;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let stats = tokio::time::timeout(Duration::from_secs(5), stats)
        .await
        .expect("every connection gone and counted");
    let totals = &stats["apps"][0]["totals"];
    let streams = TCP_STREAMS as u64;
    let bytes_in = bytes_in(TCP_STREAMS, TCP_FRAMES);
    assert_eq!(
        (&totals["streams"], &totals["frames"], &totals["bytesIn"]),
        (
            &json!(streams),
            &json!(streams * TCP_FRAMES),
            &json!(bytes_in)
        )
    );
    assert_eq!(sum(&totals["closed"]), streams);

    // Every stream was let go once its subscribers were done, dropped connections included.
    for s in 0..TCP_STREAMS {
        let answer = open(addr, &format!("tcp-again-{s:06}")).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    }
    let one_more = send(
        addr,
        publish(
            "tcp-one-too-many",
            &mint(Scope::Publish, "tcp-one-too-many"),
            "",
            "",
        ),
    )
    .await;
    assert!(one_more.starts_with("HTTP/1.1 503"), "{one_more}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_over_tcp_with_the_server() {
    within_a_minute(over_tcp()).await;
}

/// A read counts every stream once, running or released, however close to its release: the
/// frames read never go down, and in the end every one is there.
async fn reads_during_releases() {
    const PUBLISHERS: u64 = 4;
    const EACH: u64 = 3000;
    let registry = Registry::new(config(1 << 30, None));
    let done = Arc::new(AtomicBool::new(false));
    let frames = |registry: &Registry| {
        let stats = registry.stats(None).json();
        stats["apps"][0]["totals"]["frames"].as_u64().unwrap_or(0)
    };
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (registry, done) = (registry.clone(), done.clone());
            tokio::spawn(async move {
                let mut last = 0;
                while !done.load(Relaxed) {
                    let now = frames(&registry);
                    assert!(now >= last, "{now} frames read after {last}");
                    last = now;
                    tokio::task::yield_now().await;
                }
            })
        })
        .collect();
    let publishers: Vec<_> = (0..PUBLISHERS)
        .map(|p| {
            let registry = registry.clone();
            tokio::spawn(async move {
                for n in 0..EACH {
                    let id = format!("release-{p}-{n}");
                    let own = OwnLimits::default();
                    let mut session = registry.publish(APP, &own, &id, None).unwrap();
                    let lines = b"{\"data\":\"a\"}\n{\"data\":\"b\"}\n{\"close\":\"end\"}\n";
                    assert!(session.push(lines).is_none());
                    tokio::task::yield_now().await;
                }
            })
        })
        .collect();
    for publisher in publishers {
        publisher.await.unwrap();
    }
    done.store(true, Relaxed);
    for reader in readers {
        reader.await.unwrap();
    }
    assert_eq!(frames(&registry), PUBLISHERS * EACH * 2);
}

// A thread for each reader and publisher, so that reads often land within a release.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn reads_during_releases_count_every_stream_once() {
    within_a_minute(reads_during_releases()).await;
}
