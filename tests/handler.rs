//! The request handler, with which a program that runs the server decides how each publish and
//! subscription is served: what each of its outcomes answers, the limits it leaves, the requests
//! it hands over, the streams it hears released, and its locks against the engine's.

mod common;

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::*;
use http_body_util::{BodyExt, Empty};
use hyper::client::conn::http2;
use hyper::header::HeaderValue;
use hyper::{Method, Uri};
use hyper_util::rt::{TokioExecutor, TokioIo};
use iq_stream::Server;
use iq_stream::auth::Scope;
use iq_stream::http::{Handler, Handover, Outcome, StreamRequest};
use iq_stream::stream::{Answer, Ending, Lookup, NewStream, OwnLimits, Reason, Registry};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

const ID: &str = "handler-stream-0001";
const OTHER: &str = "handler-stream-0002";
const BODY: &str = "{\"data\":\"handed over\"}\n";
/// After its head, a subscription handed over sends this.
const AFTER_HEAD: &str = "hello";

/// Serves every request as a server without a handler does.
struct PassThrough;

#[async_trait]
impl Handler for PassThrough {
    async fn stream(&self, _engine: &Registry, _request: &mut StreamRequest<'_>) -> Outcome {
        Outcome::Serve
    }
}

/// Decides each request with `decide`, says whether it is `ready`, adds the query it was asked
/// with to the stats, and keeps the streams it hears released.
struct Deciding {
    decide: fn(&mut StreamRequest<'_>) -> Outcome,
    ready: AtomicBool,
    released: Mutex<Vec<(String, Ending)>>,
}

impl Deciding {
    fn new(decide: fn(&mut StreamRequest<'_>) -> Outcome) -> Arc<Self> {
        Arc::new(Self {
            decide,
            ready: AtomicBool::new(true),
            released: Mutex::default(),
        })
    }
}

#[async_trait]
impl Handler for Deciding {
    async fn stream(&self, _engine: &Registry, request: &mut StreamRequest<'_>) -> Outcome {
        (self.decide)(request)
    }

    fn ready(&self) -> bool {
        self.ready.load(SeqCst)
    }

    async fn stats(&self, mut own: Value, uri: &Uri) -> Value {
        own["asked"] = uri.query().unwrap_or_default().into();
        own
    }

    fn released(&self, app_key: &str, id: &str, ending: Ending) {
        let stream = format!("{app_key}/{id}");
        self.released.lock().unwrap().push((stream, ending));
    }
}

/// Answers with the first `len` bytes the client sent after its request's head.
struct Echo {
    len: usize,
}

#[async_trait]
impl Handover for Echo {
    async fn take(
        self: Box<Self>,
        reader: &mut (dyn AsyncRead + Unpin + Send),
        writer: &mut (dyn AsyncWrite + Unpin + Send),
    ) -> io::Result<()> {
        let mut sent = vec![0; self.len];
        reader.read_exact(&mut sent).await?;
        let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", sent.len());
        writer.write_all(head.as_bytes()).await?;
        writer.write_all(&sent).await?;
        writer.flush().await
    }
}

/// A handover that cannot reach what would serve its request.
struct Unreachable;

#[async_trait]
impl Handover for Unreachable {
    async fn take(
        self: Box<Self>,
        _reader: &mut (dyn AsyncRead + Unpin + Send),
        _writer: &mut (dyn AsyncWrite + Unpin + Send),
    ) -> io::Result<()> {
        Err(io::ErrorKind::ConnectionRefused.into())
    }
}

/// Holds its own lock while it looks a stream up, checks the limits and opens the stream, as a
/// handler that keeps two requests from opening the same stream would, and takes that lock in
/// every other method too. The unit tests of the registry pin that the engine never waits under
/// it and never calls a handler under its own locks; this shows the pattern serving under load.
#[derive(Default)]
struct Locking {
    lock: Mutex<()>,
}

#[async_trait]
impl Handler for Locking {
    async fn stream(&self, engine: &Registry, request: &mut StreamRequest<'_>) -> Outcome {
        let _held = self.lock.lock().unwrap();
        let (app_key, own, id) = (request.app_key, &request.limits, request.id);
        if let Some(creates) = request.creates.take()
            && matches!(engine.find(app_key, own, id, None), Lookup::Absent)
            && engine.admits(app_key, own, creates).is_ok()
        {
            engine.find(app_key, own, id, Some(creates));
        }
        Outcome::Serve
    }

    fn ready(&self) -> bool {
        let _held = self.lock.lock().unwrap();
        true
    }

    async fn stats(&self, own: Value, _uri: &Uri) -> Value {
        let _held = self.lock.lock().unwrap();
        own
    }

    fn released(&self, _app_key: &str, _id: &str, _ending: Ending) {
        let _held = self.lock.lock().unwrap();
    }
}

/// A server whose stream requests `handler` decides, with `settings` on top of the tests' own.
async fn start_with(handler: Arc<dyn Handler>, settings: &[(&str, &str)]) -> Server {
    Server::start_with(config(settings), handler).await.unwrap()
}

fn status(response: &str) -> &str {
    &response[9..12]
}

/// A response header's value, its name matched without regard to case.
fn header<'a>(response: &'a str, name: &str) -> Option<&'a str> {
    let head = response.split("\r\n\r\n").next()?;
    head.split("\r\n").skip(1).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

/// A response's status line and body, its chunks joined: what a client reads, whatever writes it
/// came in.
fn status_and_body(response: &str) -> (String, String) {
    let (head, mut body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.lines().next().unwrap().to_owned();
    if header(response, "transfer-encoding") != Some("chunked") {
        return (status, body.to_owned());
    }
    let mut joined = String::new();
    loop {
        let (size, rest) = body.split_once("\r\n").unwrap();
        let size = usize::from_str_radix(size, 16).unwrap();
        if size == 0 {
            return (status, joined);
        }
        joined.push_str(&rest[..size]);
        body = &rest[size + 2..];
    }
}

fn get(target: &str, headers: &str) -> String {
    format!("GET {target} HTTP/1.1\r\nHost: x\r\n{headers}Connection: close\r\n\r\n")
}

fn publish_frames(id: &str, headers: &str, body: &str) -> String {
    publish(id, &mint(Scope::Publish, id), headers, body)
}

fn chunk(data: &str) -> String {
    format!("{:x}\r\n{data}\r\n", data.len())
}

async fn open(addr: SocketAddr, request: &str) -> TcpStream {
    let mut conn = TcpStream::connect(addr).await.unwrap();
    conn.write_all(request.as_bytes()).await.unwrap();
    conn
}

/// Reads until `needle` arrives, and returns everything read so far.
async fn read_until(conn: &mut TcpStream, needle: &str) -> String {
    let mut seen = String::new();
    let mut buf = [0; 16 * 1024];
    let read = async {
        while !seen.contains(needle) {
            let n = conn.read(&mut buf).await.unwrap();
            assert!(n > 0, "closed before {needle:?}: {seen}");
            seen.push_str(&String::from_utf8_lossy(&buf[..n]));
        }
    };
    timeout(Duration::from_secs(5), read)
        .await
        .unwrap_or_else(|_| panic!("no {needle:?} within 5 s"));
    seen
}

/// `demo-app`'s entry in the operator's stats.
async fn app_stats(addr: SocketAddr) -> Value {
    let operator = format!("Authorization: Bearer {STATS_KEY}\r\n");
    let stats = send(addr, get("/stats?app=demo-app", &operator)).await;
    json(&stats)["apps"][0].clone()
}

/// The answers to a run of publishes and subscriptions that covers every way a stream is served.
async fn answers(addr: SocketAddr) -> Vec<(String, String)> {
    let mut answers = Vec::new();
    let mut waiting = open(addr, &subscribe(ID, None)).await;
    let mut events = read_until(&mut waiting, "retry: ").await;
    for request in [
        publish_frames(ID, "", "{\"data\":\"a\"}\n"),
        publish_frames(
            ID,
            "Last-Event-ID: 1\r\n",
            "{\"data\":\"b\"}\n{\"close\":\"end\"}\n",
        ),
    ] {
        answers.push(send(addr, request).await);
    }
    waiting.read_to_string(&mut events).await.unwrap();
    answers.push(events);
    for request in [
        subscribe(ID, Some("1")),
        publish_frames(ID, "", "{\"data\":\"c\"}\n"),
        publish_frames(OTHER, "Last-Event-ID: 3\r\n", ""),
        subscribe(OTHER, Some("4")),
        subscribe(OTHER, Some("closed")),
    ] {
        answers.push(send(addr, request).await);
    }
    answers
        .iter()
        .map(|answer| status_and_body(answer))
        .collect()
}

#[tokio::test]
async fn a_handler_that_serves_every_request_gives_the_answers_of_no_handler() {
    let without = server(&[]).await;
    let with = start_with(Arc::new(PassThrough), &[]).await.addr;
    let expected = answers(without).await;
    assert!(expected[2].1.contains("event: iq:end\n"), "{expected:?}");
    assert_eq!(answers(with).await, expected);
}

#[tokio::test]
async fn a_subscription_hyper_refuses_as_malformed_opens_no_stream_as_without_a_handler() {
    let settings = [("STATS_KEY", STATS_KEY)];
    let without = server(&settings).await;
    let with = start_with(Arc::new(PassThrough), &settings).await.addr;
    let malformed = subscribe(ID, None).replace("Host: x\r\n", "Host: x\r\nContent-Length: x\r\n");
    for addr in [without, with] {
        assert_eq!(status(&send(addr, malformed.clone()).await), "400");
        // An app with nothing counted has no stats yet.
        let opened = app_stats(addr).await["totals"]["streams"].as_u64();
        assert_eq!(opened.unwrap_or_default(), 0);
    }
}

#[tokio::test]
async fn a_request_whose_handler_clears_creates_opens_no_stream() {
    let handler = Deciding::new(|request| {
        request.creates = None;
        Outcome::Serve
    });
    let addr = start_with(handler, &[("STATS_KEY", STATS_KEY)]).await.addr;
    let published = send(addr, publish_frames(ID, "", "{\"data\":\"a\"}\n")).await;
    assert_eq!(
        (status(&published), json(&published)),
        ("409", json!({"error": "stream_unknown"}))
    );
    let subscribed = send(addr, subscribe(OTHER, None)).await;
    assert!(
        subscribed.contains("event: iq:gone\ndata: {\"outcome\":\"unknown\"}\n"),
        "{subscribed}"
    );
    assert_eq!(app_stats(addr).await["totals"]["streams"], 0);
}

#[test]
fn find_opens_a_stream_only_when_asked_and_admits_counts_its_refusal_and_opens_nothing() {
    let registry = Registry::new(config(&[]).registry);
    let one = OwnLimits {
        max_streams: Some(1),
        ..OwnLimits::default()
    };
    let app = "demo-app";
    assert!(matches!(registry.find(app, &one, ID, None), Lookup::Absent));
    assert_eq!(registry.admits(app, &one, NewStream::Open), Ok(()));
    let opened = registry.find(app, &one, ID, Some(NewStream::Open));
    let found = registry.find(app, &one, ID, Some(NewStream::Open));
    assert!(matches!((opened, found), (Lookup::Live, Lookup::Live)));
    let refused = registry.admits(app, &one, NewStream::Pending);
    assert_eq!(refused, Err(Answer::error(429, "app_limit")));
    let Lookup::Refused(refused) = registry.find(app, &one, OTHER, Some(NewStream::Pending)) else {
        panic!("a refusal");
    };
    assert_eq!(refused, Answer::error(429, "app_limit"));
    let stats = registry.stats(None).json();
    let totals = &stats["apps"][0]["totals"];
    assert_eq!(
        (&totals["streams"], &totals["refused"]["app_limit"]),
        (&json!(1), &json!(2))
    );
}

#[tokio::test]
async fn an_ending_from_the_handler_answers_as_the_note_of_the_stream_would() {
    let handler = Deciding::new(|_| {
        Outcome::Ended(Ending {
            reason: None,
            last_id: 3,
        })
    });
    let addr = start_with(handler, &[]).await.addr;
    let closed = json!({"error": "stream_closed", "outcome": "end"});
    for (continues, expected) in [
        ("", closed.clone()),
        ("Last-Event-ID: 3\r\n", closed),
        ("Last-Event-ID: 4\r\n", json!({"error": "stream_unknown"})),
    ] {
        let published = send(addr, publish_frames(ID, continues, "")).await;
        assert_eq!((status(&published), json(&published)), ("409", expected));
    }
    let caught_up = send(addr, subscribe(ID, Some("3"))).await;
    assert!(
        caught_up.contains("event: iq:end\ndata: {\"lastEventId\":3}\n"),
        "{caught_up}"
    );
    let behind = send(addr, subscribe(ID, Some("1"))).await;
    let gone = "event: iq:gone\ndata: {\"outcome\":\"end\",\"lastEventId\":3}\n";
    assert!(behind.contains(gone), "{behind}");
}

#[tokio::test]
async fn the_handler_s_refusals_are_counted_as_the_server_s_own() {
    let handler = Deciding::new(|request| match *request.method {
        Method::POST => Outcome::AppLimit,
        _ => Outcome::Unavailable,
    });
    let addr = start_with(handler, &[("STATS_KEY", STATS_KEY)]).await.addr;
    let published = send(addr, publish_frames(ID, "", "{\"data\":\"a\"}\n")).await;
    let subscribed = send(addr, subscribe(ID, None)).await;
    assert_eq!(
        [&published, &subscribed].map(|answer| (status(answer), json(answer))),
        [
            ("429", json!({"error": "app_limit"})),
            ("503", json!({"error": "unavailable"}))
        ]
    );
    let refused = &app_stats(addr).await["totals"]["refused"];
    assert_eq!(
        (&refused["app_limit"], &refused["unavailable"]),
        (&json!(1), &json!(1))
    );
}

#[tokio::test]
async fn a_redirect_carries_cors_and_a_publish_given_one_gets_a_counted_503() {
    let handler =
        Deciding::new(|_| Outcome::Redirect(HeaderValue::from_static("https://other.example/x")));
    let settings = [("CORS_ALLOWED_ORIGINS", "*"), ("STATS_KEY", STATS_KEY)];
    let addr = start_with(handler, &settings).await.addr;
    let target = format!("/{ID}?token={}", mint(Scope::Subscribe, ID));
    let redirected = send(addr, get(&target, "Origin: https://app.example\r\n")).await;
    assert_eq!(status(&redirected), "302");
    assert_eq!(
        header(&redirected, "location"),
        Some("https://other.example/x")
    );
    assert_eq!(
        header(&redirected, "access-control-allow-origin"),
        Some("*")
    );
    let published = send(addr, publish_frames(ID, "", "{\"data\":\"a\"}\n")).await;
    assert_eq!(
        (status(&published), json(&published)),
        ("503", json!({"error": "unavailable"}))
    );
    assert_eq!(app_stats(addr).await["totals"]["refused"]["unavailable"], 1);
}

#[tokio::test]
async fn a_handover_takes_the_connection_with_what_was_read_past_the_head() {
    let handler = Deciding::new(|request| {
        let len = match *request.method {
            Method::POST => BODY.len(),
            _ => AFTER_HEAD.len(),
        };
        Outcome::Handover(Box::new(Echo { len }))
    });
    let addr = start_with(handler, &[]).await.addr;
    // The head and half the body in one write, so the server reads some of the body with the head.
    let request = publish_frames(ID, "", BODY);
    let (first, rest) = request.split_at(request.len() - BODY.len() / 2);
    let mut publisher = open(addr, first).await;
    sleep(Duration::from_millis(50)).await;
    publisher.write_all(rest.as_bytes()).await.unwrap();
    let mut published = String::new();
    publisher.read_to_string(&mut published).await.unwrap();
    assert_eq!(
        status_and_body(&published),
        ("HTTP/1.1 200 OK".into(), BODY.into())
    );
    let target = format!("/{ID}?token={}", mint(Scope::Subscribe, ID));
    let expected = ("HTTP/1.1 200 OK".into(), AFTER_HEAD.into());
    // Some clients announce an empty body on every request, which is no body.
    for empty_body in ["", "Content-Length: 0\r\n"] {
        let head = format!("GET {target} HTTP/1.1\r\nHost: x\r\n{empty_body}\r\n");
        let subscribed = send(addr, format!("{head}{AFTER_HEAD}")).await;
        assert_eq!(status_and_body(&subscribed), expected, "{empty_body}");
    }
}

#[tokio::test]
async fn a_subscription_handed_over_after_a_publish_on_its_connection_gets_what_follows_its_head() {
    let handler = Deciding::new(|request| match *request.method {
        Method::GET => Outcome::Handover(Box::new(Echo {
            len: AFTER_HEAD.len(),
        })),
        _ => Outcome::Serve,
    });
    let addr = start_with(handler, &[]).await.addr;
    let keep_alive = publish_frames(ID, "", BODY).replace("Connection: close\r\n", "");
    let requests = format!("{keep_alive}{}{AFTER_HEAD}", subscribe(ID, None));
    let answers = send(addr, requests).await;
    let (published, handed_over) = answers.split_at(answers.rfind("HTTP/1.1").unwrap());
    assert_eq!(status(published), "200", "{answers}");
    let expected = ("HTTP/1.1 200 OK".into(), AFTER_HEAD.into());
    assert_eq!(status_and_body(handed_over), expected);
}

#[tokio::test]
async fn a_request_that_cannot_be_handed_over_gets_a_counted_503() {
    let handler = Deciding::new(|request| match request.id {
        ID => Outcome::Handover(Box::new(Unreachable)),
        _ => Outcome::Handover(Box::new(Echo { len: 0 })),
    });
    let settings = [
        ("CORS_ALLOWED_ORIGINS", "*"),
        ("HTTP2", "1"),
        ("STATS_KEY", STATS_KEY),
    ];
    let addr = start_with(handler, &settings).await.addr;
    let unavailable = ("503", json!({"error": "unavailable"}));
    let target = format!("/{ID}?token={}", mint(Scope::Subscribe, ID));
    let subscribed = send(addr, get(&target, "Origin: https://app.example\r\n")).await;
    assert_eq!((status(&subscribed), json(&subscribed)), unavailable);
    assert_eq!(
        header(&subscribed, "access-control-allow-origin"),
        Some("*")
    );
    // A publisher still sending when its handover fails: the body the server leaves unread must
    // not reset the connection before the publisher ends it and reads its answer.
    let request = publish_frames(ID, "", &"{\"data\":\"token\"}\n".repeat(10_000));
    let (sending, last) = request.split_at(request.len() - 1);
    let mut publisher = open(addr, sending).await;
    sleep(Duration::from_millis(100)).await;
    publisher.write_all(last.as_bytes()).await.unwrap();
    let mut published = String::new();
    publisher.read_to_string(&mut published).await.unwrap();
    assert_eq!((status(&published), json(&published)), unavailable);
    // HTTP/1.0 and HTTP/2 requests are read by hyper, never by the server itself.
    let http10 = publish_frames(OTHER, "", BODY).replace("HTTP/1.1", "HTTP/1.0");
    let published = send(addr, http10).await;
    assert_eq!((status(&published), json(&published)), unavailable);
    let io = TokioIo::new(TcpStream::connect(addr).await.unwrap());
    let (mut h2, connection) = http2::handshake(TokioExecutor::new(), io).await.unwrap();
    tokio::spawn(connection);
    let uri = format!("http://iq/{OTHER}?token={}", mint(Scope::Subscribe, OTHER));
    let request = hyper::Request::get(uri)
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = h2.send_request(request).await.unwrap();
    assert_eq!(response.status(), 503);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, Bytes::from_static(b"{\"error\":\"unavailable\"}"));
    assert_eq!(app_stats(addr).await["totals"]["refused"]["unavailable"], 4);
}

#[tokio::test]
async fn a_new_stream_runs_under_the_stream_limits_its_handler_raises_or_lowers() {
    let handler = Deciding::new(|request| {
        request.limits.max_frame_bytes = Some(match request.id {
            ID => 200,
            _ => 50,
        });
        Outcome::Serve
    });
    let addr = start_with(handler, &[("MAX_FRAME_BYTES", "100")])
        .await
        .addr;
    let frame = |len| format!("{{\"data\":\"{}\"}}\n", "x".repeat(len));
    let raised = send(addr, publish_frames(ID, "", &frame(150))).await;
    assert_eq!(status(&raised), "200", "{raised}");
    let lowered = send(addr, publish_frames(OTHER, "", &frame(75))).await;
    assert_eq!(json(&lowered)["error"], "frame_too_large");
}

#[tokio::test]
async fn the_limits_the_handler_lowers_hold_for_requests_answered_at_once() {
    const RUNNING: &str = "handler-stream-running";
    const UNKNOWN: &str = "handler-stream-unknown";
    let handler = Deciding::new(|request| {
        request.limits.max_bytes = Some(16 * 1024);
        match request.id {
            ID => Outcome::Ended(Ending {
                reason: None,
                last_id: 3,
            }),
            _ => Outcome::Serve,
        }
    });
    let addr = start_with(handler, &[]).await.addr;
    let mut subscriber = open(addr, &subscribe(RUNNING, None)).await;
    read_until(&mut subscriber, "retry: ").await;
    let head = publish_frames(RUNNING, "Transfer-Encoding: chunked\r\n", "")
        .replace("Content-Length: 0\r\n", "");
    let mut publisher = open(addr, &head).await;
    publisher
        .write_all(chunk("{\"data\":\"a\"}\n").as_bytes())
        .await
        .unwrap();
    read_until(&mut subscriber, "id: 1\n").await;
    // Answered at once, from nothing and from an ending: had they used the token's own limits,
    // the app's would be back to the server's.
    for request in [subscribe(UNKNOWN, Some("5")), subscribe(ID, Some("1"))] {
        assert!(send(addr, request).await.contains("event: iq:gone\n"));
    }
    let large = format!("{{\"data\":\"{}\"}}\n", "x".repeat(20_000));
    publisher.write_all(chunk(&large).as_bytes()).await.unwrap();
    let failed = "event: iq:fail\ndata: {\"reason\":\"app_full\",\"lastEventId\":1}\n";
    read_until(&mut subscriber, failed).await;
}

#[tokio::test]
async fn a_stream_released_is_told_to_the_handler_once() {
    let handler = Deciding::new(|_| Outcome::Serve);
    let addr = start_with(handler.clone(), &[]).await.addr;
    let body = "{\"data\":\"a\"}\n{\"close\":\"end\"}\n";
    assert_eq!(
        status(&send(addr, publish_frames(ID, "", body)).await),
        "200"
    );
    for resume in ["0", "1"] {
        assert!(
            send(addr, subscribe(ID, Some(resume)))
                .await
                .contains("iq:")
        );
    }
    sleep(Duration::from_millis(100)).await;
    let ending = Ending {
        reason: None,
        last_id: 1,
    };
    let released = handler.released.lock().unwrap().clone();
    assert_eq!(released, [(format!("demo-app/{ID}"), ending)]);
}

#[tokio::test]
async fn a_stream_that_fails_is_told_to_the_handler_once_with_its_ending() {
    const PENDING: &str = "handler-stream-pending";
    const IDLE: &str = "handler-stream-idle";
    const LASTING: &str = "handler-stream-lasting";
    const LARGE: &str = "handler-stream-large";
    const FAILED: &str = "handler-stream-failed";
    const RUNNING: &str = "handler-stream-running";
    let handler = Deciding::new(|request| {
        let limits = &mut request.limits;
        match request.id {
            PENDING => limits.pending_timeout_ms = Some(1),
            IDLE => limits.stream_idle_timeout_ms = Some(1),
            LASTING => limits.max_stream_duration_ms = Some(300),
            LARGE => limits.max_stream_bytes = Some(1),
            _ => {}
        }
        Outcome::Serve
    });
    let server = start_with(handler.clone(), &[("SHUTDOWN_GRACE_MS", "1")]).await;
    let mut waiting = open(server.addr, &subscribe(PENDING, None)).await;
    read_until(&mut waiting, "retry: ").await;
    let frame = "{\"data\":\"a\"}\n";
    for (id, body) in [
        (IDLE, frame),
        (LASTING, frame),
        (LARGE, frame),
        (FAILED, "{\"data\":\"a\"}\n{\"close\":\"fail\"}\n"),
        (RUNNING, frame),
    ] {
        send(server.addr, publish_frames(id, "", body)).await;
    }
    // The sweep, once a second, closes the streams whose time is up.
    sleep(Duration::from_millis(2500)).await;
    server.shutdown().await;
    let mut released = handler.released.lock().unwrap().clone();
    released.sort_by(|(a, _), (b, _)| a.cmp(b));
    let failed = |id: &str, reason, last_id| {
        let ending = Ending {
            reason: Some(reason),
            last_id,
        };
        (format!("demo-app/{id}"), ending)
    };
    assert_eq!(
        released,
        [
            failed(FAILED, Reason::Publisher, 1),
            failed(IDLE, Reason::PublisherIdle, 1),
            failed(LARGE, Reason::TooLarge, 0),
            failed(LASTING, Reason::MaxDuration, 1),
            failed(PENDING, Reason::PublisherTimeout, 0),
            failed(RUNNING, Reason::ServerShutdown, 1),
        ]
    );
}

#[test]
fn a_handler_that_calls_the_engine_under_its_own_lock_serves_every_request() {
    let (done, finished) = std::sync::mpsc::channel();
    // On a runtime of its own, so that a deadlock shows as a timeout here rather than a hang.
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(run_against_locking_handler());
        done.send(()).unwrap();
    });
    finished
        .recv_timeout(Duration::from_secs(60))
        .expect("every request answered within a minute");
}

/// Streams from start to end, each with its subscriber, while `/healthz` and `/stats` are asked.
async fn run_against_locking_handler() {
    let server = start_with(Arc::new(Locking::default()), &[("STATS_KEY", STATS_KEY)]).await;
    let addr = server.addr;
    let streams = (0..40).map(|i| {
        tokio::spawn(async move {
            let id = format!("handler-lock-stream-{i:04}");
            let mut subscriber = open(addr, &subscribe(&id, None)).await;
            read_until(&mut subscriber, "retry: ").await;
            let body = "{\"data\":\"a\"}\n{\"data\":\"b\"}\n{\"close\":\"end\"}\n";
            send(addr, publish_frames(&id, "", body)).await;
            read_until(&mut subscriber, "event: iq:end\n").await;
        })
    });
    let operator = format!("Authorization: Bearer {STATS_KEY}\r\n");
    let asking = tokio::spawn(async move {
        for _ in 0..40 {
            assert_eq!(status(&send(addr, get("/healthz", "")).await), "200");
            assert_eq!(status(&send(addr, get("/stats", &operator)).await), "200");
        }
    });
    for stream in streams {
        stream.await.unwrap();
    }
    asking.await.unwrap();
}

#[tokio::test]
async fn healthz_says_starting_until_the_handler_is_ready_and_stats_go_through_it() {
    let handler = Deciding::new(|_| Outcome::Serve);
    handler.ready.store(false, SeqCst);
    let addr = start_with(handler.clone(), &[("STATS_KEY", STATS_KEY)])
        .await
        .addr;
    let starting = send(addr, get("/healthz", "")).await;
    assert_eq!(
        (status(&starting), json(&starting)),
        ("503", json!({"status": "starting"}))
    );
    handler.ready.store(true, SeqCst);
    let ok = send(addr, get("/healthz", "")).await;
    assert_eq!((status(&ok), json(&ok)), ("200", json!({"status": "ok"})));
    let operator = format!("Authorization: Bearer {STATS_KEY}\r\n");
    let stats = json(&send(addr, get("/stats?app=demo-app", &operator)).await);
    assert_eq!(
        (&stats["status"], &stats["asked"]),
        (&json!("ok"), &json!("app=demo-app"))
    );
}

#[tokio::test]
async fn a_port_opened_with_listen_serves_with_its_own_handler() {
    let first = Deciding::new(|_| Outcome::Answer(Answer::error(418, "first")));
    let second = Deciding::new(|_| Outcome::Answer(Answer::error(418, "second")));
    second.ready.store(false, SeqCst);
    let server = start_with(first, &[]).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = listener.local_addr().unwrap();
    server.listen(listener, second);
    for (addr, handler, health) in [(server.addr, "first", "200"), (other, "second", "503")] {
        let subscribed = send(addr, subscribe(ID, None)).await;
        // Asked to keep its connection, a publish answered before its body is read closes it.
        let keep_alive =
            publish_frames(ID, "", "{\"data\":\"a\"}\n").replace("Connection: close\r\n", "");
        let published = timeout(Duration::from_secs(5), send(addr, keep_alive))
            .await
            .expect("the connection closed");
        for answer in [&subscribed, &published] {
            assert_eq!(
                (status(answer), json(answer)),
                ("418", json!({"error": handler}))
            );
        }
        assert_eq!(header(&published, "connection"), Some("close"));
        assert_eq!(status(&send(addr, get("/healthz", "")).await), health);
    }
}
