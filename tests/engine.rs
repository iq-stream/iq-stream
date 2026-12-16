//! The stream engine driven directly, without HTTP: what each subscriber is owed, which lines a
//! publish takes and how it is answered, the limits, the timeouts, the drain and the batching (see
//! docs/transport-protocol.md and docs/delivery-guarantees.md). Time is paused throughout.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use http_body::{Body, Frame};
use http_body_util::BodyExt;
use iq_stream::stream::{
    Answer, Limits, OwnLimits, PublishSession, Registry, RegistryConfig, SubscriberBody,
    Subscription,
};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::{Instant, timeout};

const APP: &str = "app";
const HOUR: Duration = Duration::from_secs(3600);
const FLUSH: Duration = Duration::from_millis(50);
const RETRY: &str = "retry: 2000\n\n";
const UNKNOWN: &str = r#"{"outcome":"unknown"}"#;
const END: &[u8] = b"{\"close\":\"end\"}\n";
const FAIL: &[u8] = b"{\"close\":\"fail\"}\n";

/// Roomy limits and an hour for every timeout: each test shortens what it is about.
fn config() -> RegistryConfig {
    RegistryConfig {
        max_streams: 100,
        max_total_bytes: 1 << 30,
        defaults: Limits {
            max_streams: 100,
            max_bytes: 1 << 30,
            max_stream_subscribers: None,
            max_stream_bytes: 1 << 20,
            max_subscribers_per_stream: 10,
            max_frame_bytes: 1024,
            max_stream_duration: HOUR,
            pending_timeout: HOUR,
            stream_idle_timeout: HOUR,
            publish_read_timeout: Duration::from_secs(60),
        },
        retry_ms: 2000,
        heartbeat_interval: HOUR,
        send_timeout: HOUR,
        retention: HOUR,
        shutdown_grace: Duration::from_secs(5),
        flush_interval: None,
        // advance() jumps the clock: the lag check must not take that for a late runtime.
        max_loop_lag: HOUR,
    }
}

/// A registry whose sweep and lag check run, from now on.
async fn started(config: RegistryConfig) -> Arc<Registry> {
    let registry = Registry::new(config);
    registry.start();
    tokio::task::yield_now().await;
    registry
}

/// Moves the paused clock on, then lets the sweep it woke run.
async fn wait(secs: u64) {
    tokio::time::advance(Duration::from_secs(secs)).await;
    tokio::task::yield_now().await;
}

fn publish(
    registry: &Arc<Registry>,
    id: &str,
    continues_from: Option<u64>,
) -> Result<PublishSession, (u16, Value)> {
    registry
        .publish(APP, &OwnLimits::default(), id, continues_from)
        .map_err(error)
}

fn subscribe(registry: &Arc<Registry>, id: &str, resume: Option<&str>) -> Subscription {
    registry.subscribe(APP, &OwnLimits::default(), id, resume, &Arc::default())
}

/// The body of a subscription answered `200`.
fn events(subscription: Subscription) -> SubscriberBody {
    match subscription {
        Subscription::Events(body) => body,
        Subscription::NoContent => panic!("204"),
        Subscription::Refused(answer) => panic!("refused: {answer:?}"),
    }
}

/// Everything a subscriber connecting now receives, for a response that ends at once.
fn received(registry: &Arc<Registry>, id: &str, resume: Option<&str>) -> String {
    rest(&mut events(subscribe(registry, id, resume)))
}

fn refused(subscription: Subscription) -> (u16, Value) {
    match subscription {
        Subscription::Refused(answer) => (answer.status, json(&answer)),
        _ => panic!("not refused"),
    }
}

/// A publish answered `200`, which keeps its connection.
fn ok(answer: Answer) -> Value {
    assert_eq!((answer.status, answer.close), (200, false), "{answer:?}");
    json(&answer)
}

/// Any other publish answer, which closes its connection: the rest of the body is not read.
fn error(answer: Answer) -> (u16, Value) {
    assert!(answer.close, "{answer:?} keeps its connection");
    (answer.status, json(&answer))
}

fn json(answer: &Answer) -> Value {
    serde_json::from_slice(&answer.body).unwrap()
}

/// Publish lines, one data frame each.
fn data(frames: &[&str]) -> Vec<u8> {
    frames
        .iter()
        .map(|data| format!("{{\"data\":\"{data}\"}}\n"))
        .collect::<String>()
        .into_bytes()
}

fn frame(id: u64, data: &str) -> String {
    format!("id: {id}\ndata: {data}\n\n")
}

fn end(last_id: u64) -> String {
    format!("id: closed\nevent: iq:end\ndata: {{\"lastEventId\":{last_id}}}\n\n")
}

fn fail(reason: &str, last_id: u64) -> String {
    format!(
        "id: closed\nevent: iq:fail\ndata: {{\"reason\":\"{reason}\",\"lastEventId\":{last_id}}}\n\n"
    )
}

fn gone(data: &str) -> String {
    format!("id: closed\nevent: iq:gone\ndata: {data}\n\n")
}

fn ids(events: &str) -> Vec<&str> {
    events
        .lines()
        .filter_map(|line| line.strip_prefix("id: "))
        .collect()
}

fn text(frame: Frame<Bytes>) -> String {
    String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap()
}

/// What the body writes now, without waiting: `Pending` while it has nothing to write.
fn poll(body: &mut SubscriberBody) -> Poll<Option<Result<String, String>>> {
    let polled = Pin::new(body).poll_frame(&mut Context::from_waker(Waker::noop()));
    polled.map(|frame| frame.map(|frame| frame.map(text).map_err(|error| error.to_string())))
}

fn next(body: &mut SubscriberBody) -> String {
    match poll(body) {
        Poll::Ready(Some(Ok(write))) => write,
        other => panic!("no write: {other:?}"),
    }
}

/// Every write until the body ends, all of which must be ready.
fn rest(body: &mut SubscriberBody) -> String {
    let mut out = String::new();
    loop {
        match poll(body) {
            Poll::Ready(Some(Ok(write))) => out += &write,
            Poll::Ready(None) => return out,
            other => panic!("{other:?} after {out:?}"),
        }
    }
}

/// Reads the body in a task of its own, as its connection does: polled only when woken.
fn reader(mut body: SubscriberBody) -> UnboundedReceiver<String> {
    let (writes, receiver) = unbounded_channel();
    tokio::spawn(async move {
        while let Some(Ok(frame)) = body.frame().await {
            let _ = writes.send(text(frame));
        }
    });
    receiver
}

/// The reader's next write, and how long it took to come.
async fn timed(writes: &mut UnboundedReceiver<String>) -> (String, Duration) {
    let start = Instant::now();
    (writes.recv().await.expect("a write"), start.elapsed())
}

// How the server answers each case (docs/transport-protocol.md, "Ids and reconnects").

#[tokio::test(start_paused = true)]
async fn a_terminal_events_id_gets_204_whatever_the_stream() {
    let registry = Registry::new(config());
    let mut running = publish(&registry, "running", None).unwrap();
    running.push(&data(&["a"]));
    let mut closed = publish(&registry, "closed", None).unwrap();
    closed.push(END);
    for id in ["running", "closed", "unknown"] {
        assert!(
            matches!(
                subscribe(&registry, id, Some("closed")),
                Subscription::NoContent
            ),
            "{id}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_running_stream_sends_the_frames_after_the_id_then_the_live_ones_then_the_end() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a", "b"]));
    let mut from_start = events(subscribe(&registry, "s", None));
    let mut resumed = events(subscribe(&registry, "s", Some("1")));
    assert_eq!(
        next(&mut from_start),
        [RETRY, &frame(1, "a"), &frame(2, "b")].concat()
    );
    assert_eq!(next(&mut resumed), [RETRY, &frame(2, "b")].concat());
    assert_eq!(poll(&mut resumed), Poll::Pending);
    publisher.push(&data(&["c"]));
    publisher.push(END);
    assert_eq!(rest(&mut from_start), [frame(3, "c"), end(3)].concat());
    assert_eq!(rest(&mut resumed), [frame(3, "c"), end(3)].concat());
}

#[tokio::test(start_paused = true)]
async fn a_data_id_past_the_last_frame_is_another_stream_running_or_closed() {
    let registry = Registry::new(config());
    let mut running = publish(&registry, "running", None).unwrap();
    running.push(&data(&["a", "b"]));
    let mut closed = publish(&registry, "closed", None).unwrap();
    closed.push(&data(&["a", "b"]));
    closed.push(END);
    for id in ["running", "closed"] {
        assert_eq!(
            received(&registry, id, Some("3")),
            [RETRY, &gone(UNKNOWN)].concat(),
            "{id}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_closed_stream_sends_the_terminal_event_to_whoever_has_every_frame() {
    let registry = Registry::new(config());
    let mut ended = publish(&registry, "ended", None).unwrap();
    ended.push(&data(&["a", "b"]));
    ended.push(END);
    let mut empty = publish(&registry, "empty", None).unwrap();
    empty.push(FAIL);
    assert_eq!(
        received(&registry, "ended", Some("2")),
        [RETRY, &end(2)].concat()
    );
    assert_eq!(
        received(&registry, "empty", None),
        [RETRY, &fail("publisher", 0)].concat()
    );
}

#[tokio::test(start_paused = true)]
async fn a_closed_stream_sends_gone_to_whoever_missed_frames() {
    let registry = Registry::new(config());
    let mut ended = publish(&registry, "ended", None).unwrap();
    ended.push(&data(&["a", "b"]));
    ended.push(END);
    let mut failed = publish(&registry, "failed", None).unwrap();
    failed.push(&data(&["a"]));
    failed.push(FAIL);
    let ended_gone = [RETRY, &gone(r#"{"outcome":"end","lastEventId":2}"#)].concat();
    assert_eq!(received(&registry, "ended", Some("1")), ended_gone);
    assert_eq!(received(&registry, "ended", None), ended_gone);
    let failed_gone = gone(r#"{"outcome":"fail","reason":"publisher","lastEventId":1}"#);
    assert_eq!(
        received(&registry, "failed", None),
        [RETRY, &failed_gone].concat()
    );
}

#[tokio::test(start_paused = true)]
async fn an_unknown_stream_waits_for_its_publisher() {
    let registry = Registry::new(config());
    let mut body = events(subscribe(&registry, "s", None));
    assert_eq!(next(&mut body), RETRY);
    assert_eq!(poll(&mut body), Poll::Pending);
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a"]));
    publisher.push(END);
    assert_eq!(rest(&mut body), [frame(1, "a"), end(1)].concat());
}

#[tokio::test(start_paused = true)]
async fn an_unknown_stream_resumed_from_a_data_id_is_gone() {
    let registry = Registry::new(config());
    assert_eq!(
        received(&registry, "s", Some("5")),
        [RETRY, &gone(UNKNOWN)].concat()
    );
}

// Review finding: an id the server cannot read counts as no id, so a subscriber sending one is
// sent again the frames it already has, where a publisher gets 400 invalid_last_event_id. One
// digit decides: 16 nines replay the stream, 15 are another stream's id.
#[tokio::test(start_paused = true)]
async fn an_id_the_server_cannot_read_replays_a_running_stream_from_its_first_frame() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a", "b"]));
    let replay = [RETRY, &frame(1, "a"), &frame(2, "b")].concat();
    for unreadable in ["abc", "-1", "+1", " 1", "1.5", "9999999999999999"] {
        let mut body = events(subscribe(&registry, "s", Some(unreadable)));
        assert_eq!(next(&mut body), replay, "{unreadable:?}");
    }
    assert_eq!(
        received(&registry, "s", Some("999999999999999")),
        [RETRY, &gone(UNKNOWN)].concat()
    );
}

// Delivery.

#[tokio::test(start_paused = true)]
async fn a_reconnect_continues_in_order_exactly_once() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a", "b", "c"]));
    let mut first = events(subscribe(&registry, "s", None));
    let mut seen = next(&mut first);
    drop(first);
    publisher.push(&data(&["d", "e"]));
    let mut second = events(subscribe(&registry, "s", Some("3")));
    seen += &next(&mut second);
    publisher.push(&data(&["f"]));
    publisher.push(END);
    seen += &rest(&mut second);
    assert_eq!(ids(&seen), ["1", "2", "3", "4", "5", "6", "closed"]);
}

#[tokio::test(start_paused = true)]
async fn a_subscriber_behind_at_the_close_reads_the_rest_at_its_own_pace_then_the_end() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    let mut body = events(subscribe(&registry, "s", None));
    // 100 KB of frames: more than one write (64 KiB) takes.
    let kb = "x".repeat(1000);
    publisher.push(&data(&[kb.as_str(); 100]));
    publisher.push(END);
    let first = next(&mut body);
    assert!(!first.contains("iq:"));
    let all = first + &rest(&mut body);
    let expected: Vec<String> = (1..=100)
        .map(|id| id.to_string())
        .chain(["closed".into()])
        .collect();
    assert_eq!(ids(&all), expected);
    assert!(all.ends_with(&end(100)));
}

#[tokio::test(start_paused = true)]
async fn after_the_close_a_reconnect_gets_gone_even_while_the_frames_are_kept_for_others() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a", "b"]));
    let mut behind = events(subscribe(&registry, "s", None));
    publisher.push(END);
    let ended_gone = gone(r#"{"outcome":"end","lastEventId":2}"#);
    assert_eq!(
        received(&registry, "s", Some("1")),
        [RETRY, &ended_gone].concat()
    );
    assert_eq!(
        received(&registry, "s", Some("2")),
        [RETRY, &end(2)].concat()
    );
    assert_eq!(
        rest(&mut behind),
        [RETRY, &frame(1, "a"), &frame(2, "b"), &end(2)].concat()
    );
}

#[tokio::test(start_paused = true)]
async fn a_closed_stream_answers_every_resume_point_alike_while_its_frames_are_held_and_after() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a", "b", "c"]));
    let behind = events(subscribe(&registry, "s", None));
    publisher.push(END);
    let answers = || {
        let subscribers =
            [None, Some("2"), Some("3"), Some("4")].map(|resume| received(&registry, "s", resume));
        let publishers = [None, Some(3), Some(4)].map(|from| publish(&registry, "s", from).err());
        (subscribers, publishers)
    };
    let ended_gone = [RETRY, &gone(r#"{"outcome":"end","lastEventId":3}"#)].concat();
    let closed = Some((409, json!({"error": "stream_closed", "outcome": "end"})));
    let expected = (
        [
            ended_gone.clone(),
            ended_gone,
            [RETRY, &end(3)].concat(),
            [RETRY, &gone(UNKNOWN)].concat(),
        ],
        [
            closed.clone(),
            closed,
            Some((409, json!({"error": "stream_unknown"}))),
        ],
    );
    assert_eq!(answers(), expected, "while its frames are held");
    drop(behind);
    assert_eq!(answers(), expected, "once it is a note");
}

#[tokio::test(start_paused = true)]
async fn a_subscriber_still_behind_after_the_retention_is_let_go_and_the_stream_becomes_a_note() {
    let mut config = config();
    config.retention = Duration::from_secs(10);
    config.defaults.max_streams = 1;
    let registry = started(config).await;
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a", "b"]));
    let cut = Arc::new(Notify::new());
    let mut behind = events(registry.subscribe(APP, &OwnLimits::default(), "s", None, &cut));
    publisher.push(END);
    wait(11).await;
    // Its connection is told to close, even if it never asks for more.
    assert!(timeout(Duration::ZERO, cut.notified()).await.is_ok());
    assert!(matches!(poll(&mut behind), Poll::Ready(Some(Err(_)))));
    // A note: the end is remembered, the frames and the stream's slot are let go.
    assert_eq!(
        received(&registry, "s", Some("2")),
        [RETRY, &end(2)].concat()
    );
    assert!(publish(&registry, "another", None).is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_subscriber_owed_frames_that_takes_none_is_let_go_and_its_connection_cut() {
    let mut config = config();
    config.send_timeout = Duration::from_secs(5);
    config.defaults.max_subscribers_per_stream = 1;
    let registry = started(config).await;
    let cut = Arc::new(Notify::new());
    let mut stalled = events(registry.subscribe(APP, &OwnLimits::default(), "s", None, &cut));
    let mut quiet = events(subscribe(&registry, "quiet", None));
    assert_eq!(next(&mut quiet), RETRY);
    let mut publisher = publish(&registry, "s", None).unwrap();
    assert_eq!(publisher.push(&data(&["a"])), None);
    for _ in 0..4 {
        wait(1).await;
    }
    let too_many = (429, json!({"error": "too_many_subscribers"}));
    assert_eq!(refused(subscribe(&registry, "s", None)), too_many);
    // Owed a frame for longer than the send timeout: let go, and its connection is told to close.
    for _ in 0..3 {
        wait(1).await;
    }
    assert!(timeout(Duration::ZERO, cut.notified()).await.is_ok());
    // A newcomer may take its place before its connection asks again: it must not touch it.
    let mut newcomer = events(subscribe(&registry, "s", None));
    assert_eq!(next(&mut newcomer), [RETRY, &frame(1, "a")].concat());
    assert!(matches!(poll(&mut stalled), Poll::Ready(Some(Err(_)))));
    drop(stalled);
    assert_eq!(publisher.push(&data(&["b"])), None);
    assert_eq!(next(&mut newcomer), frame(2, "b"));
    // A subscriber that has every frame owes nothing, however long the stream stays quiet.
    assert!(poll(&mut quiet).is_pending());
}

#[tokio::test(start_paused = true)]
async fn the_send_timeout_counts_from_when_events_start_waiting_not_from_the_last_read() {
    let mut config = config();
    config.send_timeout = Duration::from_secs(5);
    let registry = started(config).await;
    let cut = Arc::new(Notify::new());
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a"]));
    let mut body = events(registry.subscribe(APP, &OwnLimits::default(), "s", None, &cut));
    assert_eq!(next(&mut body), [RETRY, &frame(1, "a")].concat());
    wait(100).await;
    publisher.push(&data(&["b"]));
    for _ in 0..3 {
        wait(1).await;
    }
    assert!(
        timeout(Duration::ZERO, cut.notified()).await.is_err(),
        "cut 3 s after a frame came, having read nothing for 103 s"
    );
    assert_eq!(next(&mut body), frame(2, "b"));
    publisher.push(&data(&["c"]));
    for _ in 0..7 {
        wait(1).await;
    }
    assert!(timeout(Duration::ZERO, cut.notified()).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_let_go_subscriber_dropped_unpolled_leaves_the_newcomer_in_its_place_alone() {
    let mut config = config();
    config.send_timeout = Duration::from_secs(5);
    let registry = started(config).await;
    let stalled = events(subscribe(&registry, "s", None));
    let mut publisher = publish(&registry, "s", None).unwrap();
    assert_eq!(publisher.push(&data(&["a"])), None);
    for _ in 0..7 {
        wait(1).await;
    }
    let mut newcomer = events(subscribe(&registry, "s", Some("1")));
    assert_eq!(next(&mut newcomer), RETRY);
    drop(stalled);
    publisher.push(&[&data(&["b"])[..], END].concat());
    assert_eq!(rest(&mut newcomer), [frame(2, "b"), end(2)].concat());
}

#[tokio::test(start_paused = true)]
async fn a_connection_that_never_asks_past_the_terminal_event_is_cut() {
    let mut config = config();
    config.send_timeout = Duration::from_secs(5);
    let registry = started(config).await;
    let cut = Arc::new(Notify::new());
    let mut body = events(registry.subscribe(APP, &OwnLimits::default(), "s", None, &cut));
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&[&data(&["a"])[..], END].concat());
    assert_eq!(next(&mut body), [RETRY, &frame(1, "a"), &end(1)].concat());
    // The terminal event is handed over, but not sent while the client reads nothing.
    for _ in 0..7 {
        wait(1).await;
    }
    assert!(timeout(Duration::ZERO, cut.notified()).await.is_ok());
    assert_eq!(poll(&mut body), Poll::Ready(None));
}

#[tokio::test(start_paused = true)]
async fn an_app_closing_many_streams_forgets_its_own_oldest_notes_never_another_apps() {
    let mut config = config();
    // Ten notes per app; the server keeps a thousand.
    config.defaults.max_streams = 1;
    let registry = Registry::new(config);
    let own = OwnLimits::default();
    let mut other = registry.publish("other-app", &own, "kept", None).unwrap();
    assert_eq!(other.push(&[&data(&["a"])[..], END].concat()), None);
    for n in 0..11 {
        let mut publisher = publish(&registry, &format!("s{n}"), None).unwrap();
        assert_eq!(publisher.push(&[&data(&["a"])[..], END].concat()), None);
    }
    assert_eq!(
        received(&registry, "s0", Some("1")),
        [RETRY, &gone(UNKNOWN)].concat()
    );
    assert_eq!(
        received(&registry, "s1", Some("1")),
        [RETRY, &end(1)].concat()
    );
    let kept = registry.subscribe("other-app", &own, "kept", Some("1"), &Arc::default());
    assert_eq!(rest(&mut events(kept)), [RETRY, &end(1)].concat());
}

#[tokio::test(start_paused = true)]
async fn an_app_whose_limit_on_streams_was_lowered_keeps_ten_notes_per_stream_it_may_run_now() {
    let registry = Registry::new(config());
    let mut three = OwnLimits::default();
    three.set("max_streams", "3").unwrap();
    let mut one = OwnLimits::default();
    one.set("max_streams", "1").unwrap();
    let note = |id: &str| {
        let subscription = registry.subscribe(APP, &one, id, Some("1"), &Arc::default());
        rest(&mut events(subscription))
    };
    for n in 0..30 {
        let mut publisher = registry
            .publish(APP, &three, &format!("s{n}"), None)
            .unwrap();
        assert_eq!(publisher.push(&[&data(&["a"])[..], END].concat()), None);
    }
    let mut last = registry.publish(APP, &three, "s30", None).unwrap();
    assert_eq!(last.push(&data(&["a"])), None);
    // A request with the limits the app has now lowers them while s30 runs.
    assert_eq!(note("s0"), [RETRY, &end(1)].concat());
    assert_eq!(last.push(END), None);
    assert_eq!(note("s20"), [RETRY, &gone(UNKNOWN)].concat());
    assert_eq!(note("s21"), [RETRY, &end(1)].concat());
}

#[tokio::test(start_paused = true)]
async fn once_the_servers_notes_are_full_the_app_holding_the_most_forgets_its_oldest() {
    let mut config = config();
    // Twenty notes for the server, and twenty for each app.
    (config.max_streams, config.defaults.max_streams) = (2, 2);
    let registry = Registry::new(config);
    let own = OwnLimits::default();
    let close = |app: &str, id: String| {
        let mut publisher = registry.publish(app, &own, &id, None).unwrap();
        assert_eq!(publisher.push(&[&data(&["a"])[..], END].concat()), None);
    };
    (0..20).for_each(|n| close(APP, format!("s{n}")));
    // Closing streams in a loop, another app pushes APP's notes down to its own count, no further.
    (0..11).for_each(|n| close("other-app", format!("k{n}")));
    let forgotten = [RETRY, &gone(UNKNOWN)].concat();
    let note = |app: &str, id: &str| {
        let subscription = registry.subscribe(app, &own, id, Some("1"), &Arc::default());
        rest(&mut events(subscription))
    };
    assert_eq!(note(APP, "s9"), forgotten);
    assert_eq!(note(APP, "s10"), [RETRY, &end(1)].concat());
    assert_eq!(note("other-app", "k0"), forgotten);
    assert_eq!(note("other-app", "k1"), [RETRY, &end(1)].concat());
}

#[tokio::test(start_paused = true)]
async fn an_app_whose_old_notes_expired_no_longer_holds_the_most() {
    let mut config = config();
    (config.max_streams, config.defaults.max_streams) = (2, 2);
    config.retention = Duration::from_secs(10);
    let registry = started(config).await;
    let own = OwnLimits::default();
    let close = |app: &str, id: String| {
        let mut publisher = registry.publish(app, &own, &id, None).unwrap();
        assert_eq!(publisher.push(&[&data(&["a"])[..], END].concat()), None);
    };
    (0..10).for_each(|n| close("big", format!("old{n}")));
    wait(5).await;
    (0..5).for_each(|n| close("big", format!("new{n}")));
    wait(6).await;
    // Its ten old notes are gone: with five, it holds the fewest once the server's are full.
    (0..6).for_each(|n| close("mid", format!("m{n}")));
    (0..10).for_each(|n| close(APP, format!("s{n}")));
    assert_eq!(
        received(&registry, "s0", Some("1")),
        [RETRY, &gone(UNKNOWN)].concat()
    );
    let kept = registry.subscribe("big", &own, "new0", Some("1"), &Arc::default());
    assert_eq!(rest(&mut events(kept)), [RETRY, &end(1)].concat());
}

#[tokio::test(start_paused = true)]
async fn a_note_is_forgotten_after_the_retention() {
    let mut config = config();
    config.retention = Duration::from_secs(10);
    let registry = started(config).await;
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a"]));
    publisher.push(END);
    wait(9).await;
    assert_eq!(
        received(&registry, "s", Some("1")),
        [RETRY, &end(1)].concat()
    );
    wait(2).await;
    assert_eq!(
        received(&registry, "s", Some("1")),
        [RETRY, &gone(UNKNOWN)].concat()
    );
    assert_eq!(
        publish(&registry, "s", Some(1)).err(),
        Some((409, json!({"error": "stream_unknown"})))
    );
}

#[tokio::test(start_paused = true)]
async fn without_stream_caps_every_note_is_kept_until_the_retention() {
    let mut config = config();
    (config.max_streams, config.defaults.max_streams) = (0, 0);
    config.retention = Duration::from_secs(10);
    let registry = started(config).await;
    // Past the thousand notes that caps of 100 streams would keep.
    for n in 0..1500 {
        let mut publisher = publish(&registry, &format!("s{n}"), None).unwrap();
        assert_eq!(publisher.push(&[&data(&["a"])[..], END].concat()), None);
    }
    wait(9).await;
    for id in ["s0", "s1499"] {
        assert_eq!(
            received(&registry, id, Some("1")),
            [RETRY, &end(1)].concat()
        );
    }
    wait(2).await;
    for id in ["s0", "s1499"] {
        let forgotten = [RETRY, &gone(UNKNOWN)].concat();
        assert_eq!(received(&registry, id, Some("1")), forgotten);
    }
}

// Publish answers.

#[tokio::test(start_paused = true)]
async fn a_publish_is_answered_with_the_frames_the_stream_holds_and_how_it_ended() {
    let registry = Registry::new(config());
    let mut open = publish(&registry, "open", None).unwrap();
    assert_eq!(
        open.push(b"{\"data\":\"a\"}\n\n{\"event\":\"token\",\"data\":\"b\"}\n"),
        None
    );
    assert_eq!(
        ok(open.finish()),
        json!({"stream": "open", "lastEventId": 2, "closed": false})
    );
    let mut ended = publish(&registry, "ended", None).unwrap();
    ended.push(&data(&["a"]));
    ended.push(END);
    assert_eq!(
        ok(ended.finish()),
        json!({"stream": "ended", "lastEventId": 1, "closed": true, "outcome": "end"})
    );
    let mut failed = publish(&registry, "failed", None).unwrap();
    failed.push(FAIL);
    let answer = json!({
        "stream": "failed", "lastEventId": 0, "closed": true,
        "outcome": "fail", "reason": "publisher"
    });
    assert_eq!(ok(failed.finish()), answer);
}

#[tokio::test(start_paused = true)]
async fn after_a_close_line_the_rest_of_the_body_is_read_and_ignored() {
    let registry = Registry::new(config());
    let mut body = events(subscribe(&registry, "s", None));
    let mut publisher = publish(&registry, "s", None).unwrap();
    assert_eq!(
        publisher.push(b"{\"data\":\"a\"}\n{\"close\":\"end\"}\n{\"data\":\"b\"}\n"),
        None
    );
    assert_eq!(publisher.push(b"not even json\n"), None);
    assert_eq!(
        ok(publisher.finish()),
        json!({"stream": "s", "lastEventId": 1, "closed": true, "outcome": "end"})
    );
    assert_eq!(rest(&mut body), [RETRY, &frame(1, "a"), &end(1)].concat());
}

#[tokio::test(start_paused = true)]
async fn an_invalid_line_gets_400_with_its_number() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    let (status, answer) = error(
        publisher
            .push(b"{\"data\":\"a\"}\n\n{\"data\":1}\n")
            .unwrap(),
    );
    assert_eq!(status, 400);
    assert_eq!(answer["error"], "invalid_frame");
    assert_eq!(answer["line"], 3);
}

#[tokio::test(start_paused = true)]
async fn an_invalid_line_is_numbered_across_reads_counting_keepalives() {
    let registry = Registry::new(config());
    let numbered = |id: &str, body: &[u8]| {
        let mut publisher = publish(&registry, id, None).unwrap();
        let answer = body.chunks(1).find_map(|byte| publisher.push(byte));
        error(answer.unwrap_or_else(|| publisher.finish()))
    };
    let body = b"\n{\"data\":\"a\"}\r\n\n\r\n{\"data\":\"b\"}\n\n{\"data\":2}\n{\"data\":\"c\"}\n";
    let expected = json!({
        "stream": "s", "lastEventId": 2, "closed": false, "error": "invalid_frame", "line": 7
    });
    assert_eq!(numbered("s", body), (400, expected));
    let (status, unterminated) = numbered("t", b"{\"data\":\"a\"}\n\n{\"data\":");
    assert_eq!((status, &unterminated["line"]), (400, &json!(3)));
}

/// What a subscriber receives of a stream whose publisher sent only `line`, or the answer
/// refusing it.
fn relayed(line: &str) -> Result<String, (u16, Value)> {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    if let Some(answer) = publisher.push(format!("{line}\n").as_bytes()) {
        return Err(error(answer));
    }
    Ok(next(&mut events(subscribe(&registry, "s", None))))
}

#[tokio::test(start_paused = true)]
async fn an_escaped_emoji_arrives_whole_and_half_of_one_as_u_fffd() {
    for (escaped, text) in [
        (r"\ud83d\ude00", "\u{1F600}"),
        (r"a\ud83d", "a\u{FFFD}"),
        (r"\ude00b", "\u{FFFD}b"),
        (r"\ud83d\ud83d\ude00", "\u{FFFD}\u{1F600}"),
        (r"\ud83d\u0041", "\u{FFFD}A"),
        (r"\\ud83d", r"\ud83d"),
    ] {
        let line = format!(r#"{{"data":"{escaped}"}}"#);
        let received = [RETRY, &frame(1, text)].concat();
        assert_eq!(relayed(&line), Ok(received), "{escaped}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_line_whose_meaning_depends_on_which_duplicate_member_wins_is_refused() {
    let invalid = json!({
        "stream": "s", "lastEventId": 0, "closed": false, "error": "invalid_frame", "line": 1
    });
    for line in [
        r#"{"data":"a","data":"b"}"#,
        r#"{"event":"a","event":"b","data":"x"}"#,
        r#"{"event":"a","data":"x","event":"iq:end"}"#,
        r#"{"close":"end","close":"fail"}"#,
    ] {
        assert_eq!(relayed(line), Err((400, invalid.clone())), "{line}");
    }
}

// Serializers write `null` for a field without a value, as PHP's json_encode does.
#[tokio::test(start_paused = true)]
async fn a_member_set_to_null_counts_as_absent() {
    let closed = r#"{"close":"end","data":null}"#;
    assert_eq!(relayed(closed), Ok([RETRY, &end(0)].concat()));
    let frame_line = r#"{"event":null,"data":"x","close":null}"#;
    assert_eq!(relayed(frame_line), Ok([RETRY, &frame(1, "x")].concat()));
    let invalid = json!({
        "stream": "s", "lastEventId": 0, "closed": false, "error": "invalid_frame", "line": 1
    });
    assert_eq!(relayed(r#"{"data":null}"#), Err((400, invalid)));
}

#[tokio::test(start_paused = true)]
async fn an_event_name_is_one_to_sixty_four_of_letters_digits_and_dot_dash_underscore() {
    let (longest, too_long) = ("a".repeat(64), "a".repeat(65));
    let line = |name: &str| format!(r#"{{"event":"{name}","data":"x"}}"#);
    for name in [longest.as_str(), "end", "fail", "gone", "Token_1.delta-x"] {
        let received = format!("{RETRY}id: 1\nevent: {name}\ndata: x\n\n");
        assert_eq!(relayed(&line(name)), Ok(received), "{name}");
    }
    let invalid = json!({
        "stream": "s", "lastEventId": 0, "closed": false, "error": "invalid_frame", "line": 1
    });
    for name in [
        too_long.as_str(),
        ":",
        "iq:end",
        "a b",
        r"a\nb",
        r"a\rb",
        "caf\u{e9}",
        r"\u0069q:end",
    ] {
        assert_eq!(relayed(&line(name)), Err((400, invalid.clone())), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_second_publisher_gets_409_publisher_active() {
    let registry = Registry::new(config());
    let _first = publish(&registry, "s", None).unwrap();
    assert_eq!(
        publish(&registry, "s", None).err(),
        Some((409, json!({"error": "publisher_active"})))
    );
}

#[tokio::test(start_paused = true)]
async fn a_publish_to_a_closed_stream_gets_409_with_how_it_ended() {
    let registry = Registry::new(config());
    let mut ended = publish(&registry, "ended", None).unwrap();
    ended.push(END);
    let mut failed = publish(&registry, "failed", None).unwrap();
    failed.push(FAIL);
    let ended_answer = json!({"error": "stream_closed", "outcome": "end"});
    assert_eq!(
        publish(&registry, "ended", None).err(),
        Some((409, ended_answer))
    );
    let failed_answer = json!({"error": "stream_closed", "outcome": "fail", "reason": "publisher"});
    assert_eq!(
        publish(&registry, "failed", Some(0)).err(),
        Some((409, failed_answer))
    );
}

#[tokio::test(start_paused = true)]
async fn continuing_a_stream_the_server_does_not_hold_gets_409_stream_unknown() {
    let registry = Registry::new(config());
    let continuing = |id: &str, from: u64| publish(&registry, id, Some(from)).err();
    let unknown = Some((409, json!({"error": "stream_unknown"})));
    // Twice: the first refusal opened nothing, or the second would continue it.
    assert_eq!(continuing("never", 0), unknown);
    assert_eq!(continuing("never", 0), unknown);
    // A subscriber waits for it, but no publisher opened it.
    let _waiting = events(subscribe(&registry, "pending", None));
    assert_eq!(continuing("pending", 0), unknown);
    let mut open = publish(&registry, "open", None).unwrap();
    open.push(&data(&["a", "b"]));
    ok(open.finish());
    // Fewer frames than the publisher says it was answered, running or closed.
    assert_eq!(continuing("open", 3), unknown);
    let mut closed = publish(&registry, "closed", None).unwrap();
    closed.push(&data(&["a", "b"]));
    closed.push(END);
    assert_eq!(continuing("closed", 3), unknown);
    // With at least that many frames: continued, or refused as closed.
    assert_eq!(continuing("open", 1), None);
    assert_eq!(continuing("open", 2), None);
    assert_eq!(
        continuing("closed", 2),
        Some((409, json!({"error": "stream_closed", "outcome": "end"})))
    );
}

#[tokio::test(start_paused = true)]
async fn a_line_over_max_frame_bytes_gets_413_with_its_number() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    let body = [data(&["a"]), data(&[&"x".repeat(1100)])].concat();
    let (status, answer) = error(publisher.push(&body).unwrap());
    assert_eq!(status, 413);
    assert_eq!(answer["error"], "frame_too_large");
    assert_eq!(answer["line"], 2);
}

#[tokio::test(start_paused = true)]
async fn a_stream_past_max_stream_bytes_fails_with_413_stream_too_large() {
    let mut config = config();
    // The first frame costs its 4 KiB arena plus 64, the next ones 64 each: a third does not fit.
    config.defaults.max_stream_bytes = 4250;
    let registry = Registry::new(config);
    let mut body = events(subscribe(&registry, "s", None));
    let mut publisher = publish(&registry, "s", None).unwrap();
    let x = "x".repeat(50);
    let (status, answer) = error(publisher.push(&data(&[&x, &x, &x])).unwrap());
    assert_eq!(status, 413);
    let expected = json!({
        "stream": "s", "lastEventId": 2, "closed": true, "outcome": "fail", "reason": "too_large",
        "error": "stream_too_large"
    });
    assert_eq!(answer, expected);
    assert_eq!(
        rest(&mut body),
        [RETRY, &frame(1, &x), &frame(2, &x), &fail("too_large", 2)].concat()
    );
}

#[tokio::test(start_paused = true)]
async fn a_frame_larger_than_its_stream_fails_the_stream_however_long_its_line() {
    let mut config = config();
    (
        config.defaults.max_stream_bytes,
        config.defaults.max_frame_bytes,
    ) = (5000, 65536);
    let registry = Registry::new(config);
    // A line longer than the stream may hold, whose data fits once its escapes are decoded.
    let mut escaped = publish(&registry, "escaped", None).unwrap();
    assert_eq!(escaped.push(&data(&[&"\\u0041".repeat(900)])), None);
    let mut body = events(subscribe(&registry, "s", None));
    let mut publisher = publish(&registry, "s", None).unwrap();
    let (status, answer) = error(publisher.push(&data(&[&"x".repeat(6000)])).unwrap());
    assert_eq!(status, 413);
    let expected = json!({
        "stream": "s", "lastEventId": 0, "closed": true, "outcome": "fail", "reason": "too_large",
        "error": "stream_too_large"
    });
    assert_eq!(answer, expected);
    assert_eq!(rest(&mut body), [RETRY, &fail("too_large", 0)].concat());
}

#[tokio::test(start_paused = true)]
async fn the_retry_field_leaves_with_a_first_frame_larger_than_one_write() {
    let mut config = config();
    config.defaults.max_frame_bytes = 70_000;
    let registry = Registry::new(config);
    let mut body = events(subscribe(&registry, "s", None));
    let mut publisher = publish(&registry, "s", None).unwrap();
    let x = "x".repeat(65_524);
    assert_eq!(publisher.push(&data(&[&x])), None);
    assert_eq!(next(&mut body), [RETRY, &frame(1, &x)].concat());
}

#[tokio::test(start_paused = true)]
async fn a_read_timeout_gets_408_and_the_stream_stays_open() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a"]));
    assert_eq!(publisher.read_timeout(), Duration::from_secs(60));
    let (status, answer) = error(publisher.read_timed_out());
    assert_eq!(status, 408);
    assert_eq!(answer["error"], "read_timeout");
    assert_eq!(answer["lastEventId"], 1);
    let mut next_request = publish(&registry, "s", Some(1)).unwrap();
    next_request.push(&data(&["b"]));
    assert_eq!(ok(next_request.finish())["lastEventId"], 2);
}

#[tokio::test(start_paused = true)]
async fn an_empty_post_after_a_broken_one_tells_how_many_frames_the_stream_holds_and_adds_none() {
    let registry = Registry::new(config());
    let mut body = events(subscribe(&registry, "s", None));
    let mut broken = publish(&registry, "s", None).unwrap();
    broken.push(b"{\"data\":\"a\"}\n{\"data\":\"b\"}\n{\"data\":\"c");
    drop(broken);
    // Without Last-Event-ID when no earlier request was answered, else with the last answer's.
    for continues_from in [None, Some(2)] {
        let empty = publish(&registry, "s", continues_from).unwrap();
        assert_eq!(
            ok(empty.finish()),
            json!({"stream": "s", "lastEventId": 2, "closed": false})
        );
    }
    assert_eq!(
        next(&mut body),
        [RETRY, &frame(1, "a"), &frame(2, "b")].concat()
    );
    assert_eq!(poll(&mut body), Poll::Pending);
}

// Timeouts.

#[tokio::test(start_paused = true)]
async fn a_broken_publish_leaves_the_stream_open_until_the_idle_timeout() {
    let mut config = config();
    config.defaults.stream_idle_timeout = Duration::from_secs(5);
    let registry = started(config).await;
    let mut body = events(subscribe(&registry, "s", None));
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a"]));
    wait(3).await;
    drop(publisher);
    assert_eq!(next(&mut body), [RETRY, &frame(1, "a")].concat());
    // The timeout counts from when the publisher left, not from when the stream opened.
    wait(3).await;
    assert_eq!(poll(&mut body), Poll::Pending);
    wait(3).await;
    assert_eq!(rest(&mut body), fail("publisher_idle", 1));
}

#[tokio::test(start_paused = true)]
async fn a_stream_no_publisher_comes_to_fails_after_the_pending_timeout() {
    let mut config = config();
    config.defaults.pending_timeout = Duration::from_secs(5);
    let registry = started(config).await;
    let mut body = events(subscribe(&registry, "s", None));
    assert_eq!(next(&mut body), RETRY);
    wait(3).await;
    assert_eq!(poll(&mut body), Poll::Pending);
    wait(3).await;
    assert_eq!(rest(&mut body), fail("publisher_timeout", 0));
}

#[tokio::test(start_paused = true)]
async fn a_stream_past_its_max_duration_fails_and_its_publisher_is_told() {
    let mut config = config();
    config.defaults.max_stream_duration = Duration::from_secs(10);
    let registry = started(config).await;
    let mut body = events(subscribe(&registry, "s", None));
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a"]));
    let closed = publisher.closed_signal();
    wait(11).await;
    assert!(
        timeout(Duration::ZERO, closed.notified()).await.is_ok(),
        "the publisher is told"
    );
    let answer = json!({
        "stream": "s", "lastEventId": 1, "closed": true,
        "outcome": "fail", "reason": "max_duration", "error": "stream_closed"
    });
    assert_eq!(error(publisher.closed_answer()), (409, answer));
    assert_eq!(
        rest(&mut body),
        [RETRY, &frame(1, "a"), &fail("max_duration", 1)].concat()
    );
}

#[tokio::test(start_paused = true)]
async fn max_duration_counts_from_the_streams_creation_across_every_post() {
    let mut config = config();
    config.defaults.max_stream_duration = Duration::from_secs(10);
    let registry = started(config).await;
    let mut body = events(subscribe(&registry, "s", None));
    for (continues_from, token) in [(None, "a"), (Some(1), "b"), (Some(2), "c")] {
        let mut publisher = publish(&registry, "s", continues_from).unwrap();
        publisher.push(&data(&[token]));
        ok(publisher.finish());
        wait(4).await;
    }
    let all = [frame(1, "a"), frame(2, "b"), frame(3, "c")].concat();
    assert_eq!(
        rest(&mut body),
        [RETRY, &all, &fail("max_duration", 3)].concat()
    );
}

// Memory and admission.

#[tokio::test(start_paused = true)]
async fn a_frame_past_the_servers_or_the_apps_memory_fails_the_stream() {
    let (mut server, mut app) = (config(), config());
    // The first frame costs its 4 KiB arena plus 64, the second 64: past 4200.
    server.max_total_bytes = 4200;
    app.defaults.max_bytes = 4200;
    for (config, reason) in [(server, "server_full"), (app, "app_full")] {
        let registry = Registry::new(config);
        let mut body = events(subscribe(&registry, "s", None));
        let mut publisher = publish(&registry, "s", None).unwrap();
        let x = "x".repeat(600);
        let (status, answer) = error(publisher.push(&data(&[&x, &x])).unwrap());
        let expected = json!({
            "stream": "s", "lastEventId": 1, "closed": true, "outcome": "fail", "reason": reason,
            "error": "stream_closed"
        });
        assert_eq!((status, answer), (409, expected));
        assert_eq!(
            rest(&mut body),
            [RETRY, &frame(1, &x), &fail(reason, 1)].concat()
        );
        assert_eq!(stats_of(&registry, APP)["totals"]["closed"][reason], 1);
    }
}

#[tokio::test(start_paused = true)]
async fn new_streams_get_503_at_max_streams() {
    let mut config = config();
    config.max_streams = 1;
    let registry = Registry::new(config);
    let _running = publish(&registry, "running", None).unwrap();
    let unavailable = (503, json!({"error": "unavailable"}));
    assert_eq!(
        publish(&registry, "new", None).err(),
        Some(unavailable.clone())
    );
    assert_eq!(refused(subscribe(&registry, "new", None)), unavailable);
}

#[tokio::test(start_paused = true)]
async fn new_streams_get_503_from_90_percent_of_max_total_bytes() {
    let mut config = config();
    config.max_total_bytes = 5120;
    let registry = Registry::new(config);
    let mut running = publish(&registry, "running", None).unwrap();
    // Eight frames in the first 4 KiB arena: 4096 + 8 * 64 = 4608, exactly 90% of 5120.
    assert_eq!(running.push(&data(&["a"; 8])), None);
    let unavailable = (503, json!({"error": "unavailable"}));
    assert_eq!(
        publish(&registry, "new", None).err(),
        Some(unavailable.clone())
    );
    assert_eq!(refused(subscribe(&registry, "new", None)), unavailable);
}

#[tokio::test(start_paused = true)]
async fn a_server_refusing_new_streams_still_lets_its_running_ones_continue_and_be_followed() {
    let (mut at_max_streams, mut past_90_percent_of_bytes) = (config(), config());
    at_max_streams.max_streams = 2;
    // The first frame costs its 4 KiB arena plus 64: 4160, past 90% of 4600.
    past_90_percent_of_bytes.max_total_bytes = 4600;
    for (limit, config) in [
        ("max_streams", at_max_streams),
        ("max_total_bytes", past_90_percent_of_bytes),
    ] {
        let registry = Registry::new(config);
        let _waiting = events(subscribe(&registry, "pending", None));
        let mut first = publish(&registry, "running", None).unwrap();
        assert_eq!(first.push(&data(&["a"])), None, "{limit}");
        ok(first.finish());
        assert_eq!(
            publish(&registry, "new", None).err(),
            Some((503, json!({"error": "unavailable"}))),
            "{limit}"
        );
        let mut follower = events(subscribe(&registry, "running", None));
        let mut continuing = publish(&registry, "running", Some(1))
            .unwrap_or_else(|refusal| panic!("{limit}: {refusal:?}"));
        assert_eq!(
            continuing.push(&[&data(&["b"])[..], END].concat()),
            None,
            "{limit}"
        );
        assert_eq!(
            rest(&mut follower),
            [RETRY, &frame(1, "a"), &frame(2, "b"), &end(2)].concat()
        );
        assert!(publish(&registry, "pending", None).is_ok(), "{limit}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_close_line_is_taken_when_the_stream_and_the_server_have_no_room_for_another_frame() {
    let mut config = config();
    // The first frame costs its 4 KiB arena plus 64: it fills both.
    (config.defaults.max_stream_bytes, config.max_total_bytes) = (4160, 4160);
    let registry = Registry::new(config);
    let mut publisher = publish(&registry, "s", None).unwrap();
    assert_eq!(publisher.push(&data(&["a"])), None);
    drop(publisher);
    assert_eq!(publish(&registry, "new", None).err().unwrap().0, 503);
    let mut continuing = publish(&registry, "s", Some(1)).unwrap();
    assert_eq!(continuing.push(END), None);
    assert_eq!(
        ok(continuing.finish()),
        json!({"stream": "s", "lastEventId": 1, "closed": true, "outcome": "end"})
    );
}

/// Runs the lag check through one of its one-second windows, its 10 ms timer firing `late` after
/// it is due every time.
async fn run_late(late: Duration) {
    let start = tokio::time::Instant::now();
    while start.elapsed() < Duration::from_secs(1) {
        tokio::time::advance(Duration::from_millis(10) + late).await;
        tokio::task::yield_now().await;
    }
}

fn lag_limited(max_loop_lag_ms: u64) -> RegistryConfig {
    let mut config = config();
    config.max_loop_lag = Duration::from_millis(max_loop_lag_ms);
    config
}

#[tokio::test(start_paused = true)]
async fn new_streams_get_503_while_the_runtime_runs_late_on_average() {
    let registry = started(lag_limited(20)).await;
    run_late(Duration::from_millis(30)).await;
    let unavailable = (503, json!({"error": "unavailable"}));
    assert_eq!(
        publish(&registry, "new", None).err(),
        Some(unavailable.clone())
    );
    assert_eq!(refused(subscribe(&registry, "new", None)), unavailable);
    // A second on time: caught up.
    run_late(Duration::ZERO).await;
    assert!(publish(&registry, "new", None).is_ok());
}

#[tokio::test(start_paused = true)]
async fn one_late_timer_in_a_second_on_time_refuses_nothing() {
    let registry = started(lag_limited(20)).await;
    // Half a second on time, then a single poll that holds the runtime for half a second.
    for _ in 0..50 {
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_millis(500)).await;
    tokio::task::yield_now().await;
    assert!(publish(&registry, "new", None).is_ok());
}

#[tokio::test(start_paused = true)]
async fn refused_streams_are_admitted_again_under_three_quarters_of_the_limit() {
    let registry = started(lag_limited(20)).await;
    run_late(Duration::from_millis(30)).await;
    assert!(publish(&registry, "a", None).is_err());
    // Under the limit, but not under 15 ms: still refused.
    run_late(Duration::from_millis(18)).await;
    assert!(publish(&registry, "b", None).is_err());
    run_late(Duration::from_millis(12)).await;
    assert!(publish(&registry, "c", None).is_ok());
}

#[tokio::test(start_paused = true)]
async fn an_app_at_its_max_streams_gets_429_app_limit() {
    let mut config = config();
    config.defaults.max_streams = 1;
    let registry = Registry::new(config);
    let _running = publish(&registry, "a", None).unwrap();
    let app_limit = (429, json!({"error": "app_limit"}));
    assert_eq!(publish(&registry, "b", None).err(), Some(app_limit.clone()));
    assert_eq!(refused(subscribe(&registry, "b", None)), app_limit);
    assert!(
        registry
            .publish("another-app", &OwnLimits::default(), "b", None)
            .is_ok()
    );
}

#[tokio::test(start_paused = true)]
async fn without_max_streams_or_max_streams_per_app_streams_have_no_cap() {
    let mut config = config();
    (config.max_streams, config.defaults.max_streams) = (0, 0);
    let registry = Registry::new(config);
    let _running: Vec<_> = (0..500)
        .map(|n| publish(&registry, &format!("s{n}"), None).unwrap())
        .collect();
    assert!(matches!(
        subscribe(&registry, "new", None),
        Subscription::Events(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn either_stream_cap_holds_alone_while_the_other_is_0() {
    let (mut server, mut app) = (config(), config());
    (server.max_streams, server.defaults.max_streams) = (2, 0);
    (app.max_streams, app.defaults.max_streams) = (0, 2);
    let unavailable = (503, json!({"error": "unavailable"}));
    let app_limit = (429, json!({"error": "app_limit"}));
    for (config, refusal) in [(server, unavailable), (app, app_limit)] {
        let registry = Registry::new(config);
        let _running = [
            publish(&registry, "a", None).unwrap(),
            publish(&registry, "b", None).unwrap(),
        ];
        assert_eq!(publish(&registry, "c", None).err(), Some(refusal));
    }
}

#[tokio::test(start_paused = true)]
async fn an_apps_own_max_streams_of_0_lifts_the_default_cap_for_it_alone() {
    let mut config = config();
    (config.max_streams, config.defaults.max_streams) = (0, 1);
    let registry = Registry::new(config);
    let mut own = OwnLimits::default();
    own.set("max_streams", "0").unwrap();
    let open = |n| registry.publish("unlimited-app", &own, &format!("s{n}"), None);
    let _unlimited: Vec<_> = (0..500).map(|n| open(n).unwrap()).collect();
    let _running = publish(&registry, "a", None).unwrap();
    let app_limit = (429, json!({"error": "app_limit"}));
    assert_eq!(publish(&registry, "b", None).err(), Some(app_limit));
}

#[tokio::test(start_paused = true)]
async fn an_app_past_90_percent_of_its_bytes_gets_429_app_limit() {
    let mut config = config();
    config.defaults.max_bytes = 4500;
    let registry = Registry::new(config);
    let mut running = publish(&registry, "a", None).unwrap();
    // The first frame costs its 4 KiB arena plus 64: 4160, past 90% of 4500.
    assert_eq!(running.push(&data(&["a"])), None);
    assert_eq!(
        publish(&registry, "b", None).err(),
        Some((429, json!({"error": "app_limit"})))
    );
    assert!(
        registry
            .publish("another-app", &OwnLimits::default(), "b", None)
            .is_ok()
    );
}

#[tokio::test(start_paused = true)]
async fn a_stream_at_max_subscribers_per_stream_gets_429_too_many_subscribers() {
    let mut config = config();
    config.defaults.max_subscribers_per_stream = 2;
    let registry = Registry::new(config);
    let first = events(subscribe(&registry, "s", None));
    let _second = events(subscribe(&registry, "s", None));
    assert_eq!(
        refused(subscribe(&registry, "s", None)),
        (429, json!({"error": "too_many_subscribers"}))
    );
    drop(first);
    assert!(matches!(
        subscribe(&registry, "s", None),
        Subscription::Events(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn an_app_at_max_stream_subscribers_gets_429_app_limit() {
    let mut config = config();
    config.defaults.max_stream_subscribers = Some(2);
    let registry = Registry::new(config);
    let first = events(subscribe(&registry, "a", None));
    let _second = events(subscribe(&registry, "b", None));
    let app_limit = (429, json!({"error": "app_limit"}));
    assert_eq!(refused(subscribe(&registry, "a", None)), app_limit);
    assert_eq!(refused(subscribe(&registry, "c", None)), app_limit);
    drop(first);
    assert!(matches!(
        subscribe(&registry, "c", None),
        Subscription::Events(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn an_apps_slot_and_bytes_come_back_once_its_stream_ends() {
    let mut config = config();
    config.defaults.max_streams = 1;
    config.defaults.max_bytes = 4500;
    let registry = Registry::new(config);
    // It costs its stream's first arena: two such streams never fit the app's bytes.
    let frame_4160 = data(&["a"]);
    let mut first = publish(&registry, "a", None).unwrap();
    first.push(&frame_4160);
    assert_eq!(
        publish(&registry, "b", None)
            .err()
            .map(|(status, _)| status),
        Some(429)
    );
    first.push(END);
    let mut second = publish(&registry, "b", None).unwrap();
    assert_eq!(second.push(&frame_4160), None);
}

#[tokio::test(start_paused = true)]
async fn every_way_a_stream_closes_gives_back_exactly_the_slot_and_bytes_it_took() {
    // After a first frame of 4160 bytes, a second takes the stream past 4200 bytes; the timeouts
    // need nothing more.
    let second_frame = &data(&["b"])[..];
    let closings = [
        ("end", END),
        ("publisher", FAIL),
        ("too_large", second_frame),
        ("server_full", second_frame),
        ("app_full", second_frame),
        ("publisher_idle", &[]),
        ("max_duration", &[]),
        ("publisher_timeout", &[]),
    ];
    // Watched, its frames are let go when its subscriber leaves; else as it closes.
    for ((how, last), watched) in closings
        .into_iter()
        .flat_map(|closing| [(closing, true), (closing, false)])
    {
        let mut config = config();
        (config.defaults.max_streams, config.defaults.max_bytes) = (1, 4500);
        let five = Duration::from_secs(5);
        match how {
            "too_large" => config.defaults.max_stream_bytes = 4200,
            "server_full" => config.max_total_bytes = 4200,
            "app_full" => config.defaults.max_bytes = 4200,
            "publisher_idle" => config.defaults.stream_idle_timeout = five,
            "max_duration" => config.defaults.max_stream_duration = five,
            "publisher_timeout" => config.defaults.pending_timeout = five,
            _ => {}
        }
        let registry = started(config).await;
        let subscriber = events(subscribe(&registry, "s", None));
        let behind = watched.then_some(subscriber);
        if how != "publisher_timeout" {
            let mut publisher = publish(&registry, "s", None).unwrap();
            publisher.push(&[&data(&["a"])[..], last].concat());
        }
        if last.is_empty() {
            wait(6).await;
        }
        if let Some(mut behind) = behind {
            rest(&mut behind);
        }
        let case = format!("{how}, watched: {watched}");
        let app = stats_of(&registry, APP);
        assert_eq!(app["totals"]["closed"][how], 1, "{case}");
        let nothing = json!({"streams": 0, "subscribers": 0, "bytes": 0, "largestStreamBytes": 0});
        assert_eq!(app["now"], nothing, "{case}");
        let mut next_stream = publish(&registry, "next", None)
            .unwrap_or_else(|refusal| panic!("{case}: {refusal:?}"));
        assert_eq!(next_stream.push(&data(&["a"])), None, "{case}");
    }
}

#[tokio::test(start_paused = true)]
async fn every_byte_a_stream_took_comes_back_however_its_frames_were_sized_and_it_closed() {
    let mut config = config();
    config.max_total_bytes = 500_000;
    config.defaults.max_bytes = 300_000;
    config.defaults.max_frame_bytes = 70_000;
    config.defaults.max_stream_bytes = 200_000;
    let registry = Registry::new(config);
    let own = OwnLimits::default();
    let mut seed: u64 = 7;
    let mut random = move |below: usize| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) as usize % below
    };
    let sizes = [
        1, 60, 900, 3_000, 4_050, 8_150, 8_200, 9_000, 20_000, 39_000,
    ];
    let nothing = json!({"streams": 0, "subscribers": 0, "bytes": 0, "largestStreamBytes": 0});
    for round in 0..30 {
        let streams: Vec<(&str, String)> = (0..2 + random(3))
            .map(|n| (["a", "b"][n % 2], format!("r{round}s{n}")))
            .collect();
        let mut subscribers: Vec<SubscriberBody> = streams
            .iter()
            .map(|(app, id)| events(registry.subscribe(app, &own, id, None, &Arc::default())))
            .collect();
        let mut publishers: Vec<Option<PublishSession>> = streams
            .iter()
            .map(|(app, id)| registry.publish(app, &own, id, None).ok())
            .collect();
        for _ in 0..random(80) {
            let at = random(streams.len());
            let Some(publisher) = &mut publishers[at] else {
                continue;
            };
            let line = json!({ "data": "x\n".repeat(sizes[random(sizes.len())] / 2) });
            if publisher.push(format!("{line}\n").as_bytes()).is_some() {
                publishers[at] = None;
            }
            if random(2) == 0 {
                let _ = poll(&mut subscribers[random(streams.len())]);
            }
        }
        for mut publisher in publishers.into_iter().flatten() {
            assert_eq!(publisher.push([END, FAIL][random(2)]), None);
            ok(publisher.finish());
        }
        drop(subscribers);
        for app in ["a", "b"] {
            assert_eq!(stats_of(&registry, app)["now"], nothing, "round {round}");
        }
    }
    for reason in ["too_large", "server_full", "app_full"] {
        let closed = |app| {
            stats_of(&registry, app)["totals"]["closed"][reason]
                .as_u64()
                .unwrap()
        };
        assert!(closed("a") + closed("b") > 0, "{reason}");
    }
    // The server's memory, which no stats show, is back too: frames with their own allocation,
    // their 14 bytes of SSE text around the data and 64 more each, fill it to the byte.
    let mut whole_server = OwnLimits::default();
    whole_server.set("max_bytes", "500000").unwrap();
    whole_server.set("max_stream_bytes", "1000000").unwrap();
    let mut filling = registry
        .publish("whole", &whole_server, "fill", None)
        .unwrap();
    for cost in [70_000; 7].into_iter().chain([10_000]) {
        assert_eq!(filling.push(&data(&[&"x".repeat(cost - 78)])), None);
    }
    let refusal = error(filling.push(&data(&["x"])).unwrap());
    assert_eq!(refusal.1["reason"], "server_full");
}

#[tokio::test(start_paused = true)]
async fn an_apps_own_limits_apply_to_its_new_streams_only() {
    let registry = Registry::new(config());
    let mut old = publish(&registry, "old", None).unwrap();
    old.push(&data(&["a"]));
    ok(old.finish());
    let mut own = OwnLimits::default();
    own.set("max_frame_bytes", "16").unwrap();
    let line = data(&["longer than sixteen bytes"]);
    let mut new = registry.publish(APP, &own, "new", None).unwrap();
    let (status, answer) = error(new.push(&line).unwrap());
    assert_eq!(status, 413);
    assert_eq!(answer["error"], "frame_too_large");
    // The stream opened before keeps the limits it was created with.
    let mut continued = registry.publish(APP, &own, "old", Some(1)).unwrap();
    assert_eq!(continued.push(&line), None);
    assert_eq!(ok(continued.finish())["lastEventId"], 2);
}

// Drain.

#[tokio::test(start_paused = true)]
async fn a_drain_refuses_new_streams_and_waits_for_the_running_ones() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    let mut body = events(subscribe(&registry, "s", None));
    let drain = tokio::spawn({
        let registry = registry.clone();
        async move { registry.drain().await }
    });
    tokio::task::yield_now().await;
    assert!(registry.is_draining());
    let unavailable = (503, json!({"error": "unavailable"}));
    assert_eq!(
        publish(&registry, "new", None).err(),
        Some(unavailable.clone())
    );
    assert_eq!(refused(subscribe(&registry, "new", None)), unavailable);
    publisher.push(&data(&["a"]));
    publisher.push(END);
    assert_eq!(rest(&mut body), [RETRY, &frame(1, "a"), &end(1)].concat());
    let start = Instant::now();
    drain.await.unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "the drain went on for {:?}",
        start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn a_drain_fails_the_streams_still_running_after_the_grace() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a"]));
    let closed = publisher.closed_signal();
    let mut body = events(subscribe(&registry, "s", None));
    let start = Instant::now();
    registry.drain().await;
    assert!(
        start.elapsed() >= Duration::from_secs(5),
        "the drain took {:?}",
        start.elapsed()
    );
    assert_eq!(
        rest(&mut body),
        [RETRY, &frame(1, "a"), &fail("server_shutdown", 1)].concat()
    );
    assert!(
        timeout(Duration::ZERO, closed.notified()).await.is_ok(),
        "the publisher is told"
    );
    assert_eq!(
        error(publisher.closed_answer()).1["reason"],
        "server_shutdown"
    );
}

#[tokio::test(start_paused = true)]
async fn while_draining_a_reconnect_still_learns_how_its_stream_ended_never_503() {
    let registry = Registry::new(config());
    let mut ended = publish(&registry, "ended", None).unwrap();
    ended.push(&[&data(&["a", "b"])[..], END].concat());
    let mut held = publish(&registry, "held", None).unwrap();
    held.push(&data(&["a"]));
    let _behind = events(subscribe(&registry, "held", None));
    held.push(FAIL);
    tokio::spawn({
        let registry = registry.clone();
        async move { registry.drain().await }
    });
    tokio::task::yield_now().await;
    assert!(registry.is_draining());
    for (id, resume, owed) in [
        ("ended", Some("2"), end(2)),
        ("ended", None, gone(r#"{"outcome":"end","lastEventId":2}"#)),
        ("held", Some("1"), fail("publisher", 1)),
        (
            "held",
            None,
            gone(r#"{"outcome":"fail","reason":"publisher","lastEventId":1}"#),
        ),
        ("unknown", Some("1"), gone(UNKNOWN)),
    ] {
        assert_eq!(
            received(&registry, id, resume),
            [RETRY, &owed].concat(),
            "{id} {resume:?}"
        );
    }
}

// Heartbeat and batching.

#[tokio::test(start_paused = true)]
async fn a_waiting_subscriber_gets_a_heartbeat_after_the_interval() {
    let mut config = config();
    config.heartbeat_interval = Duration::from_secs(15);
    let registry = Registry::new(config);
    let mut body = events(subscribe(&registry, "s", None));
    assert_eq!(next(&mut body), RETRY);
    assert_eq!(poll(&mut body), Poll::Pending);
    tokio::time::advance(Duration::from_millis(14_900)).await;
    assert_eq!(poll(&mut body), Poll::Pending);
    tokio::time::advance(Duration::from_millis(100)).await;
    assert_eq!(next(&mut body), ": ping\n\n");
}

/// A stream batched by a flush interval, its publisher, and a subscriber that just received
/// frame 1, so the frames that follow within the interval are held.
async fn batching() -> (PublishSession, UnboundedReceiver<String>) {
    let mut config = config();
    config.flush_interval = Some(FLUSH);
    let registry = Registry::new(config);
    let mut publisher = publish(&registry, "s", None).unwrap();
    let mut writes = reader(events(subscribe(&registry, "s", None)));
    assert_eq!(timed(&mut writes).await, (RETRY.to_owned(), Duration::ZERO));
    publisher.push(&data(&["1"]));
    assert_eq!(
        timed(&mut writes).await,
        (frame(1, "1"), Duration::ZERO),
        "the first frame leaves at once"
    );
    (publisher, writes)
}

#[tokio::test(start_paused = true)]
async fn batching_sends_the_first_frame_at_once_and_holds_the_next_for_the_interval() {
    let (mut publisher, mut writes) = batching().await;
    publisher.push(&data(&["2"]));
    publisher.push(&data(&["3"]));
    assert_eq!(
        timed(&mut writes).await,
        ([frame(2, "2"), frame(3, "3")].concat(), FLUSH)
    );
}

#[tokio::test(start_paused = true)]
async fn batching_releases_16_kib_at_once() {
    let (mut publisher, mut writes) = batching().await;
    let kb = "x".repeat(1000);
    // Each frame in a read of its own, as tokens come: the subscriber holds from the first one.
    for _ in 0..17 {
        publisher.push(&data(&[&kb]));
        tokio::task::yield_now().await;
    }
    let (batch, waited) = timed(&mut writes).await;
    assert!(batch.len() >= 16 * 1024, "{} bytes", batch.len());
    assert_eq!(
        waited,
        Duration::ZERO,
        "16 KiB waited for the end of the interval"
    );
}

#[tokio::test(start_paused = true)]
async fn batching_never_holds_the_terminal_event() {
    let (mut publisher, mut writes) = batching().await;
    publisher.push(&data(&["2"]));
    // The subscriber now holds frame 2 for the rest of the interval.
    tokio::task::yield_now().await;
    publisher.push(END);
    assert_eq!(
        timed(&mut writes).await,
        ([frame(2, "2"), end(2)].concat(), Duration::ZERO)
    );
}

// Stats.

/// Moves the paused clock half a second into the server's next wall-clock minute, clear of the
/// millisecond its wall clock may be off by, and lets the sweep close the minute that ended.
async fn next_minute(registry: &Registry) {
    let at = registry.stats(Some(&[])).json()["at"]
        .as_str()
        .unwrap()
        .to_owned();
    let into = at[17..19].parse::<u64>().unwrap() * 1000 + at[20..23].parse::<u64>().unwrap();
    tokio::time::advance(Duration::from_millis(60_500 - into)).await;
    tokio::task::yield_now().await;
}

/// The stats of the app under `key`.
fn stats_of(registry: &Registry, key: &str) -> Value {
    registry.stats(Some(&[key.to_owned()])).json()["apps"][0].clone()
}

fn apps(registry: &Registry, keys: Option<&[String]>) -> Vec<String> {
    let stats = registry.stats(keys).json();
    let apps = stats["apps"].as_array().unwrap().iter();
    apps.map(|app| app["app"].as_str().unwrap().to_owned())
        .collect()
}

/// `client_closed`, `stream_closed` and `too_slow`.
fn left(registry: &Registry) -> [u64; 3] {
    let left = &stats_of(registry, APP)["totals"]["left"];
    ["client_closed", "stream_closed", "too_slow"].map(|key| left[key].as_u64().unwrap())
}

#[tokio::test(start_paused = true)]
async fn the_stats_count_what_each_app_did() {
    let mut config = config();
    config.defaults.max_subscribers_per_stream = 1;
    config.heartbeat_interval = Duration::from_secs(15);
    let registry = started(config).await;
    next_minute(&registry).await;
    // A subscriber comes first, gets a heartbeat, and is the only one the stream takes.
    let mut first = events(subscribe(&registry, "first", None));
    let since = registry.stats(None).json()["at"].clone();
    assert_eq!(next(&mut first), RETRY);
    assert!(poll(&mut first).is_pending());
    tokio::time::advance(Duration::from_secs(15)).await;
    assert_eq!(next(&mut first), ": ping\n\n");
    let too_many = (429, json!({"error": "too_many_subscribers"}));
    assert_eq!(refused(subscribe(&registry, "first", None)), too_many);
    let mut second = publish(&registry, "second", None).unwrap();
    assert_eq!(second.push(&data(&["x"])), None);
    let mut publisher = publish(&registry, "first", None).unwrap();
    publisher.push(&[&data(&["abc", "de"])[..], END].concat());
    let all = [frame(1, "abc"), frame(2, "de"), end(2)].concat();
    assert_eq!(rest(&mut first), all);
    assert_eq!(
        received(&registry, "first", Some("2")),
        [RETRY, &end(2)].concat()
    );
    assert!(publish(&registry, "first", None).is_err());
    let own = OwnLimits::default();
    let mut other = registry.publish("42", &own, "other", None).unwrap();
    other.push(&[&data(&["other"])[..], FAIL].concat());

    let stats = registry.stats(None).json();
    assert_eq!(apps(&registry, None), [APP, "42"]);
    let app = &stats["apps"][0];
    assert_eq!(
        app["since"].as_str().unwrap()[..19],
        since.as_str().unwrap()[..19]
    );
    // One stream left, holding one frame in a 4 KiB arena, and 64 bytes for its slot.
    let now = json!({"streams": 1, "subscribers": 0, "bytes": 4160, "largestStreamBytes": 4160});
    assert_eq!(app["now"], now);
    let totals = &app["totals"];
    let keys = [
        "streams",
        "publishes",
        "frames",
        "bytesIn",
        "subscribers",
        "framesOut",
        "bytesOut",
    ];
    // Retry, ping, abc, de, the end, and the reconnect's one write: 13 + 8 + 17 + 16 + 50 + 63.
    assert_eq!(
        keys.map(|key| totals[key].as_u64().unwrap()),
        [2, 2, 3, 48, 1, 6, 167]
    );
    assert_eq!(
        (&totals["closed"]["end"], &totals["closed"]["publisher"]),
        (&json!(1), &json!(0))
    );
    assert_eq!(
        totals["left"],
        json!({"client_closed": 0, "stream_closed": 1, "too_slow": 0})
    );
    let refusals = json!({"unavailable": 0, "app_limit": 0, "too_many_subscribers": 1});
    assert_eq!(totals["refused"], refusals);
    assert_eq!(app["peaks"], json!([]));
    let other = &stats["apps"][1]["totals"];
    assert_eq!(
        (&other["streams"], &other["frames"], &other["bytesIn"]),
        (&json!(1), &json!(1), &json!(19))
    );
    assert_eq!(
        (&other["closed"]["end"], &other["closed"]["publisher"]),
        (&json!(0), &json!(1))
    );

    // A minute later: the most each counter reached, though `first` is gone since.
    next_minute(&registry).await;
    let minute = format!("{}:00.000Z", &since.as_str().unwrap()[..16]);
    let peak = json!([{"minute": minute, "streams": 2, "subscribers": 1, "bytes": 8384, "largestStreamBytes": 4224}]);
    assert_eq!(stats_of(&registry, APP)["peaks"], peak);
    drop((second, publisher));
}

#[tokio::test(start_paused = true)]
async fn bytes_in_is_exactly_the_sse_text_subscribers_receive_for_any_line_breaks() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    let line_breaks = [
        "\r", "\n", "\r\n", "\n\r", "\r\r", "\n\n", "\r\r\n", "\r\n\n",
    ];
    let lines: String = line_breaks
        .iter()
        .flat_map(|line_break| {
            [
                json!({ "data": format!("{line_break}a{line_break}{line_break}b{line_break}") }),
                json!({ "event": "token", "data": line_break }),
            ]
        })
        .map(|line| format!("{line}\n"))
        .collect();
    assert_eq!(publisher.push(lines.as_bytes()), None);
    let received = next(&mut events(subscribe(&registry, "s", None)));
    assert_eq!(
        stats_of(&registry, APP)["totals"]["bytesIn"],
        received.len() - RETRY.len()
    );
}

#[tokio::test(start_paused = true)]
async fn every_subscriber_leaves_once_with_its_reason() {
    let mut config = config();
    config.send_timeout = Duration::from_secs(5);
    let registry = started(config).await;
    // Its connection drops mid-stream.
    let mut dropped = events(subscribe(&registry, "a", None));
    let mut a = publish(&registry, "a", None).unwrap();
    a.push(&data(&["1"]));
    assert_eq!(next(&mut dropped), [RETRY, &frame(1, "1")].concat());
    drop(dropped);
    assert_eq!(left(&registry), [1, 0, 0]);
    // Owed frames it takes none of for SEND_TIMEOUT_MS: cut, and its drop counts nothing more.
    let mut stalled = events(subscribe(&registry, "a", None));
    for _ in 0..6 {
        wait(1).await;
    }
    assert!(matches!(poll(&mut stalled), Poll::Ready(Some(Err(_)))));
    drop(stalled);
    assert_eq!(left(&registry), [2, 0, 0]);
    // Every frame when its stream closed is the end, whether it drops or is cut before it takes
    // the terminal event, or takes it and never asks past it.
    let mut dropped = events(subscribe(&registry, "b", None));
    let mut cut = events(subscribe(&registry, "b", None));
    let mut handed = events(subscribe(&registry, "b", None));
    let mut b = publish(&registry, "b", None).unwrap();
    b.push(&data(&["1"]));
    for body in [&mut dropped, &mut cut, &mut handed] {
        assert_eq!(next(body), [RETRY, &frame(1, "1")].concat());
    }
    b.push(END);
    assert_eq!(next(&mut handed), end(1));
    drop(dropped);
    assert_eq!(left(&registry), [2, 1, 0]);
    for _ in 0..6 {
        wait(1).await;
    }
    assert!(matches!(poll(&mut cut), Poll::Ready(Some(Err(_)))));
    assert_eq!(poll(&mut handed), Poll::Ready(None));
    assert_eq!(left(&registry), [2, 3, 0]);
    let app = stats_of(&registry, APP);
    assert_eq!(app["totals"]["subscribers"], 5);
    assert_eq!(app["now"]["subscribers"], 0);
    // What each took: its retry field and a frame, but the stalled one, which took nothing, and
    // the terminal event for the one it was handed.
    let took = RETRY.len() + frame(1, "1").len();
    let bytes = 4 * took + end(1).len();
    let totals = &app["totals"];
    assert_eq!(
        (&totals["framesOut"], &totals["bytesOut"]),
        (&json!(9), &json!(bytes))
    );
}

#[tokio::test(start_paused = true)]
async fn a_subscriber_no_publisher_came_for_leaves_with_its_stream_and_counts_nothing_unread() {
    let mut config = config();
    config.defaults.pending_timeout = Duration::from_secs(5);
    let registry = started(config).await;
    let waiting = events(subscribe(&registry, "s", None));
    for _ in 0..6 {
        wait(1).await;
    }
    drop(waiting);
    let totals = &stats_of(&registry, APP)["totals"];
    assert_eq!(totals["closed"]["publisher_timeout"], 1);
    assert_eq!(left(&registry), [0, 1, 0]);
    assert_eq!(
        (&totals["framesOut"], &totals["bytesOut"]),
        (&json!(0), &json!(0))
    );
}

#[tokio::test(start_paused = true)]
async fn still_behind_after_the_retention_is_too_slow_even_when_stalled_as_long() {
    let mut config = config();
    config.retention = Duration::from_secs(10);
    config.send_timeout = Duration::from_secs(10);
    let registry = started(config).await;
    let mut publisher = publish(&registry, "s", None).unwrap();
    publisher.push(&data(&["a", "b"]));
    let mut behind = events(subscribe(&registry, "s", None));
    publisher.push(END);
    wait(1).await;
    wait(10).await;
    assert!(matches!(poll(&mut behind), Poll::Ready(Some(Err(_)))));
    assert_eq!(left(&registry), [0, 0, 1]);
}

#[tokio::test(start_paused = true)]
async fn a_heartbeat_counts_once_written_and_never_for_a_subscriber_not_polled() {
    let mut config = config();
    config.heartbeat_interval = Duration::from_secs(15);
    let registry = Registry::new(config);
    let mut reading = events(subscribe(&registry, "s", None));
    let _behind = events(subscribe(&registry, "s", None));
    assert_eq!(next(&mut reading), RETRY);
    assert!(poll(&mut reading).is_pending());
    let out = |registry: &Registry| {
        let totals = &stats_of(registry, APP)["totals"];
        (
            totals["framesOut"].as_u64().unwrap(),
            totals["bytesOut"].as_u64().unwrap(),
        )
    };
    // The retry field counts for the one that took it.
    assert_eq!(out(&registry), (1, 13));
    tokio::time::advance(Duration::from_secs(15)).await;
    assert_eq!(next(&mut reading), ": ping\n\n");
    assert_eq!(out(&registry), (2, 21));
}

#[tokio::test(start_paused = true)]
async fn an_answer_given_at_once_counts_one_write_and_makes_its_app_known() {
    let registry = Registry::new(config());
    assert_eq!(
        received(&registry, "s", Some("3")),
        [RETRY, &gone(UNKNOWN)].concat()
    );
    assert!(matches!(
        subscribe(&registry, "s", Some("closed")),
        Subscription::NoContent
    ));
    let app = stats_of(&registry, APP);
    let written = (RETRY.len() + gone(UNKNOWN).len()) as u64;
    assert_eq!(
        (&app["totals"]["framesOut"], &app["totals"]["bytesOut"]),
        (&json!(1), &json!(written))
    );
    assert_eq!(
        (&app["totals"]["streams"], &app["now"]["streams"]),
        (&json!(0), &json!(0))
    );
}

#[tokio::test(start_paused = true)]
async fn refusals_count_for_their_app() {
    let mut config = config();
    config.max_streams = 3;
    config.defaults.max_stream_subscribers = Some(2);
    let registry = Registry::new(config);
    let _subscribers = [
        events(subscribe(&registry, "s", None)),
        events(subscribe(&registry, "s", None)),
    ];
    let app_limit = (429, json!({"error": "app_limit"}));
    assert_eq!(refused(subscribe(&registry, "s", None)), app_limit);
    assert_eq!(refused(subscribe(&registry, "t", None)), app_limit);
    let _publishers = [
        publish(&registry, "u", None).unwrap(),
        publish(&registry, "v", None).unwrap(),
    ];
    assert!(publish(&registry, "w", None).is_err());
    let refusals = json!({"unavailable": 1, "app_limit": 2, "too_many_subscribers": 0});
    assert_eq!(stats_of(&registry, APP)["totals"]["refused"], refusals);
}

#[tokio::test(start_paused = true)]
async fn an_idle_app_is_forgotten_an_hour_after_its_last_activity_and_a_running_one_never() {
    let mut config = config();
    config.defaults.max_stream_duration = 2 * HOUR;
    let registry = started(config).await;
    let own = OwnLimits::default();
    let _busy = registry.publish("busy", &own, "s", None).unwrap();
    let subscribe = || registry.subscribe("idle", &own, "s", Some("1"), &Arc::default());
    let gone_once = || next(&mut events(subscribe()));
    let _ = gone_once();
    let since = stats_of(&registry, "idle")["since"].clone();
    wait(3599).await;
    assert_eq!(apps(&registry, None), ["busy", "idle"]);
    wait(1).await;
    assert_eq!(apps(&registry, None), ["busy"]);
    let _ = gone_once();
    let idle = stats_of(&registry, "idle");
    assert_ne!(idle["since"], since);
    assert_eq!(idle["totals"]["framesOut"], 1);
}

#[tokio::test(start_paused = true)]
async fn a_read_names_the_apps_it_wants_each_once_and_changes_nothing() {
    let registry = Registry::new(config());
    let own = OwnLimits::default();
    let _a = registry.publish("a", &own, "s", None).unwrap();
    let _b = registry.publish("42", &own, "s", None).unwrap();
    assert_eq!(apps(&registry, None), ["a", "42"]);
    let named = ["42", "unknown", "42"].map(str::to_owned);
    assert_eq!(apps(&registry, Some(&named)), ["42"]);
    assert!(apps(&registry, Some(&[])).is_empty());
    let read = || registry.stats(None).json()["apps"].clone();
    assert_eq!(read(), read());
}

#[tokio::test(start_paused = true)]
async fn a_read_names_the_apps_it_asks_for_in_the_order_it_asks_not_the_order_they_were_counted() {
    let registry = Registry::new(config());
    let own = OwnLimits::default();
    let _publishers = ["a", "b", "c"].map(|app| registry.publish(app, &own, "s", None).unwrap());
    let named = ["c", "unknown", "a", "c"].map(str::to_owned);
    assert_eq!(apps(&registry, Some(&named)), ["c", "a"]);
}

#[tokio::test(start_paused = true)]
async fn every_way_a_stream_closes_counts_once() {
    let mut config = config();
    config.defaults.pending_timeout = Duration::from_secs(5);
    config.defaults.stream_idle_timeout = Duration::from_secs(5);
    config.defaults.max_stream_duration = Duration::from_secs(8);
    config.defaults.max_stream_bytes = 4200;
    let registry = started(config).await;
    let mut ended = publish(&registry, "end", None).unwrap();
    ended.push(END);
    ended.push(FAIL);
    publish(&registry, "fail", None).unwrap().push(FAIL);
    let mut large = publish(&registry, "large", None).unwrap();
    large.push(&data(&["a", "b", "c"]));
    let _pending = events(subscribe(&registry, "pending", None));
    drop(publish(&registry, "idle", None).unwrap());
    let _long = publish(&registry, "long", None).unwrap();
    for _ in 0..10 {
        wait(1).await;
    }
    let _left = publish(&registry, "left", None).unwrap();
    registry.drain().await;
    let closed = &stats_of(&registry, APP)["totals"]["closed"];
    let expected = json!({"end": 1, "publisher": 1, "publisher_timeout": 1, "publisher_idle": 1,
        "max_duration": 1, "too_large": 1, "server_full": 0, "app_full": 0, "server_shutdown": 1});
    assert_eq!(*closed, expected);
}

/// The `streams` of each closed minute the app's stats keep, oldest first.
fn peak_streams(registry: &Registry) -> Vec<u64> {
    let peaks = stats_of(registry, APP)["peaks"].as_array().unwrap().clone();
    peaks
        .iter()
        .map(|peak| peak["streams"].as_u64().unwrap())
        .collect()
}

// The sweep closes each minute, so what happens in the next one counts there, even for an app
// with nothing running.
#[tokio::test(start_paused = true)]
async fn each_minute_keeps_its_own_peak_a_quiet_one_zeros_and_five_are_kept() {
    let registry = started(config()).await;
    next_minute(&registry).await;
    let minute = registry.stats(None).json()["at"].as_str().unwrap()[..16].to_owned();
    let closing = [&data(&["x"])[..], END].concat();
    publish(&registry, "a", None).unwrap().push(&closing);
    next_minute(&registry).await;
    wait(1).await;
    let mut both =
        [publish(&registry, "b", None), publish(&registry, "c", None)].map(Result::unwrap);
    both.iter_mut()
        .for_each(|publisher| _ = publisher.push(&closing));
    for _ in 0..120 {
        wait(1).await;
    }
    let first = &stats_of(&registry, APP)["peaks"][0]["minute"];
    assert_eq!(*first, format!("{minute}:00.000Z"));
    assert_eq!(peak_streams(&registry), [1, 2, 0]);
    for _ in 0..180 {
        wait(1).await;
    }
    assert_eq!(peak_streams(&registry), [2, 0, 0, 0, 0]);
}

#[tokio::test(start_paused = true)]
async fn while_draining_a_new_stream_is_refused_and_a_subscriber_to_a_running_one_joins() {
    let registry = Registry::new(config());
    let mut publisher = publish(&registry, "s", None).unwrap();
    let drain = tokio::spawn({
        let registry = registry.clone();
        async move { registry.drain().await }
    });
    tokio::task::yield_now().await;
    assert_eq!(publish(&registry, "new", None).err().unwrap().0, 503);
    let mut body = events(subscribe(&registry, "s", None));
    publisher.push(&[&data(&["a"])[..], END].concat());
    assert_eq!(rest(&mut body), [RETRY, &frame(1, "a"), &end(1)].concat());
    drain.await.unwrap();
    let stats = registry.stats(None).json();
    assert_eq!(stats["status"], "draining");
    let totals = &stats["apps"][0]["totals"];
    assert_eq!(
        (&totals["refused"]["unavailable"], &totals["subscribers"]),
        (&json!(1), &json!(1))
    );
}
