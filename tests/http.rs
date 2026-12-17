//! The HTTP layer end to end, over real TCP connections: publish and send timeouts, CORS,
//! routing, where tokens and ids may come from, media types, headers, HTTP/2 floods, health and
//! shutdown, the stats of an app and of the operator, and what the logs never hold.

mod common;

use std::future::ready;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::*;
use http_body_util::{BodyExt, Empty, Full};
use hyper::client::conn::http2;
use hyper_util::rt::{TokioExecutor, TokioIo};
use iq_stream::auth::Scope;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::{sleep, timeout};

const ID: &str = "http-layer-stream-0001";
const METRICS_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";
const ENHANCE_YOUR_CALM: u32 = 0xb;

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

async fn request(addr: SocketAddr, method: &str, target: &str, headers: &str) -> String {
    send(
        addr,
        format!("{method} {target} HTTP/1.1\r\nHost: x\r\n{headers}Connection: close\r\n\r\n"),
    )
    .await
}

/// `/<id>?token=<sub token>`.
fn with_token(id: &str) -> String {
    format!("/{id}?token={}", mint(Scope::Subscribe, id))
}

/// The request without `Connection: close`: the server decides when the connection ends.
fn keep_open(request: String) -> String {
    request.replace("Connection: close\r\n", "")
}

fn chunk(data: &str) -> String {
    format!("{:x}\r\n{data}\r\n", data.len())
}

async fn open(addr: SocketAddr, request: &str) -> TcpStream {
    let mut conn = TcpStream::connect(addr).await.unwrap();
    conn.write_all(request.as_bytes()).await.unwrap();
    conn
}

/// A chunked publish whose body the caller writes, with [`chunk`].
async fn chunked_publish(addr: SocketAddr, id: &str) -> TcpStream {
    let head = publish(
        id,
        &mint(Scope::Publish, id),
        "Transfer-Encoding: chunked\r\n",
        "",
    );
    open(addr, &keep_open(head).replace("Content-Length: 0\r\n", "")).await
}

/// An HTTP/2 connection with a 64 KiB stream window, as Node's client and the h2 crate have.
async fn h2(
    addr: SocketAddr,
) -> (
    http2::SendRequest<Empty<Bytes>>,
    http2::Connection<TokioIo<TcpStream>, Empty<Bytes>, TokioExecutor>,
) {
    let io = TokioIo::new(TcpStream::connect(addr).await.unwrap());
    let builder = http2::Builder::new(TokioExecutor::new())
        .initial_stream_window_size(65_535)
        .clone();
    builder.handshake(io).await.unwrap()
}

/// An HTTP/2 frame: length, type, flags and stream, then the payload.
fn h2_frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut frame = (payload.len() as u32).to_be_bytes()[1..].to_vec();
    frame.extend([kind, flags]);
    frame.extend(stream.to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

/// An HPACK integer with a `prefix`-bit prefix, its other bits zero.
fn hpack_int(out: &mut Vec<u8>, prefix: u8, mut value: usize) {
    let max = (1 << prefix) - 1;
    if value < max {
        return out.push(value as u8);
    }
    out.push(max as u8);
    value -= max;
    while value >= 128 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// A raw HTTP/2 connection, its preface and empty SETTINGS sent.
async fn h2_raw(addr: SocketAddr) -> TcpStream {
    let mut conn = open(addr, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await;
    conn.write_all(&h2_frame(4, 0, 0, &[])).await.unwrap();
    conn
}

/// The header block of a `GET` of `path`: `:method GET` and `:scheme http` indexed, `:path` and
/// `:authority` literal.
fn hpack_get(path: &str) -> Vec<u8> {
    let mut headers = vec![0x82, 0x86];
    for (index, value) in [(4, path), (1, "iq")] {
        headers.push(index);
        hpack_int(&mut headers, 7, value.len());
        headers.extend_from_slice(value.as_bytes());
    }
    headers
}

fn h2_subscribe(id: &str) -> hyper::Request<Empty<Bytes>> {
    let token = mint(Scope::Subscribe, id);
    let uri = format!("http://iq/{id}?token={token}");
    hyper::Request::get(uri).body(Empty::new()).unwrap()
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

/// A subscription by a client that accepts `encodings`, as a browser does `gzip, deflate, br, zstd`.
fn subscribe_accepting(encodings: &str, id: &str, resume: Option<&str>) -> String {
    let accept = format!("Host: x\r\nAccept-Encoding: {encodings}\r\n");
    subscribe(id, resume).replace("Host: x\r\n", &accept)
}

/// The body of a chunked response, as far as its chunks arrived whole.
fn dechunked(response: &[u8]) -> Vec<u8> {
    let find = |bytes: &[u8], mark: &[u8]| bytes.windows(mark.len()).position(|w| w == mark);
    let mut body = Vec::new();
    let Some(head_end) = find(response, b"\r\n\r\n") else {
        return body;
    };
    let mut rest = &response[head_end + 4..];
    while let Some(size_end) = find(rest, b"\r\n") {
        let size = std::str::from_utf8(&rest[..size_end]).unwrap();
        let size = usize::from_str_radix(size, 16).unwrap();
        let Some(chunk) = rest.get(size_end + 2..size_end + 2 + size) else {
            break;
        };
        body.extend_from_slice(chunk);
        rest = rest.get(size_end + 2 + size + 2..).unwrap_or_default();
    }
    body
}

/// A gzip reader that was given `body`: what it decoded so far is its `get_ref()`, and its
/// `finish()` fails unless the stream ended with the checksum and length of what it decoded.
fn gzip_reader(body: &[u8]) -> flate2::write::GzDecoder<Vec<u8>> {
    let mut reader = flate2::write::GzDecoder::new(Vec::new());
    reader.write_all(body).unwrap();
    reader.flush().unwrap();
    reader
}

/// Like [`read_until`] for gzipped events: reads until `needle` arrives in them. `response` keeps
/// the response's bytes from one call to the next.
async fn read_gzipped_until(conn: &mut TcpStream, response: &mut Vec<u8>, needle: &str) {
    let mut buf = [0; 16 * 1024];
    let read = async {
        loop {
            let events = gzip_reader(&dechunked(response)).get_ref().clone();
            if String::from_utf8_lossy(&events).contains(needle) {
                break;
            }
            let n = conn.read(&mut buf).await.unwrap();
            assert!(n > 0, "closed before {needle:?}");
            response.extend_from_slice(&buf[..n]);
        }
    };
    timeout(Duration::from_secs(5), read)
        .await
        .unwrap_or_else(|_| panic!("no {needle:?} within 5 s"));
}

#[tokio::test]
async fn a_publish_that_sends_nothing_gets_408_and_its_stream_continues() {
    let addr = server(&[("PUBLISH_READ_TIMEOUT_MS", "300")]).await;
    let token = mint(Scope::Publish, ID);
    // The body announces more bytes than it sends.
    let stalled = keep_open(publish(ID, &token, "", "{\"data\":\"a\"}\n"))
        .replace("Length: 13", "Length: 1000");
    let started = Instant::now();
    let mut conn = open(addr, &stalled).await;
    let mut answer = String::new();
    timeout(Duration::from_secs(5), conn.read_to_string(&mut answer))
        .await
        .expect("the connection closes")
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(status(&answer), "408", "{answer}");
    assert_eq!(header(&answer, "connection"), Some("close"));
    assert_eq!(
        json(&answer),
        json!({"stream": ID, "lastEventId": 1, "closed": false, "error": "read_timeout"})
    );

    let next = send(
        addr,
        publish(ID, &token, "Last-Event-ID: 1\r\n", "{\"data\":\"b\"}\n"),
    )
    .await;
    assert_eq!(
        json(&next),
        json!({"stream": ID, "lastEventId": 2, "closed": false})
    );
}

#[tokio::test]
async fn empty_lines_keep_a_quiet_publish_alive() {
    let addr = server(&[("PUBLISH_READ_TIMEOUT_MS", "500")]).await;
    let head = publish(
        ID,
        &mint(Scope::Publish, ID),
        "Transfer-Encoding: chunked\r\n",
        "",
    );
    let mut conn = open(
        addr,
        &(head.replace("Content-Length: 0\r\n", "") + &chunk("{\"data\":\"a\"}\n")),
    )
    .await;
    // 1.2 s in all, never more than 100 ms without a line.
    for _ in 0..12 {
        sleep(Duration::from_millis(100)).await;
        conn.write_all(chunk("\n").as_bytes()).await.unwrap();
    }
    conn.write_all((chunk("{\"close\":\"end\"}\n") + "0\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut answer = String::new();
    conn.read_to_string(&mut answer).await.unwrap();
    assert_eq!(
        json(&answer),
        json!({"stream": ID, "lastEventId": 1, "closed": true, "outcome": "end"})
    );
}

#[tokio::test]
async fn a_subscriber_that_stops_reading_is_closed_after_the_send_timeout() {
    let settings = [
        ("SEND_TIMEOUT_MS", "1000"),
        ("MAX_SUBSCRIBERS_PER_STREAM", "1"),
        ("MAX_STREAM_BYTES", "67108864"),
    ];
    let addr = server(&settings).await;
    // A small receive buffer, so the server's writes stall soon.
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let mut stalled = socket.connect(addr).await.unwrap();
    stalled
        .write_all(subscribe(ID, None).as_bytes())
        .await
        .unwrap();
    read_until(&mut stalled, "retry: ").await;

    // 12 MB of frames, far more than the socket buffers hold.
    let frames = format!("{{\"data\":\"{}\"}}\n", "x".repeat(60_000)).repeat(200);
    let answer = send(addr, publish(ID, &mint(Scope::Publish, ID), "", &frames)).await;
    assert_eq!(json(&answer)["lastEventId"], 200);
    // Not let go yet: it still holds the stream's only subscriber slot.
    let other = send(addr, subscribe(ID, Some("200"))).await;
    assert_eq!(status(&other), "429", "{other}");

    // The sweep, once a second, lets it go 1 to 2 seconds after its writes stalled.
    sleep(Duration::from_millis(3000)).await;
    let mut received = Vec::new();
    let read = timeout(Duration::from_secs(5), stalled.read_to_end(&mut received)).await;
    assert!(read.is_ok(), "the connection is still open");
    assert!(!String::from_utf8_lossy(&received).contains("id: 200\n"));
}

#[tokio::test(start_paused = true)]
async fn a_connection_without_a_request_is_closed_after_the_idle_timeout_http2_included() {
    let addr = server(&[("HTTP2", "1")]).await;
    let start = tokio::time::Instant::now();
    let mut silent = TcpStream::connect(addr).await.unwrap();
    let mut half_preface = open(addr, "PRI ").await;
    for conn in [&mut silent, &mut half_preface] {
        let mut rest = Vec::new();
        let read = timeout(Duration::from_secs(120), conn.read_to_end(&mut rest)).await;
        assert!(read.is_ok(), "the connection is still open");
    }
    assert!(start.elapsed() >= Duration::from_secs(30));
}

#[tokio::test(start_paused = true)]
async fn a_head_sent_a_byte_a_second_is_cut_30_seconds_after_it_began() {
    let addr = server(&[]).await;
    for method in ["POST", "GET"] {
        let start = tokio::time::Instant::now();
        let head = format!("{method} /{ID} HTTP/1.1\r\nHost: x\r\nX-Slow: ");
        let mut conn = open(addr, &head).await;
        // A byte a second, until the server closes the connection.
        let mut byte = [0];
        while start.elapsed() < Duration::from_secs(60)
            && timeout(Duration::from_secs(1), conn.read(&mut byte))
                .await
                .is_err()
        {
            conn.write_all(b"a").await.unwrap();
        }
        let closed = start.elapsed();
        // The paused clock jumps to the next timer whenever the runtime waits on the kernel to
        // hand over the connection, a byte or the close, so the close is seen some seconds after
        // the server's 30 and never before. A head whose bytes kept it open would reach 60.
        assert!(
            (Duration::from_secs(30)..Duration::from_secs(40)).contains(&closed),
            "{method} closed after {closed:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_subscription_keeps_its_connection_past_the_idle_timeout() {
    let addr = server(&[("HTTP2", "1"), ("PENDING_TIMEOUT_MS", "600000")]).await;
    let mut conn = open(addr, &subscribe(ID, None)).await;
    let (mut seen, mut buf) = (String::new(), [0; 1024]);
    // Five heartbeats: 75 seconds.
    while seen.matches(": ping").count() < 5 {
        let n = timeout(Duration::from_secs(60), conn.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0, "closed: {seen}");
        seen.push_str(&String::from_utf8_lossy(&buf[..n]));
    }
}

/// Saturates the server's runtime as too many streams do: `tasks` tasks that each take 2 ms of CPU
/// at every pass, so that the runtime comes back to each connection only every 40 ms or so.
fn saturate(tasks: usize) -> Arc<AtomicBool> {
    let stop = Arc::new(AtomicBool::new(false));
    for _ in 0..tasks {
        let stop = stop.clone();
        tokio::spawn(async move {
            while !stop.load(Relaxed) {
                let busy_until = Instant::now() + Duration::from_millis(2);
                while Instant::now() < busy_until {
                    std::hint::spin_loop();
                }
                requeue().await;
            }
        });
    }
    stop
}

/// Puts the task at the back of the runtime's queue, as a connection its socket woke is.
/// `yield_now` would hold it until the runtime next looks at its sockets instead, letting a task
/// that wakes itself, as hyper's connections do, run alone until then.
async fn requeue() {
    let mut queued = false;
    std::future::poll_fn(|cx| {
        if queued {
            return Poll::Ready(());
        }
        queued = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

#[tokio::test]
async fn new_streams_get_503_while_the_server_is_saturated_and_running_ones_go_on() {
    let addr = server(&[("MAX_LOOP_LAG_MS", "20")]).await;
    let (running, new) = ("http-layer-running-01", "http-layer-refused-01");
    let mut subscriber = open(addr, &subscribe(running, None)).await;
    let mut publisher = chunked_publish(addr, running).await;
    let before = chunk("{\"data\":\"before\"}\n");
    publisher.write_all(before.as_bytes()).await.unwrap();
    read_until(&mut subscriber, "data: before").await;
    let stop = saturate(20);
    // The check judges the runtime one second at a time.
    sleep(Duration::from_millis(2500)).await;
    let token = mint(Scope::Publish, new);
    let refused = send(addr, publish(new, &token, "", "{\"data\":\"x\"}\n")).await;
    assert_eq!(status(&refused), "503");
    assert_eq!(json(&refused), json!({"error": "unavailable"}));
    let refused = request(addr, "GET", &with_token(new), "").await;
    assert_eq!(status(&refused), "503");
    // The stream already running goes on.
    let during = chunk("{\"data\":\"during\"}\n");
    publisher.write_all(during.as_bytes()).await.unwrap();
    read_until(&mut subscriber, "data: during").await;
    stop.store(true, Relaxed);
    sleep(Duration::from_millis(2500)).await;
    let answer = send(addr, publish(new, &token, "", "{\"data\":\"x\"}\n")).await;
    assert_eq!(status(&answer), "200");
}

#[tokio::test]
async fn a_publishers_waiting_tokens_are_all_taken_at_once_however_busy_the_server() {
    let addr = server(&[]).await;
    let id = "http-layer-backlog-01";
    let mut subscriber = open(addr, &subscribe(id, None)).await;
    let mut publisher = chunked_publish(addr, id).await;
    let first = chunk("{\"data\":\"first\"}\n");
    publisher.write_all(first.as_bytes()).await.unwrap();
    read_until(&mut subscriber, "data: first").await;
    let stop = saturate(20);
    // 200 tokens, a chunk each: taken one a pass, they would take 200 passes of 40 ms or so.
    let tokens: String = (1..=200)
        .map(|i| chunk(&format!("{{\"data\":\"token {i}\"}}\n")))
        .collect();
    let start = Instant::now();
    publisher.write_all(tokens.as_bytes()).await.unwrap();
    read_until(&mut subscriber, "data: token 200\n").await;
    stop.store(true, Relaxed);
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn a_publish_that_expects_100_continue_gets_it_once_accepted() {
    let addr = server(&[]).await;
    let id = "http-layer-continue-01";
    let token = mint(Scope::Publish, id);
    let head = format!(
        "POST /{id} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\n\
         Content-Type: application/x-ndjson\r\nExpect: 100-continue\r\nContent-Length: 13\r\n\r\n"
    );
    let mut conn = open(addr, &head).await;
    read_until(&mut conn, "HTTP/1.1 100 Continue\r\n\r\n").await;
    conn.write_all(b"{\"data\":\"x\"}\n").await.unwrap();
    let answer = read_until(&mut conn, "\"lastEventId\":1").await;
    assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
    // Refused: the final answer at once, and no 100.
    let refused = send(addr, head.replace(&token, "not-a-token")).await;
    assert!(refused.starts_with("HTTP/1.1 401 "), "{refused}");
}

#[tokio::test]
async fn pipelined_publishes_share_a_connection_until_another_request_ends_it() {
    let addr = server(&[]).await;
    let (first, second) = ("http-layer-pipelined-1", "http-layer-pipelined-2");
    let body = "{\"data\":\"a\"}\n{\"close\":\"end\"}\n";
    let one = keep_open(publish(first, &mint(Scope::Publish, first), "", body));
    let two = keep_open(publish(
        second,
        &mint(Scope::Publish, second),
        "",
        "{\"data\":\"b\"}\n",
    ));
    let health = "GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n";
    let mut conn = open(addr, &format!("{one}{two}{health}")).await;
    let mut all = String::new();
    timeout(Duration::from_secs(5), conn.read_to_string(&mut all))
        .await
        .expect("the connection closes after the last answer")
        .unwrap();
    let answers: Vec<String> = all
        .split("HTTP/1.1 ")
        .skip(1)
        .map(|a| format!("HTTP/1.1 {a}"))
        .collect();
    assert_eq!(answers.len(), 3, "{all}");
    assert_eq!(json(&answers[0])["outcome"], "end");
    assert_eq!(json(&answers[1])["lastEventId"], 1);
    assert_eq!(status(&answers[2]), "200");
    assert_eq!(header(&answers[2], "connection"), Some("close"));
}

#[tokio::test]
async fn requests_pipelined_after_a_chunked_body_with_trailers_are_each_answered() {
    let addr = server(&[]).await;
    let (first, second) = ("http-layer-trailers-1", "http-layer-trailers-2");
    let mut conn = chunked_publish(addr, first).await;
    let body = chunk("{\"data\":\"a\"}\n") + "0;last=yes\r\nX-Trailer: 1\r\nX-Other: 2\r\n\r\n";
    let next = keep_open(publish(
        second,
        &mint(Scope::Publish, second),
        "",
        "{\"data\":\"b\"}\n",
    ));
    let health = "GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n";
    conn.write_all(format!("{body}{next}{health}").as_bytes())
        .await
        .unwrap();
    let mut all = String::new();
    timeout(Duration::from_secs(5), conn.read_to_string(&mut all))
        .await
        .expect("the connection closes after the last answer")
        .unwrap();
    let answers: Vec<&str> = all.split("HTTP/1.1 ").skip(1).collect();
    assert_eq!(answers.len(), 3, "{all}");
    for (answer, id) in answers.iter().zip([first, second]) {
        assert_eq!(
            json(answer),
            json!({"stream": id, "lastEventId": 1, "closed": false})
        );
    }
    assert_eq!(json(answers[2]), json!({"status": "ok"}));
}

#[tokio::test]
async fn a_publish_in_a_form_only_hyper_reads_is_answered_all_the_same() {
    let addr = server(&[]).await;
    let id = "http-layer-http10-001";
    let request = publish(id, &mint(Scope::Publish, id), "", "{\"data\":\"a\"}\n");
    let answer = send(addr, request.replace("HTTP/1.1", "HTTP/1.0")).await;
    assert_eq!(status(&answer), "200");
    assert_eq!(json(&answer)["lastEventId"], 1);
}

#[tokio::test]
async fn a_head_request_over_http2_gets_its_status_and_no_body() {
    let addr = server(&[("HTTP2", "1")]).await;
    let io = TokioIo::new(TcpStream::connect(addr).await.unwrap());
    let (mut sender, connection) = http2::handshake(TokioExecutor::new(), io).await.unwrap();
    tokio::spawn(connection);
    let stream = format!("/{ID}");
    for (target, status) in [("/healthz", 200), ("/", 405), (stream.as_str(), 405)] {
        let request = hyper::Request::head(format!("http://iq{target}"))
            .body(Empty::<Bytes>::new())
            .unwrap();
        let response = sender.send_request(request).await.unwrap();
        assert_eq!(response.status(), status, "{target}");
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body, "", "{target}");
    }
}

#[tokio::test]
async fn an_http2_publish_whose_body_ends_with_trailers_publishes_its_frames() {
    let addr = server(&[("HTTP2", "1")]).await;
    let io = TokioIo::new(TcpStream::connect(addr).await.unwrap());
    let (mut sender, connection) = http2::handshake(TokioExecutor::new(), io).await.unwrap();
    tokio::spawn(connection);
    let mut trailers = hyper::HeaderMap::new();
    trailers.insert("x-trailer", "1".parse().unwrap());
    let body =
        Full::new(Bytes::from("{\"data\":\"a\"}\n")).with_trailers(ready(Some(Ok(trailers))));
    let token = mint(Scope::Publish, ID);
    let request = hyper::Request::post(format!("http://iq/{ID}"))
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/x-ndjson")
        .body(body)
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    let answer = response.into_body().collect().await.unwrap().to_bytes();
    let answer: serde_json::Value = serde_json::from_slice(&answer).unwrap();
    assert_eq!(
        answer,
        json!({"stream": ID, "lastEventId": 1, "closed": false})
    );
}

#[tokio::test]
async fn a_publish_with_a_broken_chunk_gets_400_and_its_stream_stays_open() {
    let addr = server(&[]).await;
    let id = "http-layer-broken-001";
    let mut publisher = chunked_publish(addr, id).await;
    let broken = chunk("{\"data\":\"a\"}\n") + "zz\r\n";
    publisher.write_all(broken.as_bytes()).await.unwrap();
    let mut answer = String::new();
    timeout(
        Duration::from_secs(5),
        publisher.read_to_string(&mut answer),
    )
    .await
    .expect("closed after the answer")
    .unwrap();
    assert_eq!(status(&answer), "400");
    assert_eq!(json(&answer), json!({"error": "invalid_body"}));
    let token = mint(Scope::Publish, id);
    let more = publish(id, &token, "Last-Event-ID: 1\r\n", "{\"data\":\"b\"}\n");
    assert_eq!(json(&send(addr, more).await)["lastEventId"], 2);
}

#[tokio::test]
async fn a_publish_with_a_malformed_framing_header_is_400_and_reaches_no_stream() {
    let addr = server(&[]).await;
    let token = mint(Scope::Publish, ID);
    let frame = "{\"data\":\"a\"}\n";
    let chunked = chunk(frame) + "0\r\n\r\n";
    let framed = |body: &str, framing: &str| {
        let length = format!("Content-Length: {}", body.len());
        publish(ID, &token, "", body).replace(&length, framing)
    };
    let malformed = [
        framed(frame, "Content-Length: 13\r\nContent-Length: 0"),
        framed(frame, "Content-Length: 0\r\nContent-Length: 13"),
        framed(frame, "Content-Length: +13"),
        framed(frame, "Content-Length: 13x"),
        framed(frame, "Content-Length: -1"),
        framed(&chunked, "Transfer-Encoding: chunked, identity"),
        framed(&chunked, "Transfer-Encoding: identity"),
        framed(&chunked, "Transfer-Encoding: xchunked"),
        framed(&chunked, "Transfer-Encoding : chunked"),
        framed(&chunked, "Transfer-Encoding:\r\n chunked"),
        framed(&chunked, "Transfer-Encoding: chunked").replace("HTTP/1.1", "HTTP/1.0"),
    ];
    for request in malformed {
        let answer = send(addr, request.clone()).await;
        assert_eq!(status(&answer), "400", "{request}");
    }
    let continued = send(addr, publish(ID, &token, "Last-Event-ID: 1\r\n", "")).await;
    assert_eq!(json(&continued), json!({"error": "stream_unknown"}));
}

#[tokio::test]
async fn a_stalled_http2_stream_leaves_the_others_on_its_connection_alone() {
    let settings = [
        ("HTTP2", "1"),
        ("SEND_TIMEOUT_MS", "1000"),
        ("MAX_STREAM_BYTES", "67108864"),
    ];
    let addr = server(&settings).await;
    let (mut sender, connection) = h2(addr).await;
    tokio::spawn(connection);
    let (stalled_id, healthy_id) = ("http-layer-stalled-01", "http-layer-healthy-01");
    // Never read: 300 KB of frames run its window out, and the server lets it go.
    let _stalled = sender.send_request(h2_subscribe(stalled_id)).await.unwrap();
    let frames = format!("{{\"data\":\"{}\"}}\n", "x".repeat(10_000)).repeat(30);
    let token = mint(Scope::Publish, stalled_id);
    let answer = send(addr, publish(stalled_id, &token, "", &frames)).await;
    assert_eq!(json(&answer)["lastEventId"], 30);
    let response = sender.send_request(h2_subscribe(healthy_id)).await.unwrap();
    let mut healthy = response.into_body();
    // A token every 200 ms, well past the time the stalled stream is let go.
    let mut publisher = chunked_publish(addr, healthy_id).await;
    for _ in 0..20 {
        let token = chunk("{\"data\":\"token\"}\n");
        publisher.write_all(token.as_bytes()).await.unwrap();
        sleep(Duration::from_millis(200)).await;
    }
    let close = chunk("{\"close\":\"end\"}\n") + "0\r\n\r\n";
    publisher.write_all(close.as_bytes()).await.unwrap();
    let mut received = String::new();
    while let Some(frame) = timeout(Duration::from_secs(5), healthy.frame())
        .await
        .unwrap()
    {
        let frame = frame.expect("cut with the stalled stream's connection");
        received.push_str(&String::from_utf8_lossy(frame.data_ref().unwrap()));
    }
    assert_eq!(received.matches("data: token").count(), 20);
    assert!(received.ends_with("event: iq:end\ndata: {\"lastEventId\":20}\n\n"));
}

#[tokio::test(start_paused = true)]
async fn a_stalled_http2_stream_that_was_let_go_is_reset_when_its_client_reads_again() {
    let settings = [
        ("HTTP2", "1"),
        ("SEND_TIMEOUT_MS", "1000"),
        ("MAX_STREAM_BYTES", "67108864"),
    ];
    let addr = server(&settings).await;
    let (mut sender, connection) = h2(addr).await;
    tokio::spawn(connection);
    let stalled = sender.send_request(h2_subscribe(ID)).await.unwrap();
    let frames = format!("{{\"data\":\"{}\"}}\n", "x".repeat(10_000)).repeat(30);
    let answer = send(addr, publish(ID, &mint(Scope::Publish, ID), "", &frames)).await;
    assert_eq!(json(&answer)["lastEventId"], 30);
    sleep(Duration::from_secs(5)).await;
    let mut body = stalled.into_body();
    let end = loop {
        match timeout(Duration::from_secs(30), body.frame())
            .await
            .unwrap()
        {
            Some(Ok(_)) => {}
            end => break end,
        }
    };
    assert!(matches!(end, Some(Err(_))), "the stream ended cleanly");
}

#[tokio::test(start_paused = true)]
async fn an_http2_client_that_leaves_a_ping_unanswered_is_closed_after_send_timeout() {
    // Pinged 20 s after its request, it is closed 100 s later.
    ping_unanswered("100000", 115, 121).await;
}

#[tokio::test(start_paused = true)]
async fn an_http2_ping_waits_at_least_20_seconds_for_its_answer() {
    // However short SEND_TIMEOUT_MS is, a slow network keeps 20 s to answer: closed at 40 s.
    ping_unanswered("1000", 35, 41).await;
}

/// An HTTP/2 subscription whose client answers no ping: still open `open_at` seconds after its
/// request, closed by `closed_by`.
async fn ping_unanswered(send_timeout_ms: &str, open_at: u64, closed_by: u64) {
    let env = [
        ("HTTP2", "1"),
        ("PENDING_TIMEOUT_MS", "600000"),
        ("SEND_TIMEOUT_MS", send_timeout_ms),
    ];
    let addr = server(&env).await;
    let start = tokio::time::Instant::now();
    let mut conn = h2_raw(addr).await;
    let path = format!("/{ID}?token={}", mint(Scope::Subscribe, ID));
    conn.write_all(&h2_frame(1, 0x5, 1, &hpack_get(&path)))
        .await
        .unwrap();
    tokio::time::sleep_until(start + Duration::from_secs(open_at)).await;
    let mut received = Vec::new();
    let read = timeout(Duration::from_secs(1), conn.read_to_end(&mut received)).await;
    assert!(read.is_err(), "closed before {open_at} s");
    tokio::time::sleep_until(start + Duration::from_secs(closed_by)).await;
    let read = timeout(Duration::from_secs(1), conn.read_to_end(&mut received)).await;
    assert!(read.is_ok(), "the connection is still open");
    assert!(String::from_utf8_lossy(&received).contains("retry: 2000"));
}

#[tokio::test(start_paused = true)]
async fn an_http2_request_that_races_the_idle_close_runs_to_its_own_end() {
    let addr = server(&[("HTTP2", "1"), ("PENDING_TIMEOUT_MS", "600000")]).await;
    let start = tokio::time::Instant::now();
    let (mut sender, connection) = h2(addr).await;
    tokio::spawn(connection);
    // Sent just as the server closes the idle connection: HTTP/2 lets it run all the same.
    tokio::time::sleep_until(start + Duration::from_secs(30)).await;
    let response = sender.send_request(h2_subscribe(ID)).await.unwrap();
    let (mut body, mut heartbeats) = (response.into_body(), 0);
    while heartbeats < 5 {
        let frame = timeout(Duration::from_secs(60), body.frame())
            .await
            .unwrap();
        let frame = frame.expect("ended").expect("cut after the idle close");
        let data = String::from_utf8_lossy(frame.data_ref().unwrap()).into_owned();
        heartbeats += data.matches(": ping").count();
    }
}

/// The error code of the GOAWAY a raw HTTP/2 connection gets, the frames before it skipped.
async fn goaway_code(conn: &mut TcpStream) -> u32 {
    let read = async {
        loop {
            let mut head = [0; 9];
            conn.read_exact(&mut head)
                .await
                .expect("closed without a GOAWAY");
            let len = u32::from_be_bytes([0, head[0], head[1], head[2]]);
            let mut payload = vec![0; len as usize];
            conn.read_exact(&mut payload).await.unwrap();
            if head[3] == 7 {
                return u32::from_be_bytes(payload[4..8].try_into().unwrap());
            }
        }
    };
    timeout(Duration::from_secs(10), read)
        .await
        .expect("no GOAWAY within 10 s")
}

#[tokio::test]
async fn a_rapid_reset_flood_gets_goaway_enhance_your_calm() {
    let addr = server(&[("HTTP2", "1")]).await;
    let mut conn = h2_raw(addr).await;
    let headers = hpack_get("/healthz");
    // A hundred requests, each cancelled at once with a RST_STREAM.
    let flood: Vec<u8> = (0..100u32)
        .map(|n| 2 * n + 1)
        .flat_map(|stream| {
            let cancel = h2_frame(3, 0, stream, &8u32.to_be_bytes());
            [h2_frame(1, 0x5, stream, &headers), cancel].concat()
        })
        .collect();
    conn.write_all(&flood).await.unwrap();
    assert_eq!(goaway_code(&mut conn).await, ENHANCE_YOUR_CALM);
}

#[tokio::test]
async fn a_continuation_flood_gets_goaway_enhance_your_calm() {
    let addr = server(&[("HTTP2", "1")]).await;
    let mut conn = h2_raw(addr).await;
    // A header block that does not end: CONTINUATION frames of `x-flood: 1`, literal.
    let mut flood = h2_frame(1, 0x1, 1, &hpack_get("/healthz"));
    let header = [&[0, 7][..], b"x-flood", &[1], b"1"].concat();
    for _ in 0..40 {
        flood.extend(h2_frame(9, 0, 1, &header));
    }
    conn.write_all(&flood).await.unwrap();
    assert_eq!(goaway_code(&mut conn).await, ENHANCE_YOUR_CALM);
}

#[tokio::test(start_paused = true)]
async fn a_connection_closes_30_seconds_after_its_last_request_ended_however_long_it_ran() {
    let addr = server(&[]).await;
    let mut conn = chunked_publish(addr, ID).await;
    // A publish of 55 seconds, kept alive by empty lines: it spans the first idle check.
    for _ in 0..11 {
        conn.write_all(chunk("\n").as_bytes()).await.unwrap();
        sleep(Duration::from_secs(5)).await;
    }
    let close = chunk("{\"close\":\"end\"}\n") + "0\r\n\r\n";
    conn.write_all(close.as_bytes()).await.unwrap();
    read_until(&mut conn, "\"outcome\"").await;
    let answered = tokio::time::Instant::now();
    let mut rest = Vec::new();
    let read = timeout(Duration::from_secs(120), conn.read_to_end(&mut rest)).await;
    assert!(read.is_ok(), "the connection is still open");
    let after = answered.elapsed();
    assert!(
        after >= Duration::from_secs(29),
        "closed {after:?} after the answer"
    );
}

#[tokio::test]
async fn cors_wildcard_allows_every_origin_on_success_and_error() {
    let addr = server(&[("CORS_ALLOWED_ORIGINS", "*")]).await;
    let origin = "Origin: https://app.example\r\n";
    // A resume into a stream the server never held: 200 and iq:gone at once.
    let events = request(
        addr,
        "GET",
        &with_token(ID),
        &format!("{origin}Last-Event-ID: 5\r\n"),
    )
    .await;
    let refused = request(addr, "GET", &format!("/{ID}"), origin).await;
    assert_eq!((status(&events), status(&refused)), ("200", "401"));
    for answer in [events, refused] {
        assert_eq!(
            header(&answer, "access-control-allow-origin"),
            Some("*"),
            "{answer}"
        );
    }
}

#[tokio::test]
async fn cors_list_echoes_a_listed_origin_and_varies_on_origin() {
    let addr = server(&[(
        "CORS_ALLOWED_ORIGINS",
        "https://a.example, https://b.example",
    )])
    .await;
    let target = with_token(ID);
    let listed = request(
        addr,
        "GET",
        &target,
        "Origin: https://b.example\r\nLast-Event-ID: 5\r\n",
    )
    .await;
    assert_eq!(
        header(&listed, "access-control-allow-origin"),
        Some("https://b.example")
    );
    assert_eq!(header(&listed, "vary"), Some("Origin"));
    let other = request(
        addr,
        "GET",
        &target,
        "Origin: https://c.example\r\nLast-Event-ID: 5\r\n",
    )
    .await;
    assert_eq!(header(&other, "access-control-allow-origin"), None);
    assert_eq!(header(&other, "vary"), Some("Origin"));
}

#[tokio::test]
async fn preflight_allows_get_with_authorization_and_last_event_id() {
    let addr = server(&[]).await;
    let ask = "Origin: https://app.example\r\nAccess-Control-Request-Method: GET\r\n\
               Access-Control-Request-Headers: authorization, last-event-id\r\n";
    let answer = request(addr, "OPTIONS", &format!("/{ID}"), ask).await;
    assert_eq!(status(&answer), "204", "{answer}");
    assert_eq!(header(&answer, "access-control-allow-origin"), Some("*"));
    assert_eq!(header(&answer, "access-control-allow-methods"), Some("GET"));
    assert_eq!(
        header(&answer, "access-control-allow-headers"),
        Some("Authorization, Last-Event-ID")
    );
    assert_eq!(header(&answer, "access-control-max-age"), Some("600"));
}

#[tokio::test]
async fn the_preflight_echoes_only_a_listed_origin_and_varies_on_origin() {
    let addr = server(&[(
        "CORS_ALLOWED_ORIGINS",
        "https://a.example, https://b.example",
    )])
    .await;
    let preflight = |origin: &'static str| async move {
        let ask = format!("Origin: {origin}\r\nAccess-Control-Request-Method: GET\r\n");
        request(addr, "OPTIONS", &format!("/{ID}"), &ask).await
    };
    let listed = preflight("https://b.example").await;
    assert_eq!(
        header(&listed, "access-control-allow-origin"),
        Some("https://b.example")
    );
    assert_eq!(header(&listed, "vary"), Some("Origin"));
    let lookalike = preflight("https://b.example.evil").await;
    assert_eq!(header(&lookalike, "access-control-allow-origin"), None);
    assert_eq!(header(&lookalike, "vary"), Some("Origin"));
}

#[tokio::test]
async fn the_root_gives_the_servers_name_and_routes_and_nothing_about_the_host() {
    let addr = server(&[("STATS_KEY", STATS_KEY)]).await;
    let answer = request(addr, "GET", "/", "").await;
    assert_eq!(status(&answer), "200", "{answer}");
    assert_eq!(header(&answer, "content-type"), Some("application/json"));
    let about = concat!(
        r#"{"name":"IQ-Stream Server","#,
        r#""claim":"Stream LLM tokens. Nothing else. Better than anything else.","#,
        r#""routes":{"POST /:id":"Publish frames as NDJSON","#,
        r#""GET /:id":"Subscribe over Server-Sent Events","GET /healthz":"Health check"}}"#,
    );
    assert_eq!(answer.split("\r\n\r\n").nth(1), Some(about));
    for method in ["POST", "PUT", "DELETE", "OPTIONS", "HEAD"] {
        let answer = request(addr, method, "/", "").await;
        assert_eq!(status(&answer), "405", "{method}");
        assert_eq!(header(&answer, "allow"), Some("GET"), "{method}");
    }
}

#[tokio::test]
async fn paths_that_are_not_a_stream_id_are_404() {
    let addr = server(&[]).await;
    let too_long = format!("/{}", "a".repeat(129));
    for path in [
        "//",
        "/fifteen-chars-x",
        "/dots.are.not.allowed",
        "/two/segments-000001",
        "/healthz/x",
        &too_long,
    ] {
        let answer = request(addr, "GET", path, "").await;
        assert_eq!(status(&answer), "404", "{path}");
        assert_eq!(json(&answer), json!({"error": "not_found"}));
    }
    // The bounds themselves are ids: they reach the token check.
    for path in [
        format!("/{}", "a".repeat(16)),
        format!("/{}", "a".repeat(128)),
    ] {
        assert_eq!(status(&request(addr, "GET", &path, "").await), "401");
    }
}

#[tokio::test]
async fn other_methods_are_405_with_allow() {
    let addr = server(&[]).await;
    for method in ["PUT", "DELETE", "PATCH"] {
        let answer = request(addr, method, &format!("/{ID}"), "").await;
        assert_eq!(status(&answer), "405", "{method}");
        assert_eq!(header(&answer, "allow"), Some("GET, POST, OPTIONS"));
    }
    for method in ["POST", "PUT", "DELETE"] {
        let answer = request(addr, method, "/healthz", "").await;
        assert_eq!(status(&answer), "405", "{method}");
        assert_eq!(header(&answer, "allow"), Some("GET, HEAD, OPTIONS"));
    }
}

#[tokio::test]
async fn unauthorized_answers_carry_www_authenticate_bearer() {
    let addr = server(&[]).await;
    let get = request(addr, "GET", &format!("/{ID}"), "").await;
    let post = send(addr, publish(ID, "not-a-token", "", "")).await;
    for answer in [get, post] {
        assert_eq!(status(&answer), "401", "{answer}");
        assert_eq!(header(&answer, "www-authenticate"), Some("Bearer"));
    }
}

#[tokio::test]
async fn publishes_refused_over_http2_get_their_answer_and_not_a_reset() {
    let addr = server(&[("HTTP2", "1")]).await;
    let (mut sender, connection) = h2(addr).await;
    tokio::spawn(connection);
    let token = mint(Scope::Publish, ID);
    for (token, media, status, error) in [
        ("not-a-token", "application/x-ndjson", 401, "unauthorized"),
        (token.as_str(), "text/plain", 415, "unsupported_media_type"),
    ] {
        let request = hyper::Request::post(format!("http://iq/{ID}"))
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", media)
            .body(Empty::new())
            .unwrap();
        let response = sender.send_request(request).await.expect(error);
        assert_eq!(response.status(), status);
        if status == 401 {
            assert_eq!(response.headers()["www-authenticate"], "Bearer");
        }
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body, json!({"error": error}));
    }
}

#[tokio::test]
async fn a_query_token_is_refused_on_a_publish_even_with_a_valid_header() {
    let addr = server(&[]).await;
    let token = mint(Scope::Publish, ID);
    let publication = publish(ID, &token, "", "{\"data\":\"a\"}\n");
    let with_query = publication.replacen(&format!("/{ID} "), &format!("/{ID}?token={token} "), 1);
    assert_eq!(status(&send(addr, with_query).await), "401");
    assert_eq!(status(&send(addr, publication).await), "200");
}

#[tokio::test]
async fn on_get_an_authorization_header_wins_over_the_query_token() {
    let addr = server(&[]).await;
    let sub = mint(Scope::Subscribe, ID);
    let resume = "Last-Event-ID: 5\r\n";
    let bearer = format!("Authorization: Bearer {sub}\r\n{resume}");
    let by_header = request(addr, "GET", &format!("/{ID}?token=garbage"), &bearer).await;
    assert_eq!(status(&by_header), "200");
    // A malformed header is not skipped in favour of the valid query token.
    for malformed in ["Basic abc", "Bearer"] {
        let answer = request(
            addr,
            "GET",
            &with_token(ID),
            &format!("Authorization: {malformed}\r\n{resume}"),
        )
        .await;
        assert_eq!(status(&answer), "401", "{malformed}");
    }
}

#[tokio::test]
async fn the_last_event_id_query_parameter_resumes_like_the_header() {
    let addr = server(&[]).await;
    send(
        addr,
        publish(
            ID,
            &mint(Scope::Publish, ID),
            "",
            "{\"data\":\"a\"}\n{\"data\":\"b\"}\n{\"data\":\"c\"}\n",
        ),
    )
    .await;
    let mut conn = open(
        addr,
        &format!(
            "GET {}&lastEventId=2 HTTP/1.1\r\nHost: x\r\n\r\n",
            with_token(ID)
        ),
    )
    .await;
    let events = read_until(&mut conn, "id: 3\ndata: c\n\n").await;
    assert!(
        !events.contains("data: a") && !events.contains("data: b"),
        "{events}"
    );
    let done = request(
        addr,
        "GET",
        &format!("{}&lastEventId=closed", with_token(ID)),
        "",
    )
    .await;
    assert_eq!(status(&done), "204");
}

#[tokio::test]
async fn on_get_the_last_event_id_header_wins_over_the_query_parameter() {
    let addr = server(&[]).await;
    // A resume into a stream the server never held gets 200 and iq:gone, a closed one 204.
    let resume = |query: &'static str, header: &'static str| async move {
        let target = format!("{}&lastEventId={query}", with_token(ID));
        let resume = format!("Last-Event-ID: {header}\r\n");
        status(&request(addr, "GET", &target, &resume).await).to_owned()
    };
    assert_eq!(resume("closed", "5").await, "200");
    assert_eq!(resume("5", "closed").await, "204");
}

#[tokio::test]
async fn a_publish_needs_the_ndjson_media_type_parameters_allowed() {
    let addr = server(&[]).await;
    let publication = publish(ID, &mint(Scope::Publish, ID), "", "{\"data\":\"a\"}\n");
    for wrong in [
        "Content-Type: text/plain\r\n",
        "Content-Type: application/json\r\n",
        "",
    ] {
        let answer = send(
            addr,
            publication.replace("Content-Type: application/x-ndjson\r\n", wrong),
        )
        .await;
        assert_eq!(status(&answer), "415", "{wrong:?}");
    }
    let with_charset = publication.replace("x-ndjson", "x-ndjson; charset=utf-8");
    assert_eq!(json(&send(addr, with_charset).await)["lastEventId"], 1);
}

#[tokio::test]
async fn a_publish_last_event_id_that_is_not_a_decimal_integer_is_400() {
    let addr = server(&[]).await;
    let token = mint(Scope::Publish, ID);
    for value in ["abc", "-1", "1.5", "0x1"] {
        let answer = send(
            addr,
            publish(
                ID,
                &token,
                &format!("Last-Event-ID: {value}\r\n"),
                "{\"data\":\"a\"}\n",
            ),
        )
        .await;
        assert_eq!(status(&answer), "400", "{value}");
        assert_eq!(json(&answer), json!({"error": "invalid_last_event_id"}));
    }
}

#[tokio::test]
async fn a_line_longer_than_max_frame_bytes_is_413() {
    let addr = server(&[("MAX_FRAME_BYTES", "100")]).await;
    // `{"data":""}` is 11 bytes: these lines are 100 and 101 bytes long.
    let line = |len: usize| format!("{{\"data\":\"{}\"}}\n", "x".repeat(len - 11));
    let answer = send(
        addr,
        publish(ID, &mint(Scope::Publish, ID), "", &(line(100) + &line(101))),
    )
    .await;
    assert_eq!(status(&answer), "413", "{answer}");
    assert_eq!(json(&answer)["error"], "frame_too_large");
    assert_eq!(json(&answer)["lastEventId"], 1);
}

/// A publisher writes tokens as they come and ends its body once it sees the answer: the bytes it
/// sent after the server stopped reading must not reset the connection before it reads the `413`.
#[tokio::test]
async fn a_publisher_still_sending_after_a_413_ends_its_body_and_reads_it() {
    let addr = server(&[("MAX_FRAME_BYTES", "100")]).await;
    let mut conn = chunked_publish(addr, ID).await;
    let too_long = chunk(&format!("{{\"data\":\"{}\"}}\n", "x".repeat(100)));
    let tokens = chunk(&"{\"data\":\"token\"}\n".repeat(10_000));
    conn.write_all((too_long + &tokens).as_bytes())
        .await
        .unwrap();
    sleep(Duration::from_millis(100)).await;
    conn.write_all(b"0\r\n\r\n").await.unwrap();
    let mut answer = Vec::new();
    conn.read_to_end(&mut answer).await.unwrap();
    let answer = String::from_utf8_lossy(&answer);
    assert_eq!(status(&answer), "413", "{answer}");
    assert_eq!(json(&answer)["error"], "frame_too_large");
}

#[tokio::test]
async fn the_rest_of_a_body_is_read_and_dropped_for_2_seconds_after_an_early_answer() {
    let addr = server(&[]).await;
    let refused = publish(ID, "not-a-token", "", "").replace("Length: 0", "Length: 100000000");
    // Over HTTP/1.0, hyper reads the publish, not the server itself.
    for refused in [refused.clone(), refused.replace("HTTP/1.1", "HTTP/1.0")] {
        let mut conn = open(addr, &refused).await;
        read_until(&mut conn, "unauthorized").await;
        let answered = Instant::now();
        let tokens = "{\"data\":\"token\"}\n".repeat(16);
        while answered.elapsed() < Duration::from_secs(10)
            && conn.write_all(tokens.as_bytes()).await.is_ok()
        {
            sleep(Duration::from_millis(50)).await;
        }
        let read_for = answered.elapsed();
        assert!(
            (Duration::from_millis(1500)..Duration::from_secs(3)).contains(&read_for),
            "read for {read_for:?}: {refused}"
        );
    }
}

#[tokio::test]
async fn a_stream_published_over_several_requests_keeps_counting() {
    let addr = server(&[]).await;
    let token = mint(Scope::Publish, ID);
    let mut subscriber = open(addr, &subscribe(ID, None)).await;
    read_until(&mut subscriber, "retry: ").await;
    let first = send(
        addr,
        publish(ID, &token, "", "{\"data\":\"a\"}\n{\"data\":\"b\"}\n"),
    )
    .await;
    assert_eq!(json(&first)["lastEventId"], 2);
    let second = send(
        addr,
        publish(ID, &token, "Last-Event-ID: 2\r\n", "{\"data\":\"c\"}\n"),
    )
    .await;
    assert_eq!(json(&second)["lastEventId"], 3);
    let last = send(
        addr,
        publish(
            ID,
            &token,
            "Last-Event-ID: 3\r\n",
            "{\"data\":\"d\"}\n{\"close\":\"end\"}\n",
        ),
    )
    .await;
    assert_eq!(
        json(&last),
        json!({"stream": ID, "lastEventId": 4, "closed": true, "outcome": "end"})
    );
    let events = read_until(&mut subscriber, "event: iq:end").await;
    let ids: Vec<&str> = events
        .lines()
        .filter_map(|line| line.strip_prefix("id: "))
        .collect();
    assert_eq!(ids, ["1", "2", "3", "4", "closed"]);
}

#[tokio::test]
async fn event_streams_carry_their_content_type_and_cache_control() {
    let addr = server(&[]).await;
    let mut conn = open(addr, &subscribe(ID, None)).await;
    let head = read_until(&mut conn, "retry: 2000").await;
    assert_eq!(status(&head), "200");
    assert_eq!(
        header(&head, "content-type"),
        Some("text/event-stream; charset=utf-8")
    );
    assert_eq!(
        header(&head, "cache-control"),
        Some("no-cache, no-store, no-transform")
    );
}

#[tokio::test]
async fn a_subscriber_that_accepts_gzip_gets_its_events_compressed_as_they_come() {
    let addr = server(&[("HEARTBEAT_INTERVAL_MS", "100")]).await;
    let request = subscribe_accepting("gzip, deflate, br, zstd", ID, None);
    let mut conn = open(addr, &request).await;
    let mut response = Vec::new();
    read_gzipped_until(&mut conn, &mut response, "retry: 2000\n\n").await;
    let head = String::from_utf8_lossy(&response).into_owned();
    assert_eq!(status(&head), "200");
    assert_eq!(header(&head, "content-encoding"), Some("gzip"));
    // Each write can be read as it comes: a heartbeat, then a frame while its publisher goes on.
    read_gzipped_until(&mut conn, &mut response, ": ping\n\n").await;
    let mut publisher = chunked_publish(addr, ID).await;
    let first = chunk("{\"data\":\"Hello\"}\n");
    publisher.write_all(first.as_bytes()).await.unwrap();
    read_gzipped_until(&mut conn, &mut response, "id: 1\ndata: Hello\n\n").await;
    let rest = chunk("{\"data\":\"world\"}\n{\"close\":\"end\"}\n") + "0\r\n\r\n";
    publisher.write_all(rest.as_bytes()).await.unwrap();
    conn.read_to_end(&mut response).await.unwrap();
    let events = gzip_reader(&dechunked(&response)).finish().unwrap();
    assert_eq!(
        String::from_utf8(events).unwrap().replace(": ping\n\n", ""),
        "retry: 2000\n\nid: 1\ndata: Hello\n\nid: 2\ndata: world\n\n\
         id: closed\nevent: iq:end\ndata: {\"lastEventId\":2}\n\n"
    );
}

#[tokio::test]
async fn events_are_gzipped_only_for_a_client_that_accepts_gzip_and_unless_compression_is_off() {
    // A resume into a stream the server never held: iq:gone at once.
    let gone = "retry: 2000\n\nid: closed\nevent: iq:gone\ndata: {\"outcome\":\"unknown\"}\n\n";
    let answer = |addr, request: String| async move {
        let mut response = Vec::new();
        let mut conn = open(addr, &request).await;
        conn.read_to_end(&mut response).await.unwrap();
        let encoding =
            header(&String::from_utf8_lossy(&response), "content-encoding").map(str::to_owned);
        (encoding, dechunked(&response))
    };
    let addr = server(&[]).await;
    // The last lists them on two lines.
    for accepted in [
        "gzip",
        "deflate, GZIP;q=0.8, br",
        "br\r\nAccept-Encoding: gzip",
    ] {
        let (encoding, body) = answer(addr, subscribe_accepting(accepted, ID, Some("5"))).await;
        assert_eq!(encoding.as_deref(), Some("gzip"), "{accepted}");
        assert_eq!(gzip_reader(&body).finish().unwrap(), gone.as_bytes());
    }
    let off = server(&[("COMPRESSION", "0")]).await;
    for (addr, request) in [
        (addr, subscribe(ID, Some("5"))),
        (addr, subscribe_accepting("br, zstd", ID, Some("5"))),
        (
            addr,
            subscribe_accepting("gzip;q=0, identity", ID, Some("5")),
        ),
        (off, subscribe_accepting("gzip", ID, Some("5"))),
    ] {
        let (encoding, body) = answer(addr, request.clone()).await;
        assert_eq!(encoding, None, "{request}");
        assert_eq!(body, gone.as_bytes(), "{request}");
    }
}

#[tokio::test]
async fn answers_other_than_200_are_never_compressed_even_for_a_client_that_accepts_gzip() {
    let addr = server(&[("MAX_STREAMS", "1"), ("MAX_SUBSCRIBERS_PER_STREAM", "1")]).await;
    let mut subscriber = open(addr, &subscribe(ID, None)).await;
    read_until(&mut subscriber, "retry: ").await;
    let unauthorized = request(addr, "GET", &format!("/{ID}"), "Accept-Encoding: gzip\r\n").await;
    let one_too_many = send(addr, subscribe_accepting("gzip", ID, None)).await;
    let other = "http-layer-other-0001";
    let at_capacity = send(addr, subscribe_accepting("gzip", other, None)).await;
    for (answer, error) in [
        (unauthorized, "unauthorized"),
        (one_too_many, "too_many_subscribers"),
        (at_capacity, "unavailable"),
    ] {
        assert_eq!(header(&answer, "content-encoding"), None, "{answer}");
        assert_eq!(json(&answer), json!({"error": error}));
    }
}

#[tokio::test]
async fn events_are_gzipped_over_http2_too() {
    let addr = server(&[("HTTP2", "1")]).await;
    let (mut sender, connection) = h2(addr).await;
    tokio::spawn(connection);
    let mut request = h2_subscribe(ID);
    for (name, value) in [("accept-encoding", "gzip"), ("last-event-id", "5")] {
        request.headers_mut().insert(name, value.parse().unwrap());
    }
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.headers()["content-encoding"], "gzip");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let events = gzip_reader(&body).finish().unwrap();
    assert!(events.ends_with(b"event: iq:gone\ndata: {\"outcome\":\"unknown\"}\n\n"));
}

/// What a subscriber that accepts `encodings` is sent of a stream of 20 frames, to its end.
async fn sent_to_a_subscriber(addr: SocketAddr, id: &str, encodings: &str) -> Vec<u8> {
    let mut conn = open(addr, &subscribe_accepting(encodings, id, None)).await;
    // Its answer begins once it joined the stream.
    let mut response = vec![0; 1024];
    let read = conn.read(&mut response).await.unwrap();
    response.truncate(read);
    let frame = |n| format!("{{\"data\":\"token {n} of the same answer\"}}\n");
    let lines = (0..20).map(frame).collect::<String>() + "{\"close\":\"end\"}\n";
    let answer = send(addr, publish(id, &mint(Scope::Publish, id), "", &lines)).await;
    assert_eq!(status(&answer), "200");
    conn.read_to_end(&mut response).await.unwrap();
    dechunked(&response)
}

#[tokio::test]
async fn bytes_out_is_the_size_events_leave_with_gzipped_or_not() {
    let addr = server(&[("STATS_KEY", STATS_KEY)]).await;
    let out = || async {
        let totals = json(&operator(addr, "/stats").await)["apps"][0]["totals"].clone();
        (totals["framesOut"].clone(), totals["bytesOut"].clone())
    };
    // The retry field, 20 frames and the terminal event, each time.
    let gzipped = sent_to_a_subscriber(addr, "bytes-out-gzipped-01", "gzip").await;
    assert_eq!(out().await, (json!(22), json!(gzipped.len())));
    let plain = sent_to_a_subscriber(addr, "bytes-out-plain-0001", "identity").await;
    assert_eq!(out().await, (json!(44), json!(gzipped.len() + plain.len())));
    assert_eq!(gzip_reader(&gzipped).finish().unwrap().len(), plain.len());
    assert!(gzipped.len() * 2 < plain.len());
}

#[tokio::test]
async fn healthz_is_ok_then_draining_during_shutdown() {
    let server = start(&[("SHUTDOWN_GRACE_MS", "300")]).await;
    let ok = request(server.addr, "GET", "/healthz", "").await;
    assert_eq!(status(&ok), "200");
    assert_eq!(json(&ok), json!({"status": "ok"}));
    // HAProxy's health check, unless told otherwise.
    let haproxy = send(server.addr, "OPTIONS /healthz HTTP/1.0\r\n\r\n".to_owned()).await;
    assert_eq!(status(&haproxy), "200", "{haproxy}");
    // A waiting subscriber holds the shutdown in its grace period.
    let mut subscriber = open(server.addr, &subscribe(ID, None)).await;
    read_until(&mut subscriber, "retry: ").await;
    let (_, draining) = tokio::join!(
        server.shutdown(),
        request(server.addr, "GET", "/healthz", "")
    );
    assert_eq!(status(&draining), "503");
    assert_eq!(json(&draining), json!({"status": "draining"}));
}

#[tokio::test]
async fn shutdown_fails_running_streams_once_the_grace_period_ran_out() {
    let server = start(&[("SHUTDOWN_GRACE_MS", "500")]).await;
    send(
        server.addr,
        publish(ID, &mint(Scope::Publish, ID), "", "{\"data\":\"a\"}\n"),
    )
    .await;
    let mut subscriber = open(server.addr, &subscribe(ID, None)).await;
    read_until(&mut subscriber, "id: 1\n").await;
    let started = Instant::now();
    let fail = "event: iq:fail\ndata: {\"reason\":\"server_shutdown\",\"lastEventId\":1}\n\n";
    let failed_after = async {
        read_until(&mut subscriber, fail).await;
        started.elapsed()
    };
    let (_, elapsed) = tokio::join!(server.shutdown(), failed_after);
    assert!(elapsed >= Duration::from_millis(500), "{elapsed:?}");
}

#[tokio::test]
async fn one_connection_carries_several_requests() {
    let addr = server(&[]).await;
    let token = mint(Scope::Publish, ID);
    let mut conn = open(
        addr,
        &keep_open(publish(ID, &token, "", "{\"data\":\"a\"}\n")),
    )
    .await;
    assert_eq!(json(&read_until(&mut conn, "}").await)["lastEventId"], 1);
    conn.write_all(publish(ID, &token, "Last-Event-ID: 1\r\n", "{\"data\":\"b\"}\n").as_bytes())
        .await
        .unwrap();
    let mut second = String::new();
    conn.read_to_string(&mut second).await.unwrap();
    assert_eq!(json(&second)["lastEventId"], 2);
}

/// The `Authorization` header of the operator, with `STATS_KEY`.
fn operators_key() -> String {
    format!("Authorization: Bearer {STATS_KEY}\r\n")
}

async fn operator(addr: SocketAddr, target: &str) -> String {
    request(addr, "GET", target, &operators_key()).await
}

fn body(response: &str) -> &str {
    response.split_once("\r\n\r\n").unwrap().1
}

/// Every log line written on this thread while the guard lives, at every level, as JSON.
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn capture() -> (Arc<Mutex<Vec<u8>>>, tracing::subscriber::DefaultGuard) {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let writer = {
        let lines = lines.clone();
        move || Logs(lines.clone())
    };
    let subscriber = tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(writer)
        .finish();
    (lines, tracing::subscriber::set_default(subscriber))
}

/// The `auth_failed` lines: method, reason and path of each.
fn auth_failures(logs: &Mutex<Vec<u8>>) -> Vec<(String, String, String)> {
    let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
    let lines = text
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap());
    let failures = lines.filter(|line| line["message"] == "auth_failed");
    let field = |line: &serde_json::Value, key: &str| line[key].as_str().unwrap().to_owned();
    failures
        .map(|line| {
            (
                field(&line, "method"),
                field(&line, "reason"),
                field(&line, "path"),
            )
        })
        .collect()
}

#[tokio::test]
async fn stats_and_metrics_take_the_operators_key_and_nothing_else() {
    let (logs, _guard) = capture();
    let without = server(&[]).await;
    for method in ["GET", "POST"] {
        let response = request(without, method, "/stats", &operators_key()).await;
        assert_eq!(
            (status(&response), body(&response)),
            ("404", r#"{"error":"not_found"}"#)
        );
    }
    let addr = server(&[("STATS_KEY", STATS_KEY)]).await;
    let refused = [
        None,
        Some("Bearer wrong-key".to_owned()),
        Some(format!("Bearer {STATS_KEY}x")),
        Some("Basic ZGVtby1hcHA6aGVhbHRo".to_owned()),
        Some("Bearer".to_owned()),
        Some(format!("Bearer {}", mint(Scope::Subscribe, ID))),
    ];
    for path in ["/stats", "/metrics"] {
        for authorization in &refused {
            let headers = authorization
                .as_ref()
                .map(|a| format!("Authorization: {a}\r\n"));
            let response = request(addr, "GET", path, &headers.unwrap_or_default()).await;
            assert_eq!(status(&response), "401", "{authorization:?}");
            assert_eq!(header(&response, "www-authenticate"), Some("Bearer"));
            assert_eq!(body(&response), r#"{"error":"unauthorized"}"#);
        }
        // The query string never carries the key.
        let target = format!("{path}?token={STATS_KEY}&key={STATS_KEY}");
        let response = request(addr, "GET", &target, "").await;
        assert_eq!(status(&response), "401");
        for method in ["POST", "HEAD", "OPTIONS", "DELETE"] {
            let response = request(addr, method, path, &operators_key()).await;
            assert_eq!(
                (status(&response), header(&response, "allow")),
                ("405", Some("GET"))
            );
        }
    }
    let reasons = [
        "malformed",
        "bad_key",
        "bad_key",
        "malformed",
        "malformed",
        "bad_key",
        "malformed",
    ];
    let expected: Vec<_> = ["/stats", "/metrics"]
        .iter()
        .flat_map(|path| {
            reasons.map(|reason| ("GET".to_owned(), reason.to_owned(), path.to_string()))
        })
        .collect();
    assert_eq!(auth_failures(&logs), expected);

    let stats = operator(addr, "/stats").await;
    assert_eq!(
        (status(&stats), header(&stats, "content-type")),
        ("200", Some("application/json"))
    );
    let stats = json(&stats);
    let keys: Vec<&String> = stats.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["status", "at", "apps"]);
    assert_eq!(
        (&stats["status"], &stats["apps"]),
        (&json!("ok"), &json!([]))
    );
    let metrics = operator(addr, "/metrics").await;
    assert_eq!(
        (status(&metrics), header(&metrics, "content-type")),
        ("200", Some(METRICS_TYPE))
    );
    let status_only = "# HELP iqstream_status The status of the server, 1 for the one it has: ok, or draining while it shuts down.\n# TYPE iqstream_status gauge\niqstream_status{status=\"ok\"} 1\niqstream_status{status=\"draining\"} 0\n";
    assert_eq!(body(&metrics), status_only);
    assert!(!String::from_utf8_lossy(&logs.lock().unwrap()).contains(STATS_KEY));
}

#[tokio::test(start_paused = true)]
async fn metrics_give_what_stats_give_and_a_minute_later_the_peaks() {
    let addr = server(&[("STATS_KEY", STATS_KEY)]).await;
    let running = "stats-stream-open01";
    let answer = send(
        addr,
        publish(
            running,
            &mint(Scope::Publish, running),
            "",
            "{\"data\":\"x\"}\n",
        ),
    )
    .await;
    assert_eq!(status(&answer), "200");
    let lines = "{\"data\":\"abc\"}\n{\"data\":\"de\"}\n{\"close\":\"end\"}\n";
    let answer = send(addr, publish(ID, &mint(Scope::Publish, ID), "", lines)).await;
    assert_eq!(status(&answer), "200");
    let stats = json(&operator(addr, "/stats").await);
    let app = &stats["apps"][0];
    let metrics = body(&operator(addr, "/metrics").await).to_owned();
    let line = |name: &str, labels: &str, value: &serde_json::Value| {
        format!("\n{name}{{app=\"demo-app\"{labels}}} {value}\n")
    };
    for (name, field) in [
        ("iqstream_streams", &app["now"]["streams"]),
        ("iqstream_memory_bytes", &app["now"]["bytes"]),
        ("iqstream_streams_opened_total", &app["totals"]["streams"]),
        ("iqstream_frames_in_total", &app["totals"]["frames"]),
        ("iqstream_bytes_in_total", &app["totals"]["bytesIn"]),
    ] {
        assert!(
            metrics.contains(&line(name, "", field)),
            "{name} in {metrics}"
        );
    }
    assert!(metrics.contains(&line(
        "iqstream_streams_closed_total",
        ",reason=\"end\"",
        &json!(1)
    )));
    assert_eq!(
        (&app["totals"]["streams"], &app["totals"]["frames"]),
        (&json!(2), &json!(3))
    );
    assert!(!metrics.contains("iqstream_peak_"));
    next_minute(addr).await;
    let metrics = body(&operator(addr, "/metrics").await).to_owned();
    assert!(
        metrics.contains("\niqstream_peak_streams{app=\"demo-app\"} 2\n"),
        "{metrics}"
    );
}

#[tokio::test]
async fn stats_name_the_apps_the_query_asks_for() {
    let addr = server(&[("STATS_KEY", STATS_KEY)]).await;
    let answer = send(addr, publish(ID, &mint(Scope::Publish, ID), "", "")).await;
    assert_eq!(status(&answer), "200");
    let named = |target: &'static str| async move {
        let stats = json(&operator(addr, target).await);
        let apps = stats["apps"].as_array().unwrap().iter();
        apps.map(|app| app["app"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(named("/stats").await, ["demo-app"]);
    assert_eq!(named("/stats?").await, ["demo-app"]);
    assert_eq!(
        named("/stats?app=demo-app&app=unknown&app=demo-app").await,
        ["demo-app"]
    );
    assert_eq!(named("/stats?app=demo%2Dapp").await, ["demo-app"]);
    assert!(named("/stats?app=").await.is_empty());
    assert!(named("/stats?app=demo-app,unknown").await.is_empty());
}

#[tokio::test]
async fn metrics_cover_every_app_whatever_app_parameters_ask() {
    let addr = server(&[("STATS_KEY", STATS_KEY)]).await;
    let answer = send(addr, publish(ID, &mint(Scope::Publish, ID), "", "")).await;
    assert_eq!(status(&answer), "200");
    for target in ["/metrics?app=unknown", "/metrics?app="] {
        let metrics = operator(addr, target).await;
        assert!(
            body(&metrics).contains("\niqstream_streams{app=\"demo-app\"} 1\n"),
            "{target}: {metrics}"
        );
    }
}

/// A token the server cannot verify says nothing reliable about its app: nothing counts.
#[tokio::test]
async fn a_request_refused_before_a_valid_token_counts_for_no_app() {
    let addr = server(&[("STATS_KEY", STATS_KEY)]).await;
    let answer = send(addr, publish(ID, "not-a-token", "", "")).await;
    assert_eq!(status(&answer), "401");
    assert_eq!(json(&operator(addr, "/stats").await)["apps"], json!([]));
}

#[tokio::test]
async fn stats_answer_while_the_server_drains() {
    let server = start(&[("STATS_KEY", STATS_KEY)]).await;
    server.shutdown().await;
    let stats = operator(server.addr, "/stats").await;
    assert_eq!(
        (status(&stats), &json(&stats)["status"]),
        ("200", &json!("draining"))
    );
    let metrics = operator(server.addr, "/metrics").await;
    assert!(body(&metrics).contains("iqstream_status{status=\"draining\"} 1\n"));
}

#[tokio::test]
async fn stats_answer_over_http2_too() {
    let addr = server(&[("STATS_KEY", STATS_KEY), ("HTTP2", "1")]).await;
    let io = TokioIo::new(TcpStream::connect(addr).await.unwrap());
    let (mut sender, connection) = http2::handshake(TokioExecutor::new(), io).await.unwrap();
    tokio::spawn(connection);
    let request = hyper::Request::get("http://localhost/stats")
        .header("authorization", format!("Bearer {STATS_KEY}"))
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(
        (response.status().as_u16(), response.version()),
        (200, hyper::Version::HTTP_2)
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let stats: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(stats["status"], "ok");
}

/// Advances paused time to half a second into the next minute of the wall clock, as the server
/// reads it.
async fn next_minute(addr: SocketAddr) {
    let stats = json(&operator(addr, "/stats").await);
    let at = stats["at"].as_str().unwrap();
    let into = at[17..19].parse::<u64>().unwrap() * 1000 + at[20..23].parse::<u64>().unwrap();
    tokio::time::advance(Duration::from_millis(60_500 - into)).await;
}

#[tokio::test(start_paused = true)]
async fn healthz_gives_an_app_its_entry_in_stats_with_its_health_key() {
    let addr = server(&[("STATS_KEY", STATS_KEY)]).await;
    let monitoring = health_credentials("demo-app", SECRET);
    let fresh = request(addr, "GET", "/healthz", &monitoring).await;
    assert_eq!(status(&fresh), "200");
    let fresh = json(&fresh);
    assert_eq!(
        (&fresh["app"], &fresh["streams"], &fresh["since"]),
        (&json!("demo-app"), &json!(0), &json!(null))
    );
    assert_eq!(
        (&fresh["totals"]["streams"], &fresh["peaks"]),
        (&json!(0), &json!([]))
    );
    let lines = "{\"data\":\"abc\"}\n{\"close\":\"end\"}\n";
    send(addr, publish(ID, &mint(Scope::Publish, ID), "", lines)).await;
    let running = "healthz-stream-open01";
    let token = mint(Scope::Publish, running);
    send(addr, publish(running, &token, "", "{\"data\":\"x\"}\n")).await;
    // The app's first minute closes with a peak, and no other between the reads compared.
    next_minute(addr).await;
    let health = request(addr, "GET", "/healthz", &monitoring).await;
    assert_eq!(
        (status(&health), header(&health, "content-type")),
        ("200", Some("application/json"))
    );
    let health = json(&health);
    let keys: Vec<&String> = health.as_object().unwrap().keys().collect();
    let counters = ["streams", "subscribers", "bytes", "largestStreamBytes"];
    let rest = ["since", "totals", "peaks"];
    assert_eq!(keys, [&["status", "app"][..], &counters, &rest].concat());
    assert_eq!(
        (&health["status"], &health["totals"]["frames"]),
        (&json!("ok"), &json!(2))
    );
    assert_eq!(health["peaks"].as_array().unwrap().len(), 1);
    let stats = json(&operator(addr, "/stats").await);
    let entry = &stats["apps"][0];
    for counter in counters {
        assert_eq!(health[counter], entry["now"][counter], "{counter}");
    }
    for field in rest {
        assert_eq!(health[field], entry[field], "{field}");
    }
}

#[tokio::test]
async fn healthz_takes_an_apps_health_key_and_nothing_else() {
    let (logs, _guard) = capture();
    let addr = server(&[("STATS_KEY", STATS_KEY)]).await;
    let plain = request(addr, "GET", "/healthz", "").await;
    assert_eq!(
        (status(&plain), body(&plain)),
        ("200", r#"{"status":"ok"}"#)
    );
    let lowercase = health_credentials("demo-app", SECRET).replace("Basic", "basic");
    let granted = request(addr, "GET", "/healthz", &lowercase).await;
    assert_eq!(json(&granted)["app"], "demo-app");
    let refused = [
        (health_credentials("demo-app", STATS_KEY), "bad_key"),
        (health_credentials("other-app", SECRET), "unknown_app"),
        (basic(&format!("demo-app:{SECRET}")), "malformed"),
        (
            format!("Authorization: Bearer {STATS_KEY}\r\n"),
            "malformed",
        ),
        (
            format!("Authorization: Bearer {}\r\n", mint(Scope::Subscribe, ID)),
            "malformed",
        ),
        ("Authorization: Basic\r\n".to_owned(), "malformed"),
    ];
    for (authorization, _) in &refused {
        let response = request(addr, "GET", "/healthz", authorization).await;
        assert_eq!(status(&response), "401", "{authorization}");
        let challenge = r#"Basic realm="iq-stream", charset="UTF-8""#;
        assert_eq!(header(&response, "www-authenticate"), Some(challenge));
        assert_eq!(body(&response), r#"{"error":"unauthorized"}"#);
    }
    let failure = |reason: &str| ("GET".to_owned(), reason.to_owned(), "/healthz".to_owned());
    let expected: Vec<_> = refused.iter().map(|(_, reason)| failure(reason)).collect();
    assert_eq!(auth_failures(&logs), expected);
    let logged = String::from_utf8_lossy(&logs.lock().unwrap()).into_owned();
    assert!(!logged.contains(SECRET) && !logged.contains(&health_key(SECRET)));
}

#[tokio::test]
async fn a_secret_shaped_like_a_health_key_is_still_refused_as_one() {
    let secret = health_key(SECRET);
    let addr = server(&[("APP_SECRET", secret.as_str())]).await;
    let monitoring = health_credentials("demo-app", &secret);
    let granted = request(addr, "GET", "/healthz", &monitoring).await;
    assert_eq!(json(&granted)["app"], "demo-app");
    let with_secret = basic(&format!("demo-app:{secret}"));
    let refused = request(addr, "GET", "/healthz", &with_secret).await;
    assert_eq!(
        (status(&refused), body(&refused)),
        ("401", r#"{"error":"unauthorized"}"#)
    );
}

#[tokio::test]
async fn a_draining_server_says_so_whatever_the_healthz_request_carries() {
    let (logs, _guard) = capture();
    let server = start(&[]).await;
    server.shutdown().await;
    let requests = [
        String::new(),
        health_credentials("demo-app", SECRET),
        basic("demo-app:wrong"),
    ];
    for authorization in requests {
        let response = request(server.addr, "GET", "/healthz", &authorization).await;
        assert_eq!(
            (status(&response), body(&response)),
            ("503", r#"{"status":"draining"}"#)
        );
    }
    assert!(auth_failures(&logs).is_empty());
}

#[tokio::test]
async fn tokens_are_never_logged_even_at_trace_level() {
    let (logs, _guard) = capture();
    let addr = server(&[]).await;
    let publication = mint(Scope::Publish, ID);
    let subscription = mint(Scope::Subscribe, ID);
    let elsewhere = mint(Scope::Subscribe, "http-layer-elsewhere-1");
    let answer = send(addr, publish(ID, &publication, "", "{\"close\":\"end\"}\n")).await;
    assert_eq!(status(&answer), "200");
    for (token, expected) in [
        (&subscription, "200"),
        (&elsewhere, "403"),
        (&publication, "401"),
    ] {
        let answer = request(addr, "GET", &format!("/{ID}?token={token}"), "").await;
        assert_eq!(status(&answer), expected);
    }
    let logged = String::from_utf8_lossy(&logs.lock().unwrap()).into_owned();
    assert!(logged.contains("auth_failed"), "nothing was captured");
    for token in [&publication, &subscription, &elsewhere] {
        let (claims, signature) = token.split_once('.').unwrap();
        assert!(
            !logged.contains(claims) && !logged.contains(signature),
            "{token} in {logged}"
        );
    }
}
