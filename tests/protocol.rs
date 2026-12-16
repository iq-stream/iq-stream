//! The protocol end to end, over real HTTP/1.1 connections (see docs/transport-protocol.md).

mod common;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::*;
use iq_stream::auth::{Scope, token};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

#[tokio::test]
async fn subscriber_first_then_publisher() {
    let addr = server(&[]).await;
    let id = "Q2hhdC1zdHJlYW0tMDAwMQ";
    let subscriber = tokio::spawn(send(addr, subscribe(id, None)));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let body = "{\"event\":\"token\",\"data\":\"Hello\"}\n{\"data\":\"two\\nlines\"}\n{\"close\":\"end\"}\n";
    let answer = send(addr, publish(id, &mint(Scope::Publish, id), "", body)).await;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert_eq!(
        json(&answer),
        serde_json::json!({"stream": id, "lastEventId": 2, "closed": true, "outcome": "end"})
    );
    let events = subscriber.await.unwrap();
    assert!(events.starts_with("HTTP/1.1 200"), "{events}");
    assert!(events.contains("content-type: text/event-stream"));
    assert!(events.contains("retry: 2000\n\n"));
    assert!(events.contains("id: 1\nevent: token\ndata: Hello\n\n"));
    assert!(events.contains("id: 2\ndata: two\ndata: lines\n\n"));
    assert!(events.contains("id: closed\nevent: iq:end\ndata: {\"lastEventId\":2}\n\n"));
}

#[tokio::test]
async fn resumes_and_answers_after_the_end() {
    let addr = server(&[]).await;
    let id = "resume-stream-000001";
    let pub_token = mint(Scope::Publish, id);
    let frames = "{\"data\":\"a\"}\n{\"data\":\"b\"}\n{\"data\":\"c\"}\n";
    let answer = send(addr, publish(id, &pub_token, "", frames)).await;
    assert_eq!(json(&answer)["closed"], false);

    // A reconnect after frame 2 gets frame 3, then the live ones.
    let subscriber = tokio::spawn(send(addr, subscribe(id, Some("2"))));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let answer = send(
        addr,
        publish(
            id,
            &pub_token,
            "Last-Event-ID: 3\r\n",
            "{\"data\":\"d\"}\n{\"close\":\"end\"}\n",
        ),
    )
    .await;
    assert_eq!(json(&answer)["lastEventId"], 4);
    let events = subscriber.await.unwrap();
    assert!(!events.contains("id: 2\n"));
    assert!(events.contains("id: 3\ndata: c\n\n") && events.contains("id: 4\ndata: d\n\n"));
    assert!(events.contains("event: iq:end"));

    // After the end: the terminal event to who has every frame, iq:gone to who does not.
    let after = send(addr, subscribe(id, Some("closed"))).await;
    assert!(after.starts_with("HTTP/1.1 204"), "{after}");
    assert!(
        send(addr, subscribe(id, Some("4")))
            .await
            .contains("event: iq:end\ndata: {\"lastEventId\":4}")
    );
    assert!(
        send(addr, subscribe(id, Some("1")))
            .await
            .contains("data: {\"outcome\":\"end\",\"lastEventId\":4}")
    );
    assert!(
        send(addr, subscribe(id, Some("9")))
            .await
            .contains("data: {\"outcome\":\"unknown\"}")
    );
    assert!(
        send(addr, subscribe("never-published-01", Some("5")))
            .await
            .contains("data: {\"outcome\":\"unknown\"}")
    );
    let late = send(addr, publish(id, &pub_token, "", "{\"data\":\"e\"}\n")).await;
    assert!(late.starts_with("HTTP/1.1 409"));
    assert_eq!(
        json(&late),
        serde_json::json!({"error": "stream_closed", "outcome": "end"})
    );
}

#[tokio::test]
async fn refuses_what_it_must() {
    let addr = server(&[]).await;
    let id = "refusals-stream-0001";
    let status = |r: &str| r[9..12].to_owned();
    let no_token = format!("GET /{id} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    assert_eq!(status(&send(addr, no_token).await), "401");
    let other = mint(Scope::Subscribe, "another-stream-0001");
    let wrong = format!("GET /{id}?token={other} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    assert_eq!(status(&send(addr, wrong).await), "403");
    let sub = mint(Scope::Subscribe, id);
    assert_eq!(status(&send(addr, publish(id, &sub, "", "")).await), "401");
    let pub_token = mint(Scope::Publish, id);
    let text = publish(id, &pub_token, "", "x").replace("application/x-ndjson", "text/plain");
    assert_eq!(status(&send(addr, text).await), "415");
    let invalid = send(
        addr,
        publish(id, &pub_token, "", "{\"data\":\"ok\"}\n\n{\"data\":1}\n"),
    )
    .await;
    assert_eq!(status(&invalid), "400");
    assert_eq!(json(&invalid)["line"], 3);
    let unknown = send(
        addr,
        publish(
            "unknown-stream-0001",
            &mint(Scope::Publish, "unknown-stream-0001"),
            "Last-Event-ID: 5\r\n",
            "",
        ),
    )
    .await;
    assert_eq!(json(&unknown)["error"], "stream_unknown");
    assert_eq!(
        status(
            &send(
                addr,
                "GET /nope HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".into()
            )
            .await
        ),
        "404"
    );
}

/// A subscription to `id` with `token` in its query.
fn subscription(id: &str, token: &str) -> String {
    format!("GET /{id}?token={token} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
}

#[tokio::test]
async fn a_pub_token_never_authorizes_a_subscription() {
    let addr = server(&[]).await;
    let id = "pub-token-stream-0001";
    let answer = send(addr, subscription(id, &mint(Scope::Publish, id))).await;
    assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
}

#[tokio::test]
async fn claims_altered_under_a_genuine_signature_are_unauthorized_never_forbidden() {
    let addr = server(&[]).await;
    let (id, other) = ("genuine-stream-00001", "altered-stream-00001");
    let (genuine, altered) = (mint(Scope::Subscribe, id), mint(Scope::Subscribe, other));
    let (_, signature) = genuine.split_once('.').unwrap();
    let (claims, _) = altered.split_once('.').unwrap();
    let forged = format!("{claims}.{signature}");
    for stream in [id, other] {
        let answer = send(addr, subscription(stream, &forged)).await;
        assert!(answer.starts_with("HTTP/1.1 401"), "{stream}: {answer}");
    }
}

#[tokio::test]
async fn a_token_expiring_further_ahead_than_max_token_ttl_s_is_refused() {
    let addr = server(&[("MAX_TOKEN_TTL_S", "60")]).await;
    let id = "far-expiry-stream-01";
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let expiring_in = |seconds| {
        let exp = now.as_secs() + seconds;
        token::mint(Scope::Publish, "demo-app", SECRET.as_bytes(), id, exp)
    };
    let at_the_limit = send(addr, publish(id, &expiring_in(60), "", "")).await;
    assert!(at_the_limit.starts_with("HTTP/1.1 200"), "{at_the_limit}");
    let further = send(addr, publish(id, &expiring_in(65), "", "")).await;
    assert!(further.starts_with("HTTP/1.1 401"), "{further}");
}

#[tokio::test]
async fn the_bearer_scheme_is_matched_without_regard_to_case() {
    let addr = server(&[]).await;
    let id = "bearer-case-stream-01";
    let lowercase = publish(id, &mint(Scope::Publish, id), "", "").replace("Bearer", "bearer");
    let answer = send(addr, lowercase).await;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
}

#[tokio::test]
async fn batches_events_that_come_close_together() {
    let addr = server(&[("FLUSH_INTERVAL_MS", "300")]).await;
    let id = "batched-stream-00001";
    let subscriber = tokio::spawn(send(addr, subscribe(id, None)));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut publisher = TcpStream::connect(addr).await.unwrap();
    let head = publish(
        id,
        &mint(Scope::Publish, id),
        "Transfer-Encoding: chunked\r\n",
        "",
    );
    let head = head.replace("Content-Length: 0\r\n", "");
    publisher.write_all(head.as_bytes()).await.unwrap();
    for (line, pause) in [
        ("{\"data\":\"1\"}\n", 50),
        ("{\"data\":\"2\"}\n", 50),
        ("{\"data\":\"3\"}\n", 500),
    ] {
        publisher
            .write_all(format!("{:x}\r\n{line}\r\n", line.len()).as_bytes())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(pause)).await;
    }
    publisher
        .write_all(b"10\r\n{\"close\":\"end\"}\n\r\n0\r\n\r\n")
        .await
        .unwrap();
    let events = subscriber.await.unwrap();
    // The first token leaves at once; the two that follow within the interval leave together.
    let body = events.split("\r\n\r\n").nth(1).unwrap();
    let chunks: Vec<&str> = body.split("\r\n").skip(1).step_by(2).collect();
    assert!(
        chunks
            .iter()
            .any(|c| c.contains("id: 1\n") && !c.contains("id: 2\n")),
        "{chunks:?}"
    );
    assert!(
        chunks
            .iter()
            .any(|c| c.contains("id: 2\n") && c.contains("id: 3\n")),
        "{chunks:?}"
    );
    assert!(events.contains("event: iq:end"));
}

#[tokio::test]
async fn a_stream_without_publisher_times_out() {
    let addr = server(&[("PENDING_TIMEOUT_MS", "500")]).await;
    let events = send(addr, subscribe("lonely-stream-00001", None)).await;
    assert!(
        events
            .contains("event: iq:fail\ndata: {\"reason\":\"publisher_timeout\",\"lastEventId\":0}"),
        "{events}"
    );
}
