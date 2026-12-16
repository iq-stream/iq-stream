//! HTTPS, HTTP/2 over ALPN and in cleartext, and certificate reloading, over real connections.

mod common;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::client::conn::{http1, http2};
use hyper::{Request, Response, StatusCode, Version};
use hyper_util::rt::{TokioExecutor, TokioIo};
use iq_stream::auth::Scope;
use iq_stream::{Config, Server};
use rcgen::{CertifiedKey, KeyPair};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::crypto::aws_lc_rs::kx_group::{X25519, X25519MLKEM768};
use tokio_rustls::rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::version::TLS12;
use tokio_rustls::rustls::{
    ClientConfig, ClientConnection, DEFAULT_VERSIONS, HandshakeKind, NamedGroup, ProtocolVersion,
    RootCertStore, StreamOwned, SupportedProtocolVersion,
};

type Pair = CertifiedKey<KeyPair>;

/// A self-signed certificate for `localhost`, and its key.
fn pair() -> Pair {
    rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap()
}

/// A self-signed certificate for `localhost` whose key is the kind `algorithm` signs with.
fn pair_with(algorithm: &'static rcgen::SignatureAlgorithm) -> Pair {
    let params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
    let signing_key = KeyPair::generate_for(algorithm).unwrap();
    let cert = params.self_signed(&signing_key).unwrap();
    CertifiedKey { cert, signing_key }
}

/// A certificate and a key in a directory of the test's own, removed when dropped.
struct Files {
    dir: PathBuf,
    cert: String,
    key: String,
}

impl Files {
    fn new(test: &str, cert: &Pair, key: &Pair) -> Files {
        let dir = std::env::temp_dir().join(format!("iq-tls-{}-{test}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = |name: &str| dir.join(name).to_str().unwrap().to_owned();
        let files = Files {
            cert: path("cert.pem"),
            key: path("key.pem"),
            dir,
        };
        files.write(cert, key);
        files
    }

    /// Replaces the certificate with `cert`'s, and the key with `key`'s.
    fn write(&self, cert: &Pair, key: &Pair) {
        std::fs::write(&self.cert, cert.cert.pem()).unwrap();
        std::fs::write(&self.key, key.signing_key.serialize_pem()).unwrap();
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn https(files: &Files, settings: &[(&str, &str)]) -> SocketAddr {
    let tls = [
        ("TLS_CERT_FILE", files.cert.as_str()),
        ("TLS_KEY_FILE", files.key.as_str()),
    ];
    server(&[&tls[..], settings].concat()).await
}

fn env(settings: &[(&str, &str)]) -> HashMap<String, String> {
    [
        ("APP_KEY", "demo-app"),
        ("APP_SECRET", SECRET),
        ("HOST", "127.0.0.1"),
    ]
    .iter()
    .chain(settings)
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect()
}

async fn startup_error(settings: &[(&str, &str)]) -> String {
    let config = Config::from_env(&env(settings)).unwrap();
    Server::start(config)
        .await
        .err()
        .expect("the server does not start")
}

/// A TLS connection to `addr` that trusts the certificates of `trusted` and offers `alpn`.
async fn tls(addr: SocketAddr, trusted: &[&Pair], alpn: &[&str]) -> TlsStream<TcpStream> {
    let groups = aws_lc_rs::DEFAULT_KX_GROUPS;
    tls_offering(groups, DEFAULT_VERSIONS, addr, trusted, alpn).await
}

/// The same, from a client that offers the key exchanges `groups`, the one it prefers first, and
/// the TLS versions `versions`.
async fn tls_offering(
    groups: &[&'static dyn SupportedKxGroup],
    versions: &[&'static SupportedProtocolVersion],
    addr: SocketAddr,
    trusted: &[&Pair],
    alpn: &[&str],
) -> TlsStream<TcpStream> {
    let mut roots = RootCertStore::empty();
    for pair in trusted {
        roots.add(pair.cert.der().clone()).unwrap();
    }
    let provider = CryptoProvider {
        kx_groups: groups.to_vec(),
        ..aws_lc_rs::default_provider()
    };
    let mut config = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|p| p.as_bytes().to_vec()).collect();
    let tcp = TcpStream::connect(addr).await.unwrap();
    TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap()
}

/// The key exchange the server agrees on with a client that offers `groups`.
async fn key_exchange(
    addr: SocketAddr,
    trusted: &Pair,
    groups: &[&'static dyn SupportedKxGroup],
) -> NamedGroup {
    let connection = tls_offering(groups, DEFAULT_VERSIONS, addr, &[trusted], &[]).await;
    let agreed = connection.get_ref().1.negotiated_key_exchange_group();
    agreed.unwrap().name()
}

/// The TLS version the server agrees on with a client that offers `versions`.
async fn tls_version(
    addr: SocketAddr,
    trusted: &Pair,
    versions: &[&'static SupportedProtocolVersion],
) -> ProtocolVersion {
    let groups = aws_lc_rs::DEFAULT_KX_GROUPS;
    let connection = tls_offering(groups, versions, addr, &[trusted], &[]).await;
    connection.get_ref().1.protocol_version().unwrap()
}

/// The certificate a new handshake gets.
async fn presented(addr: SocketAddr, trusted: &[&Pair]) -> CertificateDer<'static> {
    tls(addr, trusted, &[])
        .await
        .get_ref()
        .1
        .peer_certificates()
        .unwrap()[0]
        .clone()
}

async fn until_presented(addr: SocketAddr, pair: &Pair, trusted: &[&Pair]) {
    let reloaded = async {
        while presented(addr, trusted).await != *pair.cert.der() {
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(5), reloaded)
        .await
        .expect("new handshakes get the new certificate within 5 s");
}

fn hangup() {
    // SAFETY: kill only sends a signal; the servers' SIGHUP handlers are installed by then.
    unsafe { libc::kill(libc::getpid(), libc::SIGHUP) };
}

fn get(uri: &str) -> Request<String> {
    Request::get(uri).body(String::new()).unwrap()
}

fn subscription(id: &str) -> Request<String> {
    get(&format!(
        "https://localhost/{id}?token={}",
        mint(Scope::Subscribe, id)
    ))
}

fn publication(id: &str, body: &str) -> Request<String> {
    Request::post(format!("https://localhost/{id}"))
        .header(
            "authorization",
            format!("Bearer {}", mint(Scope::Publish, id)),
        )
        .header("content-type", "application/x-ndjson")
        .body(body.to_owned())
        .unwrap()
}

async fn text(response: Response<Incoming>) -> String {
    String::from_utf8(
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap()
}

async fn body_json(response: Response<Incoming>) -> serde_json::Value {
    serde_json::from_str(&text(response).await).unwrap()
}

#[tokio::test]
async fn https_serves_http1() {
    let pair = pair();
    let files = Files::new("http1", &pair, &pair);
    let addr = https(&files, &[]).await;
    let (mut sender, connection) = http1::handshake(TokioIo::new(tls(addr, &[&pair], &[]).await))
        .await
        .unwrap();
    tokio::spawn(connection);
    let id = "https-stream-000001";
    let answer = sender
        .send_request(publication(id, "{\"data\":\"a\"}\n{\"close\":\"end\"}\n"))
        .await
        .unwrap();
    assert_eq!(
        (answer.status(), answer.version()),
        (StatusCode::OK, Version::HTTP_11)
    );
    assert_eq!(
        body_json(answer).await,
        json!({"stream": id, "lastEventId": 1, "closed": true, "outcome": "end"})
    );
}

#[tokio::test]
async fn the_key_exchange_is_post_quantum_for_a_client_that_prefers_it_and_classical_otherwise() {
    let pair = pair();
    let files = Files::new("key-exchange", &pair, &pair);
    let addr = https(&files, &[]).await;
    assert_eq!(
        key_exchange(addr, &pair, &[X25519MLKEM768, X25519]).await,
        NamedGroup::X25519MLKEM768
    );
    assert_eq!(
        key_exchange(addr, &pair, &[X25519]).await,
        NamedGroup::X25519
    );
}

#[tokio::test]
async fn a_client_limited_to_tls_1_2_is_served_and_the_others_get_tls_1_3() {
    let pair = pair();
    let files = Files::new("tls-versions", &pair, &pair);
    let addr = https(&files, &[]).await;
    assert_eq!(
        tls_version(addr, &pair, &[&TLS12]).await,
        ProtocolVersion::TLSv1_2
    );
    assert_eq!(
        tls_version(addr, &pair, DEFAULT_VERSIONS).await,
        ProtocolVersion::TLSv1_3
    );
}

/// What `/healthz` answers a client of `config` over a new connection, and the client's side of
/// its TLS session. The request goes as early data when the session it resumes allows that.
fn healthz_with_early_data(
    addr: SocketAddr,
    config: Arc<ClientConfig>,
) -> (String, ClientConnection) {
    let request = b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    let localhost = ServerName::try_from("localhost").unwrap();
    let mut session = ClientConnection::new(config, localhost).unwrap();
    let sent_early = session
        .early_data()
        .map(|mut early| early.write_all(request).unwrap())
        .is_some();
    let tcp = std::net::TcpStream::connect(addr).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut stream = StreamOwned::new(session, tcp);
    if !sent_early {
        stream.write_all(request).unwrap();
    }
    let mut answer = Vec::new();
    let _ = stream.read_to_end(&mut answer);
    (String::from_utf8_lossy(&answer).into_owned(), stream.conn)
}

#[tokio::test]
async fn a_reconnecting_client_resumes_its_tls_session_without_early_data() {
    let pair = pair();
    let files = Files::new("resumption", &pair, &pair);
    let addr = https(&files, &[]).await;
    let mut roots = RootCertStore::empty();
    roots.add(pair.cert.der().clone()).unwrap();
    let mut config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.enable_early_data = true;
    let config = Arc::new(config);
    let reconnected = tokio::task::spawn_blocking(move || {
        healthz_with_early_data(addr, config.clone());
        healthz_with_early_data(addr, config)
    });
    let (answer, session) = reconnected.await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert_eq!(session.handshake_kind(), Some(HandshakeKind::Resumed));
    assert!(!session.is_early_data_accepted(), "0-RTT data was accepted");
}

#[tokio::test(start_paused = true)]
async fn a_tls_handshake_that_never_finishes_is_dropped_after_10_seconds() {
    let pair = pair();
    let files = Files::new("handshake-timeout", &pair, &pair);
    let addr = https(&files, &[]).await;
    let start = tokio::time::Instant::now();
    let mut silent = TcpStream::connect(addr).await.unwrap();
    // Half a ClientHello, as a client that stalls mid-handshake sends.
    let mut stalled = TcpStream::connect(addr).await.unwrap();
    stalled
        .write_all(&[0x16, 0x03, 0x01, 0x02, 0x00, 0x01])
        .await
        .unwrap();
    for conn in [&mut silent, &mut stalled] {
        let mut rest = Vec::new();
        let read = timeout(Duration::from_secs(11), conn.read_to_end(&mut rest)).await;
        assert!(read.is_ok(), "the connection is still open after 11 s");
    }
    assert!(start.elapsed() >= Duration::from_secs(10));
}

#[tokio::test]
async fn certificates_with_rsa_ecdsa_and_ed25519_keys_are_served() {
    let kinds = [
        ("rsa", &rcgen::PKCS_RSA_SHA256),
        ("ecdsa-p256", &rcgen::PKCS_ECDSA_P256_SHA256),
        ("ecdsa-p384", &rcgen::PKCS_ECDSA_P384_SHA384),
        ("ed25519", &rcgen::PKCS_ED25519),
    ];
    for (kind, algorithm) in kinds {
        let pair = pair_with(algorithm);
        let files = Files::new(kind, &pair, &pair);
        let addr = https(&files, &[]).await;
        assert_eq!(presented(addr, &[&pair]).await, *pair.cert.der(), "{kind}");
    }
}

/// Redis over TLS leaves the choice of the TLS engine to the library, which can make it only
/// while a single one is built in: with a second, which a dependency's feature can bring, it panics.
#[test]
fn a_single_tls_engine_is_built_in() {
    let _ = ClientConfig::builder();
}

#[tokio::test]
async fn the_plain_port_serves_the_streams_of_the_https_port() {
    let pair = pair();
    let files = Files::new("plain-port", &pair, &pair);
    let plain_port = free_port();
    let addr = https(&files, &[("PLAIN_PORT", &plain_port)]).await;
    let plain_addr: SocketAddr = format!("127.0.0.1:{plain_port}").parse().unwrap();
    let (mut sender, connection) = http1::handshake(TokioIo::new(tls(addr, &[&pair], &[]).await))
        .await
        .unwrap();
    tokio::spawn(connection);
    let id = "plain-port-stream-01";
    let events = sender.send_request(subscription(id)).await.unwrap();
    assert_eq!(events.status(), StatusCode::OK);
    let token = mint(Scope::Publish, id);
    let body = "{\"data\":\"hello\"}\n{\"close\":\"end\"}\n";
    let answer = send(plain_addr, publish(id, &token, "", body)).await;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    let events = text(events).await;
    assert!(events.contains("id: 1\ndata: hello\n\n"), "{events}");
    assert!(
        events.ends_with("event: iq:end\ndata: {\"lastEventId\":1}\n\n"),
        "{events}"
    );
}

#[tokio::test]
async fn without_http2_alpn_offers_only_http1() {
    let pair = pair();
    let files = Files::new("no-http2", &pair, &pair);
    let addr = https(&files, &[]).await;
    let connection = tls(addr, &[&pair], &["h2", "http/1.1"]).await;
    assert_eq!(
        connection.get_ref().1.alpn_protocol(),
        Some(&b"http/1.1"[..])
    );
}

#[tokio::test]
async fn http2_over_tls_carries_a_subscription_and_a_publish() {
    let pair = pair();
    let files = Files::new("http2", &pair, &pair);
    let addr = https(&files, &[("HTTP2", "1")]).await;
    let connection = tls(addr, &[&pair], &["h2", "http/1.1"]).await;
    assert_eq!(connection.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
    let (mut sender, connection) = http2::handshake(TokioExecutor::new(), TokioIo::new(connection))
        .await
        .unwrap();
    tokio::spawn(connection);
    // Both requests share one connection; the subscription is answered before the publish.
    let id = "http2-stream-000001";
    let events = sender.send_request(subscription(id)).await.unwrap();
    assert_eq!(
        (events.status(), events.version()),
        (StatusCode::OK, Version::HTTP_2)
    );
    let body =
        "{\"event\":\"token\",\"data\":\"Hello\"}\n{\"data\":\"world\"}\n{\"close\":\"end\"}\n";
    let answer = sender.send_request(publication(id, body)).await.unwrap();
    assert_eq!(
        (answer.status(), answer.version()),
        (StatusCode::OK, Version::HTTP_2)
    );
    assert_eq!(
        body_json(answer).await,
        json!({"stream": id, "lastEventId": 2, "closed": true, "outcome": "end"})
    );
    let events = text(events).await;
    assert!(events.starts_with("retry: 2000\n\n"), "{events}");
    assert!(
        events.contains("id: 1\nevent: token\ndata: Hello\n\nid: 2\ndata: world\n\n"),
        "{events}"
    );
    assert!(
        events.ends_with("event: iq:end\ndata: {\"lastEventId\":2}\n\n"),
        "{events}"
    );
}

#[tokio::test]
async fn cleartext_http2_with_prior_knowledge_next_to_http1() {
    let addr = server(&[("HTTP2", "1")]).await;
    let io = TokioIo::new(TcpStream::connect(addr).await.unwrap());
    let (mut sender, connection) = http2::handshake(TokioExecutor::new(), io).await.unwrap();
    tokio::spawn(connection);
    let health = sender
        .send_request(get("http://localhost/healthz"))
        .await
        .unwrap();
    assert_eq!(
        (health.status(), health.version()),
        (StatusCode::OK, Version::HTTP_2)
    );
    let http1 = send(
        addr,
        "GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".into(),
    )
    .await;
    assert!(http1.starts_with("HTTP/1.1 200"), "{http1}");
}

#[tokio::test]
async fn without_http2_cleartext_http2_is_refused() {
    let addr = server(&[]).await;
    let io = TokioIo::new(TcpStream::connect(addr).await.unwrap());
    let (mut sender, connection) = http2::handshake(TokioExecutor::new(), io).await.unwrap();
    tokio::spawn(connection);
    assert!(
        sender
            .send_request(get("http://localhost/healthz"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_missing_certificate_file_stops_startup() {
    let pair = pair();
    let files = Files::new("missing-cert", &pair, &pair);
    let error = startup_error(&[
        ("TLS_CERT_FILE", "/nonexistent/cert.pem"),
        ("TLS_KEY_FILE", &files.key),
    ])
    .await;
    assert!(error.contains("TLS_CERT_FILE"), "{error}");
}

#[tokio::test]
async fn a_certificate_file_without_a_certificate_stops_startup() {
    let pair = pair();
    let files = Files::new("empty-cert", &pair, &pair);
    std::fs::write(&files.cert, "").unwrap();
    let error =
        startup_error(&[("TLS_CERT_FILE", &files.cert), ("TLS_KEY_FILE", &files.key)]).await;
    assert!(error.contains("TLS_CERT_FILE"), "{error}");
}

#[tokio::test]
async fn a_key_that_does_not_match_the_certificate_stops_startup() {
    let files = Files::new("mismatched", &pair(), &pair());
    let error =
        startup_error(&[("TLS_CERT_FILE", &files.cert), ("TLS_KEY_FILE", &files.key)]).await;
    assert!(error.contains("TLS_KEY_FILE"), "{error}");
}

#[test]
fn half_a_tls_pair_is_refused() {
    let error = Config::from_env(&env(&[("TLS_CERT_FILE", "/etc/iq/cert.pem")])).unwrap_err();
    assert!(error.contains("TLS_KEY_FILE"), "{error}");
    let error = Config::from_env(&env(&[("TLS_KEY_FILE", "/etc/iq/key.pem")])).unwrap_err();
    assert!(error.contains("TLS_CERT_FILE"), "{error}");
}

#[tokio::test]
async fn sighup_loads_a_renewed_pair() {
    let (old, new) = (pair(), pair());
    let files = Files::new("renewed", &old, &old);
    let addr = https(&files, &[]).await;
    assert_eq!(presented(addr, &[&old, &new]).await, *old.cert.der());
    files.write(&new, &new);
    hangup();
    until_presented(addr, &new, &[&old, &new]).await;
}

#[tokio::test(start_paused = true)]
async fn renewed_files_are_taken_within_a_minute_without_sighup() {
    let (old, new) = (pair(), pair());
    let files = Files::new("renewed-unsignalled", &old, &old);
    let addr = https(&files, &[]).await;
    assert_eq!(presented(addr, &[&old, &new]).await, *old.cert.der());
    files.write(&new, &new);
    sleep(Duration::from_secs(61)).await;
    assert_eq!(presented(addr, &[&old, &new]).await, *new.cert.der());
}

#[tokio::test]
async fn a_new_key_next_to_the_old_certificate_keeps_the_old_pair() {
    let (old, new) = (pair(), pair());
    let files = Files::new("half-renewed", &old, &old);
    let addr = https(&files, &[]).await;
    assert_eq!(presented(addr, &[&old, &new]).await, *old.cert.der());
    // Halfway through a renewal: the key is replaced, the certificate not yet.
    files.write(&old, &new);
    hangup();
    sleep(Duration::from_millis(500)).await;
    assert_eq!(presented(addr, &[&old, &new]).await, *old.cert.der());
    // Once the certificate follows, the new pair is taken.
    files.write(&new, &new);
    hangup();
    until_presented(addr, &new, &[&old, &new]).await;
}

/// A certificate for `localhost` valid from midnight UTC of one date to midnight of another.
fn dated(not_before: (i32, u8, u8), not_after: (i32, u8, u8)) -> Pair {
    let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
    params.not_before = rcgen::date_time_ymd(not_before.0, not_before.1, not_before.2);
    params.not_after = rcgen::date_time_ymd(not_after.0, not_after.1, not_after.2);
    let signing_key = KeyPair::generate().unwrap();
    let cert = params.self_signed(&signing_key).unwrap();
    CertifiedKey { cert, signing_key }
}

/// What the operator gets for `path` over a new HTTPS connection.
async fn operator(addr: SocketAddr, trusted: &[&Pair], path: &str) -> String {
    let io = TokioIo::new(tls(addr, trusted, &[]).await);
    let (mut sender, connection) = http1::handshake(io).await.unwrap();
    tokio::spawn(connection);
    let request = Request::get(format!("https://localhost{path}"))
        .header("authorization", format!("Bearer {STATS_KEY}"))
        .body(String::new())
        .unwrap();
    text(sender.send_request(request).await.unwrap()).await
}

// Dates far from today's, so that both certificates stay valid for the handshakes, in both of
// the forms DER dates take (UTCTime until 2049, then GeneralizedTime).
#[tokio::test]
async fn stats_give_the_certificates_dates_and_follow_a_renewal() {
    let (old, new) = (
        dated((2025, 1, 1), (2090, 1, 1)),
        dated((2025, 6, 1), (2095, 3, 1)),
    );
    let files = Files::new("stats-dates", &old, &old);
    let settings = [("STATS_KEY", STATS_KEY)];
    let addr = https(&files, &settings).await;
    let trusted = [&old, &new];
    let stats: serde_json::Value =
        serde_json::from_str(&operator(addr, &trusted, "/stats").await).unwrap();
    let dates =
        json!({"notBefore": "2025-01-01T00:00:00.000Z", "notAfter": "2090-01-01T00:00:00.000Z"});
    assert_eq!(stats["certificate"], dates);
    files.write(&new, &new);
    hangup();
    until_presented(addr, &new, &trusted).await;
    let stats: serde_json::Value =
        serde_json::from_str(&operator(addr, &trusted, "/stats").await).unwrap();
    assert_eq!(stats["certificate"]["notAfter"], "2095-03-01T00:00:00.000Z");
    let metrics = operator(addr, &trusted, "/metrics").await;
    assert!(
        metrics.contains("\niqstream_certificate_not_after_timestamp_seconds 3949776000\n"),
        "{metrics}"
    );
}
