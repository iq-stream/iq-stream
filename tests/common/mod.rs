//! Helpers shared by the end-to-end tests: a server on a free local port, tokens, and raw
//! HTTP/1.1 requests whose exact bytes the tests control.
#![allow(dead_code)]

pub mod pebble;

use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use hmac::{Hmac, KeyInit, Mac};
use iq_stream::auth::{Scope, token};
use iq_stream::{Config, Server};
use sha2::Sha256;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const SECRET: &str = "test-app-secret-0123456789abcdef0123";
pub const STATS_KEY: &str = "operator-stats-key-0123456789abcdef0123";

/// A port nothing listens on, for a server to take. Ports must be positive, so the system picks
/// one first and lets it go. It may pick the same one again before the server took it, so the
/// tests of one run are never given a port twice.
pub fn free_port() -> String {
    static GIVEN: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());
    loop {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        if GIVEN.lock().unwrap().insert(port) {
            return port.to_string();
        }
    }
}

pub async fn start(settings: &[(&str, &str)]) -> Server {
    Server::start(config(settings)).await.unwrap()
}

/// The settings of a server with the single app `demo-app` on a free local port, and `settings`
/// on top.
pub fn config(settings: &[(&str, &str)]) -> Config {
    let port = free_port();
    // A test machine busy with the other tests must not make the server refuse streams: the tests
    // of the lag check set their own limit.
    let env: HashMap<String, String> = [
        ("APP_KEY", "demo-app"),
        ("APP_SECRET", SECRET),
        ("HOST", "127.0.0.1"),
        ("PORT", port.as_str()),
        ("MAX_LOOP_LAG_MS", "60000"),
    ]
    .iter()
    .chain(settings)
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    Config::from_env(&env).unwrap()
}

/// A server with the single app `demo-app`, and `settings` on top.
pub async fn server(settings: &[(&str, &str)]) -> SocketAddr {
    start(settings).await.addr
}

pub fn mint(scope: Scope, stream: &str) -> String {
    let exp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 600;
    token::mint(scope, "demo-app", SECRET.as_bytes(), stream, exp)
}

/// Sends a raw request and reads the whole response.
pub async fn send(addr: SocketAddr, request: String) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    String::from_utf8_lossy(&response).into_owned()
}

pub fn subscribe(id: &str, resume: Option<&str>) -> String {
    let resume = resume
        .map(|r| format!("Last-Event-ID: {r}\r\n"))
        .unwrap_or_default();
    let token = mint(Scope::Subscribe, id);
    format!("GET /{id}?token={token} HTTP/1.1\r\nHost: x\r\n{resume}Connection: close\r\n\r\n")
}

pub fn publish(id: &str, token: &str, headers: &str, body: &str) -> String {
    format!(
        "POST /{id} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\nContent-Type: application/x-ndjson\r\n\
         {headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// HMAC-SHA256 of `healthz` under the secret, base64url without padding, as the README shows.
pub fn health_key(secret: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(b"healthz");
    URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
}

pub fn basic(credentials: &str) -> String {
    format!("Authorization: Basic {}\r\n", STANDARD.encode(credentials))
}

/// The `Authorization` header of an app's monitoring: its key and health key.
pub fn health_credentials(app: &str, secret: &str) -> String {
    basic(&format!("{app}:{}", health_key(secret)))
}

/// The JSON body at the end of a response.
pub fn json(response: &str) -> serde_json::Value {
    serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap()).unwrap()
}
