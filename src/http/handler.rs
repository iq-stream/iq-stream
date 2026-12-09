//! The hook that decides how each stream request is served, for a program that runs the server.

use std::io;

use async_trait::async_trait;
use hyper::header::{HeaderMap, HeaderValue};
use hyper::{Method, Uri};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::stream::{Answer, Ending, NewStream, OwnLimits, Registry};

/// Decides how each authorized publish and subscription is served, and what `/stats` adds.
#[async_trait]
pub trait Handler: Send + Sync + 'static {
    /// How `request` is served. The server then serves it under `request.limits` and
    /// `request.creates`, which this method may change.
    async fn stream(&self, engine: &Registry, request: &mut StreamRequest<'_>) -> Outcome;

    /// Whether the server takes traffic yet: until then `/healthz` answers
    /// `503 {"status":"starting"}`.
    fn ready(&self) -> bool {
        true
    }

    /// What `GET /stats` answers, given this server's own stats and the request's `uri`.
    async fn stats(&self, own: serde_json::Value, _uri: &Uri) -> serde_json::Value {
        own
    }

    /// A stream ended as `ending`, and its frames were dropped. It must not block.
    fn released(&self, _app_key: &str, _id: &str, _ending: Ending) {}
}

/// A publish (`POST`) or a subscription (`GET`) whose token the server verified, before it is
/// served.
pub struct StreamRequest<'a> {
    pub method: &'a Method,
    pub uri: &'a Uri,
    pub headers: &'a HeaderMap,
    pub app_key: &'a str,
    pub id: &'a str,
    /// The limits it is served under: the app's own at first.
    pub limits: OwnLimits,
    /// The stream it opens when the engine holds none; `None` for a continuation or a resume.
    pub creates: Option<NewStream>,
}

/// How a stream request is served.
pub enum Outcome {
    /// As a server without a handler serves it, from what the engine holds then.
    Serve,
    /// As for a stream that ended as `Ending`.
    Ended(Ending),
    /// With this answer, as it is; a publish's answer closes its connection.
    Answer(Answer),
    /// `503 unavailable`, counted in the app's stats, as when the server is short; its
    /// connection closes.
    Unavailable,
    /// `429 app_limit`, counted in the app's stats, as when the app is at its limits.
    AppLimit,
    /// `302` to this location, for a subscription, with its CORS headers; a publish is answered
    /// as `Unavailable`.
    Redirect(HeaderValue),
    /// On its own connection, by the handover, for an HTTP/1.1 request the server read itself;
    /// any other is answered as `Unavailable`.
    Handover(Box<dyn Handover>),
}

/// Serves a request on its connection.
#[async_trait]
pub trait Handover: Send {
    /// `reader` gives what the client sent after the request's head. `Err` only while nothing was
    /// written: the server then answers as `Outcome::Unavailable` and closes.
    async fn take(
        self: Box<Self>,
        reader: &mut (dyn AsyncRead + Unpin + Send),
        writer: &mut (dyn AsyncWrite + Unpin + Send),
    ) -> io::Result<()>;
}
