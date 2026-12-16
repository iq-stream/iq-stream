//! The network: TCP, optional TLS, and HTTP/1.1 or HTTP/2, one task per connection on whichever
//! worker thread is free. HTTP/1.1 publishes are read by the server itself (see `http1`), every
//! other request by hyper.

#[cfg(feature = "acme")]
mod acme;
mod handler;
mod http1;
mod routes;
mod stats;
mod tls;

pub use handler::{CertificateStore, Handler, Handover, Outcome, StreamRequest};

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use hyper::service::service_fn;
use hyper::{Method, Version};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::Notify;
use tokio::time::{Instant, timeout};

use crate::auth::Apps;
use crate::config::Config;
#[cfg(feature = "acme")]
use crate::config::Tls;
use crate::stream::Registry;

/// Connections the kernel queues before they are accepted. Subscribers reconnect together after a
/// network blip or a deploy, and the default of 128 would drop some of them.
const BACKLOG: u32 = 4096;
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// A connection with nothing in flight is closed gracefully 30 to 60 seconds after its last request
/// ended, and dropped if it is still open as long again later.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
/// An HTTP/2 connection that sends no request, data or ping answer for this long is pinged, and
/// closed unless it answers within `SEND_TIMEOUT_MS`, never less than this. With its socket full,
/// only its streams end then, and the idle close drops the connection.
const KEEP_ALIVE: Duration = Duration::from_secs(20);

#[derive(Clone)]
pub(crate) struct State {
    registry: Arc<Registry>,
    apps: Arc<Apps>,
    cors_origins: Vec<String>,
    /// Whether events are gzipped for the clients that accept it.
    compression: bool,
    /// The SHA-256 of `STATS_KEY`: without it, `/stats` and `/metrics` are no route.
    stats_key: Option<[u8; 32]>,
    /// The certificate HTTPS answers with, whose dates `/stats` and `/metrics` give.
    certificate: Option<Arc<tls::Certificate>>,
    /// What decides how its stream requests are served, when not the server alone.
    handler: Option<Arc<dyn Handler>>,
}

impl State {
    /// Whether the server reads the heads of HTTP/1.1 subscriptions itself, so that they can be
    /// handed over.
    fn reads_subscriptions(&self) -> bool {
        self.handler.is_some()
    }
}

/// A running server.
pub struct Server {
    pub addr: SocketAddr,
    state: Arc<State>,
    builder: auto::Builder<TokioExecutor>,
    /// With `ACME_DOMAIN`, the certificate an authority issues.
    issued: Option<Arc<tls::Certificate>>,
}

impl Server {
    /// Connects to the app store, binds its ports and starts accepting connections.
    pub async fn start(config: Config) -> Result<Server, String> {
        Self::launch(config, None).await
    }

    /// Like `start`, with `handler` deciding how stream requests are served.
    pub async fn start_with(config: Config, handler: Arc<dyn Handler>) -> Result<Server, String> {
        Self::launch(config, Some(handler)).await
    }

    async fn launch(config: Config, handler: Option<Arc<dyn Handler>>) -> Result<Server, String> {
        let apps = Apps::connect(&config.apps).await?;
        let (tls, certificate) = config
            .tls
            .as_ref()
            .map(|tls| tls::acceptor(tls, config.http2))
            .transpose()?
            .unzip();
        let listener = listen(&config.host, config.port).await?;
        let plain_listener = match config.plain_port {
            Some(port) => Some(listen(&config.host, port).await?),
            None => None,
        };
        let addr = listener.local_addr().map_err(|e| e.to_string())?;
        let registry = config.registry;
        tracing::info!(
            message = "listening",
            address = %addr,
            tls = tls.is_some(),
            plain_port = config.plain_port,
            http2 = config.http2,
            compression = config.compression,
            workers = config.workers,
            flush_interval_ms = registry.flush_interval.map_or(0, |i| i.as_millis() as u64),
            max_total_bytes = registry.max_total_bytes,
        );
        let mut builder = auto::Builder::new(TokioExecutor::new());
        // hyper serves one HTTP/1.1 request and closes, so that the next publish on the
        // connection is never read by hyper (see `http1`).
        builder.http1().timer(TokioTimer::new()).keep_alive(false);
        builder
            .http2()
            .timer(TokioTimer::new())
            .keep_alive_interval(KEEP_ALIVE)
            .keep_alive_timeout(registry.send_timeout.max(KEEP_ALIVE));
        let builder = if config.http2 {
            builder
        } else {
            builder.http1_only()
        };
        let registry = Registry::with_handler(registry, handler.clone());
        registry.start();
        let state = Arc::new(State {
            registry,
            apps: Arc::new(apps),
            cors_origins: config.cors_origins,
            compression: config.compression,
            stats_key: config.stats_key.map(|key| Sha256::digest(key).into()),
            certificate,
            handler,
        });
        #[cfg(feature = "acme")]
        let (tls, issued) = match (config.tls, tls, &state.certificate) {
            (Some(Tls::Acme(acme)), Some(tls), Some(certificate)) => {
                let store = acme::certificate_store(&acme, state.handler.as_deref())?;
                acme::serve_kept(&acme, &*store, certificate).await?;
                let renewed = acme::keep_renewed(acme, store.clone(), certificate.clone());
                tokio::spawn(renewed);
                (Some(tls.answering(store)), Some(certificate.clone()))
            }
            (_, tls, _) => (tls, None),
        };
        #[cfg(not(feature = "acme"))]
        let issued = None;
        if let Some(plain_listener) = plain_listener {
            tokio::spawn(accept(plain_listener, None, builder.clone(), state.clone()));
        }
        tokio::spawn(accept(listener, tls, builder.clone(), state.clone()));
        Ok(Server {
            addr,
            state,
            builder,
            issued,
        })
    }

    /// Waits until the server holds a certificate that has not expired. Not at all when its
    /// certificate comes from files, or when it has no TLS.
    pub async fn certified(&self) {
        if let Some(certificate) = &self.issued {
            certificate.unexpired().await;
        }
    }

    /// Also serves the connections `listener` accepts, in plain HTTP, with `handler` in place of
    /// the one the server started with.
    pub fn listen(&self, listener: TcpListener, handler: Arc<dyn Handler>) {
        let state = Arc::new(State {
            handler: Some(handler),
            ..(*self.state).clone()
        });
        tokio::spawn(accept(listener, None, self.builder.clone(), state));
    }

    /// Refuses new streams, gives the running ones `SHUTDOWN_GRACE_MS` to finish, then fails the
    /// rest with `server_shutdown`.
    pub async fn shutdown(&self) {
        self.state.registry.drain().await;
    }
}

/// Listens on the first of `host`'s addresses that can be bound.
async fn listen(host: &str, port: u16) -> Result<TcpListener, String> {
    let cannot_listen = |error: io::Error| format!("cannot listen on {host}:{port}: {error}");
    let mut last = io::Error::new(io::ErrorKind::AddrNotAvailable, "no address");
    for addr in tokio::net::lookup_host((host, port))
        .await
        .map_err(cannot_listen)?
    {
        match bind(addr) {
            Ok(listener) => return Ok(listener),
            Err(error) => last = error,
        }
    }
    Err(cannot_listen(last))
}

fn bind(addr: SocketAddr) -> io::Result<TcpListener> {
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    socket.listen(BACKLOG)
}

async fn accept(
    listener: TcpListener,
    tls: Option<tls::Acceptor>,
    builder: auto::Builder<TokioExecutor>,
    state: Arc<State>,
) {
    loop {
        let tcp = match listener.accept().await {
            Ok((tcp, _)) => tcp,
            Err(error) => {
                // Most likely out of file descriptors: let some connections close first.
                tracing::warn!(message = "accept_failed", %error);
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        // Tokens are tiny writes: they must not wait for Nagle's algorithm.
        let _ = tcp.set_nodelay(true);
        let (tls, builder, state) = (tls.clone(), builder.clone(), state.clone());
        tokio::spawn(async move {
            let Some(acceptor) = tls else {
                return serve(tcp, false, builder, state).await;
            };
            match timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                Ok(Ok(stream)) => {
                    let protocol = stream.get_ref().1.alpn_protocol();
                    // An authority's check of the domain is over with its handshake (RFC 8737).
                    if protocol == Some(tls::ACME_TLS) {
                        return;
                    }
                    let h2 = protocol == Some(b"h2");
                    serve(stream, h2, builder, state).await;
                }
                Ok(Err(error)) => tracing::debug!(message = "tls_handshake_failed", %error),
                Err(_) => tracing::debug!(message = "tls_handshake_failed", error = "timed out"),
            }
        });
    }
}

/// Serves a connection: its HTTP/1.1 publishes itself, then everything else through hyper. An
/// HTTP/2 connection, chosen with TLS, goes to hyper at once; one with prior knowledge goes there
/// from its first bytes.
async fn serve<I>(io: I, h2: bool, builder: auto::Builder<TokioExecutor>, state: Arc<State>)
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    if h2 {
        return serve_hyper(io, builder, state, None).await;
    }
    match http1::serve(io, &state).await {
        http1::Served::Closed => {}
        http1::Served::Hyper(io, subscribing) => {
            serve_hyper(io, builder, state, subscribing).await;
        }
    }
}

/// Serves a connection through hyper until it closes, the engine cuts it because the server let
/// go of its subscriber, or it stays idle past [`IDLE_TIMEOUT`]. `subscribing` is its first
/// request's route, when the server read that request's head itself.
async fn serve_hyper<I>(
    io: I,
    builder: auto::Builder<TokioExecutor>,
    state: Arc<State>,
    subscribing: Option<Box<routes::Subscribing>>,
) where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let requests = Arc::new(Requests::default());
    let subscribing = Arc::new(parking_lot::Mutex::new(subscribing));
    let service = service_fn({
        let requests = requests.clone();
        move |request: hyper::Request<_>| {
            let (state, open) = (state.clone(), Open::new(&requests));
            let subscribing = subscribing.lock().take().map(|subscribing| *subscribing);
            // An HTTP/2 connection carries other requests: only an HTTP/1 one is cut with its own.
            let cut = match request.version() {
                Version::HTTP_2 => Arc::default(),
                _ => requests.cut.clone(),
            };
            // hyper leaves out the body of an answer to `HEAD` over HTTP/1, not over HTTP/2.
            let bodiless = request.method() == Method::HEAD && request.version() == Version::HTTP_2;
            async move {
                let mut response = routes::handle(request, &state, &cut, subscribing).await;
                if bodiless {
                    *response.body_mut() = routes::Body::Left(Default::default());
                }
                Ok::<_, Infallible>(response.map(|body| Counted { body, _open: open }))
            }
        }
    });
    let connection = builder.serve_connection(TokioIo::new(io), service);
    tokio::pin!(connection);
    let mut idle = tokio::time::interval_at(Instant::now() + IDLE_TIMEOUT, IDLE_TIMEOUT);
    let (mut ended, mut closing) = (0, false);
    let result = loop {
        tokio::select! {
            result = connection.as_mut() => break result,
            () = requests.cut.notified() => return,
            _ = idle.tick() => {
                let now_ended = requests.ended.load(Relaxed);
                if requests.open.load(Relaxed) == 0 && now_ended == ended {
                    if closing {
                        break Ok(());
                    }
                    closing = true;
                    connection.as_mut().graceful_shutdown();
                }
                ended = now_ended;
            }
        }
    };
    if let Err(error) = result {
        tracing::debug!(message = "connection_error", %error);
    }
}

/// A connection's requests: those in flight, how many have ended, and the signal that cuts it.
#[derive(Default)]
struct Requests {
    open: AtomicUsize,
    ended: AtomicU64,
    cut: Arc<Notify>,
}

/// A request in flight, from its arrival until its response is sent or given up.
struct Open(Arc<Requests>);

impl Open {
    fn new(requests: &Arc<Requests>) -> Self {
        requests.open.fetch_add(1, Relaxed);
        Self(requests.clone())
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.0.open.fetch_sub(1, Relaxed);
        self.0.ended.fetch_add(1, Relaxed);
    }
}

/// A response body that keeps its request in flight while it is sent.
struct Counted {
    body: routes::Body,
    _open: Open,
}

impl Body for Counted {
    type Data = Bytes;
    type Error = <routes::Body as Body>::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        Pin::new(&mut self.get_mut().body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}
