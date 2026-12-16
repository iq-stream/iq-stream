//! The routes: `POST /:id` publishes, `GET /:id` subscribes, `OPTIONS /:id` is a browser's
//! preflight, `GET /healthz` says whether the server takes traffic (and gives an app its stats,
//! with its health key), with `STATS_KEY`, `GET /stats` and `GET /metrics` give the operator
//! every app's stats, and `GET /` says what the server is.

use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Either, Full};
use hyper::body::Incoming;
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, Uri};
use tokio::sync::Notify;

use super::handler::{Handover, Outcome, StreamRequest};
use super::{State, stats};
use crate::auth::{Denied, Grant, Scope};
use crate::stream::{
    Answer, Found, NewStream, PublishSession, SubscriberBody, Subscription, parse_event_id,
    resume_point,
};

pub(super) type Body = Either<Full<Bytes>, SubscriberBody>;

/// What the body of a publish gives at each read.
pub(super) enum Next {
    /// Bytes of the body: everything that had arrived, for a body the server reads itself.
    Data(Bytes),
    End,
    /// The publisher left mid-body, or broke its framing.
    Broken,
}

/// The body of a publish, read by hyper or by the server itself (see `http1`).
pub(super) trait PublishBody {
    fn next(&mut self) -> impl Future<Output = Next> + Send;
}

/// A body hyper reads: one chunk at a time.
struct Frames(Incoming);

impl PublishBody for Frames {
    async fn next(&mut self) -> Next {
        loop {
            match self.0.frame().await {
                None => return Next::End,
                Some(Err(_)) => return Next::Broken,
                // Trailers carry no frames.
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        return Next::Data(data);
                    }
                }
            }
        }
    }
}

/// Why a publish is not attached to its stream here.
pub(super) enum Unopened {
    /// Answered before any of its body is read: its connection closes, since the body is left
    /// unread.
    Answer(Answer),
    /// Its handler serves it on its connection.
    Handover(Box<HandedOver>),
}

impl From<Answer> for Unopened {
    fn from(answer: Answer) -> Self {
        Unopened::Answer(answer)
    }
}

/// A subscription before its connection is served: answered at once, served here, redirected or
/// handed over.
pub(super) enum Subscribing {
    Answer(Answer),
    /// `204`: the subscriber already received the stream's terminal event.
    NoContent,
    Here {
        grant: Grant,
        last_event_id: u64,
        found: Found,
    },
    /// `302` to this location.
    Redirect(HeaderValue),
    Handover(HandedOver),
}

/// A request its handler serves on its connection, and the grant its refusal is counted under
/// when it cannot be handed over.
pub(super) struct HandedOver {
    pub(super) handover: Box<dyn Handover>,
    pub(super) grant: Grant,
}

impl HandedOver {
    /// `503 unavailable`, counted in the app's stats: the request cannot be handed over, or its
    /// handover failed.
    pub(super) fn unavailable(&self, state: &State) -> Answer {
        let grant = &self.grant;
        state.registry.unavailable(&grant.app_key, &grant.limits)
    }
}

/// How a stream request is served.
enum Handled {
    /// From what the table holds, or with the answer this gives.
    Found(Found),
    Redirect(HeaderValue),
    Handover(Box<dyn Handover>),
}

/// Answers a request. `cut` closes its connection, should the server let its subscriber go.
/// `subscribing` is how the server already decided to serve the subscription, when it read the
/// request's head itself (see `http1`).
pub(super) async fn handle(
    request: Request<Incoming>,
    state: &State,
    cut: &Arc<Notify>,
    subscribing: Option<Subscribing>,
) -> Response<Body> {
    let path = request.uri().path();
    if path == "/healthz" {
        return health(&request, state).await;
    }
    if matches!(path, "/stats" | "/metrics")
        && let Some(key) = &state.stats_key
    {
        return stats::answer(&request, state, key).await;
    }
    if path == "/" {
        return about(request.method());
    }
    let Some(id) = stream_id(path) else {
        return json(Answer::error(404, "not_found"));
    };
    let id = id.to_owned();
    match *request.method() {
        Method::POST => publish(request, state, &id).await,
        Method::GET => subscribe(request, state, &id, cut, subscribing).await,
        Method::OPTIONS => preflight(&request, state),
        _ => {
            let allow = HeaderValue::from_static("GET, POST, OPTIONS");
            with(
                json(Answer::error(405, "method_not_allowed")),
                header::ALLOW,
                allow,
            )
        }
    }
}

/// Whether the server takes traffic and, with an app's key and health key as Basic credentials,
/// that app's stats. Any `Authorization` header asks for them, so wrong credentials never get the
/// plain check; a draining server says so whatever the request carries.
async fn health(request: &Request<Incoming>, state: &State) -> Response<Body> {
    // OPTIONS too: HAProxy's health check sends it unless told otherwise.
    if !matches!(
        *request.method(),
        Method::GET | Method::HEAD | Method::OPTIONS
    ) {
        let allow = HeaderValue::from_static("GET, HEAD, OPTIONS");
        return with(
            json(Answer::error(405, "method_not_allowed")),
            header::ALLOW,
            allow,
        );
    }
    let starting = state
        .handler
        .as_ref()
        .is_some_and(|handler| !handler.ready());
    if starting {
        return json(Answer::json(
            503,
            serde_json::json!({ "status": "starting" }),
        ));
    }
    let draining = state.registry.is_draining();
    let authorization = request.headers().get(header::AUTHORIZATION);
    let Some(authorization) = authorization.filter(|_| !draining) else {
        return health_check(draining);
    };
    let authorization = authorization.to_str().unwrap_or_default();
    let app = match state.apps.verify_health_key(authorization).await {
        Ok(Ok(app)) => app,
        Ok(Err(reason)) => {
            let method = request.method().as_str();
            tracing::info!(message = "auth_failed", method, reason, path = "/healthz");
            let challenge = HeaderValue::from_static(r#"Basic realm="iq-stream", charset="UTF-8""#);
            let refused = json(Answer::error(401, "unauthorized"));
            return with(refused, header::WWW_AUTHENTICATE, challenge);
        }
        Err(_) => return json(Answer::error(503, "unavailable")),
    };
    let stats = state.registry.stats(Some(std::slice::from_ref(&app)));
    // The server began draining while the app was looked up.
    if stats.draining {
        return health_check(true);
    }
    json(Answer::json(200, stats.health_json(&app)))
}

/// The server's name and its routes. The same for everyone: nothing about the apps, the streams
/// or the host, so `/stats` and `/metrics` stay unlisted even when `STATS_KEY` turns them on.
fn about(method: &Method) -> Response<Body> {
    if method != Method::GET {
        let allow = HeaderValue::from_static("GET");
        return with(
            json(Answer::error(405, "method_not_allowed")),
            header::ALLOW,
            allow,
        );
    }
    let about = serde_json::json!({
        "name": "IQ-Stream Server",
        "claim": "Stream LLM tokens. Nothing else. Better than anything else.",
        "routes": {
            "POST /:id": "Publish frames as NDJSON",
            "GET /:id": "Subscribe over Server-Sent Events",
            "GET /healthz": "Health check",
        },
    });
    json(Answer::json(200, about))
}

/// What a load balancer reads.
fn health_check(draining: bool) -> Response<Body> {
    json(match draining {
        false => Answer::json(200, serde_json::json!({ "status": "ok" })),
        true => Answer::json(503, serde_json::json!({ "status": "draining" })),
    })
}

async fn publish(request: Request<Incoming>, state: &State, id: &str) -> Response<Body> {
    let (head, body) = request.into_parts();
    match open_publish(state, &head.uri, &head.headers, id).await {
        Ok(session) => json(relay_publish(session, &mut Frames(body)).await),
        Err(Unopened::Answer(answer)) => json(answer),
        // Only a publish the server reads itself can be handed over (see `http1`).
        Err(Unopened::Handover(handed)) => json(handed.unavailable(state)),
    }
}

/// Attaches a publish to its stream, or says why it is not attached here.
pub(super) async fn open_publish(
    state: &State,
    uri: &Uri,
    headers: &HeaderMap,
    id: &str,
) -> Result<PublishSession, Unopened> {
    // Tokens in URLs end up in proxy logs, so a query token never authorizes a publish.
    let token = if query(uri, "token").is_some() {
        None
    } else {
        bearer(headers)
    };
    let mut grant = authorize(state, token, Scope::Publish, id)
        .await
        .map_err(Answer::closing)?;
    let media_type = text(headers, header::CONTENT_TYPE)
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    if media_type != "application/x-ndjson" {
        return Err(Answer::error(415, "unsupported_media_type")
            .closing()
            .into());
    }
    // A publish that continues a stream sends the lastEventId of its last answer.
    let continues_from = match headers.get("last-event-id") {
        None => None,
        Some(value) => match value.to_str().ok().and_then(parse_event_id) {
            Some(id) => Some(id),
            None => return Err(Answer::error(400, "invalid_last_event_id").closing().into()),
        },
    };
    let creates = continues_from.is_none().then_some(NewStream::Open);
    let found = match handled(state, Method::POST, uri, headers, &mut grant, id, creates).await {
        Handled::Found(found) => found,
        // The server never redirects a publish.
        Handled::Redirect(_) => {
            Found::Refused(state.registry.unavailable(&grant.app_key, &grant.limits))
        }
        Handled::Handover(handover) => {
            let handed = HandedOver { handover, grant };
            return Err(Unopened::Handover(Box::new(handed)));
        }
    };
    Ok(state.registry.publish_to(found, continues_from)?)
}

/// How a stream request is served: from what the table holds, or as its handler says. The limits
/// the handler leaves are the grant's from then on, for everything that follows, its counted
/// refusals included.
async fn handled(
    state: &State,
    method: Method,
    uri: &Uri,
    headers: &HeaderMap,
    grant: &mut Grant,
    id: &str,
    mut creates: Option<NewStream>,
) -> Handled {
    let registry = &state.registry;
    let outcome = match &state.handler {
        None => Outcome::Serve,
        Some(handler) => {
            let mut request = StreamRequest {
                method: &method,
                uri,
                headers,
                app_key: &grant.app_key,
                id,
                limits: grant.limits,
                creates,
            };
            let outcome = handler.stream(registry, &mut request).await;
            creates = request.creates;
            grant.limits = request.limits;
            outcome
        }
    };
    let (app_key, own) = (&grant.app_key, &grant.limits);
    let found = match outcome {
        Outcome::Serve => registry.find_or_create(app_key, own, id, creates.map(Into::into)),
        Outcome::Ended(ending) => Found::Note(ending),
        Outcome::Answer(answer) => Found::Refused(answer),
        Outcome::Unavailable => Found::Refused(registry.unavailable(app_key, own)),
        Outcome::AppLimit => registry.app_full(app_key, own),
        Outcome::Redirect(location) => return Handled::Redirect(location),
        Outcome::Handover(handover) => return Handled::Handover(handover),
    };
    Handled::Found(found)
}

/// Feeds the body to its stream until it ends, and gives the publish's answer.
pub(super) async fn relay_publish(
    mut session: PublishSession,
    body: &mut impl PublishBody,
) -> Answer {
    let closed = session.closed_signal();
    loop {
        tokio::select! {
            _ = closed.notified() => return session.closed_answer(),
            next = tokio::time::timeout(session.read_timeout(), body.next()) => match next {
                Err(_) => return session.read_timed_out(),
                Ok(Next::End) => return session.finish(),
                Ok(Next::Data(data)) => {
                    if let Some(answer) = session.push(&data) {
                        return answer;
                    }
                }
                // The stream stays open for a new request.
                Ok(Next::Broken) => {
                    drop(session);
                    return Answer::error(400, "invalid_body").closing();
                }
            },
        }
    }
}

async fn subscribe(
    request: Request<Incoming>,
    state: &State,
    id: &str,
    cut: &Arc<Notify>,
    subscribing: Option<Subscribing>,
) -> Response<Body> {
    let subscribing = match subscribing {
        Some(subscribing) => subscribing,
        None => self::subscribing(state, request.uri(), request.headers(), id).await,
    };
    let response = match subscribing {
        Subscribing::Answer(answer) => json(answer),
        Subscribing::NoContent => empty(204),
        Subscribing::Here {
            grant,
            last_event_id,
            found,
        } => events(
            state
                .registry
                .subscribe_to(found, &grant.app_key, &grant.limits, last_event_id, cut),
            state.compression && accepts_gzip(request.headers()),
        ),
        Subscribing::Redirect(location) => with(empty(302), header::LOCATION, location),
        // Only a subscription the server reads itself can be handed over (see `http1`).
        Subscribing::Handover(handed) => json(handed.unavailable(state)),
    };
    cors(response, &request, state)
}

/// Authorizes a subscription and finds where it is served.
pub(super) async fn subscribing(
    state: &State,
    uri: &Uri,
    headers: &HeaderMap,
    id: &str,
) -> Subscribing {
    // EventSource cannot send headers, so the query token is the browser's way; a header wins.
    let token = bearer(headers).or_else(|| query(uri, "token"));
    let mut grant = match authorize(state, token, Scope::Subscribe, id).await {
        Ok(grant) => grant,
        Err(answer) => return Subscribing::Answer(answer),
    };
    let resume = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .or_else(|| query(uri, "lastEventId"));
    let Some(last_event_id) = resume_point(resume.as_deref()) else {
        return Subscribing::NoContent;
    };
    let creates = (last_event_id == 0).then_some(NewStream::Pending);
    match handled(state, Method::GET, uri, headers, &mut grant, id, creates).await {
        Handled::Found(found) => Subscribing::Here {
            grant,
            last_event_id,
            found,
        },
        Handled::Redirect(location) => Subscribing::Redirect(location),
        Handled::Handover(handover) => Subscribing::Handover(HandedOver { handover, grant }),
    }
}

/// Whether `Accept-Encoding`, on as many lines as it takes, lists gzip, and not with `q=0`, which
/// refuses it.
fn accepts_gzip(headers: &HeaderMap) -> bool {
    let lists = headers.get_all(header::ACCEPT_ENCODING).iter();
    let mut codings = lists
        .filter_map(|list| list.to_str().ok())
        .flat_map(|list| list.split(','));
    codings.any(|coding| {
        let (name, weight) = coding.split_once(';').unwrap_or((coding, ""));
        let refused = weight
            .split_once('=')
            .is_some_and(|(_, q)| q.trim().parse() == Ok(0.0));
        name.trim().eq_ignore_ascii_case("gzip") && !refused
    })
}

fn events(subscription: Subscription, gzipped: bool) -> Response<Body> {
    match subscription {
        Subscription::NoContent => empty(204),
        Subscription::Refused(answer) => json(answer),
        Subscription::Events(events) => {
            let events = if gzipped { events.gzipped() } else { events };
            let mut response = Response::new(Either::Right(events));
            let headers = response.headers_mut();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream; charset=utf-8"),
            );
            // no-store: a browser that reads a stream with fetch() would keep the answer in its cache.
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("no-cache, no-store, no-transform"),
            );
            if gzipped {
                headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
            }
            response
        }
    }
}

fn preflight(request: &Request<Incoming>, state: &State) -> Response<Body> {
    let mut response = empty(204);
    let headers = response.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET"),
    );
    let allowed = HeaderValue::from_static("Authorization, Last-Event-ID");
    headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, allowed);
    headers.insert(
        header::ACCESS_CONTROL_MAX_AGE,
        HeaderValue::from_static("600"),
    );
    cors(response, request, state)
}

async fn authorize(
    state: &State,
    token: Option<String>,
    scope: Scope,
    id: &str,
) -> Result<Grant, Answer> {
    let verdict = state.apps.verify(token.as_deref(), scope, id).await;
    if let Ok(Err(denied)) = &verdict {
        tracing::debug!(message = "auth_failed", stream = id, ?scope, ?denied);
    }
    match verdict {
        Ok(Ok(grant)) => Ok(grant),
        Ok(Err(Denied::WrongStream)) => Err(Answer::error(403, "forbidden")),
        Ok(Err(Denied::Invalid)) => Err(Answer::error(401, "unauthorized")),
        Err(_) => Err(Answer::error(503, "unavailable")),
    }
}

/// The token of an `Authorization: Bearer` header; empty when the header is malformed.
pub(super) fn bearer(headers: &HeaderMap) -> Option<String> {
    let value = headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .unwrap_or_default();
    Some(match value.split_once(' ') {
        Some((scheme, token))
            if scheme.eq_ignore_ascii_case("bearer") && !token.contains(char::is_whitespace) =>
        {
            token.to_owned()
        }
        _ => String::new(),
    })
}

fn query(uri: &Uri, name: &str) -> Option<String> {
    let query = uri.query()?;
    form_urlencoded::parse(query.as_bytes())
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

fn text(headers: &HeaderMap, name: header::HeaderName) -> &str {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
}

/// The CORS headers of every subscription response, errors included, so browser code can read
/// the status.
fn cors(response: Response<Body>, request: &Request<Incoming>, state: &State) -> Response<Body> {
    let allow = header::ACCESS_CONTROL_ALLOW_ORIGIN;
    if state.cors_origins.iter().any(|o| o == "*") {
        return with(response, allow, HeaderValue::from_static("*"));
    }
    let response = with(response, header::VARY, HeaderValue::from_static("Origin"));
    match request.headers().get(header::ORIGIN) {
        Some(origin)
            if state
                .cors_origins
                .iter()
                .any(|o| o.as_bytes() == origin.as_bytes()) =>
        {
            with(response, allow, origin.clone())
        }
        _ => response,
    }
}

/// The stream a path names: 16 to 128 characters of base64url after the slash.
pub(super) fn stream_id(path: &str) -> Option<&str> {
    let id = path.strip_prefix('/')?;
    let base64url = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
    ((16..=128).contains(&id.len()) && id.bytes().all(base64url)).then_some(id)
}

pub(super) fn json(answer: Answer) -> Response<Body> {
    let mut response = Response::new(Either::Left(Full::new(answer.body)));
    *response.status_mut() = answer.status.try_into().expect("a valid status");
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    if answer.status == 401 {
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    if answer.close {
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

fn empty(status: u16) -> Response<Body> {
    let mut response = Response::new(Either::Left(Full::new(Bytes::new())));
    *response.status_mut() = status.try_into().expect("a valid status");
    response
}

pub(super) fn with(
    mut response: Response<Body>,
    name: header::HeaderName,
    value: HeaderValue,
) -> Response<Body> {
    response.headers_mut().insert(name, value);
    response
}
