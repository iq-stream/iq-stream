//! HTTP/1.1 connections, read by the server itself for as long as they carry publishes.
//!
//! A publish streams a whole answer, usually one chunk per token. hyper hands a request body to
//! its handler one chunk at a time, and reads the next only at the connection's next turn on the
//! runtime: a publisher whose tokens come closer together than the runtime's passes would fall
//! behind, its tokens waiting in its socket, however much CPU is left. So the server reads the
//! body of a publish itself: each read takes everything that has arrived, and all of its lines
//! reach the stream at once, under one lock and with one wake of the subscribers.
//!
//! Only publishes in the plain forms backends send are read here: HTTP/1.1, with one
//! `Content-Length` or `Transfer-Encoding: chunked` alone. Every other request, a malformed or
//! unusual one included, goes to hyper with the bytes already read, and hyper serves it and closes
//! the connection, so that no later publish on it reaches hyper's reading.
//!
//! With a handler, the server also reads the heads of HTTP/1.1 subscriptions, so that they can be
//! handed over from here; not one that announces a body, which hyper serves, refusing it when the
//! body's framing is malformed. `Content-Length: 0` announces none.

use std::io::{self, Write};
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::{Duration, SystemTime};

use bytes::{Buf, Bytes, BytesMut};
use hyper::Uri;
use hyper::header::{
    CONNECTION, CONTENT_LENGTH, HeaderMap, HeaderName, HeaderValue, TRANSFER_ENCODING,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::time::{Instant, Sleep, sleep, timeout_at};

use super::routes::{self, HandedOver, Next, PublishBody, Subscribing, Unopened};
use super::{IDLE_TIMEOUT, State};
use crate::stream::Answer;
use crate::stream::PublishSession;

/// The longest request head read here: a longer one goes to hyper, which has its own limit.
const MAX_HEAD: usize = 64 * 1024;
const MAX_HEADERS: usize = 64;
/// The room each read of a body has at first, doubled while reads fill it, so that one read
/// takes all a publisher sent meanwhile.
const READ_ROOM: usize = 8 * 1024;
const MAX_READ_ROOM: usize = 64 * 1024;
/// The longest line of a chunk's size, extensions included, and the most bytes of trailers.
const MAX_CHUNK_LINE: usize = 4 * 1024;
const MAX_TRAILERS: usize = 16 * 1024;
/// How long a connection is read on after the answer to a body it left unread.
const LINGER: Duration = Duration::from_secs(2);

/// How a connection left the server's own reading.
pub(super) enum Served<I> {
    Closed,
    /// A request for hyper to serve, with the bytes already read before the rest, and how the
    /// subscription is served when its head was read here.
    Hyper(Lingering<I>, Option<Box<Subscribing>>),
}

/// Serves the publishes a connection carries, until it closes or carries something else.
pub(super) async fn serve<I>(mut io: I, state: &State) -> Served<I>
where
    I: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut buf = BytesMut::new();
    let subscriptions = state.reads_subscriptions();
    loop {
        let publish = match read_head(&mut io, &mut buf, subscriptions).await {
            Head::Closed => return Served::Closed,
            Head::Other => {
                let prefix = buf.freeze();
                return Served::Hyper(Lingering::new(prefix, io), None);
            }
            Head::Subscribe(subscribe) => {
                return match serve_subscribe(&mut io, &mut buf, &subscribe, state).await {
                    Some(route) => {
                        let prefix = buf.freeze();
                        Served::Hyper(Lingering::new(prefix, io), Some(Box::new(route)))
                    }
                    None => Served::Closed,
                };
            }
            Head::Publish(publish) => publish,
        };
        let opened = routes::open_publish(state, &publish.uri, &publish.headers, &publish.id).await;
        let (answer, read_whole) = match opened {
            Ok(session) => serve_publish(&mut io, &mut buf, publish.as_ref(), session).await,
            Err(Unopened::Answer(answer)) => (answer, matches!(publish.framing, Framing::Done)),
            Err(Unopened::Handover(handed)) => {
                match hand_over(&mut io, buf.split().freeze(), *handed, state).await {
                    Ok(()) => return Served::Closed,
                    // Answered as a refusal is: the handover may have left the body unread.
                    Err(answer) => (answer, false),
                }
            }
        };
        // A body left unread cannot be followed by another request.
        let close = answer.close || !read_whole || !publish.keep_alive;
        if write_answer(&mut io, answer, close).await.is_err() || close {
            let _ = io.shutdown().await;
            if !read_whole {
                linger(&mut io, &mut buf).await;
            }
            return Served::Closed;
        }
    }
}

/// Reads and drops what the client still sends after the answer to a body left unread, until it
/// closes the connection or [`LINGER`] passes. A connection closed on unread bytes is reset, and
/// the reset can destroy the answer before the client reads it: a publisher that sees the answer
/// between two writes ends its body first, and a proxy would turn the reset into a `502`.
async fn linger<I: AsyncRead + Unpin>(io: &mut I, buf: &mut BytesMut) {
    let deadline = Instant::now() + LINGER;
    buf.reserve(READ_ROOM);
    loop {
        buf.clear();
        match timeout_at(deadline, io.read_buf(buf)).await {
            Ok(Ok(read)) if read > 0 => {}
            _ => return,
        }
    }
}

/// Routes a subscription whose head was read. Handed over from here when its handler says so, it
/// is served, and gives `None`; else it gives its route, for hyper to serve from the head left in
/// `buf`. It borrows the connection, so that a server that never reads subscriptions does not
/// carry a second one in every connection's task.
async fn serve_subscribe<I>(
    io: &mut I,
    buf: &mut BytesMut,
    subscribe: &Subscribe,
    state: &State,
) -> Option<Subscribing>
where
    I: AsyncRead + AsyncWrite + Unpin + Send,
{
    let subscribing =
        routes::subscribing(state, &subscribe.uri, &subscribe.headers, &subscribe.id).await;
    let Subscribing::Handover(handed) = subscribing else {
        return Some(subscribing);
    };
    let after_head = buf.split_off(subscribe.len).freeze();
    // A failed handover is answered by hyper, with the subscription's CORS headers.
    hand_over(io, after_head, handed, state)
        .await
        .err()
        .map(Subscribing::Answer)
}

/// Hands a request over on its connection, `read` holding what the client sent after its head,
/// and closes the connection once it is served. `Err` with the `503` it is owed, counted, when the
/// handover failed, which wrote nothing.
async fn hand_over<I>(
    io: &mut I,
    read: Bytes,
    handed: HandedOver,
    state: &State,
) -> Result<(), Answer>
where
    I: AsyncRead + AsyncWrite + Unpin + Send,
{
    let HandedOver { handover, grant } = handed;
    let taken = {
        let (mut reader, mut writer) = tokio::io::split(Rewind {
            prefix: read,
            inner: &mut *io,
        });
        handover.take(&mut reader, &mut writer).await
    };
    if taken.is_err() {
        return Err(state.registry.unavailable(&grant.app_key, &grant.limits));
    }
    let _ = io.shutdown().await;
    Ok(())
}

/// Serves a publish attached to its stream; `true` with the answer when its body was read whole.
async fn serve_publish<I>(
    io: &mut I,
    buf: &mut BytesMut,
    publish: &Publish,
    session: PublishSession,
) -> (Answer, bool)
where
    I: AsyncRead + AsyncWrite + Unpin + Send,
{
    let has_body = !matches!(publish.framing, Framing::Done);
    // As hyper does: the client is asked for its body once the request is accepted.
    if publish.expect_continue
        && has_body
        && io
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .await
            .is_err()
    {
        drop(session);
        return (Answer::error(400, "invalid_body").closing(), false);
    }
    let mut body = Body {
        io,
        buf,
        framing: publish.framing,
        room: READ_ROOM,
    };
    let answer = routes::relay_publish(session, &mut body).await;
    (answer, matches!(body.framing, Framing::Done))
}

enum Head {
    Publish(Box<Publish>),
    Subscribe(Box<Subscribe>),
    /// A request for hyper: anything but a publish or a subscription in a plain form.
    Other,
    Closed,
}

struct Publish {
    uri: Uri,
    headers: HeaderMap,
    id: String,
    framing: Framing,
    expect_continue: bool,
    keep_alive: bool,
}

/// An HTTP/1.1 `GET` of a stream, read by a server that can hand it over. Its head stays in the
/// buffer, for hyper.
struct Subscribe {
    uri: Uri,
    headers: HeaderMap,
    id: String,
    /// The length of its head.
    len: usize,
}

/// Reads until the head of the next request has arrived, for at most [`IDLE_TIMEOUT`]: a
/// connection that sends none in that time is closed. `subscriptions` reads the heads of
/// subscriptions too.
async fn read_head<I>(io: &mut I, buf: &mut BytesMut, subscriptions: bool) -> Head
where
    I: AsyncRead + Unpin,
{
    let deadline = Instant::now() + IDLE_TIMEOUT;
    // Where the search for the end of the head resumes, so a head that arrives a byte at a
    // time is not parsed again from its start at every byte.
    let mut searched = 0;
    loop {
        if let Some(head) = parse_head(buf, &mut searched, subscriptions) {
            return head;
        }
        if buf.len() >= MAX_HEAD {
            return Head::Other;
        }
        buf.reserve(4096);
        match timeout_at(deadline, io.read_buf(buf)).await {
            Ok(Ok(read)) if read > 0 => {}
            _ => return Head::Closed,
        }
    }
}

/// The head at the start of `buf`, taken off it when it is a publish read here; `None` until it
/// has all arrived, `buf[..searched]` holding no end of it. Anything but a `POST`, or a `GET` with
/// `subscriptions`, is hyper's from its first bytes.
fn parse_head(buf: &mut BytesMut, searched: &mut usize, subscriptions: bool) -> Option<Head> {
    let read_here = |method: &[u8]| method == b"POST" || (subscriptions && method == b"GET");
    match buf.iter().take(5).position(|&b| b == b' ') {
        Some(end) if read_here(&buf[..end]) => {}
        None if buf.len() < 5
            && (b"POST".starts_with(buf) || subscriptions && b"GET".starts_with(buf)) =>
        {
            return None;
        }
        _ => return Some(Head::Other),
    }
    // A head ends with an empty line: LF, then LF or CRLF.
    let from = searched.saturating_sub(2);
    let ended = memchr::memchr_iter(b'\n', &buf[from..])
        .any(|lf| matches!(buf[from + lf + 1..], [b'\n', ..] | [b'\r', b'\n', ..]));
    *searched = buf.len();
    if !ended {
        return None;
    }
    let head = {
        let mut slots = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut request = httparse::Request::new(&mut slots);
        match request.parse(buf) {
            Ok(httparse::Status::Complete(len)) => match request.method {
                Some("POST") => publish_head(&request).map(|publish| {
                    buf.advance(len);
                    Head::Publish(Box::new(publish))
                }),
                Some("GET") => subscribe_head(&request, len)
                    .map(|subscribe| Head::Subscribe(Box::new(subscribe))),
                _ => None,
            },
            Ok(httparse::Status::Partial) => return None,
            Err(_) => return Some(Head::Other),
        }
    };
    Some(head.unwrap_or(Head::Other))
}

/// A publish in a form read here, or `None` for hyper to serve.
fn publish_head(request: &httparse::Request) -> Option<Publish> {
    if request.version != Some(1) {
        return None;
    }
    let uri: Uri = request.path?.parse().ok()?;
    let id = routes::stream_id(uri.path())?.to_owned();
    let mut headers = HeaderMap::with_capacity(request.headers.len());
    let (mut length, mut chunked) = (None, false);
    let (mut expect_continue, mut keep_alive) = (false, true);
    for header in request.headers.iter() {
        let name = HeaderName::from_bytes(header.name.as_bytes()).ok()?;
        let value = HeaderValue::from_bytes(header.value).ok()?;
        let bytes = value.as_bytes().trim_ascii();
        match name.as_str() {
            "content-length" => {
                let digits = bytes.len() <= 18 && bytes.iter().all(u8::is_ascii_digit);
                if length.is_some() || bytes.is_empty() || !digits {
                    return None;
                }
                length = Some(std::str::from_utf8(bytes).ok()?.parse::<u64>().ok()?);
            }
            "transfer-encoding" if !chunked && bytes.eq_ignore_ascii_case(b"chunked") => {
                chunked = true;
            }
            "expect" if !expect_continue && bytes.eq_ignore_ascii_case(b"100-continue") => {
                expect_continue = true;
            }
            "connection" => {
                for option in value.to_str().ok()?.split(',').map(str::trim) {
                    if option.eq_ignore_ascii_case("close") {
                        keep_alive = false;
                    } else if option.eq_ignore_ascii_case("upgrade") {
                        return None;
                    }
                }
            }
            // Any other coding, a repeated one, another expectation, or a protocol switch.
            "transfer-encoding" | "expect" | "upgrade" => return None,
            _ => {}
        }
        headers.append(name, value);
    }
    let framing = match (chunked, length) {
        (true, None) => Framing::Chunked(Chunk::Size),
        (false, None | Some(0)) => Framing::Done,
        (false, Some(length)) => Framing::Length(length),
        (true, Some(_)) => return None,
    };
    Some(Publish {
        uri,
        headers,
        id,
        framing,
        expect_continue,
        keep_alive,
    })
}

/// A subscription in a form read here, or `None` for hyper to serve.
fn subscribe_head(request: &httparse::Request, len: usize) -> Option<Subscribe> {
    if request.version != Some(1) {
        return None;
    }
    let uri: Uri = request.path?.parse().ok()?;
    let id = routes::stream_id(uri.path())?.to_owned();
    let mut headers = HeaderMap::with_capacity(request.headers.len());
    for header in request.headers.iter() {
        let name = HeaderName::from_bytes(header.name.as_bytes()).ok()?;
        if name == TRANSFER_ENCODING || name == CONTENT_LENGTH && header.value != b"0" {
            return None;
        }
        headers.append(name, HeaderValue::from_bytes(header.value).ok()?);
    }
    Some(Subscribe {
        uri,
        headers,
        id,
        len,
    })
}

/// Where a body stands: the bytes left of a `Content-Length` one, or the part of a chunked one.
#[derive(Clone, Copy)]
enum Framing {
    Length(u64),
    Chunked(Chunk),
    Done,
    /// Past a broken framing: the rest cannot be read.
    Broken,
}

#[derive(Clone, Copy)]
enum Chunk {
    Size,
    Data(u64),
    /// The CRLF after a chunk's data.
    DataEnd,
    /// After the last chunk: the trailer bytes read so far.
    Trailers(usize),
}

/// The body of a publish read by the server.
struct Body<'a, I> {
    io: &'a mut I,
    buf: &'a mut BytesMut,
    framing: Framing,
    /// The room its next read has.
    room: usize,
}

impl<I> PublishBody for Body<'_, I>
where
    I: AsyncRead + Unpin + Send,
{
    async fn next(&mut self) -> Next {
        loop {
            let mut data = BytesMut::new();
            if decode(&mut self.framing, self.buf, &mut data).is_err() {
                self.framing = Framing::Broken;
            }
            // What arrived before a break still reaches the stream; the break, at the next read.
            if !data.is_empty() {
                return Next::Data(data.freeze());
            }
            match self.framing {
                Framing::Done => return Next::End,
                Framing::Broken => return Next::Broken,
                Framing::Length(_) | Framing::Chunked(_) => {}
            }
            if self.buf.capacity() - self.buf.len() < self.room / 4 {
                self.buf.reserve(self.room);
            }
            let room = self.buf.capacity() - self.buf.len();
            // Cancel safe: a read either completes or takes nothing.
            match self.io.read_buf(self.buf).await {
                // A full read may have left more behind: the next has twice the room.
                Ok(read) if read == room => self.room = (self.room * 2).min(MAX_READ_ROOM),
                Ok(read) if read > 0 => {}
                _ => return Next::Broken,
            }
        }
    }
}

/// The body's data in `buf`, moved to `data`: as much as has arrived. `Err` for a broken framing.
fn decode(framing: &mut Framing, buf: &mut BytesMut, data: &mut BytesMut) -> Result<(), ()> {
    loop {
        let chunk = match framing {
            Framing::Done => return Ok(()),
            Framing::Broken => return Err(()),
            Framing::Length(left) => {
                let take = (*left).min(buf.len() as u64);
                data.extend_from_slice(&buf.split_to(take as usize));
                *left -= take;
                if *left == 0 {
                    *framing = Framing::Done;
                }
                return Ok(());
            }
            Framing::Chunked(chunk) => *chunk,
        };
        let next = match chunk {
            Chunk::Size => {
                let Some(end) = line_end(buf, MAX_CHUNK_LINE)? else {
                    return Ok(());
                };
                let size = chunk_size(&buf[..end]).ok_or(())?;
                buf.advance(end + 2);
                match size {
                    0 => Chunk::Trailers(0),
                    size => Chunk::Data(size),
                }
            }
            Chunk::Data(_) if buf.is_empty() => return Ok(()),
            Chunk::Data(left) => {
                let take = left.min(buf.len() as u64);
                data.extend_from_slice(&buf.split_to(take as usize));
                match left - take {
                    0 => Chunk::DataEnd,
                    left => Chunk::Data(left),
                }
            }
            Chunk::DataEnd if buf.len() < 2 => return Ok(()),
            Chunk::DataEnd if buf.starts_with(b"\r\n") => {
                buf.advance(2);
                Chunk::Size
            }
            Chunk::DataEnd => return Err(()),
            Chunk::Trailers(seen) => {
                let Some(end) = line_end(buf, MAX_TRAILERS - seen)? else {
                    return Ok(());
                };
                buf.advance(end + 2);
                if end == 0 {
                    *framing = Framing::Done;
                    continue;
                }
                Chunk::Trailers(seen + end + 2)
            }
        };
        *framing = Framing::Chunked(next);
    }
}

/// Where the line at the start of `buf` ends, at its CR, once its CRLF has arrived. `Err` for a
/// bare LF, or a line longer than `max` bytes with its CRLF.
fn line_end(buf: &[u8], max: usize) -> Result<Option<usize>, ()> {
    match memchr::memchr(b'\n', &buf[..buf.len().min(max)]) {
        Some(lf) if lf > 0 && buf[lf - 1] == b'\r' => Ok(Some(lf - 1)),
        Some(_) => Err(()),
        None if buf.len() >= max => Err(()),
        None => Ok(None),
    }
}

/// The size on a chunk's line, in hex: whitespace and extensions after it are ignored.
fn chunk_size(line: &[u8]) -> Option<u64> {
    let digits = line.iter().take_while(|b| b.is_ascii_hexdigit()).count();
    let rest = line[digits..].trim_ascii_start();
    if digits == 0 || digits > 16 || !(rest.is_empty() || rest.starts_with(b";")) {
        return None;
    }
    u64::from_str_radix(std::str::from_utf8(&line[..digits]).ok()?, 16).ok()
}

/// Writes an answer with the headers hyper would give it.
async fn write_answer<I>(io: &mut I, answer: Answer, close: bool) -> io::Result<()>
where
    I: AsyncWrite + Unpin,
{
    let body = answer.body.clone();
    let response = routes::json(answer);
    let status = response.status();
    let mut out = Vec::with_capacity(256 + body.len());
    let reason = status.canonical_reason().unwrap_or_default();
    write!(out, "HTTP/1.1 {} {reason}\r\n", status.as_str())?;
    for (name, value) in response.headers() {
        write!(out, "{name}: ")?;
        out.extend_from_slice(value.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    if close && !response.headers().contains_key(CONNECTION) {
        out.extend_from_slice(b"connection: close\r\n");
    }
    let date = httpdate::fmt_http_date(SystemTime::now());
    write!(
        out,
        "content-length: {}\r\ndate: {date}\r\n\r\n",
        body.len()
    )?;
    out.extend_from_slice(&body);
    io.write_all(&out).await?;
    io.flush().await
}

/// A connection with the bytes already read from it put back before the rest.
pub(super) struct Rewind<I> {
    prefix: Bytes,
    inner: I,
}

impl<I: AsyncRead + Unpin> AsyncRead for Rewind<I> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.prefix.is_empty() {
            return Pin::new(&mut this.inner).poll_read(cx, buf);
        }
        let take = this.prefix.len().min(buf.remaining());
        buf.put_slice(&this.prefix.split_to(take));
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for Rewind<I> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// A connection for hyper, read on and dropped after hyper shuts it down, as [`linger`] does
/// after the server's own answers: hyper closes a connection on the body it left unread.
pub(super) struct Lingering<I> {
    io: Rewind<I>,
    /// When the reading after the shutdown ends, once it has begun.
    until: Option<Pin<Box<Sleep>>>,
}

impl<I> Lingering<I> {
    fn new(prefix: Bytes, io: I) -> Self {
        let io = Rewind { prefix, inner: io };
        Self { io, until: None }
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for Lingering<I> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_read(cx, buf)
    }
}

impl<I: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Lingering<I> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.until.is_none() {
            ready!(Pin::new(&mut this.io).poll_shutdown(cx))?;
        }
        let until = this.until.get_or_insert_with(|| Box::pin(sleep(LINGER)));
        let mut dropped = [0; READ_ROOM];
        while until.as_mut().poll(cx).is_pending() {
            let mut read = ReadBuf::new(&mut dropped);
            match Pin::new(&mut this.io).poll_read(cx, &mut read) {
                Poll::Ready(Ok(())) if !read.filled().is_empty() => {}
                Poll::Ready(_) => break,
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Decodes `wire`, handed over in pieces of `step` bytes: the data, and whether the body ended.
    fn decoded(framing: Framing, wire: &[u8], step: usize) -> Result<(Vec<u8>, bool), ()> {
        let (mut framing, mut buf, mut data) = (framing, BytesMut::new(), BytesMut::new());
        for piece in wire.chunks(step) {
            buf.extend_from_slice(piece);
            decode(&mut framing, &mut buf, &mut data)?;
        }
        Ok((data.to_vec(), matches!(framing, Framing::Done)))
    }

    const CHUNKED: &[u8] =
        b"6\r\n{\"a\":1\r\n5;ext=\"x\"\r\n}\n{\"b\r\nA \r\n\":2}\n\n\n\n\n\n\r\n\
        0\r\nX-Trailer: yes\r\n\r\n";
    const DATA: &[u8] = b"{\"a\":1}\n{\"b\":2}\n\n\n\n\n\n";

    #[test]
    fn a_chunked_body_decodes_whatever_pieces_it_arrives_in() {
        for step in 1..=CHUNKED.len() {
            let chunked = Framing::Chunked(Chunk::Size);
            assert_eq!(decoded(chunked, CHUNKED, step), Ok((DATA.to_vec(), true)));
        }
    }

    #[test]
    fn a_chunked_body_is_whole_only_once_its_trailers_end() {
        let chunked = Framing::Chunked(Chunk::Size);
        let cut = &CHUNKED[..CHUNKED.len() - 2];
        assert_eq!(decoded(chunked, cut, 1), Ok((DATA.to_vec(), false)));
    }

    #[test]
    fn a_length_body_takes_its_length_and_leaves_the_rest() {
        let (mut framing, mut data) = (Framing::Length(4), BytesMut::new());
        let mut buf = BytesMut::from(&b"abcdGET"[..]);
        decode(&mut framing, &mut buf, &mut data).unwrap();
        assert_eq!((&data[..], &buf[..]), (&b"abcd"[..], &b"GET"[..]));
        assert!(matches!(framing, Framing::Done));
    }

    #[test]
    fn a_broken_chunked_framing_is_refused() {
        let chunked = Framing::Chunked(Chunk::Size);
        let long_line = [b"1;".as_slice(), &[b'x'; MAX_CHUNK_LINE], b"\r\n"].concat();
        let long_trailers = [b"0\r\nX: ".as_slice(), &[b'x'; MAX_TRAILERS], b"\r\n\r\n"].concat();
        for wire in [
            &b"g\r\n"[..],            // not hex
            b"5\nhello\r\n",          // a bare LF
            b"2\r\nhello\r\n",        // more data than its size
            b"11111111111111111\r\n", // past 64 bits
            b"5 x\r\n",               // junk after the size
            &long_line,
            &long_trailers,
        ] {
            assert_eq!(decoded(chunked, wire, wire.len()), Err(()), "{wire:?}");
        }
    }

    fn head(request: &str) -> Option<Head> {
        parse_head(&mut BytesMut::from(request.as_bytes()), &mut 0, false)
    }

    #[test]
    fn a_head_arriving_a_byte_at_a_time_is_whole_at_its_last_byte() {
        for eol in ["\r\n", "\n"] {
            let request = format!(
                "POST /abcdefghijklmnop HTTP/1.1{eol}Host: x{eol}Content-Length: 1{eol}{eol}"
            );
            let (mut buf, mut searched) = (BytesMut::new(), 0);
            for (at, byte) in request.bytes().enumerate() {
                buf.extend_from_slice(&[byte]);
                let whole = parse_head(&mut buf, &mut searched, false).is_some();
                assert_eq!(whole, at == request.len() - 1, "{eol:?} at {at}");
            }
        }
    }

    fn publish(headers: &str) -> String {
        format!("POST /abcdefghijklmnop HTTP/1.1\r\nHost: x\r\n{headers}\r\n")
    }

    #[test]
    fn a_plain_publish_is_read_here_and_anything_else_is_hyper_s() {
        let read_here = |request: &str| matches!(head(request), Some(Head::Publish(_)));
        let hypers = |request: &str| matches!(head(request), Some(Head::Other));
        assert!(read_here(&publish("Transfer-Encoding: chunked\r\n")));
        assert!(read_here(&publish("Content-Length: 12\r\n")));
        assert!(read_here(&publish(
            "Expect: 100-continue\r\nContent-Length: 1\r\n"
        )));
        assert!(read_here(&publish("")));
        assert!(hypers("GET /abcdefghijklmnop HTTP/1.1\r\n\r\n"));
        assert!(hypers("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"));
        assert!(hypers("POST /healthz HTTP/1.1\r\n\r\n"));
        assert!(hypers(
            "POST /abcdefghijklmnop HTTP/1.0\r\nContent-Length: 1\r\n\r\n"
        ));
        for unusual in [
            "Transfer-Encoding: gzip, chunked\r\n",
            "Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n",
            "Transfer-Encoding: chunked\r\nContent-Length: 5\r\n",
            "Content-Length: 5\r\nContent-Length: 5\r\n",
            "Content-Length: +5\r\n",
            "Expect: something-else\r\n",
            "Connection: upgrade\r\nUpgrade: websocket\r\n",
        ] {
            assert!(hypers(&publish(unusual)), "{unusual}");
        }
    }

    #[test]
    fn a_head_is_awaited_until_whole_and_judged_by_its_method_at_once() {
        assert!(head("PO").is_none());
        assert!(head("POST /abcdefghijklmnop HTTP/1.1\r\nHost:").is_none());
        assert!(matches!(head("GE"), Some(Head::Other)));
        assert!(matches!(head("PRI "), Some(Head::Other)));
    }
}
