//! A subscriber: the body of an SSE response. Its connection polls it only when it can take more
//! bytes; it then pulls the frames it has yet to send from the history, or leaves its waker with
//! the stream, so each client is written to exactly as fast as it reads. What it writes counts in
//! its app's stats as it leaves, at the size it leaves with.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http_body::{Body, Frame};
use tokio::time::{Instant, Interval, MissedTickBehavior, Sleep};

use super::gzip::Gzip;
use super::registry::{App, Registry, State, Stream};
use super::sse;

/// The most bytes one write catching up on the history takes.
const BATCH_BYTES: usize = 64 * 1024;
/// Events held for a flush interval leave at once when they reach this size.
const FLUSH_BYTES: usize = 16 * 1024;

pub struct SubscriberBody {
    kind: Kind,
    /// Its stats count what the body writes.
    app: Arc<App>,
    /// The gzip stream its writes make, for a client that accepts it.
    gzip: Option<Gzip>,
}

enum Kind {
    /// Answered at once: the retry field and a terminal event.
    Once(Option<Bytes>),
    Live(Box<Live>),
}

/// A write, and the pieces `framesOut` counts in it: each frame, the retry field, a heartbeat, the
/// terminal event.
type Write = (u64, Bytes);

/// Ends the body of a subscriber the server let go of: without the terminal event, `EventSource`
/// reconnects and learns what it missed.
#[derive(Debug)]
pub struct TooSlow;

impl std::fmt::Display for TooSlow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("subscriber too slow")
    }
}

impl std::error::Error for TooSlow {}

struct Live {
    registry: Arc<Registry>,
    stream: Arc<Stream>,
    /// Its key among the stream's subscribers, and the id that tells it from a later one there.
    slot: usize,
    id: u64,
    /// The frames it has: the id of the last one written to it.
    cursor: u64,
    /// The retry field, until it is written with the first events.
    first: Option<Bytes>,
    heartbeat: Interval,
    /// With `FLUSH_INTERVAL_MS`: the interval, the end of the current one, and its timer.
    flush: Option<(Duration, Instant, Pin<Box<Sleep>>)>,
    /// The terminal event is handed over. It leaves only when its connection asks past it, so it
    /// is still let go if that never happens.
    ended: bool,
    /// It left the stream, or the server let it go.
    done: bool,
}

impl SubscriberBody {
    pub(super) fn once(app: Arc<App>, chunk: Bytes) -> Self {
        Self {
            kind: Kind::Once(Some(chunk)),
            app,
            gzip: None,
        }
    }

    pub(super) fn live(
        registry: Arc<Registry>,
        stream: Arc<Stream>,
        (slot, id): (usize, u64),
        cursor: u64,
    ) -> Self {
        let period = registry.config.heartbeat_interval;
        let mut heartbeat = tokio::time::interval_at(Instant::now() + period, period);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let first = Some(registry.retry_field.clone());
        let now = Instant::now();
        let flush = registry
            .config
            .flush_interval
            .map(|i| (i, now, Box::pin(tokio::time::sleep_until(now))));
        Self {
            app: stream.app.clone(),
            gzip: None,
            kind: Kind::Live(Box::new(Live {
                registry,
                stream,
                slot,
                id,
                cursor,
                first,
                heartbeat,
                flush,
                ended: false,
                done: false,
            })),
        }
    }

    /// Gzips its writes, for a client that accepts it and is told `Content-Encoding: gzip`.
    pub(crate) fn gzipped(mut self) -> Self {
        self.gzip = Some(Gzip::default());
        self
    }
}

impl Body for SubscriberBody {
    type Data = Bytes;
    type Error = TooSlow;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, TooSlow>>> {
        let this = self.get_mut();
        let write = match &mut this.kind {
            Kind::Once(chunk) => chunk.take().map(|chunk| Ok((1, chunk))),
            Kind::Live(live) => ready!(live.poll(cx)),
        };
        let (pieces, sent) = match (write, &mut this.gzip) {
            (Some(Err(too_slow)), _) => return Poll::Ready(Some(Err(too_slow))),
            (Some(Ok(plain)), None) => plain,
            (Some(Ok((pieces, chunk))), Some(gzip)) => (pieces, gzip.write(&chunk)),
            // The events ended: so does the gzip stream, once, with bytes that are no frame.
            (None, gzip) => match gzip.take() {
                Some(gzip) => (0, gzip.end()),
                None => return Poll::Ready(None),
            },
        };
        this.app.tally.wrote(pieces, sent.len());
        Poll::Ready(Some(Ok(Frame::data(sent))))
    }
}

impl Live {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Write, TooSlow>>> {
        if self.ended && !self.done {
            self.leave();
        }
        if self.done {
            return Poll::Ready(None);
        }
        let mut inner = self.stream.inner.lock();
        let pending = if self.flush.is_some() {
            inner.history.pending_bytes(self.cursor, FLUSH_BYTES)
        } else {
            0
        };
        let written = inner.history.written();
        // Batching: frames that follow a write within the flush interval wait for its end, so
        // several leave in one write, one TLS record and one HTTP/2 frame. A full batch, or the end
        // of the stream, never waits.
        if let Some((_, hold_until, sleep)) = &mut self.flush
            && Instant::now() < *hold_until
            && inner.state != State::Closed
            && self.cursor < inner.history.last_id()
            && pending < FLUSH_BYTES
            && let Some(slot) = inner.subscriber(self.slot, self.id)
        {
            slot.release_at = Some(written - pending as u64 + FLUSH_BYTES as u64);
            set_waker(&mut slot.waker, cx);
            drop(inner);
            sleep.as_mut().reset(*hold_until);
            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            inner = self.stream.inner.lock();
        }
        if inner.subscriber(self.slot, self.id).is_none() {
            // Let go of by the server.
            self.done = true;
            return Poll::Ready(Some(Err(TooSlow)));
        }
        let last_id = inner.history.last_id();
        let closed = inner.state == State::Closed;
        if self.cursor < last_id || closed || self.first.is_some() {
            let wrote_from = self.cursor;
            let first_len = self.first.as_ref().map_or(0, Bytes::len);
            let frames = batch(inner.history.since(self.cursor), first_len);
            self.cursor += frames.len() as u64;
            // Every frame written, and the stream closed: the terminal event, and the end.
            let finished = closed && self.cursor == last_id;
            let terminal = finished.then(|| sse::terminal(&inner.ending().expect("closed")));
            let pieces =
                u64::from(self.first.is_some()) + frames.len() as u64 + u64::from(finished);
            let chunk = chunk(self.first.take(), frames, terminal);
            inner.subscribers[self.slot].wrote(self.cursor);
            drop(inner);
            self.ended = finished;
            // A write of frames starts an interval; the retry field alone does not.
            if let Some((interval, hold_until, _)) = &mut self.flush
                && self.cursor > wrote_from
            {
                *hold_until = Instant::now() + *interval;
            }
            return Poll::Ready(Some(Ok((pieces, chunk))));
        }
        // Caught up with a running stream: wait for the next frame, or the next heartbeat.
        let slot = &mut inner.subscribers[self.slot];
        slot.release_at = None;
        set_waker(&mut slot.waker, cx);
        drop(inner);
        if self.heartbeat.poll_tick(cx).is_ready() {
            return Poll::Ready(Some(Ok((1, Bytes::from_static(sse::PING)))));
        }
        Poll::Pending
    }

    /// Takes its slot off the stream, unless the server let it go, and releases a closed stream
    /// no one reads any more.
    fn leave(&mut self) {
        self.done = true;
        if self
            .stream
            .leave(&mut self.stream.inner.lock(), self.slot, self.id)
        {
            self.registry.release(&self.stream);
        }
    }
}

impl Drop for Live {
    /// The connection closed first: the subscriber leaves the stream.
    fn drop(&mut self) {
        let (app, stream) = (&*self.stream.app.key, &*self.stream.id);
        tracing::debug!(
            message = "subscriber_closed",
            app,
            stream,
            completed = self.ended && self.done
        );
        if !self.done {
            self.leave();
        }
    }
}

fn set_waker(waker: &mut Option<std::task::Waker>, cx: &Context<'_>) {
    if !waker.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
        *waker = Some(cx.waker().clone());
    }
}

/// The frames of one write: as many as fit [`BATCH_BYTES`] after `taken` bytes, at least one.
fn batch(frames: &[Bytes], taken: usize) -> &[Bytes] {
    let mut size = taken;
    for (count, frame) in frames.iter().enumerate() {
        if count > 0 && size + frame.len() > BATCH_BYTES {
            return &frames[..count];
        }
        size += frame.len();
    }
    frames
}

/// One write: a lone piece as it is stored, else every piece copied into one buffer.
fn chunk(first: Option<Bytes>, frames: &[Bytes], terminal: Option<Bytes>) -> Bytes {
    match (first, frames, terminal) {
        (None, [frame], None) => frame.clone(),
        (Some(only), [], None) | (None, [], Some(only)) => only,
        (first, frames, terminal) => {
            let pieces = || first.iter().chain(frames).chain(terminal.iter());
            let mut out = BytesMut::with_capacity(pieces().map(Bytes::len).sum());
            pieces().for_each(|piece| out.extend_from_slice(piece));
            out.freeze()
        }
    }
}
