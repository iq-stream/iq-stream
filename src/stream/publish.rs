//! A publish request attached to its stream: it appends each frame of the body as it arrives,
//! wakes the waiting subscribers once per read of the body, and answers the publisher once.

use std::ops::ControlFlow;
use std::sync::Arc;
use std::task::Waker;
use std::time::Duration;

use serde_json::json;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::frame::{Line, LineSplitter, parse_line};
use super::registry::{Inner, Registry, State, Stream};
use super::{Answer, Reason};

pub struct PublishSession {
    registry: Arc<Registry>,
    stream: Arc<Stream>,
    publisher_id: u64,
    closed: Arc<Notify>,
    lines: LineSplitter,
    line_no: u64,
    /// A close line arrived: the rest of the body is read and discarded.
    terminated: bool,
    answered: bool,
}

/// Why a read of the body stopped before its end.
enum Stop {
    /// The number of a line that is not a frame.
    Invalid(u64),
    /// A close line: `true` when the stream finished.
    CloseLine(bool),
    /// The stream closed under the publisher, or refused a frame, for this reason.
    Closed(Option<Reason>),
}

impl PublishSession {
    pub(super) fn new(
        registry: Arc<Registry>,
        stream: Arc<Stream>,
        publisher_id: u64,
        closed: Arc<Notify>,
    ) -> Self {
        let lines =
            LineSplitter::new(usize::try_from(stream.limits.max_frame_bytes).unwrap_or(usize::MAX));
        Self {
            registry,
            stream,
            publisher_id,
            closed,
            lines,
            line_no: 0,
            terminated: false,
            answered: false,
        }
    }

    /// How long the request may send nothing before it is answered `408`.
    pub fn read_timeout(&self) -> Duration {
        self.stream.limits.publish_read_timeout
    }

    /// Notified when the server closes the stream under the publisher: answer with
    /// [`PublishSession::closed_answer`].
    pub fn closed_signal(&self) -> Arc<Notify> {
        self.closed.clone()
    }

    /// Takes the next bytes of the body. `Some` is the answer, given before the body's end.
    pub fn push(&mut self, chunk: &[u8]) -> Option<Answer> {
        if self.terminated {
            return None;
        }
        let stop = self.take(chunk);
        self.settle(stop)
    }

    /// The body ended: its last line if it had no newline, then the answer.
    pub fn finish(mut self) -> Answer {
        self.push(b"\n")
            .unwrap_or_else(|| self.answer(200, None, None))
    }

    /// The request sent nothing for [`PublishSession::read_timeout`]; the stream stays open.
    pub fn read_timed_out(mut self) -> Answer {
        self.answer(408, Some("read_timeout"), None)
    }

    pub fn closed_answer(mut self) -> Answer {
        let reason = self.stream.inner.lock().reason;
        self.settle(Some(Stop::Closed(reason))).expect("an answer")
    }

    /// Appends every frame of `chunk` under one lock of the stream. The lock is held while the
    /// lines are parsed: for one read of the body.
    fn take(&mut self, chunk: &[u8]) -> Option<Stop> {
        let (registry, stream) = (&*self.registry, &*self.stream);
        let mut inner = stream.inner.lock();
        if inner.state == State::Closed {
            return Some(Stop::Closed(inner.reason));
        }
        let line_no = &mut self.line_no;
        let mut appended = false;
        let flow = self.lines.feed(chunk, |line| {
            *line_no += 1;
            match parse_line(line) {
                Line::Empty => ControlFlow::Continue(()),
                Line::Invalid => ControlFlow::Break(Stop::Invalid(*line_no)),
                Line::Close(end) => ControlFlow::Break(Stop::CloseLine(end)),
                Line::Frame { event, data } => {
                    match registry.append(stream, &mut inner, &event, &data) {
                        Ok(()) => {
                            appended = true;
                            ControlFlow::Continue(())
                        }
                        Err(reason) => ControlFlow::Break(Stop::Closed(Some(reason))),
                    }
                }
            }
        });
        let stop = flow.break_value();
        let mut wakers = if appended {
            inner.take_wakers(false)
        } else {
            Vec::new()
        };
        let close = match &stop {
            Some(Stop::CloseLine(end)) => Some((!end).then_some(Reason::Publisher)),
            Some(Stop::Closed(reason)) => Some(*reason),
            _ => None,
        };
        if let Some(reason) = close {
            wakers.extend(registry.close(stream, &mut inner, reason, false));
        }
        drop(inner);
        match close {
            Some(_) => registry.wake_and_release(stream, wakers),
            None => wakers.into_iter().for_each(Waker::wake),
        }
        stop
    }

    fn settle(&mut self, stop: Option<Stop>) -> Option<Answer> {
        Some(match stop {
            None if self.lines.overflowed() => {
                self.answer(413, Some("frame_too_large"), Some(self.line_no + 1))
            }
            None => return None,
            Some(Stop::CloseLine(_)) => {
                self.terminated = true;
                return None;
            }
            Some(Stop::Invalid(line)) => self.answer(400, Some("invalid_frame"), Some(line)),
            Some(Stop::Closed(Some(Reason::TooLarge))) => {
                self.answer(413, Some("stream_too_large"), None)
            }
            Some(Stop::Closed(_)) => self.answer(409, Some("stream_closed"), None),
        })
    }

    /// Answers the publisher and lets go of the stream. Any answer but `200` closes the
    /// connection, since the rest of the body is not read.
    fn answer(&mut self, status: u16, error: Option<&str>, line: Option<u64>) -> Answer {
        self.answered = true;
        let mut inner = self.stream.inner.lock();
        self.detach(&mut inner);
        let last_id = inner.history.last_id();
        let mut body =
            json!({ "stream": &*self.stream.id, "lastEventId": last_id, "closed": false });
        if let Some(ending) = inner.ending() {
            body["closed"] = true.into();
            body["outcome"] = ending.outcome().into();
            if let Some(reason) = ending.reason {
                body["reason"] = reason.as_str().into();
            }
        }
        if let Some(error) = error {
            body["error"] = error.into();
        }
        if let Some(line) = line {
            body["line"] = line.into();
        }
        let (app, stream) = (&*self.stream.app.key, &*self.stream.id);
        tracing::debug!(message = "publish_finished", app, stream, status);
        let answer = Answer::json(status, body);
        if status == 200 {
            answer
        } else {
            answer.closing()
        }
    }

    fn detach(&self, inner: &mut Inner) {
        if inner
            .publisher
            .as_ref()
            .is_some_and(|(id, _)| *id == self.publisher_id)
        {
            inner.publisher = None;
            inner.last_active_at = Instant::now();
        }
    }
}

impl Drop for PublishSession {
    /// A publish whose connection broke keeps its frames and leaves the stream open, so a new
    /// request can continue it.
    fn drop(&mut self) {
        if !self.answered {
            self.detach(&mut self.stream.inner.lock());
        }
    }
}
