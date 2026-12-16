//! What each app did, for `GET /stats` and `GET /metrics` (see docs/stats.md): counted where it
//! happens, a running stream's traffic under its own lock, and the highest the app's counters
//! reached in each of the last five minutes of the wall clock. Reading changes nothing.

use std::collections::VecDeque;
use std::ops::AddAssign;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};

use parking_lot::Mutex;
use serde_json::{Map, Value, json};

use super::{Answer, Reason};
use crate::clock::iso8601;

const MINUTE_MS: u64 = 60_000;
/// Closed minutes kept: a reader polling once a minute may miss four reads in a row.
const MINUTES: usize = 5;

/// The `closed` keys: a stream that ended, then each [`Reason`] one fails for, in its order.
pub(crate) const CLOSED: [&str; 9] = [
    "end",
    "publisher",
    "publisher_timeout",
    "publisher_idle",
    "max_duration",
    "too_large",
    "server_full",
    "app_full",
    "server_shutdown",
];
/// The `left` keys, in the order of [`Exit`].
pub(crate) const LEFT: [&str; 3] = ["client_closed", "stream_closed", "too_slow"];
/// The `refused` keys, in the order of [`Refusal`].
pub(crate) const REFUSED: [&str; 3] = ["unavailable", "app_limit", "too_many_subscribers"];

/// Why a subscriber left.
#[derive(Clone, Copy)]
pub(super) enum Exit {
    ClientClosed,
    StreamClosed,
    TooSlow,
}

impl Exit {
    /// It had every frame of its closed stream: it ended, whether or not its connection took the
    /// terminal event; else it was still behind `RETENTION_MS` after the close; else its
    /// connection went first, or was cut after `SEND_TIMEOUT_MS`.
    pub(super) fn of(ended: bool, expired: bool) -> Exit {
        match (ended, expired) {
            (true, _) => Exit::StreamClosed,
            (false, true) => Exit::TooSlow,
            (false, false) => Exit::ClientClosed,
        }
    }
}

/// Why a new stream or subscriber was refused.
#[derive(Clone, Copy)]
pub(super) enum Refusal {
    Unavailable,
    AppLimit,
    TooManySubscribers,
}

impl Refusal {
    /// `503` when the server is short, `429` when the app or the stream is.
    pub(super) fn answer(self) -> Answer {
        let status = match self {
            Refusal::Unavailable => 503,
            _ => 429,
        };
        Answer::error(status, REFUSED[self as usize])
    }
}

/// An app's counters at one moment, or the highest they reached.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counters {
    pub(crate) streams: u64,
    pub(crate) subscribers: u64,
    pub(crate) bytes: u64,
    pub(crate) largest_stream_bytes: u64,
}

impl Counters {
    fn max(self, other: Counters) -> Counters {
        Counters {
            streams: self.streams.max(other.streams),
            subscribers: self.subscribers.max(other.subscribers),
            bytes: self.bytes.max(other.bytes),
            largest_stream_bytes: self.largest_stream_bytes.max(other.largest_stream_bytes),
        }
    }
}

/// Frames in and out, and their bytes: an app's, or the frames in of a running stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Traffic {
    pub(crate) frames_in: u64,
    pub(crate) bytes_in: u64,
    pub(crate) frames_out: u64,
    pub(crate) bytes_out: u64,
}

impl AddAssign for Traffic {
    fn add_assign(&mut self, other: Traffic) {
        self.frames_in += other.frames_in;
        self.bytes_in += other.bytes_in;
        self.frames_out += other.frames_out;
        self.bytes_out += other.bytes_out;
    }
}

/// What an app did since its `since`: these only go up.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Totals {
    pub(crate) streams: u64,
    pub(crate) publishes: u64,
    pub(crate) subscribers: u64,
    pub(crate) traffic: Traffic,
    pub(crate) closed: [u64; 9],
    pub(crate) left: [u64; 3],
    pub(crate) refused: [u64; 3],
}

/// The highest an app's counters reached in the minute of the wall clock that starts at `minute`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Peak {
    pub(crate) minute: u64,
    pub(crate) counters: Counters,
}

/// The start of the wall-clock minute `unix_ms` is in.
pub(super) fn minute_of(unix_ms: u64) -> u64 {
    unix_ms / MINUTE_MS * MINUTE_MS
}

/// One app's counts since the server started counting it. All are rare but its traffic: the
/// frames of a running stream, which the stream counts under its own lock and its app takes over
/// once it is released, and what its subscribers are written, which they count here as it leaves.
pub(super) struct Tally {
    /// When the server started counting the app (Unix ms).
    pub(super) since: u64,
    pub(super) opened: AtomicU64,
    pub(super) publishes: AtomicU64,
    pub(super) joined: AtomicU64,
    closed: [AtomicU64; 9],
    left: [AtomicU64; 3],
    refused: [AtomicU64; 3],
    /// The frames of its released streams, and every write to its subscribers.
    frames_in: AtomicU64,
    bytes_in: AtomicU64,
    frames_out: AtomicU64,
    bytes_out: AtomicU64,
    /// The highest its counters reached since its last minute closed, raised where they go down:
    /// a counter that only grows until it drops was highest just before, or is now.
    highs: [AtomicU64; 4],
    minutes: Mutex<Minutes>,
}

impl Tally {
    pub(super) fn new(since: u64) -> Self {
        Self {
            since,
            opened: AtomicU64::new(0),
            publishes: AtomicU64::new(0),
            joined: AtomicU64::new(0),
            closed: Default::default(),
            left: Default::default(),
            refused: Default::default(),
            frames_in: AtomicU64::new(0),
            bytes_in: AtomicU64::new(0),
            frames_out: AtomicU64::new(0),
            bytes_out: AtomicU64::new(0),
            highs: Default::default(),
            minutes: Mutex::new(Minutes {
                minute: minute_of(since),
                closed: VecDeque::new(),
            }),
        }
    }

    pub(super) fn closed(&self, reason: Option<Reason>) {
        let at = reason.map_or(0, |reason| reason as usize + 1);
        self.closed[at].fetch_add(1, Release);
    }

    pub(super) fn left(&self, exit: Exit) {
        self.left[exit as usize].fetch_add(1, Release);
    }

    pub(super) fn refused(&self, refusal: Refusal) {
        self.refused[refusal as usize].fetch_add(1, Relaxed);
    }

    /// A write to a subscriber: the frames it carries, and its size as it leaves.
    pub(super) fn wrote(&self, frames: u64, bytes: usize) {
        self.frames_out.fetch_add(frames, Relaxed);
        self.bytes_out.fetch_add(bytes as u64, Relaxed);
    }

    /// The frames of one of its streams, released.
    pub(super) fn take_over(&self, traffic: Traffic) {
        self.frames_in.fetch_add(traffic.frames_in, Relaxed);
        self.bytes_in.fetch_add(traffic.bytes_in, Relaxed);
    }

    /// Its counters are about to go down from `before`: they reached at least that.
    pub(super) fn raise(&self, before: Counters) {
        let values = [
            before.streams,
            before.subscribers,
            before.bytes,
            before.largest_stream_bytes,
        ];
        for (high, value) in self.highs.iter().zip(values) {
            if value > 0 {
                high.fetch_max(value, Relaxed);
            }
        }
    }

    /// Its totals, but for the traffic of its running streams. The streams and subscribers that
    /// ended are read before those that began, so that no more ever ended than began.
    pub(super) fn totals(&self) -> Totals {
        let (closed, left) = (load(&self.closed), load(&self.left));
        Totals {
            streams: self.opened.load(Relaxed),
            publishes: self.publishes.load(Relaxed),
            subscribers: self.joined.load(Relaxed),
            traffic: Traffic {
                frames_in: self.frames_in.load(Relaxed),
                bytes_in: self.bytes_in.load(Relaxed),
                frames_out: self.frames_out.load(Relaxed),
                bytes_out: self.bytes_out.load(Relaxed),
            },
            closed,
            left,
            refused: load(&self.refused),
        }
    }

    /// Closes the minutes before `minute`, `now` being its counters then, and gives the closed
    /// minutes kept, oldest first.
    pub(super) fn roll(&self, minute: u64, now: Counters) -> Vec<Peak> {
        let mut minutes = self.minutes.lock();
        minutes.roll(minute, now, || {
            let [streams, subscribers, bytes, largest_stream_bytes] =
                self.highs.each_ref().map(|high| high.swap(0, Relaxed));
            Counters {
                streams,
                subscribers,
                bytes,
                largest_stream_bytes,
            }
        });
        minutes.closed.iter().copied().collect()
    }
}

/// The counts. Each end, counted with `Release`, brings along to the reads that follow the
/// beginning counted before it.
fn load<const N: usize>(counts: &[AtomicU64; N]) -> [u64; N] {
    counts.each_ref().map(|count| count.load(Acquire))
}

/// The minute in progress, and the closed ones kept, oldest first.
struct Minutes {
    minute: u64,
    closed: VecDeque<Peak>,
}

impl Minutes {
    /// Closes the minute in progress once the wall clock is past it, with `highest()` or `now` if
    /// higher, and each minute since that no roll reached with `now`: the counters stayed. A wall
    /// clock that went back closes nothing, and the minute in progress goes on.
    fn roll(&mut self, minute: u64, now: Counters, highest: impl FnOnce() -> Counters) {
        if minute <= self.minute {
            return;
        }
        let peak = highest().max(now);
        self.closed.push_back(Peak {
            minute: self.minute,
            counters: peak,
        });
        let skipped =
            (self.minute + MINUTE_MS).max(minute.saturating_sub(MINUTES as u64 * MINUTE_MS));
        let carried = (skipped..minute).step_by(MINUTE_MS as usize);
        self.closed.extend(carried.map(|minute| Peak {
            minute,
            counters: now,
        }));
        self.closed
            .drain(..self.closed.len().saturating_sub(MINUTES));
        self.minute = minute;
    }
}

/// The answer to `GET /stats`: the server's status, when it answered, and each app's stats.
#[derive(Debug)]
pub struct Snapshot {
    pub(crate) draining: bool,
    pub(crate) at: u64,
    pub(crate) apps: Vec<AppStats>,
}

#[derive(Debug)]
pub(crate) struct AppStats {
    pub(crate) app: Arc<str>,
    pub(crate) since: u64,
    pub(crate) now: Counters,
    pub(crate) totals: Totals,
    pub(crate) peaks: Vec<Peak>,
}

impl Snapshot {
    /// The JSON of `GET /stats`, keys in the order docs/stats.md gives them.
    pub fn json(&self) -> Value {
        let apps: Vec<Value> = self.apps.iter().map(AppStats::json).collect();
        json!({ "status": self.status(), "at": iso8601(self.at), "apps": apps })
    }

    /// `ok`, or `draining` while the server shuts down.
    pub(crate) fn status(&self) -> &'static str {
        if self.draining { "draining" } else { "ok" }
    }

    /// The JSON of `GET /healthz` for the app this snapshot was taken of: its counters now at the
    /// top level, where `/healthz` has them, then the rest of its entry in `GET /stats`. An app
    /// the stats do not know gets zeros, no peaks and no `since`.
    pub(crate) fn health_json(&self, app: &str) -> Value {
        let stats = self.apps.first();
        let head = [("status", self.status()), ("app", app)];
        let head = head.map(|(key, value)| (key.to_owned(), value.into()));
        let now = stats.map(|s| s.now).unwrap_or_default();
        let mut health = counters(Map::from_iter(head), now);
        health["since"] = stats.map(|s| iso8601(s.since)).into();
        health["totals"] = totals(&stats.map(|s| s.totals).unwrap_or_default());
        health["peaks"] = peaks(stats.map_or(&[], |s| s.peaks.as_slice()));
        health
    }
}

impl AppStats {
    fn json(&self) -> Value {
        json!({
            "app": &*self.app,
            "since": iso8601(self.since),
            "now": counters(Map::new(), self.now),
            "totals": totals(&self.totals),
            "peaks": peaks(&self.peaks),
        })
    }
}

fn totals(totals: &Totals) -> Value {
    let traffic = &totals.traffic;
    json!({
        "streams": totals.streams,
        "publishes": totals.publishes,
        "frames": traffic.frames_in,
        "bytesIn": traffic.bytes_in,
        "subscribers": totals.subscribers,
        "framesOut": traffic.frames_out,
        "bytesOut": traffic.bytes_out,
        "closed": by_key(&CLOSED, &totals.closed),
        "left": by_key(&LEFT, &totals.left),
        "refused": by_key(&REFUSED, &totals.refused),
    })
}

fn peaks(peaks: &[Peak]) -> Value {
    let peaks = peaks.iter().map(|peak| {
        let minute = [("minute".to_owned(), iso8601(peak.minute).into())];
        counters(Map::from_iter(minute), peak.counters)
    });
    Value::Array(peaks.collect())
}

/// `object` with the counters added, in their order.
fn counters(mut object: Map<String, Value>, counters: Counters) -> Value {
    let fields = [
        ("streams", counters.streams),
        ("subscribers", counters.subscribers),
        ("bytes", counters.bytes),
        ("largestStreamBytes", counters.largest_stream_bytes),
    ];
    for (key, value) in fields {
        object.insert(key.to_owned(), value.into());
    }
    Value::Object(object)
}

/// Every key with its count, zeros included.
fn by_key(keys: &[&str], counts: &[u64]) -> Value {
    let pairs = keys.iter().zip(counts);
    Value::Object(
        pairs
            .map(|(key, n)| (key.to_string(), (*n).into()))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const START: u64 = 1_763_289_600_000;

    fn streams(n: u64) -> Counters {
        Counters {
            streams: n,
            ..Counters::default()
        }
    }

    fn kept(minutes: &Minutes) -> Vec<(String, u64)> {
        let peaks = minutes.closed.iter();
        peaks
            .map(|peak| {
                (
                    iso8601(peak.minute)[11..16].to_owned(),
                    peak.counters.streams,
                )
            })
            .collect()
    }

    #[test]
    fn closed_keys_follow_the_reasons() {
        let reasons = [
            Reason::Publisher,
            Reason::PublisherTimeout,
            Reason::PublisherIdle,
            Reason::MaxDuration,
            Reason::TooLarge,
            Reason::ServerFull,
            Reason::AppFull,
            Reason::ServerShutdown,
        ];
        for reason in reasons {
            assert_eq!(CLOSED[reason as usize + 1], reason.as_str());
        }
    }

    #[test]
    fn peaks_are_kept_for_five_closed_minutes_carried_and_never_closed_twice() {
        let mut minutes = Minutes {
            minute: minute_of(START + 10_000),
            closed: VecDeque::new(),
        };
        minutes.roll(minute_of(START + 11_000), streams(2), || unreachable!());
        assert!(kept(&minutes).is_empty());
        minutes.roll(minute_of(START + 60_500), streams(2), || streams(4));
        assert_eq!(kept(&minutes), [("10:40".into(), 4)]);
        minutes.roll(minute_of(START + 240_001), streams(2), || streams(3));
        let carried = ["10:40", "10:41", "10:42", "10:43"].map(str::to_owned);
        assert_eq!(
            kept(&minutes),
            carried.into_iter().zip([4, 3, 2, 2]).collect::<Vec<_>>()
        );
        minutes.roll(minute_of(START + 600_000), streams(2), Counters::default);
        let last_five = ["10:45", "10:46", "10:47", "10:48", "10:49"].map(|m| (m.to_owned(), 2));
        assert_eq!(kept(&minutes), last_five);
        // The wall clock went back half an hour: nothing closes, the 9 waits in the highs.
        minutes.roll(
            minute_of(START + 600_000 - 1_800_000),
            streams(0),
            || unreachable!(),
        );
        minutes.roll(minute_of(START + 660_000), streams(0), || streams(9));
        let after = ["10:46", "10:47", "10:48", "10:49", "10:50"].map(str::to_owned);
        assert_eq!(
            kept(&minutes),
            after.into_iter().zip([2, 2, 2, 2, 9]).collect::<Vec<_>>()
        );
    }

    #[test]
    fn the_answers_are_the_documented_json_byte_for_byte() {
        let totals = Totals {
            streams: 4,
            closed: [4, 0, 0, 0, 0, 0, 0, 0, 0],
            ..Totals::default()
        };
        let peak = Counters {
            streams: 5,
            subscribers: 6,
            bytes: 7,
            largest_stream_bytes: 4,
        };
        let snapshot = Snapshot {
            draining: false,
            at: START + 5123,
            apps: vec![AppStats {
                app: "42".into(),
                since: START + 1,
                now: Counters {
                    streams: 1,
                    subscribers: 2,
                    bytes: 3,
                    largest_stream_bytes: 3,
                },
                totals,
                peaks: vec![Peak {
                    minute: START - 60_000,
                    counters: peak,
                }],
            }],
        };
        let expected = concat!(
            r#"{"status":"ok","at":"2025-11-16T10:40:05.123Z","apps":[{"app":"42","since":"2025-11-16T10:40:00.001Z","#,
            r#""now":{"streams":1,"subscribers":2,"bytes":3,"largestStreamBytes":3},"#,
            r#""totals":{"streams":4,"publishes":0,"frames":0,"bytesIn":0,"subscribers":0,"framesOut":0,"bytesOut":0,"#,
            r#""closed":{"end":4,"publisher":0,"publisher_timeout":0,"publisher_idle":0,"max_duration":0,"too_large":0,"server_full":0,"app_full":0,"server_shutdown":0},"#,
            r#""left":{"client_closed":0,"stream_closed":0,"too_slow":0},"#,
            r#""refused":{"unavailable":0,"app_limit":0,"too_many_subscribers":0}},"#,
            r#""peaks":[{"minute":"2025-11-16T10:39:00.000Z","streams":5,"subscribers":6,"bytes":7,"largestStreamBytes":4}]}]}"#,
        );
        assert_eq!(snapshot.json().to_string(), expected);
        let health = concat!(
            r#"{"status":"ok","app":"42","streams":1,"subscribers":2,"bytes":3,"largestStreamBytes":3,"#,
            r#""since":"2025-11-16T10:40:00.001Z","#,
            r#""totals":{"streams":4,"publishes":0,"frames":0,"bytesIn":0,"subscribers":0,"framesOut":0,"bytesOut":0,"#,
            r#""closed":{"end":4,"publisher":0,"publisher_timeout":0,"publisher_idle":0,"max_duration":0,"too_large":0,"server_full":0,"app_full":0,"server_shutdown":0},"#,
            r#""left":{"client_closed":0,"stream_closed":0,"too_slow":0},"#,
            r#""refused":{"unavailable":0,"app_limit":0,"too_many_subscribers":0}},"#,
            r#""peaks":[{"minute":"2025-11-16T10:39:00.000Z","streams":5,"subscribers":6,"bytes":7,"largestStreamBytes":4}]}"#,
        );
        assert_eq!(snapshot.health_json("42").to_string(), health);
        let unknown = Snapshot {
            apps: Vec::new(),
            ..snapshot
        };
        let zeros = concat!(
            r#"{"status":"ok","app":"new","streams":0,"subscribers":0,"bytes":0,"largestStreamBytes":0,"since":null,"#,
            r#""totals":{"streams":0,"publishes":0,"frames":0,"bytesIn":0,"subscribers":0,"framesOut":0,"bytesOut":0,"#,
            r#""closed":{"end":0,"publisher":0,"publisher_timeout":0,"publisher_idle":0,"max_duration":0,"too_large":0,"server_full":0,"app_full":0,"server_shutdown":0},"#,
            r#""left":{"client_closed":0,"stream_closed":0,"too_slow":0},"#,
            r#""refused":{"unavailable":0,"app_limit":0,"too_many_subscribers":0}},"peaks":[]}"#,
        );
        assert_eq!(unknown.health_json("new").to_string(), zeros);
    }

    // Each count is set a different number of times, so one left out or swapped shows.
    #[test]
    fn every_count_reaches_the_totals_once() {
        let tally = Tally::new(START);
        let times = |n: u64, count: &dyn Fn()| (0..n).for_each(|_| count());
        times(1, &|| _ = tally.opened.fetch_add(1, Relaxed));
        times(2, &|| _ = tally.publishes.fetch_add(1, Relaxed));
        times(3, &|| _ = tally.joined.fetch_add(1, Relaxed));
        tally.take_over(Traffic {
            frames_in: 4,
            bytes_in: 5,
            ..Traffic::default()
        });
        tally.wrote(6, 7);
        let reasons = [None, Some(Reason::Publisher), Some(Reason::ServerShutdown)];
        for (n, reason) in (10..).zip(reasons) {
            times(n, &|| tally.closed(reason));
        }
        times(20, &|| tally.left(Exit::ClientClosed));
        times(21, &|| tally.left(Exit::StreamClosed));
        times(22, &|| tally.left(Exit::TooSlow));
        times(30, &|| tally.refused(Refusal::Unavailable));
        times(31, &|| tally.refused(Refusal::AppLimit));
        times(32, &|| tally.refused(Refusal::TooManySubscribers));
        assert_eq!(
            tally.totals(),
            Totals {
                streams: 1,
                publishes: 2,
                subscribers: 3,
                traffic: Traffic {
                    frames_in: 4,
                    bytes_in: 5,
                    frames_out: 6,
                    bytes_out: 7,
                },
                closed: [10, 11, 0, 0, 0, 0, 0, 0, 12],
                left: [20, 21, 22],
                refused: [30, 31, 32],
            }
        );
    }
}
