//! Every stream of the server, shared by all worker threads: one table, locked once per request
//! (twice for a subscription answered at once, which also finds its app for the stats), and one
//! lock per stream for its publisher and subscribers, so streams never wait for each other. A closed stream leaves a note of how it ended, kept for `RETENTION_MS`.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::task::Waker;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use indexmap::{IndexMap, IndexSet};
use parking_lot::{Mutex, MutexGuard};
use slab::Slab;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::history::EventHistory;
use super::publish::PublishSession;
use super::stats::{self, AppStats, Counters, Exit, Refusal, Snapshot, Tally, Totals, Traffic};
use super::subscriber::SubscriberBody;
use super::{Answer, Ending, Limits, OwnLimits, Reason, sse};
use crate::clock;
use crate::http::Handler;

/// Notes kept per `MAX_STREAMS` slot: past its own share, an app forgets its oldest note; past the
/// server's, the app holding the most notes does. Without a cap on streams, notes have none either:
/// `RETENTION_MS` alone bounds them.
const NOTES_PER_STREAM: u64 = 10;

/// How often the lag check samples how late its timer fires, and over how long it averages the
/// samples before deciding (see [`Registry::start`]).
const LAG_SAMPLE: Duration = Duration::from_millis(10);
const LAG_WINDOW: Duration = Duration::from_secs(1);

/// An app with nothing running is forgotten this long after its last activity: its stats then
/// start over from zero.
const FORGET_AFTER: Duration = Duration::from_secs(3600);

#[derive(Clone, Debug)]
pub struct RegistryConfig {
    /// Running streams at once (`MAX_STREAMS`); 0 is no limit.
    pub max_streams: u64,
    pub max_total_bytes: u64,
    /// The limits of an app that has none of its own.
    pub defaults: Limits,
    pub retry_ms: u64,
    pub heartbeat_interval: Duration,
    /// How long a subscriber owed events may take none before it is let go (`SEND_TIMEOUT_MS`).
    pub send_timeout: Duration,
    pub retention: Duration,
    pub shutdown_grace: Duration,
    /// How long events may wait for more, to leave in one write (`FLUSH_INTERVAL_MS`).
    pub flush_interval: Option<Duration>,
    /// How late the runtime may run on average, over a second, before new streams are refused
    /// (`MAX_LOOP_LAG_MS`).
    pub max_loop_lag: Duration,
}

/// What a subscription request gets.
pub enum Subscription {
    /// `204`: the subscriber already received the stream's terminal event.
    NoContent,
    /// `429` or `503`.
    Refused(Answer),
    /// `200`: the events.
    Events(SubscriberBody),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum State {
    /// A subscriber arrived before the publisher.
    Pending,
    Open,
    Closed,
}

/// What the engine holds for a stream: nothing, the stream, how it ended, or the refusal of the
/// stream it would have opened.
pub enum Lookup {
    Absent,
    Live,
    Ended(Ending),
    Refused(Answer),
}

/// The stream a request opens when the engine holds none: `Open` for a publisher, `Pending` for a
/// subscriber that came first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NewStream {
    Open,
    Pending,
}

impl From<NewStream> for State {
    fn from(stream: NewStream) -> Self {
        match stream {
            NewStream::Open => State::Open,
            NewStream::Pending => State::Pending,
        }
    }
}

pub(crate) struct Stream {
    key: Arc<str>,
    pub(super) id: Arc<str>,
    pub(super) app: Arc<App>,
    /// The limits its app had when it was created: a stream never changes its rules midway.
    pub(super) limits: Arc<Limits>,
    created_at: Instant,
    pub(super) inner: Mutex<Inner>,
}

pub(super) struct Inner {
    pub(super) state: State,
    pub(super) history: EventHistory,
    pub(super) reason: Option<Reason>,
    closed_at: Option<Instant>,
    /// When it was created or last lost its publisher: the idle timeout counts from there.
    pub(super) last_active_at: Instant,
    pub(super) publisher: Option<(u64, Arc<Notify>)>,
    pub(super) subscribers: Slab<Slot>,
    released: bool,
    /// What it sent its subscribers, as `framesOut` and `bytesOut` count it: a frame per piece,
    /// the retry field and the terminal event included.
    frames_out: u64,
    bytes_out: u64,
}

pub(super) struct Slot {
    /// What to call when the stream has something for it.
    pub(super) waker: Option<Waker>,
    /// While it holds its events for a flush interval: the bytes the stream will have written
    /// once its batch is full. New frames wake it only from then; the end always does.
    pub(super) release_at: Option<u64>,
    /// The frames written to it, and since when it is owed more without taking any.
    cursor: u64,
    owed_since: Option<Instant>,
    /// Notified when the server lets it go: its connection closes.
    cut: Arc<Notify>,
    /// Tells it from a later subscriber that gets its key once it is let go.
    id: u64,
}

impl Slot {
    pub(super) fn wrote(&mut self, cursor: u64) {
        self.cursor = cursor;
        self.owed_since = None;
        self.release_at = None;
    }
}

impl Inner {
    /// The subscriber under `key`, unless the server let it go: another may have the key since.
    pub(super) fn subscriber(&mut self, key: usize, id: u64) -> Option<&mut Slot> {
        self.subscribers.get_mut(key).filter(|slot| slot.id == id)
    }

    pub(super) fn ending(&self) -> Option<Ending> {
        (self.state == State::Closed).then(|| Ending {
            reason: self.reason,
            last_id: self.history.last_id(),
        })
    }

    /// Counts `pieces` sent to its subscribers, each a frame of its own or the server's: frames
    /// as they are written, the retry field as a subscriber joins, and the terminal event as the
    /// stream closes for each subscriber with every frame, or with the frames that catch it up.
    pub(super) fn sent(&mut self, pieces: u64, bytes: usize) {
        self.frames_out += pieces;
        self.bytes_out += bytes as u64;
    }

    /// Its frames in and out so far. Its app takes them over once it is released, and nothing
    /// adds to them after that.
    fn traffic(&self) -> Traffic {
        Traffic {
            frames_in: self.history.last_id(),
            bytes_in: self.history.written(),
            frames_out: self.frames_out,
            bytes_out: self.bytes_out,
        }
    }

    /// The wakers of the subscribers waiting for new frames, or of every waiting one.
    pub(super) fn take_wakers(&mut self, also_holding: bool) -> Vec<Waker> {
        let written = self.history.written();
        let due = |slot: &&mut Slot| also_holding || slot.release_at.is_none_or(|at| written >= at);
        let slots = self.subscribers.iter_mut().map(|(_, slot)| slot);
        slots
            .filter(due)
            .filter_map(|slot| slot.waker.take())
            .collect()
    }
}

impl Stream {
    /// Takes a subscriber off the stream; false when the server already let it go.
    pub(super) fn leave(&self, inner: &mut Inner, slot: usize, id: u64) -> bool {
        let Some(cursor) = inner.subscriber(slot, id).map(|slot| slot.cursor) else {
            return false;
        };
        let ended = inner.state == State::Closed && cursor == inner.history.last_id();
        inner.subscribers.remove(slot);
        self.app.left(Exit::of(ended, false));
        true
    }
}

/// One app's running streams, their subscribers and bytes, and the limits it has now.
pub(super) struct App {
    pub(super) key: Arc<str>,
    limits: Mutex<(OwnLimits, Arc<Limits>)>,
    /// Its `max_bytes`, read on every frame without taking the lock.
    max_bytes: AtomicU64,
    streams: AtomicU64,
    subscribers: AtomicU64,
    bytes: AtomicU64,
    pub(super) tally: Tally,
}

impl App {
    fn limits(&self) -> Arc<Limits> {
        self.limits.lock().1.clone()
    }

    /// Counts a refusal, and gives its answer.
    fn refuse(&self, refusal: Refusal) -> Answer {
        self.tally.refused(refusal);
        refusal.answer()
    }

    /// A subscriber leaves one of its streams.
    fn left(&self, exit: Exit) {
        let subscribers = self.subscribers.fetch_sub(1, Relaxed);
        self.tally.raise(Counters {
            subscribers,
            ..Counters::default()
        });
        self.tally.left(exit);
    }

    /// A released stream gives back its slot and its bytes, `freed` the most it ever held.
    fn give_back(&self, freed: u64) {
        self.tally.raise(Counters {
            streams: self.streams.fetch_sub(1, Relaxed),
            subscribers: 0,
            bytes: self.bytes.fetch_sub(freed, Relaxed),
            largest_stream_bytes: freed,
        });
    }

    fn counters(&self, largest_stream_bytes: u64) -> Counters {
        Counters {
            streams: self.streams.load(Relaxed),
            subscribers: self.subscribers.load(Relaxed),
            bytes: self.bytes.load(Relaxed),
            largest_stream_bytes,
        }
    }
}

#[derive(Default)]
struct Table {
    /// Running streams, and closed ones whose frames are still read.
    streams: HashMap<Arc<str>, Arc<Stream>>,
    /// How the others ended.
    notes: HashMap<Arc<str>, Ending>,
    /// In the order the server first counted them.
    apps: IndexMap<Arc<str>, AppEntry>,
    /// The apps holding notes, by how many: the last holds the most.
    holders: BTreeSet<(usize, Arc<str>)>,
}

struct AppEntry {
    app: Arc<App>,
    /// Its streams in `Table::streams`, so a read of its stats walks only these.
    streams: HashMap<Arc<str>, Arc<Stream>>,
    /// The app's notes, oldest first.
    notes: VecDeque<(Arc<str>, Instant)>,
    /// When it last asked for a stream, was answered at once or released a stream.
    last_active_at: Instant,
}

/// An app's totals and counters now, as a read takes them.
struct Sample {
    app: Arc<App>,
    totals: Totals,
    /// Its streams, whose traffic the read adds to the totals.
    streams: Vec<Arc<Stream>>,
    largest_stream_bytes: u64,
}

/// What a request finds in the table: nothing, its stream, how the stream ended, or a refusal of
/// the new stream it would have created.
pub(crate) enum Found {
    None,
    Live(Arc<Stream>),
    Note(Ending),
    Refused(Answer),
}

pub struct Registry {
    pub(super) config: RegistryConfig,
    table: Mutex<Table>,
    total_bytes: AtomicU64,
    draining: AtomicBool,
    /// Set while the runtime falls behind: new streams are refused until it catches up.
    overloaded: AtomicBool,
    /// Publishers and subscribers take their ids from here.
    next_id: AtomicU64,
    pub(super) retry_field: Bytes,
    /// The wall-clock minute the sweep last closed every app's minutes at.
    minute: AtomicU64,
    /// The handler the server started with, told of every stream released.
    handler: Option<Arc<dyn Handler>>,
}

impl Registry {
    pub fn new(config: RegistryConfig) -> Arc<Self> {
        Self::with_handler(config, None)
    }

    pub(crate) fn with_handler(
        config: RegistryConfig,
        handler: Option<Arc<dyn Handler>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            retry_field: sse::retry_field(config.retry_ms),
            config,
            table: Mutex::default(),
            total_bytes: AtomicU64::new(0),
            draining: AtomicBool::new(false),
            overloaded: AtomicBool::new(false),
            next_id: AtomicU64::new(1),
            minute: AtomicU64::new(0),
            handler,
        })
    }

    /// Checks the streams' timeouts once a second, and how late the runtime runs, for as long as
    /// the registry lives.
    ///
    /// How late a timer fires is how long the runtime takes to come back to a task that has work:
    /// one pass over every connection with something to do. Each pass takes all that each
    /// publisher sent meanwhile, so that is also about how long tokens wait in the server: a few
    /// milliseconds while it keeps up, growing fast as it nears its limit. The check samples it
    /// every 10 ms and judges the mean of each second's samples, which a single slow poll cannot
    /// move much.
    pub fn start(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let (mut since, mut total, mut samples) = (Instant::now(), Duration::ZERO, 0u32);
            loop {
                let expected = Instant::now() + LAG_SAMPLE;
                tokio::time::sleep_until(expected).await;
                let now = Instant::now();
                total += now - expected;
                samples += 1;
                if now - since < LAG_WINDOW {
                    continue;
                }
                let lag = total / samples;
                (since, total, samples) = (now, Duration::ZERO, 0);
                let Some(registry) = weak.upgrade() else {
                    break;
                };
                // Refused past the limit, admitted again under three quarters of it, so a
                // server at its limit does not flip with every second.
                let max = registry.config.max_loop_lag;
                let was = registry.overloaded.load(Relaxed);
                let overloaded = if was { lag * 4 > max * 3 } else { lag > max };
                if overloaded != was {
                    registry.overloaded.store(overloaded, Relaxed);
                    tracing::warn!(
                        message = if overloaded {
                            "loop_lagging"
                        } else {
                            "loop_caught_up"
                        },
                        lag_ms = lag.as_millis() as u64
                    );
                }
            }
        });
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            loop {
                tick.tick().await;
                match weak.upgrade() {
                    Some(registry) => registry.sweep(),
                    None => break,
                }
            }
        });
    }

    /// What a subscriber resuming at `resume` is owed (see "Ids and reconnects" in
    /// docs/transport-protocol.md). `cut` is notified when the server lets it go.
    pub fn subscribe(
        self: &Arc<Self>,
        app_key: &str,
        own: &OwnLimits,
        id: &str,
        resume: Option<&str>,
        cut: &Arc<Notify>,
    ) -> Subscription {
        let Some(last_event_id) = resume_point(resume) else {
            return Subscription::NoContent;
        };
        let found = self.find_for_subscriber(app_key, own, id, last_event_id);
        self.subscribe_to(found, app_key, own, last_event_id, cut)
    }

    /// What a subscriber resuming at `last_event_id` finds: a subscriber may arrive before the
    /// publisher, and an unknown stream then waits for it.
    pub(crate) fn find_for_subscriber(
        &self,
        app_key: &str,
        own: &OwnLimits,
        id: &str,
        last_event_id: u64,
    ) -> Found {
        let create = (last_event_id == 0).then_some(State::Pending);
        self.find_or_create(app_key, own, id, create)
    }

    /// Joins a subscriber resuming at `last_event_id` to the stream it found, or answers it from
    /// what it found.
    pub(crate) fn subscribe_to(
        self: &Arc<Self>,
        found: Found,
        app_key: &str,
        own: &OwnLimits,
        last_event_id: u64,
        cut: &Arc<Notify>,
    ) -> Subscription {
        let stream = match found {
            Found::Refused(answer) => return Subscription::Refused(answer),
            Found::None => return self.once(&self.app_of(app_key, own), sse::gone(None)),
            Found::Note(ending) => {
                let owed = owed_after_close(&ending, last_event_id);
                return self.once(&self.app_of(app_key, own), owed);
            }
            Found::Live(stream) => stream,
        };
        let mut inner = stream.inner.lock();
        if let Some(ending) = inner.ending() {
            drop(inner);
            return self.once(&stream.app, owed_after_close(&ending, last_event_id));
        }
        // More frames than the stream holds: a different stream under the same id.
        if last_event_id > inner.history.last_id() {
            drop(inner);
            return self.once(&stream.app, sse::gone(None));
        }
        if inner.subscribers.len() as u64 >= stream.limits.max_subscribers_per_stream {
            return Subscription::Refused(stream.app.refuse(Refusal::TooManySubscribers));
        }
        let app_max = stream
            .app
            .limits()
            .max_stream_subscribers
            .unwrap_or(u64::MAX);
        if !try_add(&stream.app.subscribers, 1, app_max) {
            return Subscription::Refused(stream.app.refuse(Refusal::AppLimit));
        }
        let id = self.next_id.fetch_add(1, Relaxed);
        let slot = inner.subscribers.insert(Slot {
            waker: None,
            release_at: None,
            cursor: last_event_id,
            owed_since: None,
            cut: cut.clone(),
            id,
        });
        // Counted as it joins, though it leaves with the first write.
        inner.sent(1, self.retry_field.len());
        stream.app.tally.joined.fetch_add(1, Relaxed);
        drop(inner);
        Subscription::Events(SubscriberBody::live(
            self.clone(),
            stream,
            (slot, id),
            last_event_id,
        ))
    }

    /// A response answered at once: the retry field and a terminal event, one write.
    fn once(&self, app: &App, terminal: Bytes) -> Subscription {
        let mut chunk = BytesMut::with_capacity(self.retry_field.len() + terminal.len());
        chunk.extend_from_slice(&self.retry_field);
        chunk.extend_from_slice(&terminal);
        app.tally.wrote(1, chunk.len());
        Subscription::Events(SubscriberBody::once(chunk.freeze()))
    }

    /// The app of an answer given at once to a stream the registry no longer runs: its stats
    /// count it, so the app gets an entry if it has none.
    fn app_of(&self, key: &str, own: &OwnLimits) -> Arc<App> {
        self.app(&mut self.table.lock(), key, own)
    }

    /// Lets a publish take over its stream, or refuses it before any of its body is read.
    /// `continues_from` is the `Last-Event-ID` of a publish that continues a stream: it never
    /// opens one (see "Continuing a stream" in docs/transport-protocol.md).
    pub fn publish(
        self: &Arc<Self>,
        app_key: &str,
        own: &OwnLimits,
        id: &str,
        continues_from: Option<u64>,
    ) -> Result<PublishSession, Answer> {
        let create = continues_from.is_none().then_some(State::Open);
        let found = self.find_or_create(app_key, own, id, create);
        self.publish_to(found, continues_from)
    }

    /// Lets a publish take over the stream it found, or answers it from what it found.
    pub(crate) fn publish_to(
        self: &Arc<Self>,
        found: Found,
        continues_from: Option<u64>,
    ) -> Result<PublishSession, Answer> {
        let unknown = || Answer::error(409, "stream_unknown").closing();
        let stream = match found {
            Found::None => return Err(unknown()),
            Found::Refused(answer) => return Err(answer.closing()),
            Found::Note(ending) if continues_from.is_some_and(|from| ending.last_id < from) => {
                return Err(unknown());
            }
            Found::Note(ending) => return Err(stream_closed(&ending)),
            Found::Live(stream) => stream,
        };
        let mut inner = stream.inner.lock();
        if let Some(from) = continues_from
            && (inner.state == State::Pending || inner.history.last_id() < from)
        {
            return Err(unknown());
        }
        if let Some(ending) = inner.ending() {
            return Err(stream_closed(&ending));
        }
        if inner.publisher.is_some() {
            return Err(Answer::error(409, "publisher_active").closing());
        }
        let publisher_id = self.next_id.fetch_add(1, Relaxed);
        let closed = Arc::new(Notify::new());
        inner.publisher = Some((publisher_id, closed.clone()));
        inner.state = State::Open;
        stream.app.tally.publishes.fetch_add(1, Relaxed);
        drop(inner);
        Ok(PublishSession::new(
            self.clone(),
            stream,
            publisher_id,
            closed,
        ))
    }

    /// The stream under `app_key` and `id`, or how it ended; when there is neither, with
    /// `creates`, a new stream if the limits allow one, else their refusal, counted in the app's
    /// stats. Never waits.
    pub fn find(
        &self,
        app_key: &str,
        own: &OwnLimits,
        id: &str,
        creates: Option<NewStream>,
    ) -> Lookup {
        match self.find_or_create(app_key, own, id, creates.map(State::from)) {
            Found::None => Lookup::Absent,
            Found::Live(_) => Lookup::Live,
            Found::Note(ending) => Lookup::Ended(ending),
            Found::Refused(answer) => Lookup::Refused(answer),
        }
    }

    /// Whether the limits let `app_key` open a stream now; `Err` with their refusal, counted in
    /// the app's stats. Opens nothing; never waits.
    pub fn admits(&self, app_key: &str, own: &OwnLimits, creates: NewStream) -> Result<(), Answer> {
        let mut table = self.table.lock();
        self.admit(&mut table, app_key, own, creates.into())
            .map(|_app| ())
    }

    /// The stream under `app_key` and `id`, its note, or a new stream in `create` when there is
    /// neither and the limits allow one.
    pub(crate) fn find_or_create(
        &self,
        app_key: &str,
        own: &OwnLimits,
        id: &str,
        create: Option<State>,
    ) -> Found {
        let key = format!("{app_key}\0{id}");
        let mut table = self.table.lock();
        if let Some(stream) = table.streams.get(key.as_str()) {
            return Found::Live(stream.clone());
        }
        if let Some(ending) = table.notes.get(key.as_str()) {
            return Found::Note(*ending);
        }
        let Some(state) = create else {
            return Found::None;
        };
        match self.admit(&mut table, app_key, own, state) {
            Ok(app) => self.create(table, app, key, id, state),
            Err(answer) => Found::Refused(answer),
        }
    }

    /// `429 app_limit`, counted in the app's stats, as `admit` refuses it.
    pub(crate) fn app_full(&self, app_key: &str, own: &OwnLimits) -> Found {
        Found::Refused(self.app_of(app_key, own).refuse(Refusal::AppLimit))
    }

    /// `503 unavailable`, counted in the app's stats, as `admit` refuses it, closing the
    /// connection.
    pub(crate) fn unavailable(&self, app_key: &str, own: &OwnLimits) -> Answer {
        self.app_of(app_key, own)
            .refuse(Refusal::Unavailable)
            .closing()
    }

    /// The app of a request that would create a stream in `state`, when the limits allow one now.
    fn admit(
        &self,
        table: &mut Table,
        app_key: &str,
        own: &OwnLimits,
        state: State,
    ) -> Result<Arc<App>, Answer> {
        let app = self.app(table, app_key, own);
        let limits = app.limits();
        let unavailable = self.draining.load(Relaxed)
            || self.overloaded.load(Relaxed)
            || table.streams.len() as u64 >= cap(self.config.max_streams)
            || over_90_percent(self.total_bytes.load(Relaxed), self.config.max_total_bytes);
        if unavailable {
            return Err(app.refuse(Refusal::Unavailable));
        }
        let app_subscribers = limits.max_stream_subscribers.unwrap_or(u64::MAX);
        let no_room = app.streams.load(Relaxed) >= cap(limits.max_streams)
            || over_90_percent(app.bytes.load(Relaxed), limits.max_bytes)
            || (state == State::Pending && app.subscribers.load(Relaxed) >= app_subscribers);
        if no_room {
            return Err(app.refuse(Refusal::AppLimit));
        }
        Ok(app)
    }

    /// A new stream of an admitted app under `key`.
    fn create(
        &self,
        mut table: MutexGuard<'_, Table>,
        app: Arc<App>,
        key: String,
        id: &str,
        state: State,
    ) -> Found {
        let now = Instant::now();
        let stream = Arc::new(Stream {
            key: Arc::from(key),
            id: Arc::from(id),
            app: app.clone(),
            limits: app.limits(),
            created_at: now,
            inner: Mutex::new(Inner {
                state,
                history: EventHistory::new(),
                reason: None,
                closed_at: None,
                last_active_at: now,
                publisher: None,
                subscribers: Slab::new(),
                released: false,
                frames_out: 0,
                bytes_out: 0,
            }),
        });
        app.streams.fetch_add(1, Relaxed);
        app.tally.opened.fetch_add(1, Relaxed);
        table.streams.insert(stream.key.clone(), stream.clone());
        let entry = table.apps.get_mut(&app.key).expect("made by admit()");
        entry.streams.insert(stream.key.clone(), stream.clone());
        drop(table);
        tracing::debug!(message = "stream_created", app = &*app.key, stream = id);
        Found::Live(stream)
    }

    /// The app's entry, with the limits its repository's latest answer gives it. Its stats start
    /// with the entry.
    fn app(&self, table: &mut Table, key: &str, own: &OwnLimits) -> Arc<App> {
        let resolve = || Arc::new(self.limits(own));
        let app = match table.apps.get_mut(key) {
            Some(entry) => {
                entry.last_active_at = Instant::now();
                entry.app.clone()
            }
            None => {
                let limits = resolve();
                let app = Arc::new(App {
                    key: Arc::from(key),
                    max_bytes: AtomicU64::new(limits.max_bytes),
                    limits: Mutex::new((*own, limits)),
                    streams: AtomicU64::new(0),
                    subscribers: AtomicU64::new(0),
                    bytes: AtomicU64::new(0),
                    tally: Tally::new(clock::unix_ms()),
                });
                let entry = AppEntry {
                    app: app.clone(),
                    streams: HashMap::new(),
                    notes: VecDeque::new(),
                    last_active_at: Instant::now(),
                };
                table.apps.insert(app.key.clone(), entry);
                app
            }
        };
        let mut limits = app.limits.lock();
        if limits.0 != *own {
            *limits = (*own, resolve());
            app.max_bytes.store(limits.1.max_bytes, Relaxed);
        }
        drop(limits);
        app
    }

    /// An app's limits: its own where it has them, else the environment's.
    fn limits(&self, own: &OwnLimits) -> Limits {
        let config = &self.config;
        config
            .defaults
            .with(own, config.max_streams, config.max_total_bytes)
    }

    /// Appends a frame under the stream's lock, or returns why the stream must close: past its
    /// own size, the server's memory, or its app's.
    pub(super) fn append(
        &self,
        stream: &Stream,
        inner: &mut Inner,
        event: &str,
        data: &str,
    ) -> Result<(), Reason> {
        let len = inner.history.next_len(event, data);
        let cost = inner.history.cost(len);
        if inner.history.bytes() + cost > stream.limits.max_stream_bytes {
            return Err(Reason::TooLarge);
        }
        if !try_add(&self.total_bytes, cost, self.config.max_total_bytes) {
            return Err(Reason::ServerFull);
        }
        if !try_add(&stream.app.bytes, cost, stream.app.max_bytes.load(Relaxed)) {
            self.total_bytes.fetch_sub(cost, Relaxed);
            return Err(Reason::AppFull);
        }
        inner.history.push(event, data, len);
        Ok(())
    }

    /// Closes a stream under its lock. The caller hands the wakers it returns to
    /// [`Registry::wake_and_release`] once the lock is released. `tell_publisher` signals an
    /// attached publisher that the server closed the stream.
    pub(super) fn close(
        &self,
        stream: &Stream,
        inner: &mut Inner,
        reason: Option<Reason>,
        tell_publisher: bool,
    ) -> Vec<Waker> {
        if inner.state == State::Closed {
            return Vec::new();
        }
        stream.app.tally.closed(reason);
        inner.state = State::Closed;
        inner.reason = reason;
        inner.closed_at = Some(Instant::now());
        if tell_publisher && let Some((_, closed)) = &inner.publisher {
            closed.notify_one();
        }
        let ending = inner.ending().expect("closed");
        // A subscriber with every frame has done reading: its terminal event counts now, whether
        // or not its connection takes it, as its exit counts `stream_closed`.
        let done = inner.subscribers.iter();
        let done = done
            .filter(|(_, slot)| slot.cursor == ending.last_id)
            .count();
        inner.sent(done as u64, done * sse::terminal(&ending).len());
        tracing::info!(
            message = "stream_closed",
            app = &*stream.app.key,
            stream = &*stream.id,
            outcome = ending.outcome(),
            reason = reason.map(Reason::as_str),
            frames = ending.last_id,
        );
        inner.take_wakers(true)
    }

    /// Wakes the subscribers a change concerns, then releases the stream if it is closed.
    pub(super) fn wake_and_release(&self, stream: &Stream, wakers: Vec<Waker>) {
        wakers.into_iter().for_each(Waker::wake);
        self.release(stream);
    }

    /// Drops the frames of a closed stream once no subscriber reads them: it becomes a note.
    pub(super) fn release(&self, stream: &Stream) {
        let (ending, traffic, freed) = {
            let mut inner = stream.inner.lock();
            if inner.state != State::Closed || !inner.subscribers.is_empty() || inner.released {
                return;
            }
            inner.released = true;
            (
                inner.ending().expect("closed"),
                inner.traffic(),
                inner.history.clear(),
            )
        };
        self.total_bytes.fetch_sub(freed, Relaxed);
        stream.app.give_back(freed);
        if let Some(handler) = &self.handler {
            handler.released(&stream.app.key, &stream.id, ending);
        }
        let mut table = self.table.lock();
        let table = &mut *table;
        table.streams.remove(&stream.key);
        // Under the lock that removes it: a read counts the stream running or here, never both.
        stream.app.tally.take_over(traffic);
        let Some(entry) = table.apps.get_mut(&stream.app.key) else {
            return;
        };
        entry.streams.remove(&stream.key);
        entry.last_active_at = Instant::now();
        let before = entry.notes.len();
        table.notes.insert(stream.key.clone(), ending);
        entry.notes.push_back((stream.key.clone(), Instant::now()));
        if entry.notes.len() as u64
            > cap(stream.limits.max_streams).saturating_mul(NOTES_PER_STREAM)
            && let Some((key, _)) = entry.notes.pop_front()
        {
            table.notes.remove(&key);
        }
        let after = entry.notes.len();
        recount(&mut table.holders, &stream.app.key, before, after);
        if table.notes.len() as u64 > cap(self.config.max_streams).saturating_mul(NOTES_PER_STREAM)
            && let Some((held, app)) = table.holders.last().cloned()
            && let Some(most) = table.apps.get_mut(&app)
            && let Some((key, _)) = most.notes.pop_front()
        {
            table.notes.remove(&key);
            recount(&mut table.holders, &app, held, held - 1);
        }
    }

    /// Closes the streams whose time is up, lets go of the subscribers that must go, and forgets
    /// the notes older than `RETENTION_MS`.
    fn sweep(&self) {
        let now = Instant::now();
        let retention = self.config.retention;
        let streams: Vec<Arc<Stream>> = {
            let mut table = self.table.lock();
            let table = &mut *table;
            for (app, entry) in &mut table.apps {
                let before = entry.notes.len();
                while entry
                    .notes
                    .front()
                    .is_some_and(|(_, at)| now.duration_since(*at) >= retention)
                {
                    if let Some((key, _)) = entry.notes.pop_front() {
                        table.notes.remove(&key);
                    }
                }
                recount(&mut table.holders, app, before, entry.notes.len());
            }
            // An app with neither streams nor notes is kept an hour for its stats.
            table.apps.retain(|_, entry| {
                Arc::strong_count(&entry.app) > 1
                    || !entry.notes.is_empty()
                    || now.duration_since(entry.last_active_at) < FORGET_AFTER
            });
            table.streams.values().cloned().collect()
        };
        for stream in streams {
            let mut inner = stream.inner.lock();
            let limits = &stream.limits;
            let age = now.duration_since(stream.created_at);
            let idle = now.duration_since(inner.last_active_at);
            let reason = match inner.state {
                State::Pending if age >= limits.pending_timeout => Some(Reason::PublisherTimeout),
                State::Open if age >= limits.max_stream_duration => Some(Reason::MaxDuration),
                State::Open if inner.publisher.is_none() && idle >= limits.stream_idle_timeout => {
                    Some(Reason::PublisherIdle)
                }
                _ => None,
            };
            let mut wakers = match reason {
                Some(reason) => self.close(&stream, &mut inner, Some(reason), true),
                None => Vec::new(),
            };
            self.let_go(&stream.app, &mut inner, now, &mut wakers);
            drop(inner);
            self.wake_and_release(&stream, wakers);
        }
        // Once a minute, every app's minute in progress closes.
        let minute = stats::minute_of(clock::unix_ms());
        if self.minute.swap(minute, Relaxed) != minute {
            for sample in self.sample(None).into_values() {
                let now = sample.app.counters(sample.largest_stream_bytes);
                sample.app.tally.roll(minute, now);
            }
        }
    }

    /// Lets go of the subscribers owed events that took none for `SEND_TIMEOUT_MS`, and of those
    /// still behind `RETENTION_MS` after the stream closed, cutting their connections.
    fn let_go(&self, app: &App, inner: &mut Inner, now: Instant, wakers: &mut Vec<Waker>) {
        let (last_id, closed) = (inner.history.last_id(), inner.state == State::Closed);
        let expired = inner
            .closed_at
            .is_some_and(|at| now.duration_since(at) >= self.config.retention);
        inner.subscribers.retain(|_, slot| {
            let owed = closed || slot.cursor < last_id;
            slot.owed_since = owed.then(|| slot.owed_since.unwrap_or(now));
            let stalled = slot
                .owed_since
                .is_some_and(|since| now.duration_since(since) >= self.config.send_timeout);
            if stalled || expired {
                slot.cut.notify_one();
                wakers.extend(slot.waker.take());
                app.left(Exit::of(closed && slot.cursor == last_id, expired));
            }
            !stalled && !expired
        });
    }

    /// Refuses new streams from now on, waits for the running ones for up to `SHUTDOWN_GRACE_MS`,
    /// then fails the rest with `server_shutdown`.
    pub async fn drain(&self) {
        self.draining.store(true, Relaxed);
        tracing::info!(
            message = "draining",
            streams = self.table.lock().streams.len()
        );
        let deadline = Instant::now() + self.config.shutdown_grace;
        while !self.table.lock().streams.is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let streams: Vec<Arc<Stream>> = self.table.lock().streams.values().cloned().collect();
        for stream in streams {
            let wakers = self.close(
                &stream,
                &mut stream.inner.lock(),
                Some(Reason::ServerShutdown),
                true,
            );
            self.wake_and_release(&stream, wakers);
        }
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Relaxed)
    }

    /// The stats of the apps under `keys`, each once and in that order, unknown ones left out, or
    /// of every app in the order the server first counted it. Exact as of the call; reading
    /// changes nothing.
    pub fn stats(&self, keys: Option<&[String]>) -> Snapshot {
        let samples = self.sample(keys);
        // Read after the sample: no app in it started counting after `at`.
        let at = clock::unix_ms();
        let apps = samples.into_values().map(|sample| {
            let now = sample.app.counters(sample.largest_stream_bytes);
            AppStats {
                app: sample.app.key.clone(),
                since: sample.app.tally.since,
                now,
                totals: sample.totals,
                // A read closes the minutes that passed, as the sweep would.
                peaks: sample.app.tally.roll(stats::minute_of(at), now),
            }
        });
        Snapshot {
            draining: self.is_draining(),
            at,
            apps: apps.collect(),
        }
    }

    /// The apps' totals, and the largest of their running streams, by app.
    fn sample(&self, keys: Option<&[String]>) -> IndexMap<Arc<str>, Sample> {
        let named: Option<IndexSet<&str>> =
            keys.map(|keys| keys.iter().map(|key| &**key).collect());
        let mut samples = {
            let table = self.table.lock();
            let entries: Vec<&AppEntry> = match &named {
                None => table.apps.values().collect(),
                Some(named) => named
                    .iter()
                    .filter_map(|key| table.apps.get(*key))
                    .collect(),
            };
            // A stream released before this lock is in its app's totals; one released after it
            // still holds its own: copied together, each stream counts once.
            entries
                .into_iter()
                .map(|entry| {
                    let sample = Sample {
                        app: entry.app.clone(),
                        totals: entry.app.tally.totals(),
                        streams: entry.streams.values().cloned().collect(),
                        largest_stream_bytes: 0,
                    };
                    (entry.app.key.clone(), sample)
                })
                .collect::<IndexMap<_, _>>()
        };
        for sample in samples.values_mut() {
            for stream in sample.streams.drain(..) {
                let inner = stream.inner.lock();
                sample.totals.traffic += inner.traffic();
                let bytes = inner.history.bytes();
                sample.largest_stream_bytes = sample.largest_stream_bytes.max(bytes);
            }
        }
        samples
    }
}

/// Where a subscriber resumes, from the id it sends back: `None` when it already received the
/// stream's terminal event.
pub(crate) fn resume_point(resume: Option<&str>) -> Option<u64> {
    if resume == Some(sse::CLOSED_ID) {
        return None;
    }
    Some(resume.and_then(parse_event_id).unwrap_or(0))
}

/// What a closed stream owes a subscriber resuming at `last_event_id`.
fn owed_after_close(ending: &Ending, last_event_id: u64) -> Bytes {
    if last_event_id > ending.last_id {
        sse::gone(None)
    } else if last_event_id == ending.last_id {
        sse::terminal(ending)
    } else {
        sse::gone(Some(ending))
    }
}

/// `409 stream_closed`, with how the stream ended.
fn stream_closed(ending: &Ending) -> Answer {
    let mut body = serde_json::json!({ "error": "stream_closed", "outcome": ending.outcome() });
    if let Some(reason) = ending.reason {
        body["reason"] = reason.as_str().into();
    }
    Answer::json(409, body).closing()
}

/// Moves `app` among the apps holding notes from `before` notes to `after`.
fn recount(holders: &mut BTreeSet<(usize, Arc<str>)>, app: &Arc<str>, before: usize, after: usize) {
    if before != after {
        holders.remove(&(before, app.clone()));
        if after > 0 {
            holders.insert((after, app.clone()));
        }
    }
}

/// The count `max_streams` stops at: one never reached when it is 0, no limit.
fn cap(max_streams: u64) -> u64 {
    match max_streams {
        0 => u64::MAX,
        max => max,
    }
}

/// New streams are refused from 90% of a memory limit, so the running ones keep room to finish.
fn over_90_percent(used: u64, max: u64) -> bool {
    used as u128 * 10 >= max as u128 * 9
}

/// Adds `amount` to `counter` unless that takes it past `max`.
fn try_add(counter: &AtomicU64, amount: u64, max: u64) -> bool {
    let mut current = counter.load(Relaxed);
    loop {
        let Some(sum) = current.checked_add(amount).filter(|sum| *sum <= max) else {
            return false;
        };
        match counter.compare_exchange_weak(current, sum, Relaxed, Relaxed) {
            Ok(_) => return true,
            Err(actual) => current = actual,
        }
    }
}

/// An event id as a subscriber sends it back: 1 to 15 decimal digits.
pub fn parse_event_id(text: &str) -> Option<u64> {
    (!text.is_empty() && text.len() <= 15 && text.bytes().all(|b| b.is_ascii_digit()))
        .then(|| text.parse().ok())?
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::mpsc;
    use std::sync::{OnceLock, Weak};

    use async_trait::async_trait;

    use super::*;
    use crate::config::Config;
    use crate::http::{Outcome, StreamRequest};

    const APP: &str = "app";

    /// Notes, each time it hears of a stream released, whether the table's lock and the stream's
    /// were free then. The engine must never ask it anything else.
    #[derive(Default)]
    struct Probe {
        registry: OnceLock<Weak<Registry>>,
        released: Mutex<Vec<(bool, bool)>>,
    }

    #[async_trait]
    impl Handler for Probe {
        async fn stream(&self, _engine: &Registry, _request: &mut StreamRequest<'_>) -> Outcome {
            unreachable!("only the server asks how a request is served")
        }

        fn ready(&self) -> bool {
            unreachable!("only the server asks whether it is ready")
        }

        fn released(&self, app_key: &str, id: &str, _ending: Ending) {
            let registry = self.registry.get().and_then(Weak::upgrade).unwrap();
            let key = format!("{app_key}\0{id}");
            let table = registry.table.try_lock();
            let stream = table
                .as_ref()
                .and_then(|table| table.streams.get(key.as_str()));
            let stream_free = stream.is_some_and(|stream| stream.inner.try_lock().is_some());
            self.released.lock().push((table.is_some(), stream_free));
        }
    }

    fn probed() -> (Arc<Registry>, Arc<Probe>) {
        let probe = Arc::new(Probe::default());
        let config = Config::from_env(&HashMap::new()).unwrap().registry;
        let registry = Registry::with_handler(config, Some(probe.clone()));
        probe.registry.set(Arc::downgrade(&registry)).unwrap();
        (registry, probe)
    }

    fn opened(registry: &Registry, id: &str) -> Arc<Stream> {
        let own = OwnLimits::default();
        match registry.find_or_create(APP, &own, id, Some(State::Open)) {
            Found::Live(stream) => stream,
            _ => panic!("a new stream"),
        }
    }

    #[test]
    fn find_and_admits_take_no_stream_s_lock_and_ask_no_handler() {
        let (registry, probe) = probed();
        let running = opened(&registry, "running");
        let _held = running.inner.lock();
        // On another thread, so that a lock they took shows as a timeout rather than a hang.
        let (done, finished) = mpsc::channel();
        let engine = registry.clone();
        std::thread::spawn(move || {
            let own = OwnLimits::default();
            let found = engine.find(APP, &own, "running", None);
            let new = engine.find(APP, &own, "pending", Some(NewStream::Pending));
            let admitted = engine.admits(APP, &own, NewStream::Open);
            let answers = (found, new, admitted);
            let _ = done.send(matches!(answers, (Lookup::Live, Lookup::Live, Ok(()))));
        });
        let answered = finished.recv_timeout(Duration::from_secs(10));
        assert_eq!(answered, Ok(true));
        assert!(probe.released.lock().is_empty());
    }

    #[test]
    fn a_stream_released_is_told_to_the_handler_once_with_no_engine_lock_held() {
        let (registry, probe) = probed();
        let stream = opened(&registry, "ending");
        let wakers = registry.close(&stream, &mut stream.inner.lock(), None, false);
        registry.wake_and_release(&stream, wakers);
        registry.release(&stream);
        assert_eq!(*probe.released.lock(), [(true, true)]);
    }
}
