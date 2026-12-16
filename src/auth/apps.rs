//! Where app secrets and limits come from: the app of `APP_KEY` and `APP_SECRET`, asked first so
//! it works while a store is down, and a store, Redis or a database, whose answers are cached.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::token;
use crate::stream::OwnLimits;

/// A lookup slower than this fails, so a store that hangs never leaves requests waiting.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(3);
/// The least size at which the cache drops unknown answers and those it no longer serves.
const MAX_CACHED: usize = 10_000;
/// Lookups of apps missing from the cache that may run at once.
const MISS_LOOKUPS: usize = 4;
/// How many seconds' worth of lookups of unknown keys may run in a burst: enough to warm the cache
/// up after a restart.
const BURST_S: f64 = 10.0;
const LOOKUP_REFUSED: &str = "too many lookups of app keys not known to exist";

#[derive(Clone, Default)]
pub struct AppsConfig {
    /// `APP_KEY` and `APP_SECRET`.
    pub single: Option<(String, String)>,
    pub repository: Option<RepositoryConfig>,
    pub cache_ttl: Duration,
    /// How much longer a known app's expired answer serves while refreshed, or the store fails.
    pub cache_stale: Duration,
    /// `APPS_UNKNOWN_KEY_LOOKUPS_PER_S`: lookups per second of keys the store has not confirmed,
    /// in bursts of ten seconds' worth; 0 lifts the limit.
    pub unknown_key_lookups_per_s: u64,
    pub max_token_ttl_s: u64,
}

#[derive(Clone)]
pub enum RepositoryConfig {
    Redis {
        url: String,
        prefix: String,
        hash: Option<String>,
        limits_prefix: Option<String>,
    },
    Database {
        url: String,
        query: Option<String>,
    },
}

/// Printed without `APP_SECRET`, as [`crate::Config`] is.
impl fmt::Debug for AppsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let single = self.single.as_ref().map(|(key, _)| (key, "<hidden>"));
        f.debug_struct("AppsConfig")
            .field("single", &single)
            .field("repository", &self.repository)
            .field("cache_ttl", &self.cache_ttl)
            .field("cache_stale", &self.cache_stale)
            .field("unknown_key_lookups_per_s", &self.unknown_key_lookups_per_s)
            .field("max_token_ttl_s", &self.max_token_ttl_s)
            .finish()
    }
}

/// Printed without its URL, which may hold a password, as [`crate::Config`] is.
impl fmt::Debug for RepositoryConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Redis {
                url: _,
                prefix,
                hash,
                limits_prefix,
            } => f
                .debug_struct("Redis")
                .field("url", &"<hidden>")
                .field("prefix", prefix)
                .field("hash", hash)
                .field("limits_prefix", limits_prefix)
                .finish(),
            Self::Database { url: _, query } => f
                .debug_struct("Database")
                .field("url", &"<hidden>")
                .field("query", query)
                .finish(),
        }
    }
}

/// What a store answers for a known app. Limits that cannot be used are kept as the reason why:
/// the app's requests then get `503` rather than run without the limits meant for them.
#[derive(Clone, Debug)]
pub(crate) struct AppRecord {
    pub secret: Arc<[u8]>,
    pub limits: Result<OwnLimits, String>,
}

/// A store that failed or timed out: the request gets `503`, never `401`.
#[derive(Debug)]
pub struct LookupError(pub String);

impl std::fmt::Display for LookupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// An external store of apps.
#[async_trait]
pub(crate) trait AppRepository: Send + Sync {
    async fn find(&self, app_key: &str) -> Result<Option<AppRecord>, LookupError>;
}

pub struct Apps {
    single: Option<(String, AppRecord)>,
    store: Option<Arc<Cached>>,
    pub(super) max_token_ttl_s: u64,
}

/// A store's answers, kept for `APPS_CACHE_TTL_MS`; a known app's then serves `APPS_CACHE_STALE_MS`
/// longer while a refresh runs in the background: a busy app never waits on the store, and apps it
/// knew keep working while the store fails.
struct Cached {
    store: Box<dyn AppRepository>,
    entries: Mutex<Entries>,
    ttl: Duration,
    stale: Duration,
    /// Misses wait here: at most four lookups run at once, and a request that waited behind a
    /// successful lookup of its app reuses the answer.
    misses: Semaphore,
    unknown_keys: Mutex<LookupBudget>,
}

/// Lookups of keys the store has not confirmed, as a token bucket: it refills at `per_s` and
/// holds `BURST_S` seconds' worth. 0 per second lifts the limit.
struct LookupBudget {
    per_s: u64,
    left: f64,
    filled_at: Instant,
    /// Set by a refusal and cleared once the budget is full again, so a flood logs once.
    refusing: bool,
}

#[derive(Default)]
struct Entries {
    map: HashMap<String, Entry>,
    /// The apps the store confirmed when last asked, kept apart from the answers, which a flood of
    /// made-up keys can get dropped: a confirmed app never spends from the budget of unknown keys.
    confirmed: HashSet<String>,
    /// The size at which unknown answers and those no longer served are dropped: twice what was
    /// kept, at least `MAX_CACHED`.
    prune_at: usize,
}

struct Entry {
    at: Instant,
    record: Option<AppRecord>,
    /// When a background refresh last started, if one did since the answer.
    tried: Option<Instant>,
}

impl Apps {
    /// Connects to the configured store and checks it, so a misconfiguration stops the server
    /// before it listens.
    pub async fn connect(config: &AppsConfig) -> Result<Self, String> {
        let single = match &config.single {
            Some((key, secret)) => {
                if !token::is_valid_app_key(key) {
                    return Err(
                        "APP_KEY must be 1 to 256 printable ASCII characters, without spaces"
                            .into(),
                    );
                }
                if secret.len() < token::MIN_SECRET_BYTES {
                    return Err(format!(
                        "APP_SECRET must be at least {} bytes",
                        token::MIN_SECRET_BYTES
                    ));
                }
                Some((
                    key.clone(),
                    AppRecord {
                        secret: secret.as_bytes().into(),
                        limits: Ok(OwnLimits::default()),
                    },
                ))
            }
            None => None,
        };
        let store: Option<Box<dyn AppRepository>> = match &config.repository {
            None => None,
            #[cfg(feature = "redis")]
            Some(RepositoryConfig::Redis {
                url,
                prefix,
                hash,
                limits_prefix,
            }) => Some(Box::new(
                super::redis::RedisApps::connect(url, prefix, hash, limits_prefix).await?,
            )),
            #[cfg(feature = "database")]
            Some(RepositoryConfig::Database { url, query }) => Some(Box::new(
                super::database::DatabaseApps::connect(url, query.as_deref()).await?,
            )),
            #[allow(unreachable_patterns)]
            Some(_) => {
                return Err("APPS_REPOSITORY names a store this build does not include".into());
            }
        };
        if single.is_none() && store.is_none() {
            return Err(
                "no app credentials: set APP_KEY and APP_SECRET, or APPS_REPOSITORY".into(),
            );
        }
        let store = store.map(|store| {
            Arc::new(Cached {
                store,
                entries: Mutex::default(),
                ttl: config.cache_ttl,
                stale: config.cache_stale,
                misses: Semaphore::new(MISS_LOOKUPS),
                unknown_keys: Mutex::new(LookupBudget::new(config.unknown_key_lookups_per_s)),
            })
        });
        Ok(Self {
            single,
            store,
            max_token_ttl_s: config.max_token_ttl_s,
        })
    }

    pub(super) async fn find(&self, app_key: &str) -> Result<Option<AppRecord>, LookupError> {
        if let Some((key, record)) = &self.single
            && key == app_key
        {
            return Ok(Some(record.clone()));
        }
        match &self.store {
            Some(store) => store.find(app_key).await,
            None => Ok(None),
        }
    }
}

impl Cached {
    async fn find(self: &Arc<Self>, app_key: &str) -> Result<Option<AppRecord>, LookupError> {
        if let Some(record) = self.cached(app_key) {
            return Ok(record);
        }
        let deadline = Instant::now() + LOOKUP_TIMEOUT;
        let Ok(Ok(_permit)) = tokio::time::timeout_at(deadline, self.misses.acquire()).await else {
            return Err(LookupError("app lookup timed out".into()));
        };
        // Another request may have looked the app up while this one waited.
        if let Some(record) = self.cached(app_key) {
            return Ok(record);
        }
        if !self.may_look_up(app_key) {
            return Err(LookupError(LOOKUP_REFUSED.into()));
        }
        self.lookup(app_key, deadline).await
    }

    /// Whether the store may be asked about `app_key`. A token's signature can only be checked
    /// with its app's secret, so every made-up key costs a lookup: keys the store has not
    /// confirmed spend from a budget, and the apps it confirmed are never limited. Without a cache
    /// no app stays confirmed, so nothing is limited.
    fn may_look_up(&self, app_key: &str) -> bool {
        let confirmed = self.entries.lock().confirmed.contains(app_key);
        confirmed || self.ttl.is_zero() || self.unknown_keys.lock().spend()
    }

    /// The cached answer while it is fresh, or stale for a known app; a stale one starts a
    /// refresh, and another at most once a second per app while it stays stale, however many
    /// requests use it.
    fn cached(self: &Arc<Self>, app_key: &str) -> Option<Option<AppRecord>> {
        let mut entries = self.entries.lock();
        let entry = entries.map.get_mut(app_key)?;
        let age = entry.at.elapsed();
        let stale = age >= self.ttl;
        // An unknown app is looked up again as a miss, so made-up keys stay within the misses.
        if age >= self.ttl + self.stale || (stale && entry.record.is_none()) {
            return None;
        }
        let refreshed_lately = entry
            .tried
            .is_some_and(|tried| tried.elapsed() < Duration::from_secs(1));
        if stale && !refreshed_lately {
            entry.tried = Some(Instant::now());
            let (cached, key) = (self.clone(), app_key.to_owned());
            tokio::spawn(async move { cached.lookup(&key, Instant::now() + LOOKUP_TIMEOUT).await });
        }
        Some(entry.record.clone())
    }

    async fn lookup(
        &self,
        app_key: &str,
        deadline: Instant,
    ) -> Result<Option<AppRecord>, LookupError> {
        let found = tokio::time::timeout_at(deadline, self.store.find(app_key))
            .await
            .unwrap_or_else(|_| Err(LookupError("app lookup timed out".into())));
        match &found {
            Ok(record) => {
                if let Some(AppRecord {
                    limits: Err(error), ..
                }) = record
                {
                    tracing::warn!(message = "app_limits_invalid", app = app_key, %error);
                }
                self.keep(app_key, record);
            }
            Err(error) => tracing::warn!(message = "app_lookup_failed", app = app_key, %error),
        }
        found
    }

    /// Caches an answer. A full cache forgets unknown apps and the answers it no longer serves,
    /// never a known app it still serves, so made-up keys never push one out.
    fn keep(&self, app_key: &str, record: &Option<AppRecord>) {
        if self.ttl.is_zero() {
            return;
        }
        let mut entries = self.entries.lock();
        let Entries {
            map,
            confirmed,
            prune_at,
        } = &mut *entries;
        let now = Instant::now();
        if map.len() >= *prune_at && !map.contains_key(app_key) {
            let served = self.ttl + self.stale;
            map.retain(|_, entry| entry.record.is_some() && now.duration_since(entry.at) < served);
            *prune_at = MAX_CACHED.max(2 * map.len());
        }
        match record {
            Some(_) => confirmed.insert(app_key.to_owned()),
            None => confirmed.remove(app_key),
        };
        map.insert(
            app_key.to_owned(),
            Entry {
                at: now,
                record: record.clone(),
                tried: None,
            },
        );
    }
}

impl LookupBudget {
    fn new(per_s: u64) -> Self {
        Self {
            per_s,
            left: per_s as f64 * BURST_S,
            filled_at: Instant::now(),
            refusing: false,
        }
    }

    /// Spends one lookup; false when none is left.
    fn spend(&mut self) -> bool {
        if self.per_s == 0 {
            return true;
        }
        let now = Instant::now();
        let full = self.per_s as f64 * BURST_S;
        let refill = now.duration_since(self.filled_at).as_secs_f64() * self.per_s as f64;
        self.left = full.min(self.left + refill);
        self.filled_at = now;
        self.refusing &= self.left < full;
        if self.left >= 1.0 {
            self.left -= 1.0;
            return true;
        }
        if !self.refusing {
            tracing::warn!(message = "app_lookups_limited", per_s = self.per_s);
            self.refusing = true;
        }
        false
    }
}

/// The limits among a store's fields: names that are not limits are ignored.
#[cfg(any(feature = "redis", feature = "database"))]
pub(super) fn own_limits<'a>(
    fields: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<OwnLimits, String> {
    let mut own = OwnLimits::default();
    for (name, value) in fields {
        own.set(name, value)?;
    }
    Ok(own)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};

    use super::*;

    /// A store that knows the apps whose key starts with `real`, counts its lookups, the most that
    /// ran at once, and fails while `down`.
    #[derive(Default)]
    struct Store {
        lookups: AtomicUsize,
        running: AtomicUsize,
        most_running: AtomicUsize,
        down: AtomicBool,
        delay: Duration,
    }

    struct Shared(Arc<Store>);

    #[async_trait]
    impl AppRepository for Shared {
        async fn find(&self, app_key: &str) -> Result<Option<AppRecord>, LookupError> {
            self.0.lookups.fetch_add(1, Relaxed);
            let running = self.0.running.fetch_add(1, Relaxed) + 1;
            self.0.most_running.fetch_max(running, Relaxed);
            if !self.0.delay.is_zero() {
                tokio::time::sleep(self.0.delay).await;
            }
            self.0.running.fetch_sub(1, Relaxed);
            if self.0.down.load(Relaxed) {
                return Err(LookupError("down".into()));
            }
            let record = || AppRecord {
                secret: Arc::from(&b"secret"[..]),
                limits: Ok(OwnLimits::default()),
            };
            Ok(app_key.starts_with("real").then(record))
        }
    }

    fn cache(store: &Arc<Store>) -> Arc<Cached> {
        budgeted(store, Duration::from_secs(60), 0)
    }

    /// A cache whose lookups of keys the store has not confirmed spend from a budget of `per_s`.
    fn budgeted(store: &Arc<Store>, ttl: Duration, per_s: u64) -> Arc<Cached> {
        Arc::new(Cached {
            store: Box::new(Shared(store.clone())),
            entries: Mutex::default(),
            ttl,
            stale: Duration::from_secs(300),
            misses: Semaphore::new(MISS_LOOKUPS),
            unknown_keys: Mutex::new(LookupBudget::new(per_s)),
        })
    }

    #[tokio::test(start_paused = true)]
    async fn keys_not_known_to_exist_spend_from_a_budget_that_known_apps_never_touch() {
        let store = Arc::new(Store::default());
        let cache = budgeted(&store, Duration::from_secs(60), 1);
        let made_up = |n| format!("made-up-{n}");
        assert!(cache.find("real-1").await.unwrap().is_some());
        // A full budget holds ten seconds' worth, so 9 lookups are left after real-1.
        for n in 0..9 {
            assert!(cache.find(&made_up(n)).await.unwrap().is_none());
        }
        let refused = cache.find(&made_up(9)).await.unwrap_err();
        assert_eq!(refused.0, "too many lookups of app keys not known to exist");
        assert_eq!(
            store.lookups.load(Relaxed),
            10,
            "a refusal never reaches the store"
        );
        assert!(
            cache.find("real-2").await.is_err(),
            "a new app waits like any unknown key"
        );
        // Past every answer's TTL and real-1's stale time, with the budget full again: unknown
        // answers are asked again within it.
        tokio::time::advance(Duration::from_secs(361)).await;
        for n in 0..10 {
            assert!(cache.find(&made_up(n)).await.unwrap().is_none());
        }
        assert!(cache.find(&made_up(10)).await.is_err());
        assert!(
            cache.find("real-1").await.unwrap().is_some(),
            "a confirmed app is never limited"
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(
            cache.find("real-2").await.unwrap().is_some(),
            "the budget refills at its rate"
        );
        assert_eq!(store.lookups.load(Relaxed), 22);
    }

    #[tokio::test(start_paused = true)]
    async fn a_flood_that_prunes_the_cache_never_gets_a_confirmed_app_limited() {
        let store = Arc::new(Store::default());
        let cache = budgeted(&store, Duration::from_secs(60), 1_000);
        assert!(cache.find("real-1").await.unwrap().is_some());
        // Idle past its TTL and stale time, real-1's answer is one a prune drops.
        tokio::time::advance(Duration::from_secs(361)).await;
        for n in 0..MAX_CACHED {
            assert!(cache.find(&format!("made-up-{n}")).await.unwrap().is_none());
        }
        assert!(!cache.entries.lock().map.contains_key("real-1"));
        assert!(cache.find("made-up").await.is_err(), "the budget is spent");
        assert!(cache.find("real-1").await.unwrap().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_cache_lookups_are_never_limited() {
        let store = Arc::new(Store::default());
        let cache = budgeted(&store, Duration::ZERO, 1);
        for n in 0..20 {
            assert!(cache.find(&format!("made-up-{n}")).await.unwrap().is_none());
        }
        assert_eq!(store.lookups.load(Relaxed), 20);
    }

    /// Counts the events logged while it is the default subscriber.
    struct Events(Arc<AtomicUsize>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Events {
        fn on_event(&self, _: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_flood_of_refusals_logs_once_until_the_budget_is_full_again() {
        use tracing_subscriber::{filter::LevelFilter, layer::SubscriberExt};
        let warnings = Arc::new(AtomicUsize::new(0));
        let logs = tracing_subscriber::registry().with(Events(warnings.clone()));
        // tracing remembers, for every thread, whether a log line is on, from the subscribers it
        // knows. Knowing just one, it asks the subscriber of whichever thread reaches the line
        // first, and another test's thread, without one, would turn these warnings off. Knowing
        // two, it asks both. The second logs nothing, so no line is on before both are known.
        let _second = tracing::Dispatch::new(tracing_subscriber::registry().with(LevelFilter::OFF));
        let _logs = tracing::subscriber::set_default(logs);
        let mut budget = LookupBudget::new(1);
        let mut spent = |tries| (0..tries).filter(|_| budget.spend()).count();
        assert_eq!(spent(15), 10);
        // Each refill is spent at once, so the refusals go on as one flood.
        for _ in 0..30 {
            tokio::time::advance(Duration::from_secs(1)).await;
            assert_eq!(spent(5), 1);
        }
        assert_eq!(warnings.load(Relaxed), 1);
        // Nine seconds' worth is not yet full: the flood goes on.
        tokio::time::advance(Duration::from_secs(9)).await;
        assert_eq!(spent(15), 9);
        assert_eq!(warnings.load(Relaxed), 1);
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(spent(15), 10);
        assert_eq!(warnings.load(Relaxed), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_crowd_asking_for_a_missing_app_costs_at_most_four_lookups() {
        let store = Arc::new(Store {
            delay: Duration::from_millis(10),
            ..Store::default()
        });
        // Ten lookups' worth of budget: the crowds spend only for the lookups that run.
        let cache = budgeted(&store, Duration::from_secs(60), 1);
        let crowd = |app_key: &'static str| -> Vec<_> {
            let find = |cache: Arc<Cached>| async move { cache.find(app_key).await.unwrap() };
            (0..100)
                .map(|_| tokio::spawn(find(cache.clone())))
                .collect()
        };
        for find in crowd("real") {
            assert!(find.await.unwrap().is_some());
        }
        for find in crowd("made-up") {
            assert!(find.await.unwrap().is_none());
        }
        assert!(store.lookups.load(Relaxed) <= 2 * MISS_LOOKUPS);
    }

    #[tokio::test]
    async fn made_up_app_keys_never_push_known_apps_out_of_the_cache() {
        let store = Arc::new(Store::default());
        let cache = cache(&store);
        assert!(cache.find("real").await.unwrap().is_some());
        for n in 0..MAX_CACHED + 10 {
            assert!(cache.find(&format!("made-up-{n}")).await.unwrap().is_none());
        }
        store.down.store(true, Relaxed);
        assert!(cache.find("real").await.unwrap().is_some());
        assert!(cache.entries.lock().map.len() <= MAX_CACHED);
    }

    #[tokio::test]
    async fn unknown_answers_are_cached_beside_many_known_apps() {
        let store = Arc::new(Store::default());
        let cache = cache(&store);
        for n in 0..2 * MAX_CACHED {
            let key = if n < 6_000 { "real" } else { "made-up" };
            cache.find(&format!("{key}-{n}")).await.unwrap();
        }
        let lookups = store.lookups.load(Relaxed);
        for _ in 0..2 {
            assert!(cache.find("deleted").await.unwrap().is_none());
        }
        assert_eq!(store.lookups.load(Relaxed), lookups + 1);
    }

    #[tokio::test(start_paused = true)]
    async fn unknown_answers_past_their_ttl_are_looked_up_again_within_the_misses() {
        let store = Arc::new(Store {
            delay: Duration::from_millis(10),
            ..Store::default()
        });
        let cache = cache(&store);
        let keys: Vec<String> = (0..100).map(|n| format!("made-up-{n}")).collect();
        for key in &keys {
            assert!(cache.find(key).await.unwrap().is_none());
        }
        tokio::time::sleep(Duration::from_secs(61)).await;
        let finds: Vec<_> = (keys.iter().cloned())
            .map(|key| {
                let cache = cache.clone();
                tokio::spawn(async move { cache.find(&key).await.unwrap().is_none() })
            })
            .collect();
        for find in finds {
            assert!(find.await.unwrap());
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(store.lookups.load(Relaxed), 200);
        assert!(store.most_running.load(Relaxed) <= MISS_LOOKUPS);
    }

    #[tokio::test(start_paused = true)]
    async fn the_cache_forgets_the_answers_it_no_longer_serves() {
        let cache = cache(&Arc::new(Store::default()));
        for n in 0..MAX_CACHED + 5_000 {
            assert!(cache.find(&format!("real-{n}")).await.unwrap().is_some());
        }
        // Past the stale time, these apps would be looked up again: newer ones take their place.
        tokio::time::sleep(Duration::from_secs(361)).await;
        for n in 0..6_000 {
            assert!(
                cache
                    .find(&format!("real-new-{n}"))
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        assert!(cache.entries.lock().map.len() <= MAX_CACHED);
    }

    // Review finding: a prune forgets answers, never the keys the store confirmed, and nothing
    // else bounds them: they stay until the store answers unknown for them, however many.
    #[tokio::test(start_paused = true)]
    async fn the_keys_the_store_confirmed_are_kept_when_their_answers_are_forgotten() {
        let cache = cache(&Arc::new(Store::default()));
        for n in 0..MAX_CACHED {
            assert!(cache.find(&format!("real-{n}")).await.unwrap().is_some());
        }
        // Past the stale time, the next new answer makes the cache forget all of these.
        tokio::time::sleep(Duration::from_secs(361)).await;
        assert!(cache.find("real-new").await.unwrap().is_some());
        let entries = cache.entries.lock();
        assert_eq!(entries.map.len(), 1);
        assert_eq!(entries.confirmed.len(), MAX_CACHED + 1);
    }
}
