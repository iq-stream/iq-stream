//! App authentication against real stores, Redis and PostgreSQL (see the README's configuration).
//! A store comes from IQ_TEST_REDIS_URL or IQ_TEST_DATABASE_URL, else is started for these tests
//! and stopped when the tests end; without either, its tests pass with a printed note.

mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{SECRET, basic, health_credentials, health_key, json, publish, send, server};
use iq_stream::auth::{Scope, token};
use iq_stream::{Config, Server};
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::OnceCell;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::sleep;

const STRONG: &str = "store-app-secret-0123456789abcdef0123";
const RENEWED: &str = "renewed-app-secret-0123456789abcdef01";

#[tokio::test]
async fn redis_get_under_the_default_prefix() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "iq:app:redis-default", STRONG]).await;
    let addr = server(&[("APPS_REPOSITORY", "redis"), ("APPS_REDIS_URL", url)]).await;
    assert_eq!(publish_status(addr, "redis-default", STRONG).await, 200);
}

#[tokio::test]
async fn redis_get_under_a_custom_prefix() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "apps/redis-custom", STRONG]).await;
    redis_do(url, &["SET", "iq:app:redis-custom-default-only", STRONG]).await;
    let addr = server(&[
        ("APPS_REPOSITORY", "redis"),
        ("APPS_REDIS_URL", url),
        ("APPS_REDIS_PREFIX", "apps/"),
    ])
    .await;
    assert_eq!(publish_status(addr, "redis-custom", STRONG).await, 200);
    assert_eq!(
        publish_status(addr, "redis-custom-default-only", STRONG).await,
        401
    );
}

#[tokio::test]
async fn redis_hget_from_a_hash() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["HSET", "iq:apps", "redis-hashed", STRONG]).await;
    let addr = server(&[
        ("APPS_REPOSITORY", "redis"),
        ("APPS_REDIS_URL", url),
        ("APPS_REDIS_HASH", "iq:apps"),
    ])
    .await;
    assert_eq!(publish_status(addr, "redis-hashed", STRONG).await, 200);
}

#[tokio::test]
async fn redis_limits_hash_gives_an_app_its_own_limits() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "iq:app:redis-limited", STRONG]).await;
    redis_do(
        url,
        &[
            "HSET",
            "iq:limits:redis-limited",
            "max_subscribers_per_stream",
            "1",
        ],
    )
    .await;
    let settings = [
        ("APPS_REPOSITORY", "redis"),
        ("APPS_REDIS_URL", url),
        ("APPS_REDIS_LIMITS_PREFIX", "iq:limits:"),
    ];
    let addr = server(&settings).await;
    let (count, refusal) = admitted(addr, "redis-limited", STRONG).await;
    assert_eq!(count, 1);
    assert!(refusal.starts_with("HTTP/1.1 429"), "{refusal}");
    assert_eq!(json(&refusal)["error"], "too_many_subscribers");
}

#[tokio::test]
async fn redis_unknown_app_is_unauthorized() {
    let Some(url) = redis().await else { return };
    let addr = server(&[("APPS_REPOSITORY", "redis"), ("APPS_REDIS_URL", url)]).await;
    assert_eq!(
        publish_status(addr, "redis-never-stored", STRONG).await,
        401
    );
}

#[tokio::test]
async fn redis_weak_secret_is_unauthorized() {
    let Some(url) = redis().await else { return };
    // One byte short of the 32 the server requires.
    let weak = &STRONG[..31];
    redis_do(url, &["SET", "iq:app:redis-weak", weak]).await;
    let addr = server(&[("APPS_REPOSITORY", "redis"), ("APPS_REDIS_URL", url)]).await;
    assert_eq!(publish_status(addr, "redis-weak", weak).await, 401);
}

#[tokio::test]
async fn redis_invalid_limit_is_unavailable() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "iq:app:redis-bad-limit", STRONG]).await;
    redis_do(
        url,
        &[
            "HSET",
            "iq:limits:redis-bad-limit",
            "max_subscribers_per_stream",
            "lots",
        ],
    )
    .await;
    let settings = [
        ("APPS_REPOSITORY", "redis"),
        ("APPS_REDIS_URL", url),
        ("APPS_REDIS_LIMITS_PREFIX", "iq:limits:"),
    ];
    let addr = server(&settings).await;
    assert_eq!(publish_status(addr, "redis-bad-limit", STRONG).await, 503);
}

#[tokio::test]
async fn healthz_gives_each_app_of_the_store_its_own_stats_whatever_its_limits() {
    let Some(url) = redis().await else { return };
    for app in ["redis-health-a", "redis-health-b", "redis-health-bad-limit"] {
        redis_do(url, &["SET", &format!("iq:app:{app}"), STRONG]).await;
    }
    let limits = "iq:limits:redis-health-bad-limit";
    redis_do(url, &["HSET", limits, "max_streams", "lots"]).await;
    let settings = [
        ("APPS_REPOSITORY", "redis"),
        ("APPS_REDIS_URL", url),
        ("APPS_REDIS_LIMITS_PREFIX", "iq:limits:"),
    ];
    let addr = server(&settings).await;
    assert_eq!(publish_status(addr, "redis-health-a", STRONG).await, 200);
    for _ in 0..2 {
        assert_eq!(publish_status(addr, "redis-health-b", STRONG).await, 200);
    }
    let refused = publish_status(addr, "redis-health-bad-limit", STRONG).await;
    assert_eq!(refused, 503);
    let opened = [
        ("redis-health-a", 1),
        ("redis-health-b", 2),
        ("redis-health-bad-limit", 0),
    ];
    for (app, streams) in opened {
        let response = healthz(addr, &health_credentials(app, STRONG)).await;
        assert_eq!(&response[9..12], "200", "{app}");
        let health = json(&response);
        assert_eq!(health["app"], app);
        assert_eq!(health["totals"]["streams"], streams, "{app}");
    }
}

#[tokio::test]
async fn database_default_query() {
    let Some(url) = database().await else { return };
    let row = format!("('db-default', '{STRONG}')");
    sql(
        url,
        format!(
            "DELETE FROM iq_apps WHERE app_key = 'db-default'; INSERT INTO iq_apps VALUES {row}"
        ),
    )
    .await;
    let addr = server(&[("APPS_REPOSITORY", "database"), ("APPS_DATABASE_URL", url)]).await;
    assert_eq!(publish_status(addr, "db-default", STRONG).await, 200);
}

#[tokio::test]
async fn database_query_columns_give_an_app_its_own_limits() {
    let Some(url) = database().await else { return };
    sql(url, apps_table("iq_test_limited_apps", "db-limited", "1")).await;
    let query =
        "SELECT secret, max_subscribers_per_stream FROM iq_test_limited_apps WHERE name = $1";
    let addr = server(&[
        ("APPS_REPOSITORY", "database"),
        ("APPS_DATABASE_URL", url),
        ("APPS_DATABASE_QUERY", query),
    ])
    .await;
    let (count, refusal) = admitted(addr, "db-limited", STRONG).await;
    assert_eq!(count, 1);
    assert_eq!(json(&refusal)["error"], "too_many_subscribers");
}

#[tokio::test]
async fn database_null_limit_keeps_the_setting() {
    let Some(url) = database().await else { return };
    sql(
        url,
        apps_table("iq_test_null_limit_apps", "db-null-limit", "NULL"),
    )
    .await;
    let query =
        "SELECT secret, max_subscribers_per_stream FROM iq_test_null_limit_apps WHERE name = $1";
    let addr = server(&[
        ("APPS_REPOSITORY", "database"),
        ("APPS_DATABASE_URL", url),
        ("APPS_DATABASE_QUERY", query),
        ("MAX_SUBSCRIBERS_PER_STREAM", "2"),
    ])
    .await;
    assert_eq!(admitted(addr, "db-null-limit", STRONG).await.0, 2);
}

#[tokio::test]
async fn database_float_or_boolean_column_is_unavailable_as_a_limit_and_ignored_under_another_name()
{
    let Some(url) = database().await else { return };
    sql(
        url,
        apps_table("iq_test_float_limit_apps", "db-float-limit", "1"),
    )
    .await;
    for column_type in ["double precision", "real", "boolean"] {
        for (name, status) in [("max_subscribers_per_stream", 503), ("anything_else", 200)] {
            let query = format!(
                "SELECT secret, max_subscribers_per_stream::{column_type} AS {name} FROM iq_test_float_limit_apps WHERE name = $1"
            );
            let addr = server(&[
                ("APPS_REPOSITORY", "database"),
                ("APPS_DATABASE_URL", url),
                ("APPS_DATABASE_QUERY", &query),
            ])
            .await;
            let published = publish_status(addr, "db-float-limit", STRONG).await;
            assert_eq!(published, status, "{column_type} as {name}");
        }
    }
}

#[tokio::test]
async fn database_query_on_a_wrong_table_or_column_stops_startup() {
    let Some(url) = database().await else { return };
    for query in [
        "SELECT app_secret FROM no_such_table WHERE app_key = $1",
        "SELECT no_such_column FROM iq_apps WHERE app_key = $1",
        // Columns of types the driver does not read: no app's row could be read.
        "SELECT app_secret, now() FROM iq_apps WHERE app_key = $1",
        "SELECT app_secret, 1.5 AS max_streams FROM iq_apps WHERE app_key = $1",
    ] {
        let settings = [
            ("APPS_REPOSITORY", "database"),
            ("APPS_DATABASE_URL", url),
            ("APPS_DATABASE_QUERY", query),
        ];
        let error = startup_error(&settings).await;
        assert!(error.contains("APPS_DATABASE_QUERY"), "{error}");
    }
}

// The driver cannot describe a key compared with a char(n) column, which is no reason to refuse a
// query whose rows it reads.
#[tokio::test]
async fn database_key_in_a_char_column_starts_and_is_found() {
    let Some(url) = database().await else { return };
    let table = apps_table("iq_test_char_key_apps", "db-char-key", "NULL");
    let retyped = "ALTER TABLE iq_test_char_key_apps ALTER COLUMN name TYPE char(16)";
    sql(url, format!("{table}; {retyped}")).await;
    let addr = server(&[
        ("APPS_REPOSITORY", "database"),
        ("APPS_DATABASE_URL", url),
        (
            "APPS_DATABASE_QUERY",
            "SELECT secret FROM iq_test_char_key_apps WHERE name = $1",
        ),
    ])
    .await;
    assert_eq!(publish_status(addr, "db-char-key", STRONG).await, 200);
}

// Returned as char(n) beside such a key, a column no row of which the driver reads stops startup,
// rather than failing every lookup, whether the driver keeps its prepared statements or not.
#[tokio::test]
async fn database_char_column_beside_a_key_compared_with_one_stops_startup() {
    let Some(url) = database().await else { return };
    let table = apps_table("iq_test_char_column_apps", "db-char-column", "NULL");
    let retyped = "ALTER TABLE iq_test_char_column_apps ALTER COLUMN name TYPE char(16)";
    sql(url, format!("{table}; {retyped}")).await;
    let separator = if url.contains('?') { '&' } else { '?' };
    let uncached = format!("{url}{separator}statement-cache-capacity=0");
    for url in [url, &uncached] {
        let settings = [
            ("APPS_REPOSITORY", "database"),
            ("APPS_DATABASE_URL", url),
            (
                "APPS_DATABASE_QUERY",
                "SELECT secret, name AS app_key FROM iq_test_char_column_apps WHERE name = $1",
            ),
        ];
        let error = startup_error(&settings).await;
        assert!(error.contains("APPS_DATABASE_QUERY"), "{url}: {error}");
    }
}

// A database may match keys more loosely than the server tells apps apart, as MySQL's default
// collation does: each spelling of a key would be an app of its own, with limits of its own.
#[tokio::test]
async fn database_key_matched_loosely_is_unknown_when_the_query_returns_the_stored_key() {
    let Some(url) = database().await else { return };
    sql(url, apps_table("iq_test_loose_apps", "db-loose", "NULL")).await;
    let addr = server(&[
        ("APPS_REPOSITORY", "database"),
        ("APPS_DATABASE_URL", url),
        (
            "APPS_DATABASE_QUERY",
            "SELECT secret, name AS app_key FROM iq_test_loose_apps WHERE lower(name) = lower($1)",
        ),
    ])
    .await;
    assert_eq!(publish_status(addr, "db-loose", STRONG).await, 200);
    for spelling in ["DB-LOOSE", "Db-Loose"] {
        let status = publish_status(addr, spelling, STRONG).await;
        assert_eq!(status, 401, "{spelling}");
    }
}

// Without `app_key` among its columns, whatever row the query returns is the app's: a key spliced
// into the query could return a secret of its own choosing.
#[tokio::test]
async fn database_key_written_as_sql_never_chooses_its_own_secret() {
    let Some(url) = database().await else { return };
    let addr = server(&[
        ("APPS_REPOSITORY", "database"),
        ("APPS_DATABASE_URL", url),
        (
            "APPS_DATABASE_QUERY",
            "SELECT app_secret FROM iq_apps WHERE app_key = $1",
        ),
    ])
    .await;
    let chosen = "attacker-chosen-secret-0123456789abcdef";
    let injected = format!("nobody'UNION/**/SELECT/**/'{chosen}'--");
    assert_eq!(publish_status(addr, &injected, chosen).await, 401);
}

#[tokio::test]
async fn database_lookup_is_waited_for_up_to_three_seconds_then_gets_503() {
    let Some(url) = database().await else { return };
    let table = apps_table("iq_test_slow_apps", "db-slow", "NULL");
    let hanging = format!("INSERT INTO iq_test_slow_apps VALUES ('db-hanging', '{STRONG}', NULL)");
    sql(url, format!("{table}; {hanging}")).await;
    let addr = server(&[
        ("APPS_REPOSITORY", "database"),
        ("APPS_DATABASE_URL", url),
        (
            "APPS_DATABASE_QUERY",
            "SELECT secret FROM iq_test_slow_apps, pg_sleep(CASE $1 WHEN 'db-slow' THEN 1.5 WHEN 'db-hanging' THEN 10 ELSE 0 END) WHERE name = $1",
        ),
    ])
    .await;
    assert_eq!(publish_status(addr, "db-slow", STRONG).await, 200);
    let started = Instant::now();
    assert_eq!(publish_status(addr, "db-hanging", STRONG).await, 503);
    let waited = started.elapsed();
    assert!(
        (Duration::from_millis(2900)..Duration::from_secs(4)).contains(&waited),
        "{waited:?}"
    );
}

#[tokio::test]
async fn redis_lookup_is_waited_for_up_to_three_seconds() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "iq:app:redis-slow", STRONG]).await;
    let (url, frozen) = freezable_relay(url).await;
    let addr = server(&[("APPS_REPOSITORY", "redis"), ("APPS_REDIS_URL", &url)]).await;
    frozen.store(true, Ordering::SeqCst);
    let publishing = tokio::spawn(publish_status(addr, "redis-slow", STRONG));
    sleep(Duration::from_millis(1500)).await;
    frozen.store(false, Ordering::SeqCst);
    assert_eq!(publishing.await.unwrap(), 200);
}

#[tokio::test]
async fn an_unreachable_redis_stops_startup() {
    let url = format!("redis://127.0.0.1:{}", free_port());
    let error = startup_error(&[("APPS_REPOSITORY", "redis"), ("APPS_REDIS_URL", &url)]).await;
    assert!(error.contains("APPS_REDIS_URL"), "{error}");
}

#[tokio::test]
async fn an_unreachable_database_stops_startup() {
    let url = format!("postgres://postgres@127.0.0.1:{}/postgres", free_port());
    let error =
        startup_error(&[("APPS_REPOSITORY", "database"), ("APPS_DATABASE_URL", &url)]).await;
    assert!(error.contains("APPS_DATABASE_URL"), "{error}");
}

#[tokio::test]
async fn the_single_app_works_while_the_store_is_down() {
    let Some(url) = redis().await else { return };
    let (url, relay) = relay(url).await;
    let addr = server(&[("APPS_REPOSITORY", "redis"), ("APPS_REDIS_URL", &url)]).await;
    relay.abort();
    relay.await.unwrap_err();
    // The store is down: an app it never answered for gets 503.
    assert_eq!(
        publish_status(addr, "redis-never-stored", STRONG).await,
        503
    );
    assert_eq!(publish_status(addr, "demo-app", SECRET).await, 200);
    let credentials = health_credentials("redis-never-stored", STRONG);
    let unavailable = healthz(addr, &credentials).await;
    assert_eq!(
        (&unavailable[9..12], json(&unavailable)),
        ("503", serde_json::json!({"error": "unavailable"}))
    );
    // Credentials the wrong way round are refused before any lookup.
    let swapped = basic(&format!("{}:redis-never-stored", health_key(STRONG)));
    assert_eq!(&healthz(addr, &swapped).await[9..12], "401");
    let single = health_credentials("demo-app", SECRET);
    assert_eq!(&healthz(addr, &single).await[9..12], "200");
}

#[tokio::test]
async fn the_app_of_the_environment_is_never_replaced_by_a_store_app_of_the_same_key() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "iq:app:demo-app", STRONG]).await;
    let addr = server(&[("APPS_REPOSITORY", "redis"), ("APPS_REDIS_URL", url)]).await;
    assert_eq!(publish_status(addr, "demo-app", SECRET).await, 200);
    assert_eq!(publish_status(addr, "demo-app", STRONG).await, 401);
    let store_app = health_credentials("demo-app", STRONG);
    assert_eq!(&healthz(addr, &store_app).await[9..12], "401");
}

#[tokio::test]
async fn an_answer_is_reused_for_the_cache_ttl() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "iq:app:redis-cached", STRONG]).await;
    let settings = [
        ("APPS_REPOSITORY", "redis"),
        ("APPS_REDIS_URL", url),
        ("APPS_CACHE_TTL_MS", "1500"),
        ("APPS_CACHE_STALE_MS", "0"),
    ];
    let addr = server(&settings).await;
    assert_eq!(publish_status(addr, "redis-cached", STRONG).await, 200);
    redis_do(url, &["SET", "iq:app:redis-cached", RENEWED]).await;
    assert_eq!(publish_status(addr, "redis-cached", STRONG).await, 200);
    assert_eq!(publish_status(addr, "redis-cached", RENEWED).await, 401);
    sleep(Duration::from_millis(2000)).await;
    assert_eq!(publish_status(addr, "redis-cached", RENEWED).await, 200);
    assert_eq!(publish_status(addr, "redis-cached", STRONG).await, 401);
}

// Past the TTL a known app's answer still serves, but the first request to find it stale starts
// its refresh: an app deleted from the store is refused from then on, not up to a second later.
#[tokio::test]
async fn a_stale_answer_is_refreshed_by_the_first_request_past_the_cache_ttl() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "iq:app:redis-revoked", STRONG]).await;
    let settings = [
        ("APPS_REPOSITORY", "redis"),
        ("APPS_REDIS_URL", url),
        ("APPS_CACHE_TTL_MS", "300"),
    ];
    let addr = server(&settings).await;
    assert_eq!(publish_status(addr, "redis-revoked", STRONG).await, 200);
    redis_do(url, &["DEL", "iq:app:redis-revoked"]).await;
    sleep(Duration::from_millis(400)).await;
    assert_eq!(publish_status(addr, "redis-revoked", STRONG).await, 200);
    sleep(Duration::from_millis(100)).await;
    assert_eq!(publish_status(addr, "redis-revoked", STRONG).await, 401);
}

#[tokio::test]
async fn a_known_app_outlives_the_store_for_the_stale_time() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "iq:app:redis-stale", STRONG]).await;
    let (url, relay) = relay(url).await;
    let settings = [
        ("APPS_REPOSITORY", "redis"),
        ("APPS_REDIS_URL", &url),
        ("APPS_CACHE_TTL_MS", "100"),
        ("APPS_CACHE_STALE_MS", "1000"),
    ];
    let addr = server(&settings).await;
    assert_eq!(publish_status(addr, "redis-stale", STRONG).await, 200);
    relay.abort();
    relay.await.unwrap_err();
    // Past the TTL, within the stale time.
    sleep(Duration::from_millis(300)).await;
    assert_eq!(publish_status(addr, "redis-stale", STRONG).await, 200);
    assert_eq!(
        publish_status(addr, "redis-never-stored", STRONG).await,
        503
    );
    // Past both.
    sleep(Duration::from_millis(1500)).await;
    assert_eq!(publish_status(addr, "redis-stale", STRONG).await, 503);
}

#[tokio::test]
async fn a_cache_ttl_of_zero_asks_the_store_every_time() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "iq:app:redis-uncached", STRONG]).await;
    let addr = server(&[
        ("APPS_REPOSITORY", "redis"),
        ("APPS_REDIS_URL", url),
        ("APPS_CACHE_TTL_MS", "0"),
    ])
    .await;
    assert_eq!(publish_status(addr, "redis-uncached", STRONG).await, 200);
    redis_do(url, &["SET", "iq:app:redis-uncached", RENEWED]).await;
    assert_eq!(publish_status(addr, "redis-uncached", RENEWED).await, 200);
    assert_eq!(publish_status(addr, "redis-uncached", STRONG).await, 401);
}

#[tokio::test]
async fn made_up_app_keys_get_503_past_their_budget_while_known_apps_go_on() {
    let Some(url) = redis().await else { return };
    redis_do(url, &["SET", "iq:app:redis-budgeted", STRONG]).await;
    let redis = [("APPS_REPOSITORY", "redis"), ("APPS_REDIS_URL", url)];
    let limited = server(&[redis[0], redis[1], ("APPS_UNKNOWN_KEY_LOOKUPS_PER_S", "1")]).await;
    assert_eq!(publish_status(limited, "redis-budgeted", STRONG).await, 200);
    let mut statuses = Vec::new();
    while !statuses.contains(&503) && statuses.len() < 20 {
        let made_up = format!("redis-made-up-{}", statuses.len());
        statuses.push(publish_status(limited, &made_up, STRONG).await);
    }
    // Ten seconds' worth, one spent on redis-budgeted; a slow run may refill one more.
    let looked_up = statuses.iter().take_while(|status| **status == 401).count();
    assert!((9..=10).contains(&looked_up), "{statuses:?}");
    assert_eq!(statuses[looked_up..], [503], "{statuses:?}");
    assert_eq!(publish_status(limited, "redis-budgeted", STRONG).await, 200);
    let unlimited = server(&[redis[0], redis[1], ("APPS_UNKNOWN_KEY_LOOKUPS_PER_S", "0")]).await;
    for n in 0..20 {
        let status = publish_status(unlimited, &format!("redis-made-up-{n}"), STRONG).await;
        assert_eq!(status, 401);
    }
}

#[tokio::test]
async fn tokens_with_an_app_key_no_app_could_have_never_spend_the_unknown_key_budget() {
    let Some(url) = redis().await else { return };
    let addr = server(&[
        ("APPS_REPOSITORY", "redis"),
        ("APPS_REDIS_URL", url),
        ("APPS_UNKNOWN_KEY_LOOKUPS_PER_S", "1"),
    ])
    .await;
    for app in ["", "redis made up", &"a".repeat(257)] {
        assert_eq!(publish_status(addr, app, STRONG).await, 401, "{app:?}");
    }
    // The budget still holds all ten seconds' worth.
    for n in 0..10 {
        let status = publish_status(addr, &format!("redis-made-up-{n}"), STRONG).await;
        assert_eq!(status, 401);
    }
}

fn token_for(scope: Scope, app: &str, secret: &str, stream: &str) -> String {
    let exp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 600;
    token::mint(scope, app, secret.as_bytes(), stream, exp)
}

fn new_stream_id() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "apps-test-stream-{:04}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// The status of a one-frame publish to a new stream, by `app` with a token signed by `secret`.
async fn publish_status(addr: SocketAddr, app: &str, secret: &str) -> u16 {
    let id = new_stream_id();
    let request = publish(
        &id,
        &token_for(Scope::Publish, app, secret, &id),
        "",
        "{\"data\":\"hi\"}\n{\"close\":\"end\"}\n",
    );
    send(addr, request).await[9..12].parse().unwrap()
}

/// `GET /healthz` with the `Authorization` header `credentials`.
async fn healthz(addr: SocketAddr, credentials: &str) -> String {
    let request =
        format!("GET /healthz HTTP/1.1\r\nHost: x\r\n{credentials}Connection: close\r\n\r\n");
    send(addr, request).await
}

/// How many subscribers one new stream of `app` admits (up to 5), and the answer to the next.
async fn admitted(addr: SocketAddr, app: &str, secret: &str) -> (usize, String) {
    let id = new_stream_id();
    let token = token_for(Scope::Subscribe, app, secret, &id);
    let request =
        format!("GET /{id}?token={token} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    let mut open = Vec::new();
    while open.len() < 5 {
        let mut connection = TcpStream::connect(addr).await.unwrap();
        connection.write_all(request.as_bytes()).await.unwrap();
        let mut answer = vec![0; 12];
        connection.read_exact(&mut answer).await.unwrap();
        if answer != b"HTTP/1.1 200" {
            connection.read_to_end(&mut answer).await.unwrap();
            return (open.len(), String::from_utf8(answer).unwrap());
        }
        open.push(connection);
    }
    (open.len(), String::new())
}

/// Why a server with `settings` does not start.
async fn startup_error(settings: &[(&str, &str)]) -> String {
    let port = free_port().to_string();
    let env: HashMap<String, String> = [("HOST", "127.0.0.1"), ("PORT", port.as_str())]
        .iter()
        .chain(settings)
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    Server::start(Config::from_env(&env).unwrap())
        .await
        .err()
        .expect("the server started")
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The Redis `url` through a relay whose task, once aborted, is a store gone down: it refuses new
/// connections and has dropped the open ones.
async fn relay(url: &str) -> (String, JoinHandle<()>) {
    let (url, store, listener) = relayed(url).await;
    let task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        while let Ok((mut client, _)) = listener.accept().await {
            let store = store.clone();
            connections.spawn(async move {
                if let Ok(mut store) = TcpStream::connect(store).await {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut store).await;
                }
            });
        }
    });
    (url, task)
}

/// The Redis `url` through a relay that holds the store's answers back while `frozen` is set: a
/// store that hangs, its connections open.
async fn freezable_relay(url: &str) -> (String, Arc<AtomicBool>) {
    let (url, store, listener) = relayed(url).await;
    let frozen = Arc::new(AtomicBool::new(false));
    let gate = frozen.clone();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (store, gate) = (store.clone(), gate.clone());
            tokio::spawn(async move {
                let Ok(store) = TcpStream::connect(store).await else {
                    return;
                };
                let (mut client_read, mut client_write) = client.into_split();
                let (mut store_read, mut store_write) = store.into_split();
                tokio::spawn(
                    async move { tokio::io::copy(&mut client_read, &mut store_write).await },
                );
                let mut answer = [0; 16 * 1024];
                while let Ok(read @ 1..) = store_read.read(&mut answer).await {
                    while gate.load(Ordering::SeqCst) {
                        sleep(Duration::from_millis(10)).await;
                    }
                    if client_write.write_all(&answer[..read]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (url, frozen)
}

/// A listener to stand in for the Redis store of `url`: the URL that leads to it instead, and the
/// store's address.
async fn relayed(url: &str) -> (String, String, TcpListener) {
    let (scheme, rest) = url.split_once("://").unwrap();
    let start = rest.find('@').map_or(0, |at| at + 1);
    let end = rest[start..]
        .find(['/', '?'])
        .map_or(rest.len(), |i| start + i);
    let store = match &rest[start..end] {
        host if host.contains(':') => host.to_owned(),
        host => format!("{host}:6379"),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "{scheme}://{}{}{}",
        &rest[..start],
        listener.local_addr().unwrap(),
        &rest[end..]
    );
    (url, store, listener)
}

async fn redis_do(url: &str, command: &[&str]) {
    let mut redis = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let mut cmd = redis::Cmd::new();
    for arg in command {
        cmd.arg(*arg);
    }
    cmd.exec_async(&mut redis).await.unwrap();
}

async fn sql(url: &str, statements: String) {
    let mut db = PgConnection::connect(url).await.unwrap();
    sqlx::raw_sql(AssertSqlSafe(statements))
        .execute(&mut db)
        .await
        .unwrap();
}

/// A fresh table `name` holding `app`, with the secret STRONG and `limit` subscribers per stream.
fn apps_table(name: &str, app: &str, limit: &str) -> String {
    format!(
        "DROP TABLE IF EXISTS {name}; CREATE TABLE {name} (name text, secret text, max_subscribers_per_stream int);
         INSERT INTO {name} VALUES ('{app}', '{STRONG}', {limit})"
    )
}

/// IQ_TEST_REDIS_URL, else a throwaway redis-server.
async fn redis() -> Option<&'static str> {
    static URL: OnceCell<Option<String>> = OnceCell::const_new();
    let url = URL.get_or_init(|| async {
        let url = match std::env::var("IQ_TEST_REDIS_URL") {
            Ok(url) => url,
            Err(_) => {
                let port = free_port();
                let server = format!("/usr/bin/redis-server --bind 127.0.0.1 --port {port} --save '' --appendonly no");
                run_while_tests_do(None, "", &server, "");
                format!("redis://127.0.0.1:{port}")
            }
        };
        for _ in 0..50 {
            if let Ok(client) = redis::Client::open(url.as_str())
                && client.get_multiplexed_async_connection().await.is_ok()
            {
                return Some(url);
            }
            sleep(Duration::from_millis(100)).await;
        }
        println!("note: skipping the Redis tests: set IQ_TEST_REDIS_URL, or install /usr/bin/redis-server");
        None
    });
    url.await.as_deref()
}

/// IQ_TEST_DATABASE_URL, else a throwaway PostgreSQL; either way with the default `iq_apps` table.
async fn database() -> Option<&'static str> {
    static URL: OnceCell<Option<String>> = OnceCell::const_new();
    let url = URL.get_or_init(|| async {
        let url = match std::env::var("IQ_TEST_DATABASE_URL") {
            Ok(url) => url,
            Err(_) => throwaway_postgres()?,
        };
        for _ in 0..100 {
            if let Ok(mut db) = PgConnection::connect(&url).await {
                let table = "CREATE TABLE IF NOT EXISTS iq_apps (app_key text, app_secret text)";
                sqlx::raw_sql(table).execute(&mut db).await.unwrap();
                return Some(url);
            }
            sleep(Duration::from_millis(100)).await;
        }
        println!(
            "note: skipping the database tests: set IQ_TEST_DATABASE_URL, or install PostgreSQL"
        );
        None
    });
    url.await.as_deref()
}

/// PostgreSQL from /usr/lib/postgresql, in a data directory under /tmp. It refuses to run as
/// root, so root runs it as `postgres`, or `nobody`.
fn throwaway_postgres() -> Option<String> {
    let bin = std::fs::read_dir("/usr/lib/postgresql")
        .ok()?
        .filter_map(|v| Some(v.ok()?.path().join("bin")))
        .max()?;
    let bin = bin.display();
    let (port, dir) = (
        free_port(),
        format!("/tmp/iq-apps-test-{}", std::process::id()),
    );
    // SAFETY: geteuid has no preconditions.
    let user = (unsafe { libc::geteuid() } == 0).then(|| {
        let postgres = Command::new("id")
            .arg("postgres")
            .stdout(Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        if postgres { "postgres" } else { "nobody" }
    });
    let setup = format!(
        "rm -rf {dir}; mkdir {dir} && {bin}/initdb -D {dir}/data -A trust -U postgres >/dev/null || exit;"
    );
    let server =
        format!("{bin}/postgres -D {dir}/data -p {port} -k {dir} -c listen_addresses=127.0.0.1");
    run_while_tests_do(user, &setup, &server, &format!("rm -rf {dir}"));
    Some(format!("postgres://postgres@127.0.0.1:{port}/postgres"))
}

/// Runs `server` in the background, as `user` when given, until this test process has exited,
/// however it exited: `setup` before, `cleanup` after.
fn run_while_tests_do(user: Option<&str>, setup: &str, server: &str, cleanup: &str) {
    let pid = std::process::id();
    let script = format!(
        "{setup} {server} >/dev/null 2>&1 & while [ -d /proc/{pid} ]; do sleep 0.2; done; kill -INT $!; wait; {cleanup}"
    );
    let mut command = Command::new(if user.is_some() { "su" } else { "sh" });
    if let Some(user) = user {
        command.args([user, "-s", "/bin/sh"]);
    }
    let _ = command
        .args(["-c", &script])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
}
