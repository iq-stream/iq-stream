//! The environment, read and checked once at startup. Every setting has a default; a value that
//! cannot be used stops the server with a message naming its variable.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use crate::auth::{AppsConfig, RepositoryConfig, token};
use crate::stream::{Limits, RegistryConfig};

#[derive(Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    /// Worker threads of the runtime: every one serves every stream.
    pub workers: usize,
    /// With a certificate, from files or from an authority, the server answers HTTPS itself.
    pub tls: Option<Tls>,
    /// `PLAIN_PORT`: with TLS, a second port that answers plain HTTP, for backends that reach the
    /// server over a private network and need not encrypt their publishes.
    pub plain_port: Option<u16>,
    /// `HTTP2`: HTTP/2 next to HTTP/1.1, by ALPN over TLS, by its preface in cleartext.
    pub http2: bool,
    /// `COMPRESSION`: events are gzipped for the clients that accept it, unless it is `0`.
    pub compression: bool,
    pub cors_origins: Vec<String>,
    /// `LOG_LEVEL`: error, warn, info (the default), debug or trace.
    pub log_level: tracing::Level,
    /// `STATS_KEY`: the operator's bearer token for `GET /stats` and `GET /metrics`, which exist
    /// only with it.
    pub stats_key: Option<String>,
    pub registry: RegistryConfig,
    pub apps: AppsConfig,
}

/// Printed settings may end up in logs, so their secrets print as `<hidden>`: `STATS_KEY` here,
/// and in [`AppsConfig`] `APP_SECRET` and the store's URL, which may hold a password.
impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("workers", &self.workers)
            .field("tls", &self.tls)
            .field("plain_port", &self.plain_port)
            .field("http2", &self.http2)
            .field("compression", &self.compression)
            .field("cors_origins", &self.cors_origins)
            .field("log_level", &self.log_level)
            .field("stats_key", &self.stats_key.as_ref().map(|_| "<hidden>"))
            .field("registry", &self.registry)
            .field("apps", &self.apps)
            .finish()
    }
}

/// How the server gets the certificate it answers HTTPS with.
#[derive(Clone, Debug)]
pub enum Tls {
    /// `TLS_CERT_FILE` and `TLS_KEY_FILE`: files that something else keeps renewed.
    Files { cert: PathBuf, key: PathBuf },
    /// `ACME_DOMAIN`: the server gets it from a certificate authority, and renews it.
    Acme(Acme),
}

#[derive(Clone, Debug)]
pub struct Acme {
    /// The names the certificate is for: `ACME_DOMAIN`, and those the program that runs the
    /// server adds.
    pub domains: Vec<String>,
    /// `ACME_DIR`, then the authority's host: where the account at that authority and its
    /// certificate are kept.
    pub folder: PathBuf,
    /// `ACME_CA`: the URL of the authority's ACME directory.
    pub ca: String,
}

/// The authority certificates come from unless `ACME_CA` names another: Let's Encrypt.
const LETS_ENCRYPT: &str = "https://acme-v02.api.letsencrypt.org/directory";

impl Config {
    pub fn from_env(env: &HashMap<String, String>) -> Result<Self, String> {
        let env = Env(env);
        let workers = env.number(
            "WORKERS",
            std::thread::available_parallelism().map_or(1, |n| n.get() as u64),
        )?;
        let max_streams = env.number_or_zero("MAX_STREAMS", 0)?;
        // Half the memory the server may use goes to stream histories; the rest is for connections
        // and their buffers. A container that reaches its limit is killed, cutting every stream.
        let max_total_bytes = env.number("MAX_TOTAL_BYTES", memory_limit() / 2)?;
        let defaults = Limits {
            max_streams: env.number_or_zero("MAX_STREAMS_PER_APP", 0)?,
            max_bytes: env.number("MAX_BYTES_PER_APP", max_total_bytes)?,
            max_stream_subscribers: env.optional_number("MAX_STREAM_SUBSCRIBERS_PER_APP")?,
            max_stream_bytes: env.number("MAX_STREAM_BYTES", 10 << 20)?,
            max_subscribers_per_stream: env.number("MAX_SUBSCRIBERS_PER_STREAM", 10)?,
            max_frame_bytes: env.number("MAX_FRAME_BYTES", 65_536)?,
            max_stream_duration: env.millis("MAX_STREAM_DURATION_MS", 3_600_000)?,
            pending_timeout: env.millis("PENDING_TIMEOUT_MS", 30_000)?,
            stream_idle_timeout: env.millis("STREAM_IDLE_TIMEOUT_MS", 120_000)?,
            publish_read_timeout: env.millis("PUBLISH_READ_TIMEOUT_MS", 60_000)?,
        };
        let tls = tls(&env)?;
        let port = env.number("PORT", 8080)?;
        let plain_port = env.optional_number("PLAIN_PORT")?;
        if plain_port.is_some() && tls.is_none() {
            return Err(
                "PLAIN_PORT needs HTTPS on PORT, from ACME_DOMAIN or from TLS_CERT_FILE and TLS_KEY_FILE: without it, PORT is plain already"
                    .into(),
            );
        }
        if plain_port == Some(port) {
            return Err("PLAIN_PORT must differ from PORT, which answers HTTPS".into());
        }
        let host = env.get("HOST").unwrap_or("0.0.0.0").to_owned();
        let cors_origins: Vec<String> = env
            .get("CORS_ALLOWED_ORIGINS")
            .unwrap_or("*")
            .split(',')
            .map(str::trim)
            .filter(|origin| !origin.is_empty())
            .map(str::to_owned)
            .collect();
        if cors_origins.len() > 1 && cors_origins.iter().any(|origin| origin == "*") {
            return Err("CORS_ALLOWED_ORIGINS must be * alone, or origins without it".into());
        }
        Ok(Config {
            host,
            port: u16::try_from(port).map_err(|_| "PORT must be at most 65535")?,
            workers: workers as usize,
            tls,
            plain_port: plain_port
                .map(|port| u16::try_from(port).map_err(|_| "PLAIN_PORT must be at most 65535"))
                .transpose()?,
            http2: env.flag("HTTP2", false)?,
            compression: env.flag("COMPRESSION", true)?,
            cors_origins,
            log_level: env
                .get("LOG_LEVEL")
                .unwrap_or("info")
                .parse()
                .map_err(|_| "LOG_LEVEL must be error, warn, info, debug or trace")?,
            stats_key: stats_key(&env)?,
            registry: RegistryConfig {
                max_streams,
                max_total_bytes,
                defaults,
                retry_ms: env.number("RETRY_MS", 2_000)?,
                heartbeat_interval: env.millis("HEARTBEAT_INTERVAL_MS", 15_000)?,
                send_timeout: env.millis("SEND_TIMEOUT_MS", 60_000)?,
                retention: env.millis("RETENTION_MS", 60_000)?,
                shutdown_grace: env.millis("SHUTDOWN_GRACE_MS", 30_000)?,
                flush_interval: Some(env.millis_or_zero("FLUSH_INTERVAL_MS", 0)?)
                    .filter(|i| !i.is_zero()),
                max_loop_lag: env.millis("MAX_LOOP_LAG_MS", 200)?,
            },
            apps: apps_config(&env)?,
        })
    }
}

fn tls(env: &Env) -> Result<Option<Tls>, String> {
    let files = match (env.get("TLS_CERT_FILE"), env.get("TLS_KEY_FILE")) {
        (Some(cert), Some(key)) => Some(Tls::Files {
            cert: cert.into(),
            key: key.into(),
        }),
        (None, None) => None,
        _ => {
            return Err(
                "TLS_CERT_FILE and TLS_KEY_FILE go together: set both for TLS, or neither".into(),
            );
        }
    };
    match (files, env.get("ACME_DOMAIN")) {
        (files, None) => Ok(files),
        (None, Some(domain)) => Ok(Some(Tls::Acme(acme(env, domain)?))),
        (Some(_), Some(_)) => Err(
            "ACME_DOMAIN and TLS_CERT_FILE are two ways to get a certificate: set one or the other"
                .into(),
        ),
    }
}

fn acme(env: &Env, domain: &str) -> Result<Acme, String> {
    let domain = domain.to_ascii_lowercase();
    if !is_domain_name(&domain) {
        return Err("ACME_DOMAIN must be a domain name, like stream.example.com".into());
    }
    let ca = env.get("ACME_CA").unwrap_or(LETS_ENCRYPT);
    let authority = ca
        .parse::<hyper::Uri>()
        .ok()
        .filter(|url| url.scheme_str() == Some("https"))
        .and_then(|url| url.host().map(str::to_owned))
        .filter(|host| is_domain_name(host))
        .ok_or("ACME_CA must be the https:// URL of an ACME directory")?;
    let dir = env.get("ACME_DIR").unwrap_or("/var/lib/iq-stream");
    Ok(Acme {
        domains: vec![domain],
        folder: PathBuf::from(dir).join(authority),
        ca: ca.to_owned(),
    })
}

/// Letters, digits and hyphens, in parts separated by dots: the domain and the authority's host
/// name a file and a folder, so nothing in them may lead elsewhere.
fn is_domain_name(name: &str) -> bool {
    let part = |part: &str| {
        !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    name.split('.').all(part)
}

fn apps_config(env: &Env) -> Result<AppsConfig, String> {
    let single = match (env.get("APP_KEY"), env.get("APP_SECRET")) {
        (Some(key), Some(secret)) => Some((key.to_owned(), secret.to_owned())),
        (None, None) => None,
        _ => return Err("APP_KEY and APP_SECRET must be set together".into()),
    };
    let repository = match env.get("APPS_REPOSITORY") {
        None => None,
        Some("redis") => Some(RepositoryConfig::Redis {
            url: env
                .get("APPS_REDIS_URL")
                .unwrap_or("redis://localhost:6379")
                .to_owned(),
            prefix: env.get("APPS_REDIS_PREFIX").unwrap_or("iq:app:").to_owned(),
            hash: env.get("APPS_REDIS_HASH").map(str::to_owned),
            limits_prefix: env.get("APPS_REDIS_LIMITS_PREFIX").map(str::to_owned),
        }),
        Some("database") => Some(RepositoryConfig::Database {
            url: env
                .get("APPS_DATABASE_URL")
                .ok_or("APPS_DATABASE_URL is required with APPS_REPOSITORY=database")?
                .to_owned(),
            query: env.get("APPS_DATABASE_QUERY").map(str::to_owned),
        }),
        Some(other) => {
            return Err(format!(
                "APPS_REPOSITORY \"{other}\" is not redis or database"
            ));
        }
    };
    Ok(AppsConfig {
        single,
        repository,
        cache_ttl: env.millis_or_zero("APPS_CACHE_TTL_MS", 60_000)?,
        cache_stale: env.millis_or_zero("APPS_CACHE_STALE_MS", 300_000)?,
        unknown_key_lookups_per_s: env.number_or_zero("APPS_UNKNOWN_KEY_LOOKUPS_PER_S", 100)?,
        max_token_ttl_s: env.number("MAX_TOKEN_TTL_S", 3_600)?,
    })
}

/// Blank is unset, as for every variable. Otherwise the value is checked as it is set, untrimmed:
/// a space around the key would be part of it, and a bearer token cannot carry one.
fn stats_key(env: &Env) -> Result<Option<String>, String> {
    let Some(key) = env.0.get("STATS_KEY").filter(|key| !key.trim().is_empty()) else {
        return Ok(None);
    };
    if key.len() < token::MIN_SECRET_BYTES || !key.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(
            "STATS_KEY must be at least 32 printable ASCII characters, without spaces".into(),
        );
    }
    Ok(Some(key.clone()))
}

struct Env<'a>(&'a HashMap<String, String>);

impl Env<'_> {
    /// The variable's value; unset, empty or blank is `None`.
    fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(|v| v.trim()).filter(|v| !v.is_empty())
    }

    /// `1` or `0`.
    fn flag(&self, name: &str, default: bool) -> Result<bool, String> {
        match self.get(name) {
            None => Ok(default),
            Some("1" | "true") => Ok(true),
            Some("0" | "false") => Ok(false),
            Some(_) => Err(format!("{name} must be 1 or 0")),
        }
    }

    /// A positive decimal integer.
    fn number(&self, name: &str, default: u64) -> Result<u64, String> {
        Ok(self.optional_number(name)?.unwrap_or(default))
    }

    fn optional_number(&self, name: &str) -> Result<Option<u64>, String> {
        let positive = |value: &str| value.parse().ok().filter(|n| *n > 0);
        let parsed = self.get(name).map(|value| {
            positive(value).ok_or_else(|| format!("{name} must be a positive integer"))
        });
        parsed.transpose()
    }

    fn millis(&self, name: &str, default: u64) -> Result<Duration, String> {
        self.number(name, default).map(Duration::from_millis)
    }

    /// A decimal integer where 0 is allowed.
    fn number_or_zero(&self, name: &str, default: u64) -> Result<u64, String> {
        match self.get(name) {
            None => Ok(default),
            Some(value) => value
                .parse()
                .map_err(|_| format!("{name} must be a non-negative integer")),
        }
    }

    /// Milliseconds where 0 is allowed.
    fn millis_or_zero(&self, name: &str, default: u64) -> Result<Duration, String> {
        self.number_or_zero(name, default)
            .map(Duration::from_millis)
    }
}

/// The memory the server may use: the container's limit (cgroup v2, then v1), else the machine's.
fn memory_limit() -> u64 {
    let read = |path: &str| {
        std::fs::read_to_string(path)
            .ok()?
            .trim()
            .parse::<u64>()
            .ok()
    };
    let machine = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|info| {
            info.lines()
                .find(|l| l.starts_with("MemTotal:"))?
                .split_whitespace()
                .nth(1)?
                .parse::<u64>()
                .ok()
        })
        .map_or(2 << 30, |kib| kib * 1024);
    let container = read("/sys/fs/cgroup/memory.max")
        .or_else(|| read("/sys/fs/cgroup/memory/memory.limit_in_bytes"));
    container.map_or(machine, |limit| limit.min(machine))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn config(settings: &[(&str, &str)]) -> Result<Config, String> {
        let app = [
            ("APP_KEY", "app"),
            ("APP_SECRET", "a-secret-of-32-bytes-0123456789ab"),
        ];
        let env: HashMap<String, String> = app
            .iter()
            .chain(settings)
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::from_env(&env)
    }

    #[test]
    fn settings_left_unset_take_the_defaults_the_readme_gives() {
        let defaults = config(&[]).unwrap();
        let cpus = std::thread::available_parallelism().unwrap().get();
        assert_eq!(
            (defaults.host.as_str(), defaults.port, defaults.workers),
            ("0.0.0.0", 8080, cpus)
        );
        assert_eq!(
            (defaults.http2, defaults.cors_origins, defaults.log_level),
            (false, vec!["*".to_owned()], tracing::Level::INFO)
        );
        let registry = defaults.registry;
        assert_eq!((registry.retry_ms, registry.flush_interval), (2_000, None));
        let ms = Duration::from_millis;
        assert_eq!(
            [
                registry.heartbeat_interval,
                registry.send_timeout,
                registry.shutdown_grace,
            ],
            [ms(15_000), ms(60_000), ms(30_000)]
        );
        assert_eq!(registry.max_total_bytes, memory_limit() / 2);
        let limits = registry.defaults;
        assert_eq!(limits.max_stream_subscribers, None);
        assert_eq!(
            [
                limits.max_stream_bytes,
                limits.max_subscribers_per_stream,
                limits.max_frame_bytes,
            ],
            [10 << 20, 10, 65_536]
        );
        assert_eq!(
            [
                limits.max_stream_duration,
                limits.pending_timeout,
                limits.stream_idle_timeout,
                limits.publish_read_timeout,
            ],
            [ms(3_600_000), ms(30_000), ms(120_000), ms(60_000)]
        );
        let apps = defaults.apps;
        assert_eq!(
            (apps.cache_ttl, apps.cache_stale, apps.max_token_ttl_s),
            (ms(60_000), ms(300_000), 3_600)
        );
        let total = config(&[("MAX_TOTAL_BYTES", "4096")]).unwrap().registry;
        assert_eq!(
            (total.max_total_bytes, total.defaults.max_bytes),
            (4096, 4096)
        );
        let redis = config(&[("APPS_REPOSITORY", "redis")]).unwrap();
        assert!(matches!(
            redis.apps.repository,
            Some(RepositoryConfig::Redis { url, prefix, hash: None, limits_prefix: None })
                if url == "redis://localhost:6379" && prefix == "iq:app:"
        ));
    }

    #[test]
    fn every_setting_it_cannot_use_stops_it_with_a_message_naming_the_variable() {
        let positive = [
            "WORKERS",
            "PORT",
            "PLAIN_PORT",
            "MAX_TOTAL_BYTES",
            "MAX_BYTES_PER_APP",
            "MAX_STREAM_SUBSCRIBERS_PER_APP",
            "MAX_STREAM_BYTES",
            "MAX_SUBSCRIBERS_PER_STREAM",
            "MAX_FRAME_BYTES",
            "MAX_STREAM_DURATION_MS",
            "PENDING_TIMEOUT_MS",
            "STREAM_IDLE_TIMEOUT_MS",
            "PUBLISH_READ_TIMEOUT_MS",
            "RETRY_MS",
            "HEARTBEAT_INTERVAL_MS",
            "SEND_TIMEOUT_MS",
            "RETENTION_MS",
            "SHUTDOWN_GRACE_MS",
            "MAX_LOOP_LAG_MS",
            "MAX_TOKEN_TTL_S",
        ];
        for name in positive {
            for value in ["0", "-1", "1.5", "ten"] {
                let message = format!("{name} must be a positive integer");
                assert_eq!(
                    config(&[(name, value)]).err(),
                    Some(message),
                    "{name}={value}"
                );
            }
        }
        for (setting, named) in [
            (("PORT", "65536"), "PORT"),
            (("HTTP2", "yes"), "HTTP2"),
            (("LOG_LEVEL", "verbose"), "LOG_LEVEL"),
            (
                ("CORS_ALLOWED_ORIGINS", "https://a.example,*"),
                "CORS_ALLOWED_ORIGINS",
            ),
            (("TLS_CERT_FILE", "/etc/iq/cert.pem"), "TLS_KEY_FILE"),
            (("APPS_REPOSITORY", "mongodb"), "APPS_REPOSITORY"),
            (("APPS_REPOSITORY", "database"), "APPS_DATABASE_URL"),
            (("APP_SECRET", ""), "APP_SECRET"),
        ] {
            let error = config(&[setting]).err().unwrap_or_default();
            assert!(error.contains(named), "{setting:?}: {error:?}");
        }
    }

    #[test]
    fn the_settings_print_without_their_secrets() {
        let stats_key = ("STATS_KEY", "stats-key-of-32-bytes-0123456789ab");
        let redis = ("APPS_REDIS_URL", "redis://:pass-r@redis");
        let database = ("APPS_DATABASE_URL", "postgres://u:pass-d@db");
        for (repository, url) in [("redis", redis), ("database", database)] {
            let settings = [stats_key, ("APPS_REPOSITORY", repository), url];
            let printed = format!("{:?}", config(&settings).unwrap());
            for secret in ["a-secret-of-32-bytes", "stats-key-of-32-bytes", "pass-"] {
                assert!(!printed.contains(secret), "{secret}: {printed}");
            }
            let single = r#"single: Some(("app", "<hidden>"))"#;
            assert!(printed.contains(single), "{printed}");
        }
    }

    #[test]
    fn the_overload_limit_is_200_ms_unless_max_loop_lag_ms_says_otherwise() {
        let lag = |settings| config(settings).unwrap().registry.max_loop_lag;
        assert_eq!(lag(&[]), Duration::from_millis(200));
        assert_eq!(
            lag(&[("MAX_LOOP_LAG_MS", "120")]),
            Duration::from_millis(120)
        );
        assert!(config(&[("MAX_LOOP_LAG_MS", "fast")]).is_err());
    }

    #[test]
    fn the_stream_caps_are_no_limit_unless_set_above_0() {
        let caps = |settings: &[(&str, &str)]| {
            config(settings).map(|c| [c.registry.max_streams, c.registry.defaults.max_streams])
        };
        assert_eq!(caps(&[]), Ok([0, 0]));
        for (value, expected) in [("", 0), (" ", 0), ("0", 0), ("100", 100)] {
            let server = caps(&[("MAX_STREAMS", value)]);
            assert_eq!(server, Ok([expected, 0]), "{value:?}");
            let per_app = caps(&[("MAX_STREAMS_PER_APP", value)]);
            assert_eq!(per_app, Ok([0, expected]), "{value:?}");
        }
        for name in ["MAX_STREAMS", "MAX_STREAMS_PER_APP"] {
            for value in ["-1", "x"] {
                let message = format!("{name} must be a non-negative integer");
                assert_eq!(caps(&[(name, value)]), Err(message), "{name}={value}");
            }
        }
    }

    #[test]
    fn a_stream_that_ended_is_remembered_a_minute_unless_retention_ms_says_otherwise() {
        let retention = |settings| config(settings).unwrap().registry.retention;
        assert_eq!(retention(&[]), Duration::from_secs(60));
        assert_eq!(
            retention(&[("RETENTION_MS", "5000")]),
            Duration::from_secs(5)
        );
    }

    #[test]
    fn unknown_key_lookups_are_100_per_second_unless_set_and_0_lifts_the_limit() {
        let per_s =
            |settings: &[(&str, &str)]| config(settings).map(|c| c.apps.unknown_key_lookups_per_s);
        let name = "APPS_UNKNOWN_KEY_LOOKUPS_PER_S";
        assert_eq!(per_s(&[]), Ok(100));
        for (value, expected) in [("", 100), (" ", 100), ("0", 0), ("5000", 5000)] {
            assert_eq!(per_s(&[(name, value)]), Ok(expected), "{value:?}");
        }
        for value in ["-1", "1.5", "lots"] {
            let message = format!("{name} must be a non-negative integer");
            assert_eq!(per_s(&[(name, value)]), Err(message), "{value:?}");
        }
    }

    #[test]
    fn events_are_compressed_unless_compression_is_0() {
        let compression = |value: &str| config(&[("COMPRESSION", value)]).map(|c| c.compression);
        assert!(config(&[]).unwrap().compression);
        for (value, expected) in [("", true), ("1", true), ("true", true), ("0", false)] {
            assert_eq!(compression(value), Ok(expected), "{value:?}");
        }
        assert_eq!(compression("false"), Ok(false));
        assert_eq!(
            compression("gzip"),
            Err("COMPRESSION must be 1 or 0".to_owned())
        );
    }

    #[test]
    fn a_plain_port_comes_only_with_tls() {
        let tls = [
            ("TLS_CERT_FILE", "/etc/iq/cert.pem"),
            ("TLS_KEY_FILE", "/etc/iq/key.pem"),
            ("PORT", "443"),
        ];
        let plain_port = |port: &str| {
            let settings = [&tls[..], &[("PLAIN_PORT", port)]].concat();
            config(&settings).map(|config| config.plain_port)
        };
        assert_eq!(config(&tls).unwrap().plain_port, None);
        assert_eq!(plain_port("8080"), Ok(Some(8080)));
        let acme = [
            ("ACME_DOMAIN", "stream.example.com"),
            ("PORT", "443"),
            ("PLAIN_PORT", "8080"),
        ];
        assert_eq!(config(&acme).unwrap().plain_port, Some(8080));
        assert_eq!(
            plain_port("65536"),
            Err("PLAIN_PORT must be at most 65535".to_owned())
        );
        assert_eq!(
            plain_port("443"),
            Err("PLAIN_PORT must differ from PORT, which answers HTTPS".to_owned())
        );
        assert_eq!(
            config(&[("PLAIN_PORT", "8080")]).map(|config| config.plain_port),
            Err(
                "PLAIN_PORT needs HTTPS on PORT, from ACME_DOMAIN or from TLS_CERT_FILE and TLS_KEY_FILE: without it, PORT is plain already"
                    .to_owned()
            )
        );
    }

    /// The names, the folder and the authority of a server that gets its own certificate.
    fn acme(settings: &[(&str, &str)]) -> Result<(Vec<String>, PathBuf, String), String> {
        match config(settings)?.tls {
            Some(Tls::Acme(acme)) => Ok((acme.domains, acme.folder, acme.ca)),
            other => panic!("no certificate from an authority: {other:?}"),
        }
    }

    #[test]
    fn a_domain_alone_gets_its_certificate_from_lets_encrypt_into_the_default_folder() {
        assert_eq!(
            acme(&[("ACME_DOMAIN", "Stream.Example.com")]),
            Ok((
                vec!["stream.example.com".to_owned()],
                PathBuf::from("/var/lib/iq-stream/acme-v02.api.letsencrypt.org"),
                "https://acme-v02.api.letsencrypt.org/directory".to_owned(),
            ))
        );
    }

    #[test]
    fn every_authority_has_a_folder_of_its_own_under_acme_dir() {
        let folder = |ca: &str| {
            let domain = ("ACME_DOMAIN", "stream.example.com");
            acme(&[domain, ("ACME_DIR", "/srv/certificates"), ("ACME_CA", ca)])
                .map(|(_, folder, authority)| (folder, authority))
        };
        let staging = "https://acme-staging-v02.api.letsencrypt.org/directory";
        let folder_of_staging = "/srv/certificates/acme-staging-v02.api.letsencrypt.org";
        assert_eq!(
            folder(staging),
            Ok((folder_of_staging.into(), staging.to_owned()))
        );
        let local = "https://localhost:14000/dir";
        assert_eq!(
            folder(local),
            Ok(("/srv/certificates/localhost".into(), local.to_owned()))
        );
    }

    #[test]
    fn a_domain_that_is_no_plain_name_is_refused() {
        let message = "ACME_DOMAIN must be a domain name, like stream.example.com";
        for domain in [
            "*.example.com",
            "stream.example.com/",
            "stream..example.com",
            ".example.com",
            "https://stream.example.com",
            "stream.example.com:443",
            "stream example.com",
            "strëam.example.com",
        ] {
            let refused = acme(&[("ACME_DOMAIN", domain)]);
            assert_eq!(refused, Err(message.to_owned()), "{domain}");
        }
    }

    #[test]
    fn an_authority_that_is_no_https_url_with_a_host_name_is_refused() {
        let message = "ACME_CA must be the https:// URL of an ACME directory";
        for ca in [
            "http://acme.example.com/directory",
            "acme.example.com/directory",
            "https://",
            "https:///directory",
            "https://[::1]:14000/dir",
            "https://../directory",
        ] {
            let refused = acme(&[("ACME_DOMAIN", "stream.example.com"), ("ACME_CA", ca)]);
            assert_eq!(refused, Err(message.to_owned()), "{ca}");
        }
    }

    #[test]
    fn a_certificate_comes_from_an_authority_or_from_files_never_both() {
        let both = [
            ("ACME_DOMAIN", "stream.example.com"),
            ("TLS_CERT_FILE", "/etc/iq/cert.pem"),
            ("TLS_KEY_FILE", "/etc/iq/key.pem"),
        ];
        assert_eq!(
            config(&both).map(|config| config.tls.is_some()),
            Err(
                "ACME_DOMAIN and TLS_CERT_FILE are two ways to get a certificate: set one or the other"
                    .to_owned()
            )
        );
        assert!(matches!(
            config(&both[1..]).unwrap().tls,
            Some(Tls::Files { cert, key }) if cert == Path::new("/etc/iq/cert.pem") && key == Path::new("/etc/iq/key.pem")
        ));
    }

    #[test]
    fn the_folder_and_the_authority_mean_nothing_without_a_domain() {
        let settings = [("ACME_DIR", "/srv/certificates"), ("ACME_CA", "no url")];
        assert!(config(&settings).unwrap().tls.is_none());
    }

    #[test]
    fn the_stats_key_is_as_strong_as_a_secret_and_taken_as_set() {
        let key = |value: &str| config(&[("STATS_KEY", value)]).map(|config| config.stats_key);
        assert_eq!(config(&[]).unwrap().stats_key, None);
        assert_eq!(key(""), Ok(None));
        assert_eq!(key("   "), Ok(None));
        let strong = "k".repeat(32);
        assert_eq!(key(&strong), Ok(Some(strong.clone())));
        let message = "STATS_KEY must be at least 32 printable ASCII characters, without spaces";
        for weak in [
            "k".repeat(31),
            format!("{strong} with spaces"),
            format!(" {strong}"),
            format!("{strong}é"),
        ] {
            assert_eq!(key(&weak), Err(message.to_owned()), "{weak:?}");
        }
    }
}
