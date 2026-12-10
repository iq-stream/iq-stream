//! The stream engine: every stream's history, publisher and subscribers, and what the server
//! remembers of a stream once it closed. It knows nothing of sockets: the HTTP layer feeds bodies
//! to a [`PublishSession`] and streams each [`SubscriberBody`] to its client.

mod frame;
mod gzip;
mod history;
mod publish;
mod registry;
mod sse;
pub(crate) mod stats;
mod subscriber;

use std::time::Duration;

use bytes::Bytes;

pub use publish::PublishSession;
pub(crate) use registry::{Found, resume_point};
pub use registry::{Lookup, NewStream, Registry, RegistryConfig, Subscription, parse_event_id};
pub use stats::Snapshot;
pub use subscriber::SubscriberBody;

/// Why a stream closed without finishing: the `reason` of `iq:fail` and `iq:gone`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    Publisher,
    PublisherTimeout,
    PublisherIdle,
    MaxDuration,
    TooLarge,
    ServerFull,
    AppFull,
    ServerShutdown,
}

impl Reason {
    pub fn as_str(self) -> &'static str {
        match self {
            Reason::Publisher => "publisher",
            Reason::PublisherTimeout => "publisher_timeout",
            Reason::PublisherIdle => "publisher_idle",
            Reason::MaxDuration => "max_duration",
            Reason::TooLarge => "too_large",
            Reason::ServerFull => "server_full",
            Reason::AppFull => "app_full",
            Reason::ServerShutdown => "server_shutdown",
        }
    }
}

/// How a closed stream ended: `reason` is `None` when its publisher finished it, and `last_id` is
/// the number of frames it held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ending {
    pub reason: Option<Reason>,
    pub last_id: u64,
}

impl Ending {
    pub fn outcome(&self) -> &'static str {
        if self.reason.is_none() { "end" } else { "fail" }
    }
}

/// The limits an app's streams run under: the environment's, or the app's own where its
/// repository gives them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Running streams of the app at once; 0 is no limit.
    pub max_streams: u64,
    pub max_bytes: u64,
    pub max_stream_subscribers: Option<u64>,
    pub max_stream_bytes: u64,
    pub max_subscribers_per_stream: u64,
    pub max_frame_bytes: u64,
    pub max_stream_duration: Duration,
    pub pending_timeout: Duration,
    pub stream_idle_timeout: Duration,
    pub publish_read_timeout: Duration,
}

/// The limits an app has of its own, as its store gives them: `None` keeps the environment's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OwnLimits {
    /// `Some(0)` is no limit.
    pub max_streams: Option<u64>,
    pub max_bytes: Option<u64>,
    pub max_stream_subscribers: Option<u64>,
    pub max_stream_bytes: Option<u64>,
    pub max_subscribers_per_stream: Option<u64>,
    pub max_frame_bytes: Option<u64>,
    pub max_stream_duration_ms: Option<u64>,
    pub pending_timeout_ms: Option<u64>,
    pub stream_idle_timeout_ms: Option<u64>,
    pub publish_read_timeout_ms: Option<u64>,
}

impl OwnLimits {
    /// Sets the limit a store's field names: a positive integer, or blank to keep the setting.
    /// `max_streams` may also be 0, no limit. `Ok(false)` when the name is not a limit's.
    pub fn set(&mut self, name: &str, value: &str) -> Result<bool, String> {
        let limit = match name.to_ascii_lowercase().as_str() {
            "max_streams" => &mut self.max_streams,
            "max_bytes" => &mut self.max_bytes,
            "max_stream_subscribers" => &mut self.max_stream_subscribers,
            "max_stream_bytes" => &mut self.max_stream_bytes,
            "max_subscribers_per_stream" => &mut self.max_subscribers_per_stream,
            "max_frame_bytes" => &mut self.max_frame_bytes,
            "max_stream_duration_ms" => &mut self.max_stream_duration_ms,
            "pending_timeout_ms" => &mut self.pending_timeout_ms,
            "stream_idle_timeout_ms" => &mut self.stream_idle_timeout_ms,
            "publish_read_timeout_ms" => &mut self.publish_read_timeout_ms,
            _ => return Ok(false),
        };
        let value = value.trim();
        if !value.is_empty() {
            let zero_lifts = name.eq_ignore_ascii_case("max_streams");
            let number = value.parse().ok().filter(|n| *n > 0 || zero_lifts);
            let expected = match zero_lifts {
                true => "0 or a positive integer",
                false => "a positive integer",
            };
            *limit = Some(number.ok_or_else(|| format!("the limit {name} must be {expected}"))?);
        }
        Ok(true)
    }
}

impl Limits {
    /// An app's limits: `own` in place of these where it has them, never above the server's
    /// `max_streams` and `max_total_bytes`. A `max_streams` of 0 is no limit: the app's is the
    /// stricter of its own and the server's that are set.
    pub fn with(&self, own: &OwnLimits, max_streams: u64, max_total_bytes: u64) -> Limits {
        let ms = |own: Option<u64>, default| own.map_or(default, Duration::from_millis);
        let app_streams = own.max_streams.unwrap_or(self.max_streams);
        Limits {
            max_streams: match (app_streams, max_streams) {
                (0, cap) | (cap, 0) => cap,
                (app, server) => app.min(server),
            },
            max_bytes: own.max_bytes.unwrap_or(self.max_bytes).min(max_total_bytes),
            max_stream_subscribers: own.max_stream_subscribers.or(self.max_stream_subscribers),
            max_stream_bytes: own.max_stream_bytes.unwrap_or(self.max_stream_bytes),
            max_subscribers_per_stream: own
                .max_subscribers_per_stream
                .unwrap_or(self.max_subscribers_per_stream),
            max_frame_bytes: own.max_frame_bytes.unwrap_or(self.max_frame_bytes),
            max_stream_duration: ms(own.max_stream_duration_ms, self.max_stream_duration),
            pending_timeout: ms(own.pending_timeout_ms, self.pending_timeout),
            stream_idle_timeout: ms(own.stream_idle_timeout_ms, self.stream_idle_timeout),
            publish_read_timeout: ms(own.publish_read_timeout_ms, self.publish_read_timeout),
        }
    }
}

/// A whole JSON answer for the HTTP layer to send.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    pub status: u16,
    pub body: Bytes,
    /// Whether the connection closes after it: a request whose body was not read to its end
    /// cannot carry another one.
    pub close: bool,
}

impl Answer {
    pub fn json(status: u16, body: serde_json::Value) -> Self {
        Self {
            status,
            body: Bytes::from(body.to_string()),
            close: false,
        }
    }

    /// `{"error": <code>}`.
    pub fn error(status: u16, code: &str) -> Self {
        Self::json(status, serde_json::json!({ "error": code }))
    }

    pub fn closing(mut self) -> Self {
        self.close = true;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults(max_streams: u64) -> Limits {
        Limits {
            max_streams,
            max_bytes: 1 << 30,
            max_stream_subscribers: None,
            max_stream_bytes: 1 << 20,
            max_subscribers_per_stream: 10,
            max_frame_bytes: 1024,
            max_stream_duration: Duration::from_secs(3600),
            pending_timeout: Duration::from_secs(30),
            stream_idle_timeout: Duration::from_secs(120),
            publish_read_timeout: Duration::from_secs(60),
        }
    }

    #[test]
    fn a_stores_max_streams_may_be_0_for_no_limit_and_no_other_limit_may() {
        let mut own = OwnLimits::default();
        assert_eq!(own.set("max_streams", "0"), Ok(true));
        assert_eq!(own.set("MAX_STREAMS", " "), Ok(true));
        assert_eq!(own.max_streams, Some(0));
        assert_eq!(
            own.set("max_streams", "-1"),
            Err("the limit max_streams must be 0 or a positive integer".to_owned())
        );
        assert_eq!(
            own.set("max_bytes", "0"),
            Err("the limit max_bytes must be a positive integer".to_owned())
        );
        assert_eq!(own.max_bytes, None);
    }

    #[test]
    fn an_apps_max_streams_is_the_stricter_of_its_own_or_the_default_and_the_servers() {
        let max_streams = |own, default, server| {
            let own = OwnLimits {
                max_streams: own,
                ..OwnLimits::default()
            };
            defaults(default).with(&own, server, 1 << 30).max_streams
        };
        // 0 is no limit; the app's own, even 0, stands in for the default.
        for (own, default, server, expected) in [
            (None, 0, 0, 0),
            (None, 0, 25, 25),
            (None, 20, 0, 20),
            (None, 20, 25, 20),
            (Some(0), 0, 0, 0),
            (Some(0), 0, 25, 25),
            (Some(0), 20, 0, 0),
            (Some(0), 20, 25, 25),
            (Some(30), 0, 0, 30),
            (Some(30), 0, 25, 25),
            (Some(30), 20, 0, 30),
            (Some(30), 20, 25, 25),
        ] {
            let case = format!("own {own:?}, default {default}, server {server}");
            assert_eq!(max_streams(own, default, server), expected, "{case}");
        }
    }
}
