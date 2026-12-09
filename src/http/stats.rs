//! `GET /stats` and `GET /metrics`: every app's stats for the operator holding `STATS_KEY`, as
//! JSON or in the text format Prometheus scrapes (see docs/stats.md).

use std::fmt::Write;

use bytes::Bytes;
use http_body_util::{Either, Full};
use hyper::body::Incoming;
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, Uri};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use super::State;
use super::routes::{Body, bearer, json, with};
use crate::clock::iso8601;
use crate::stream::stats::{AppStats, CLOSED, Counters, LEFT, REFUSED};
use crate::stream::{Answer, Snapshot};

const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Answers the operator. `key` is the SHA-256 of `STATS_KEY`.
pub(super) async fn answer(
    request: &Request<Incoming>,
    state: &State,
    key: &[u8; 32],
) -> Response<Body> {
    let path = request.uri().path();
    if request.method() != Method::GET {
        let allow = HeaderValue::from_static("GET");
        return with(
            json(Answer::error(405, "method_not_allowed")),
            header::ALLOW,
            allow,
        );
    }
    if let Err(reason) = admit(request.headers(), key) {
        let method = request.method().as_str();
        tracing::info!(message = "auth_failed", method, reason, path);
        return json(Answer::error(401, "unauthorized"));
    }
    if path == "/metrics" {
        let certificate = state.certificate.as_ref().and_then(|c| c.validity());
        return text(metrics(&state.registry.stats(None), certificate));
    }
    let named = named_apps(request.uri());
    let own = own_stats(state, named.as_deref());
    let stats = match &state.handler {
        Some(handler) => handler.stats(own, request.uri()).await,
        None => own,
    };
    json(Answer::json(200, stats))
}

/// This server's stats: every app it counts, or those `named`, and the dates of its certificate
/// when it answers HTTPS itself.
fn own_stats(state: &State, named: Option<&[String]>) -> Value {
    let mut stats = state.registry.stats(named).json();
    if let Some((not_before, not_after)) = state.certificate.as_ref().and_then(|c| c.validity()) {
        let dates = json!({ "notBefore": iso8601(not_before * 1000), "notAfter": iso8601(not_after * 1000) });
        stats["certificate"] = dates;
    }
    stats
}

/// Why a request is not the operator's. Only the `Authorization` header carries the key, since
/// URLs end up in proxy logs, and the digests compare in constant time whatever the lengths.
fn admit(headers: &HeaderMap, key: &[u8; 32]) -> Result<(), &'static str> {
    let token = bearer(headers)
        .filter(|token| !token.is_empty())
        .ok_or("malformed")?;
    let same = Sha256::digest(token.as_bytes()).as_slice().ct_eq(key);
    bool::from(same).then_some(()).ok_or("bad_key")
}

/// The apps `?app=` names, repeated rather than comma-separated since a key may hold a comma.
/// `None` without any: every app.
fn named_apps(uri: &Uri) -> Option<Vec<String>> {
    let pairs = form_urlencoded::parse(uri.query()?.as_bytes());
    let named: Vec<String> = pairs
        .filter(|(name, _)| name == "app")
        .map(|(_, app)| app.into_owned())
        .collect();
    (!named.is_empty()).then_some(named)
}

fn text(body: String) -> Response<Body> {
    let response = Response::new(Either::Left(Full::new(Bytes::from(body))));
    with(
        response,
        header::CONTENT_TYPE,
        HeaderValue::from_static(CONTENT_TYPE),
    )
}

/// An app's value of a metric: one sample, one per reason, or none before its first closed
/// minute.
enum Samples<'a> {
    One(u64),
    ByReason(&'static [&'static str], &'a [u64]),
    NoPeak,
}

type Family = (
    &'static str,
    &'static str,
    &'static str,
    fn(&AppStats) -> Samples<'_>,
);

/// The metrics of each app, in the order docs/stats.md lists them.
const APP_FAMILIES: [Family; 18] = [
    (
        "iqstream_streams",
        "gauge",
        "Running streams: pending, open, or closed with frames still kept for subscribers.",
        |a| Samples::One(a.now.streams),
    ),
    (
        "iqstream_subscribers",
        "gauge",
        "Subscribers connected to the running streams.",
        |a| Samples::One(a.now.subscribers),
    ),
    (
        "iqstream_memory_bytes",
        "gauge",
        "Memory the frames of the running streams take, as MAX_BYTES_PER_APP counts it.",
        |a| Samples::One(a.now.bytes),
    ),
    (
        "iqstream_largest_stream_memory_bytes",
        "gauge",
        "Memory the largest running stream takes, as MAX_STREAM_BYTES counts it.",
        |a| Samples::One(a.now.largest_stream_bytes),
    ),
    (
        "iqstream_peak_streams",
        "gauge",
        "The most running streams at once during the minute that closed last.",
        |a| peak(a, |c| c.streams),
    ),
    (
        "iqstream_peak_subscribers",
        "gauge",
        "The most subscribers at once during the minute that closed last.",
        |a| peak(a, |c| c.subscribers),
    ),
    (
        "iqstream_peak_memory_bytes",
        "gauge",
        "The most memory the frames of the running streams took during the minute that closed last.",
        |a| peak(a, |c| c.bytes),
    ),
    (
        "iqstream_peak_largest_stream_memory_bytes",
        "gauge",
        "The most memory one stream took during the minute that closed last.",
        |a| peak(a, |c| c.largest_stream_bytes),
    ),
    (
        "iqstream_streams_opened_total",
        "counter",
        "Streams opened, by a publisher or by a subscriber that came first.",
        |a| Samples::One(a.totals.streams),
    ),
    (
        "iqstream_publishes_total",
        "counter",
        "Publish requests that took over a stream.",
        |a| Samples::One(a.totals.publishes),
    ),
    (
        "iqstream_frames_in_total",
        "counter",
        "Frames published.",
        |a| Samples::One(a.totals.traffic.frames_in),
    ),
    (
        "iqstream_bytes_in_total",
        "counter",
        "Size of the frames published, as subscribers receive them.",
        |a| Samples::One(a.totals.traffic.bytes_in),
    ),
    (
        "iqstream_subscribers_joined_total",
        "counter",
        "Subscribers that connected to a running stream.",
        |a| Samples::One(a.totals.subscribers),
    ),
    (
        "iqstream_frames_out_total",
        "counter",
        "Frames written to subscribers, replays and the server's own writes included.",
        |a| Samples::One(a.totals.traffic.frames_out),
    ),
    (
        "iqstream_bytes_out_total",
        "counter",
        "Size of what was written to subscribers.",
        |a| Samples::One(a.totals.traffic.bytes_out),
    ),
    (
        "iqstream_streams_closed_total",
        "counter",
        "Streams closed, by how: end, or the reason they failed.",
        |a| Samples::ByReason(&CLOSED, &a.totals.closed),
    ),
    (
        "iqstream_subscribers_left_total",
        "counter",
        "Subscribers gone, by why they left.",
        |a| Samples::ByReason(&LEFT, &a.totals.left),
    ),
    (
        "iqstream_refused_total",
        "counter",
        "New streams and subscribers refused, by why.",
        |a| Samples::ByReason(&REFUSED, &a.totals.refused),
    ),
];

fn peak(app: &AppStats, value: fn(&Counters) -> u64) -> Samples<'_> {
    app.peaks
        .last()
        .map_or(Samples::NoPeak, |peak| Samples::One(value(&peak.counters)))
}

/// `GET /metrics`: the status, the certificate's dates, then each app's metrics.
fn metrics(snapshot: &Snapshot, certificate: Option<(u64, u64)>) -> String {
    let mut text = String::new();
    let status = ["ok", "draining"].map(|status| {
        let has = status == snapshot.status();
        (format!("{{status=\"{status}\"}}"), u64::from(has))
    });
    let help =
        "The status of the server, 1 for the one it has: ok, or draining while it shuts down.";
    family(&mut text, ("iqstream_status", "gauge", help), &status);
    if let Some((not_before, not_after)) = certificate {
        let help = "The first second the certificate the server answers HTTPS with is valid.";
        let name = "iqstream_certificate_not_before_timestamp_seconds";
        family(
            &mut text,
            (name, "gauge", help),
            &[(String::new(), not_before)],
        );
        let help = "The last second the certificate the server answers HTTPS with is valid.";
        let name = "iqstream_certificate_not_after_timestamp_seconds";
        family(
            &mut text,
            (name, "gauge", help),
            &[(String::new(), not_after)],
        );
    }
    for (name, kind, help, value) in APP_FAMILIES {
        let mut samples = Vec::new();
        for app in &snapshot.apps {
            let label = format!("app=\"{}\"", escape(&app.app));
            match value(app) {
                Samples::One(value) => samples.push((format!("{{{label}}}"), value)),
                Samples::ByReason(reasons, values) => {
                    for (reason, value) in reasons.iter().zip(values) {
                        samples.push((format!("{{{label},reason=\"{reason}\"}}"), *value));
                    }
                }
                Samples::NoPeak => {}
            }
        }
        family(&mut text, (name, kind, help), &samples);
    }
    text
}

/// One metric and all its samples, which the format wants together; nothing without a sample.
fn family(text: &mut String, (name, kind, help): (&str, &str, &str), samples: &[(String, u64)]) {
    if samples.is_empty() {
        return;
    }
    let _ = write!(text, "# HELP {name} {help}\n# TYPE {name} {kind}\n");
    for (labels, value) in samples {
        let _ = writeln!(text, "{name}{labels} {value}");
    }
}

/// A label value as the format quotes it.
fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream::stats::{Peak, Totals, Traffic};

    const START: u64 = 1_763_289_600_000;

    fn counters(streams: u64, subscribers: u64, bytes: u64, largest_stream_bytes: u64) -> Counters {
        Counters {
            streams,
            subscribers,
            bytes,
            largest_stream_bytes,
        }
    }

    fn app(key: &str, now: Counters, totals: Totals, peaks: Vec<Peak>) -> AppStats {
        AppStats {
            app: key.into(),
            since: START,
            now,
            totals,
            peaks,
        }
    }

    /// HELP then TYPE once per metric, then its samples.
    fn assert_well_formed(text: &str) {
        assert!(text.ends_with('\n'));
        let (mut seen, mut current) = (Vec::new(), String::new());
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("# HELP ") {
                current = rest.split(' ').next().unwrap().to_owned();
                assert!(!seen.contains(&current), "{current} twice");
                seen.push(current.clone());
            } else if let Some(rest) = line.strip_prefix("# TYPE ") {
                let (name, kind) = rest.split_once(' ').unwrap();
                assert!(
                    name == current && (kind == "gauge" || kind == "counter"),
                    "{line}"
                );
            } else {
                let (series, value) = line.rsplit_once(' ').unwrap();
                assert!(series.split('{').next() == Some(current.as_str()), "{line}");
                assert!(value.parse::<i64>().is_ok(), "{line}");
            }
        }
    }

    #[test]
    fn the_snapshot_in_prometheus_text() {
        let totals = Totals {
            streams: 1204,
            publishes: 1210,
            subscribers: 1500,
            traffic: Traffic {
                frames_in: 512_334,
                bytes_in: 40_211_876,
                frames_out: 603_112,
                bytes_out: 48_022_310,
            },
            closed: [1180, 3, 0, 2, 0, 0, 0, 1, 0],
            left: [210, 1288, 0],
            refused: [0, 12, 1],
        };
        let peaks = vec![
            Peak {
                minute: START - 120_000,
                counters: counters(9, 14, 1_203_400, 410_880),
            },
            Peak {
                minute: START - 60_000,
                counters: counters(3, 4, 120_400, 61_200),
            },
        ];
        let snapshot = Snapshot {
            draining: true,
            at: START,
            apps: vec![app("demo-app", counters(2, 3, 4590, 3120), totals, peaks)],
        };
        let expected = r#"# HELP iqstream_status The status of the server, 1 for the one it has: ok, or draining while it shuts down.
# TYPE iqstream_status gauge
iqstream_status{status="ok"} 0
iqstream_status{status="draining"} 1
# HELP iqstream_certificate_not_before_timestamp_seconds The first second the certificate the server answers HTTPS with is valid.
# TYPE iqstream_certificate_not_before_timestamp_seconds gauge
iqstream_certificate_not_before_timestamp_seconds 1763289600
# HELP iqstream_certificate_not_after_timestamp_seconds The last second the certificate the server answers HTTPS with is valid.
# TYPE iqstream_certificate_not_after_timestamp_seconds gauge
iqstream_certificate_not_after_timestamp_seconds 1765881600
# HELP iqstream_streams Running streams: pending, open, or closed with frames still kept for subscribers.
# TYPE iqstream_streams gauge
iqstream_streams{app="demo-app"} 2
# HELP iqstream_subscribers Subscribers connected to the running streams.
# TYPE iqstream_subscribers gauge
iqstream_subscribers{app="demo-app"} 3
# HELP iqstream_memory_bytes Memory the frames of the running streams take, as MAX_BYTES_PER_APP counts it.
# TYPE iqstream_memory_bytes gauge
iqstream_memory_bytes{app="demo-app"} 4590
# HELP iqstream_largest_stream_memory_bytes Memory the largest running stream takes, as MAX_STREAM_BYTES counts it.
# TYPE iqstream_largest_stream_memory_bytes gauge
iqstream_largest_stream_memory_bytes{app="demo-app"} 3120
# HELP iqstream_peak_streams The most running streams at once during the minute that closed last.
# TYPE iqstream_peak_streams gauge
iqstream_peak_streams{app="demo-app"} 3
# HELP iqstream_peak_subscribers The most subscribers at once during the minute that closed last.
# TYPE iqstream_peak_subscribers gauge
iqstream_peak_subscribers{app="demo-app"} 4
# HELP iqstream_peak_memory_bytes The most memory the frames of the running streams took during the minute that closed last.
# TYPE iqstream_peak_memory_bytes gauge
iqstream_peak_memory_bytes{app="demo-app"} 120400
# HELP iqstream_peak_largest_stream_memory_bytes The most memory one stream took during the minute that closed last.
# TYPE iqstream_peak_largest_stream_memory_bytes gauge
iqstream_peak_largest_stream_memory_bytes{app="demo-app"} 61200
# HELP iqstream_streams_opened_total Streams opened, by a publisher or by a subscriber that came first.
# TYPE iqstream_streams_opened_total counter
iqstream_streams_opened_total{app="demo-app"} 1204
# HELP iqstream_publishes_total Publish requests that took over a stream.
# TYPE iqstream_publishes_total counter
iqstream_publishes_total{app="demo-app"} 1210
# HELP iqstream_frames_in_total Frames published.
# TYPE iqstream_frames_in_total counter
iqstream_frames_in_total{app="demo-app"} 512334
# HELP iqstream_bytes_in_total Size of the frames published, as subscribers receive them.
# TYPE iqstream_bytes_in_total counter
iqstream_bytes_in_total{app="demo-app"} 40211876
# HELP iqstream_subscribers_joined_total Subscribers that connected to a running stream.
# TYPE iqstream_subscribers_joined_total counter
iqstream_subscribers_joined_total{app="demo-app"} 1500
# HELP iqstream_frames_out_total Frames written to subscribers, replays and the server's own writes included.
# TYPE iqstream_frames_out_total counter
iqstream_frames_out_total{app="demo-app"} 603112
# HELP iqstream_bytes_out_total Size of what was written to subscribers.
# TYPE iqstream_bytes_out_total counter
iqstream_bytes_out_total{app="demo-app"} 48022310
# HELP iqstream_streams_closed_total Streams closed, by how: end, or the reason they failed.
# TYPE iqstream_streams_closed_total counter
iqstream_streams_closed_total{app="demo-app",reason="end"} 1180
iqstream_streams_closed_total{app="demo-app",reason="publisher"} 3
iqstream_streams_closed_total{app="demo-app",reason="publisher_timeout"} 0
iqstream_streams_closed_total{app="demo-app",reason="publisher_idle"} 2
iqstream_streams_closed_total{app="demo-app",reason="max_duration"} 0
iqstream_streams_closed_total{app="demo-app",reason="too_large"} 0
iqstream_streams_closed_total{app="demo-app",reason="server_full"} 0
iqstream_streams_closed_total{app="demo-app",reason="app_full"} 1
iqstream_streams_closed_total{app="demo-app",reason="server_shutdown"} 0
# HELP iqstream_subscribers_left_total Subscribers gone, by why they left.
# TYPE iqstream_subscribers_left_total counter
iqstream_subscribers_left_total{app="demo-app",reason="client_closed"} 210
iqstream_subscribers_left_total{app="demo-app",reason="stream_closed"} 1288
iqstream_subscribers_left_total{app="demo-app",reason="too_slow"} 0
# HELP iqstream_refused_total New streams and subscribers refused, by why.
# TYPE iqstream_refused_total counter
iqstream_refused_total{app="demo-app",reason="unavailable"} 0
iqstream_refused_total{app="demo-app",reason="app_limit"} 12
iqstream_refused_total{app="demo-app",reason="too_many_subscribers"} 1
"#;
        let text = metrics(&snapshot, Some((1_763_289_600, 1_765_881_600)));
        assert_eq!(text, expected);
        assert_well_formed(&text);
    }

    #[test]
    fn every_apps_samples_come_together_escaped_and_a_family_without_one_is_left_out() {
        let busy = app(
            "42",
            counters(1, 1, 10, 10),
            Totals::default(),
            vec![Peak {
                minute: START,
                counters: counters(1, 1, 10, 10),
            }],
        );
        let new = || {
            app(
                "a\"b\\c",
                Counters::default(),
                Totals::default(),
                Vec::new(),
            )
        };
        let text = metrics(
            &Snapshot {
                draining: false,
                at: START,
                apps: vec![busy, new()],
            },
            None,
        );
        assert_well_formed(&text);
        assert!(
            text.contains(
                "iqstream_streams{app=\"42\"} 1\niqstream_streams{app=\"a\\\"b\\\\c\"} 0\n"
            )
        );
        assert!(
            text.contains("iqstream_peak_streams{app=\"42\"} 1\n# HELP iqstream_peak_subscribers ")
        );
        assert!(text.contains(
            "iqstream_refused_total{app=\"a\\\"b\\\\c\",reason=\"too_many_subscribers\"} 0\n"
        ));
        assert!(!text.contains("certificate"));
        let text = metrics(
            &Snapshot {
                draining: false,
                at: START,
                apps: vec![new()],
            },
            None,
        );
        assert!(!text.contains("iqstream_peak_"));
        let status_only = metrics(
            &Snapshot {
                draining: false,
                at: START,
                apps: Vec::new(),
            },
            None,
        );
        assert_eq!(status_only.lines().count(), 4);
        assert!(status_only.ends_with(
            "iqstream_status{status=\"ok\"} 1\niqstream_status{status=\"draining\"} 0\n"
        ));
    }
}
