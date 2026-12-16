# Stats

The server counts what each app does. It gives every app's stats to the operator (you, or the platform that runs the server) when `STATS_KEY` is set, and each app its own stats with that app's health key.

| Route | Who asks | What it answers |
| --- | --- | --- |
| `GET /stats` | The operator | Every app's counters now, what each app did since the server started counting it, and the highest its counters reached in each of the last five minutes |
| `GET /metrics` | The operator's Prometheus, or any agent that scrapes its format | The same stats, in the text format Prometheus scrapes |
| `GET /healthz` | An app's own monitoring, with the app's health key | That app's stats: the same as its entry in `/stats` |

They are kept in memory, and nothing is stored on disk. A restart starts every count from zero again. The `stream_closed` log lines are the lasting record of how each stream ended.

## How the numbers are collected

```text
 counted where it happens                          per app (registry App)
 ┌─────────────────────────────────────┐           ┌─────────────────────────────────────────┐
 │ each running stream, under its lock │  release  │ Tally: totals since `since`             │
 │   frames and bytes in: its history  ├──────────▶│   streams, publishes, subscribers,      │
 └─────────────────────────────────────┘  (table   │   closed, left, refused, frames of its  │
 ┌─────────────────────────────────────┐   lock)   │   released streams, and every write to  │
 │ each subscriber, as it writes       │           │   its subscribers                       │
 │   frames and bytes out, as sent     ├──────────▶│ the highest its counters reached, and   │
 └─────────────────────────────────────┘           │ the last five closed minutes            │
                                                   └────────────────────┬────────────────────┘
                     GET /stats, GET /metrics (STATS_KEY) ◀── Registry::stats
                       GET /healthz (an app's health key) ◀─────────────┘
```

1. **Counting where things happen.** The registry ([`registry.rs`](../src/stream/registry.rs)) counts each app's activity as it happens: a stream opened, a publish, a subscriber joined or gone, a stream closed, a request refused. Those are rare, and each is one atomic add on the app's tally ([`stats.rs`](../src/stream/stats.rs)).
2. **Traffic where it moves.** Frames and bytes in are the stream's history itself, so a published frame costs the stats nothing; when a stream is released, its app takes them over, under the table lock that removes it. Frames and bytes out are counted by each subscriber ([`subscriber.rs`](../src/stream/subscriber.rs)) as it hands a write to its connection, after compression, so the bytes are those that leave: two atomic adds on the app's tally per write, one for its frames and one for its bytes. Nothing is counted ahead of its write, so what a connection never takes never counts.
3. **Exact answers.** A read copies the tally of each app it reports, and the list of that app's running streams, under that same table lock, then adds each running stream's frames under its own lock. So each stream counts once, running or released, and a read never comes out lower than the one before. There is no report step: answers are exact as of the read.
4. **Answers that change nothing.** Reading never resets anything. Two readers, or a retried request, get the same numbers.

## `GET /stats`

The operator's view of every app, in one request. It exists only when `STATS_KEY` is set: without it, `/stats` answers `404` like any unknown path.

**Key.** `STATS_KEY` is at least 32 printable ASCII characters, without spaces, and is sent as a bearer token. A query parameter never carries it, since URLs end up in proxy logs. Any other `Authorization` header, or none, gets `401` with `WWW-Authenticate: Bearer` and an `auth_failed` log line with the method, the reason (`malformed` or `bad_key`) and the path `/stats`. The key is checked in constant time and never logged. It is a server-wide credential that reads the counts of every app, so send it only over TLS, from your platform's backend. A method other than `GET` gets `405` with `Allow: GET`.

```bash
curl -H "Authorization: Bearer $STATS_KEY" https://iq.example.com/stats
curl -H "Authorization: Bearer $STATS_KEY" "https://iq.example.com/stats?app=app-a&app=app-b"
```

**Which apps.** Without `app`, the answer covers every app the server knows, in the order it first counted them. With one or more `app` parameters, it covers only those apps, each once, in that order. The parameter is repeated rather than comma-separated, because an app key can contain a comma. An app the server does not know is left out of the answer: it has run nothing since the server started, or nothing for an hour (see [Limits](#limits)).

**Status.** The answer is always `200` and carries the server's status, `ok`, or `draining` while it shuts down. It still answers while the server drains, so you can read the stats once more during the shutdown grace period.

### The answer

```json
{
  "status": "ok",
  "at": "2026-11-16T10:42:05.123Z",
  "apps": [
    {
      "app": "demo-app",
      "since": "2026-11-16T08:00:03.418Z",
      "now": {"streams": 2, "subscribers": 3, "bytes": 9472, "largestStreamBytes": 4864},
      "totals": {
        "streams": 1204, "publishes": 1210, "frames": 512334, "bytesIn": 40211876,
        "subscribers": 1500, "framesOut": 603112, "bytesOut": 48022310,
        "closed": {"end": 1196, "publisher": 3, "publisher_timeout": 0, "publisher_idle": 2, "max_duration": 0,
                   "too_large": 0, "server_full": 0, "app_full": 1, "server_shutdown": 0},
        "left": {"client_closed": 209, "stream_closed": 1288, "too_slow": 0},
        "refused": {"unavailable": 0, "app_limit": 12, "too_many_subscribers": 1}
      },
      "peaks": [
        {"minute": "2026-11-16T10:37:00.000Z", "streams": 7, "subscribers": 11, "bytes": 980311, "largestStreamBytes": 302144},
        {"minute": "2026-11-16T10:38:00.000Z", "streams": 9, "subscribers": 14, "bytes": 1203400, "largestStreamBytes": 410880},
        {"minute": "2026-11-16T10:39:00.000Z", "streams": 6, "subscribers": 9, "bytes": 640022, "largestStreamBytes": 410880},
        {"minute": "2026-11-16T10:40:00.000Z", "streams": 4, "subscribers": 5, "bytes": 310877, "largestStreamBytes": 150016},
        {"minute": "2026-11-16T10:41:00.000Z", "streams": 3, "subscribers": 4, "bytes": 120400, "largestStreamBytes": 61200}
      ]
    }
  ],
  "certificate": {"notBefore": "2026-10-02T07:14:09.000Z", "notAfter": "2026-12-31T07:14:08.000Z"}
}
```

Dates are ISO 8601 in UTC, to the millisecond. `apps` is a list of objects, each with an `app` field, never an object keyed by app key: a decoder such as PHP's would turn a numeric key such as `"42"` into a number. Every key of `totals` is always present, zeros included, so every answer has the same shape.

### What each value means

**`at`**: when the server answered.

**`certificate`**: only when the server answers HTTPS itself (`ACME_DOMAIN`, or `TLS_CERT_FILE` and `TLS_KEY_FILE`), and with `ACME_DOMAIN` only once it has its first certificate: the first and the last moment the certificate it serves is valid. `notAfter` moves forward when the server loads a renewed certificate, so a `notAfter` that comes close means the renewal has stopped (with `ACME_DOMAIN`, the server logs `certificate_request_failed`), or the server could not use the new files (it logs `certificate_reload_failed`).

**`since`**: when the server started counting this app: the first time it saw the app after it started, or after it forgot the app. Every number in `totals` counts from this moment. If `since` changes between two reads, the totals started over from zero.

**`now`**: the app's counters at the moment of the answer:

| Field | Meaning |
| --- | --- |
| `streams` | Running streams: pending (waiting for their publisher), open, or closed but with frames still kept for subscribers who are still reading |
| `subscribers` | Subscribers connected to those streams |
| `bytes` | Memory those streams' frames take, counted as `MAX_TOTAL_BYTES` and `MAX_BYTES_PER_APP` count it: each arena as it opens (4 KiB growing to 64 KiB), a frame over 8 KiB that does not fit the current arena its own allocation, and 64 bytes per frame (see [the event history](architecture.md#the-event-history)) |
| `largestStreamBytes` | Memory the largest of those streams takes, counted the same way: what `MAX_STREAM_BYTES` (or the app's own `max_stream_bytes`) limits, past which a stream closes with `too_large` |

**`totals`**: what the app did since `since`. These numbers only go up:

| Field | Counts |
| --- | --- |
| `streams` | Streams opened, by a publisher, or by a subscriber that arrived first |
| `publishes` | Publish requests that took over a stream: one per `POST`, a continuation included. Publishes refused before that (`400`, `401`, `403`, `409`, `415`, `429`, `503`) are not counted here |
| `frames` | Frames published (lines with `data`), not counting refused ones or keepalives |
| `bytesIn` | Size of those frames as subscribers receive them: their SSE text, with the `id:`, `event:` and `data:` lines |
| `subscribers` | Subscribers that connected to a running stream and got its events. A request answered at once, such as `204`, `iq:gone`, or a terminal event for a stream already closed, is not counted |
| `framesOut` | Frames written to subscribers' connections, replays after a reconnect included, and the server's own writes to them, one each: the `retry` field a subscriber gets first, every heartbeat, every terminal event, and every answer given at once, such as `iq:gone`. Each counts when it is written, so nothing counts for a subscriber that takes nothing: one whose client stopped reading gets no more heartbeats once its connection's buffers are full, and a terminal event its connection never takes is not counted |
| `bytesOut` | Size of those writes as they leave the server: the bodies of the responses, after compression for the clients that accept gzip, with the few bytes that open and end a gzip stream. For a client that takes plain text, it is the size of the SSE text, as `bytesIn` counts frames. What carries the bodies is not counted: HTTP headers and framing, TLS, TCP/IP. Whoever reads the stats adds those for its own stack |
| `closed` | Streams closed, one key per way a stream can end (below). Their sum is the streams that closed |
| `left` | Subscribers gone, one key per reason (below). Their sum is the subscribers that left |
| `refused` | New streams and new subscribers refused, one key per reason (below) |

With `FLUSH_INTERVAL_MS`, frames a subscriber holds count in `framesOut` when they are written, not when they are published.

`closed` has one key per way a stream ends. These are the `outcome` and `reason` that publishers, subscribers (`iq:end`, `iq:fail`) and the `stream_closed` log line get:

| Key | The stream | Whose doing |
| --- | --- | --- |
| `end` | Finished: its publisher sent `{"close":"end"}` | Normal |
| `publisher` | Failed: its publisher sent `{"close":"fail"}` | The app's backend |
| `publisher_timeout` | Had a subscriber, but no publisher came within `PENDING_TIMEOUT_MS` | The app's backend: it handed out a stream id and never published |
| `publisher_idle` | Lost its publisher, and no new `POST` continued it within `STREAM_IDLE_TIMEOUT_MS` | The app's backend: it crashed or lost its connection mid-answer |
| `max_duration` | Ran longer than `MAX_STREAM_DURATION_MS` | Limits: a very long or stuck generation |
| `too_large` | A frame would have taken it past `MAX_STREAM_BYTES` | Limits: one answer too big |
| `server_full` | A frame would have taken the server past `MAX_TOTAL_BYTES` | Capacity: the server, not the app |
| `app_full` | A frame would have taken the app past its `MAX_BYTES_PER_APP` | Limits: the app is at its memory share |
| `server_shutdown` | Was still running at the end of the shutdown grace period | A deploy or restart |

`left` has one key per reason a subscriber leaves:

| Key | The subscriber |
| --- | --- |
| `stream_closed` | Had every frame of its closed stream when it left, from the close or after catching up, whether or not its connection took the terminal event: the normal end |
| `client_closed` | Its connection closed first: the tab closed, the network dropped, or it took none of the events waiting for it and was let go after `SEND_TIMEOUT_MS` |
| `too_slow` | Was still behind `RETENTION_MS` after the stream closed |

`refused` counts the answers that turned away a new stream or a new subscriber:

| Key | Answer | When |
| --- | --- | --- |
| `unavailable` | `503` | The server was at `MAX_STREAMS` (when set), at 90% of `MAX_TOTAL_BYTES`, falling behind (`MAX_LOOP_LAG_MS`), or shutting down: it needs more capacity |
| `app_limit` | `429` | The app had `MAX_STREAMS_PER_APP` running streams (when set), used 90% of `MAX_BYTES_PER_APP`, or its streams had `MAX_STREAM_SUBSCRIBERS_PER_APP` subscribers together (or its own `max_streams`, `max_bytes` and `max_stream_subscribers`). The app has outgrown its limits |
| `too_many_subscribers` | `429` | The stream already had `MAX_SUBSCRIBERS_PER_STREAM` subscribers: many open tabs, or a client reconnecting in a loop |

Only requests that got as far as a valid token are counted, so each refusal belongs to an app. A bad token (`401`, `403`), an app store that cannot be reached, or a lookup past `APPS_UNKNOWN_KEY_LOOKUPS_PER_S` (`503`), says nothing reliable about which app sent it, so it is not counted: a store that cannot be reached logs `app_lookup_failed`, a flood past that budget logs `app_lookups_limited` once, and a bad token logs `auth_failed` with `LOG_LEVEL=debug`.

**`peaks`**: the highest each of the `now` counters reached during each of the last five closed minutes of the wall clock (UTC), oldest first. The minute in progress is not listed until it ends. `minute` is when the minute started. A minute in which the app had nothing running has zeros. An app has one entry per minute closed since the minute it was first counted in, so a new app has fewer, the first covering only part of its minute. The four fields peak independently: the highest `streams` and the highest `bytes` of a minute may come from different moments, and the highest `largestStreamBytes` from a stream that had ended by the time `bytes` peaked.

Peaks are exact maxima. A counter is highest either just before it goes down or at the end of the minute, so the server records its value at each of the few places it goes down (a stream released, a subscriber gone) and adds the counters at the moment the minute closes. A check once a second closes each minute, and so does a read, so activity in the first second of a minute may count toward the minute before.

### Reading it from a cron job

The design aims at a reader polling once a minute, at any second of the minute, that never misses anything between two reads:

```text
every minute:
  answer = GET /stats
  for each app in answer.apps:
    saved = store[app.app]
    if saved exists and saved.since == app.since:
      added = app.totals - saved.totals          # field by field, maps key by key
    else:
      added = app.totals                         # first read, or the totals started over
    record(app.app, added)                       # e.g. add to the app's usage of the day
    for each peak in app.peaks:
      upsert peaks(app.app, peak.minute) = peak  # the same minute again is the same row
    store[app.app] = app
```

- **A missed read loses nothing.** Totals only go up, so the next read's difference covers both minutes. Peaks keep five minutes, so up to four missed reads in a row leave no gap.
- **A repeated read counts nothing twice.** The difference is zero, and an upserted peak is the same row.
- **Several readers are fine.** No read changes what the next one gets, whoever makes it.
- **Daily figures** come from the rows you store: the sum of `added` for usage such as streams, frames and bytes, and the highest of the minute peaks for concurrency, such as the most subscribers connected at once.
- **A restart** shows as a new `since`. What happened between your last read and the restart is lost. For billing-grade numbers, reconcile with the `stream_closed` log lines, which record each stream's app, how it ended and its frames.

## `GET /metrics`

The same stats as [`/stats`](#get-stats), in the text format Prometheus scrapes (version 0.0.4, `Content-Type: text/plain; version=0.0.4; charset=utf-8`). The OpenTelemetry Collector, Grafana Alloy, the Datadog Agent and most other monitoring agents scrape it too. It takes the same `STATS_KEY` as a bearer token, refuses anything else in the same way, with `auth_failed` and the path `/metrics` in the logs, and exists only when `STATS_KEY` is set. It always covers every app: `app` parameters are ignored. Prometheus sends the key from a file:

```yaml
scrape_configs:
  - job_name: iq-stream
    scheme: https
    authorization:
      credentials_file: /etc/prometheus/iq-stream-stats-key
    static_configs:
      - targets: ['iq.example.com']
```

```text
# HELP iqstream_streams Running streams: pending, open, or closed with frames still kept for subscribers.
# TYPE iqstream_streams gauge
iqstream_streams{app="demo-app"} 2
...
# HELP iqstream_streams_closed_total Streams closed, by how: end, or the reason they failed.
# TYPE iqstream_streams_closed_total counter
iqstream_streams_closed_total{app="demo-app",reason="end"} 1196
iqstream_streams_closed_total{app="demo-app",reason="publisher"} 3
...
```

Every app the server knows is a value of the `app` label, quoted as the format quotes it: an app key's `"` and `\` are escaped. Each metric is one value of [`/stats`](#what-each-value-means):

| Metric | Type | `/stats` |
| --- | --- | --- |
| `iqstream_status{status}` | gauge | `status`: 1 for the one the server has, `ok` or `draining`, and 0 for the other |
| `iqstream_certificate_not_before_timestamp_seconds` | gauge | `certificate.notBefore`, in seconds since the Unix epoch. Only when the server answers HTTPS itself |
| `iqstream_certificate_not_after_timestamp_seconds` | gauge | `certificate.notAfter`, the same way |
| `iqstream_streams{app}` | gauge | `now.streams` |
| `iqstream_subscribers{app}` | gauge | `now.subscribers` |
| `iqstream_memory_bytes{app}` | gauge | `now.bytes` |
| `iqstream_largest_stream_memory_bytes{app}` | gauge | `now.largestStreamBytes` |
| `iqstream_peak_streams{app}` | gauge | `streams` of the last entry of `peaks`: the minute that closed last |
| `iqstream_peak_subscribers{app}` | gauge | `subscribers` of that entry |
| `iqstream_peak_memory_bytes{app}` | gauge | `bytes` of that entry |
| `iqstream_peak_largest_stream_memory_bytes{app}` | gauge | `largestStreamBytes` of that entry |
| `iqstream_streams_opened_total{app}` | counter | `totals.streams` |
| `iqstream_publishes_total{app}` | counter | `totals.publishes` |
| `iqstream_frames_in_total{app}` | counter | `totals.frames` |
| `iqstream_bytes_in_total{app}` | counter | `totals.bytesIn` |
| `iqstream_subscribers_joined_total{app}` | counter | `totals.subscribers` |
| `iqstream_frames_out_total{app}` | counter | `totals.framesOut` |
| `iqstream_bytes_out_total{app}` | counter | `totals.bytesOut` |
| `iqstream_streams_closed_total{app,reason}` | counter | `totals.closed`, one `reason` per key |
| `iqstream_subscribers_left_total{app,reason}` | counter | `totals.left`, one `reason` per key |
| `iqstream_refused_total{app,reason}` | counter | `totals.refused`, one `reason` per key |

```promql
sum by (app) (rate(iqstream_frames_out_total[5m]))           # frames sent per second, per app
max_over_time(iqstream_peak_subscribers{app="demo-app"}[1d]) # the most subscribers at once over 24 hours
iqstream_certificate_not_after_timestamp_seconds - time() < 14 * 86400  # a renewal that stopped
```

- **Counters, not differences.** Prometheus takes the differences itself, with `rate()` and `increase()`. A restart, or an app forgotten and counted again, starts its counters from zero, which Prometheus sees as a reset, as it does for any process. `since` has no metric for that reason.
- **Peaks by the minute.** Prometheus samples a gauge at each scrape and misses what happened in between: a burst of streams that came and went within 15 seconds may never show in `iqstream_streams`. The `iqstream_peak_` gauges hold the highest of the minute that closed last, so a scrape at least once a minute sees every minute's peak. An app has no peak metrics until the minute it was first counted in has closed, as it has no `peaks` until then.
- **One scrape per server.** Several servers are several targets, which `sum by (app)` adds up.
- **About 30 series per app**, the `reason` labels included, plus 2 for the status and 2 for the certificate. A server with a few thousand active apps is well within what Prometheus holds. Apps that run nothing for an hour are forgotten, and their series end with them.

Both routes answer over HTTP/2 too, when `HTTP2=1`. Over HTTP/1.1 the connection closes after the answer.

## `GET /healthz`

Without credentials, it is the health check for load balancers and orchestrators, and it says nothing about any app:

| Status | Body | When |
| --- | --- | --- |
| `200` | `{"status":"ok"}` | Serving |
| `503` | `{"status":"draining"}` | Shutting down: running streams finish, new ones are refused |

`HEAD` gets the same answer, and so does `OPTIONS`, which HAProxy's health check sends. Any other method gets `405` with `Allow: GET, HEAD, OPTIONS`.

With an app's key and **health key** as HTTP Basic credentials, a `200` also carries that app's stats, the same values as its entry in [`/stats`](#get-stats), whether or not `STATS_KEY` is set. Its counters now come first, at the top level, then `since`, `totals` and `peaks`:

```bash
curl -u "$APP_KEY:$HEALTH_KEY" https://iq.example.com/healthz
```

```json
{"status":"ok","app":"demo-app","streams":2,"subscribers":3,"bytes":9472,"largestStreamBytes":4864,
 "since":"2026-11-16T08:00:03.418Z",
 "totals":{"streams":1204,"publishes":1210,"frames":512334,"bytesIn":40211876,"subscribers":1500,"framesOut":603112,"bytesOut":48022310,
           "closed":{"end":1196,"publisher":3,"publisher_timeout":0,"publisher_idle":2,"max_duration":0,"too_large":0,"server_full":0,"app_full":1,"server_shutdown":0},
           "left":{"client_closed":209,"stream_closed":1288,"too_slow":0},
           "refused":{"unavailable":0,"app_limit":12,"too_many_subscribers":1}},
 "peaks":[{"minute":"2026-11-16T10:37:00.000Z","streams":7,"subscribers":11,"bytes":980311,"largestStreamBytes":302144},
          {"minute":"2026-11-16T10:38:00.000Z","streams":9,"subscribers":14,"bytes":1203400,"largestStreamBytes":410880},
          {"minute":"2026-11-16T10:39:00.000Z","streams":6,"subscribers":9,"bytes":640022,"largestStreamBytes":410880},
          {"minute":"2026-11-16T10:40:00.000Z","streams":4,"subscribers":5,"bytes":310877,"largestStreamBytes":150016},
          {"minute":"2026-11-16T10:41:00.000Z","streams":3,"subscribers":4,"bytes":120400,"largestStreamBytes":61200}]}
```

`streams`, `subscribers`, `bytes` and `largestStreamBytes` are `now` in `/stats`; `since`, `totals` and `peaks` are the same as there, and [What each value means](#what-each-value-means) describes them all. An app the server does not count, because it has run nothing since the server started or nothing for an hour, gets zeros, no peaks and `since: null`.

**Health key.** HMAC-SHA256 of the text `healthz` under the app's secret, base64url without padding; the [README](../README.md#operate-it) shows how to compute it. It reads that one app's stats and nothing else: it cannot sign a token, and it does not reveal the secret, which is itself refused here. It changes with the secret, so rotating the secret revokes it. An app whose limits in the store cannot be used still reads its stats. What a tenant sees is its own app only: `refused.unavailable` and `closed.server_full` tell it when the server was short of capacity, which its users met as `503`s and `server_full` failures anyway.

**Refusals.** Any `Authorization` header asks for credentials, even a malformed one, so wrong credentials never get the plain check: they get `401` with `WWW-Authenticate: Basic realm="iq-stream", charset="UTF-8"`, and an `auth_failed` log line with the method, the reason and the path `/healthz`. The reason is `bad_key` for a wrong health key, `unknown_app` for an app the server does not know, and `malformed` for anything but an app key and a password shaped like a health key. Those are refused before the app is looked up, so a secret sent by mistake, or credentials the wrong way round, never reach the app store or its logs. The line names no app, since nothing proves it genuine, and carries no key. An app store that cannot be reached, or an app key it has not confirmed past `APPS_UNKNOWN_KEY_LOOKUPS_PER_S`, gets `503` with `{"error":"unavailable"}`. A draining server answers `503 {"status":"draining"}` whatever the request carries.

Like `/stats`, it never resets anything, so a tenant's monitoring and the operator's read it without affecting each other. A tenant reads it as [a cron job reads `/stats`](#reading-it-from-a-cron-job): the totals only go up, so its monitoring takes the difference between two reads, and it stores peaks by minute.

## Limits

| What | Value | Where |
| --- | --- | --- |
| How old an answer can be | Exact as of the read | |
| Closed minutes of peaks kept | 5 | `MINUTES` in [`stats.rs`](../src/stream/stats.rs) |
| When an idle app is forgotten | An hour after its last activity, once it has nothing running and no notes; checked every second | `FORGET_AFTER` in [`registry.rs`](../src/stream/registry.rs) |
| Memory | About 1 KB per app | |

An app is forgotten so that the server does not keep every app that ever streamed. Before that, an hour of reads has already collected its final totals. When it streams again, it starts over with a new `since`, which a reader handles like any other new start.

The stats read the wall clock only to date things (`at`, `since`, `minute`). If the wall clock goes back, the minute in progress just continues: no minute is closed twice.

## The code

| Where | Role |
| --- | --- |
| [`stream/stats.rs`](../src/stream/stats.rs) | `Tally`, one app's counts; `Minutes`, its closed minutes; `Snapshot`, the answer to `GET /stats`, and its JSON and that of `GET /healthz` |
| [`stream/registry.rs`](../src/stream/registry.rs) | Counts where things happen, takes a released stream's traffic over, forgets idle apps, and answers `Registry::stats` |
| [`http/stats.rs`](../src/http/stats.rs) | The operator's routes: the key, the JSON, and the text Prometheus scrapes |
| [`http/routes.rs`](../src/http/routes.rs) | `GET /healthz`: the plain check, or an app's stats |
| [`auth/mod.rs`](../src/auth/mod.rs) | `Apps::verify_health_key`, an app's key and health key ([`token.rs`](../src/auth/token.rs) derives the health key) |
| [`http/tls.rs`](../src/http/tls.rs) | `Certificate::validity`, the dates of the certificate handshakes get |
| [`clock.rs`](../src/clock.rs) | The wall clock and its ISO 8601 dates |
