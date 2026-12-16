# Stream transport protocol

How IQ's publishers and subscribers learn the life of a stream, as clients such as `@neuron-core/streaming` implement it. [delivery-guarantees.md](delivery-guarantees.md) states what a subscriber can rely on.

## Two layers

IQ carries two kinds of information, and keeps them apart:

- **Data**: the frames a publisher sends. They belong to the app and to whatever protocol it speaks: Neuron envelopes, AG-UI events, the Vercel AI SDK's chunks, plain text. IQ never reads them, changes them or adds to them.
- **Transport**: what IQ itself has to say about a stream: that it ended, that it failed and why, that the frames a subscriber missed are gone. IQ says it only with HTTP status codes and with SSE fields of its own: the `iq:` event names, `id`, `retry` and comments.

The rule that follows: **a subscriber can pass every event outside the `iq:` namespace to its data parser unfiltered**, since none of them comes from IQ, and it learns everything about the stream's life from the `iq:` events and the HTTP status alone.

## Publishing

`POST /:id` with `Content-Type: application/x-ndjson` and a `pub` token in `Authorization: Bearer`, over HTTP/1.1, or over HTTP/2 on a server that has `HTTP2` on, with the same answers. A publish with a `?token=` gets `401`, even with the header: tokens in URLs end up in proxy logs. The body is one JSON object per line, and each line is one of three kinds:

| Line | Form | Meaning |
| --- | --- | --- |
| Data | `{"data":"<string>"}` or `{"event":"<name>","data":"<string>"}` | One frame. `data` is required; `event` is optional |
| Close | `{"close":"end"}` or `{"close":"fail"}` | Closes the stream: `end` when it finished, `fail` when it did not |
| Empty | (nothing) | Keepalive |

- An `event` name matches `^[A-Za-z0-9_.-]{1,64}$`, and is passed to subscribers as the SSE `event` field. It cannot contain `:`, so it can never collide with an `iq:` name.
- A close line has a `close` member and no `data` member. A line with both, or with neither and not empty, is refused with `400 invalid_frame`.
- A member set to `null` counts as absent, as serializers write a field that has no value: `{"close":"end","data":null}` is a close line.
- Close lines carry no data, so the memory limits never refuse them.
- After a close line, the rest of the body is read and discarded, and the request answers once the body ends.
- A publisher that wants its protocol's own final event delivered (`RUN_FINISHED`, `[DONE]`, Neuron's `stream.completed`) sends it as a data line, then the close line.
- No `event` name is reserved: `end`, `fail` or `gone` are names like any other.

The response to a publish:

```json
{"stream":"<id>","lastEventId":42,"closed":true,"outcome":"fail","reason":"max_duration"}
```

`lastEventId` counts data frames only. `outcome` is present once the stream is closed, and `reason` when it closed with `fail`. When the server closed it during the request, the response also carries `error`: `stream_too_large` (`413`) or `stream_closed` (`409`).

A publish to a stream that is already closed gets `409` before any of its body is read, with `{"error":"stream_closed","outcome":"fail","reason":"max_duration"}` (`reason` only for `fail`). The other errors: `400 invalid_frame` and `413 frame_too_large` with the `line` number, `400 invalid_body` when the body's framing breaks (the stream stays open, unless a close line came before), `400 invalid_last_event_id`, `409 publisher_active`, `409 stream_unknown`, `415`, `429 app_limit`, `503`.

A request that sends nothing, not even an empty line, for `PUBLISH_READ_TIMEOUT_MS` gets `408` with `"error":"read_timeout"`, and its connection closes (over HTTP/2, only its stream). The stream stays open: a new `POST` continues it, as long as it comes within `STREAM_IDLE_TIMEOUT_MS`. After a close line it is closed, as `closed` says. The server always answers before it lets go of a request, since a bare close would reach a publisher behind a proxy as an error of the proxy's own, such as `502`. Over HTTP/1.1, when it answers before the body's end, it reads and drops the rest of the body for up to 2 seconds before it closes the connection, so a publisher that ends its body once it sees the answer can still read it; over HTTP/2, only the request's stream ends.

### Continuing a stream

A `POST` that continues a stream an earlier one opened, when a publisher sends a stream over several requests or after a `408`, sends a `Last-Event-ID` header with the `lastEventId` of the last answer it got for that stream. The server continues the stream only if it holds it: a stream a publisher opened, with at least that many data frames (more when a request broke mid-body after some of its lines were taken). Otherwise it answers `409` with `{"error":"stream_unknown"}` before any of the body is read, and opens nothing. A stream it holds closed gets `409 stream_closed` as above.

That is the case when the request reaches a server that does not hold the stream, or the server lost the stream in a restart. Without the header, the `POST` would open a new stream there, numbered from 1 again, where none of the subscribers wait. With it, the publisher learns that the stream is lost to it. Its subscribers end with `iq:fail` and `publisher_idle` on the server that still holds the stream, or with `iq:gone` where it is lost, and load the result from the app's backend.

A `POST` without the header may open the stream, as the first one does. A header that is not a decimal integer gets `400` with `"error":"invalid_last_event_id"`.

## Subscribing

`GET /:id` with a `sub` token, `?token=` or `Authorization: Bearer`. A server that has `HTTP2` on answers it over HTTP/2 as well, with the same statuses and the same events; with `FLUSH_INTERVAL_MS`, events that come close together arrive in one read, as they may on any connection.

When the request's `Accept-Encoding` lists `gzip`, a `200` stream is gzipped and says so with `Content-Encoding: gzip`, unless the server has `COMPRESSION=0`. Every write is flushed whole, so each event can be read as it arrives, and the events are the same once unpacked. Browsers send the header and unpack the stream themselves, for `EventSource` as for `fetch()`; a client that does not send it, or sends `gzip;q=0`, gets plain text. Answers with another status are never compressed.

A `200` stream carries `Cache-Control: no-cache, no-store, no-transform`. `no-store` keeps it out of the browser's cache when a page reads it with `fetch()`, which would otherwise keep the answer; `EventSource` never stores one. `no-transform` tells anything on its way neither to unpack it nor to compress it again.

### HTTP status

| Status | Meaning |
| --- | --- |
| `200` | An SSE stream follows (see below) |
| `204` | The subscriber already received this stream's terminal event: stop |
| `401`, `403` | Invalid, expired or wrong-stream token |
| `429` | `too_many_subscribers`, or `app_limit` |
| `503` | At capacity, shutting down, the app store is unreachable or gives the app a limit that is not valid, or too many lookups of app keys it does not know (`APPS_UNKNOWN_KEY_LOOKUPS_PER_S`) |

Errors carry a JSON body, `{"error":"<code>"}`, which a client reading over `fetch()` can use. `EventSource` cannot read a status: it reports any status other than `200` as an `error` event with `readyState` set to `CLOSED`, and does not reconnect.

### What a `200` stream contains

| Element | Wire form | Layer |
| --- | --- | --- |
| Retry interval | `retry: <RETRY_MS>`, once, first | Transport |
| Data event | `id: <id>`, then `event: <name>` when the publisher gave one, then `data:` | Data |
| Heartbeat | `: ping` every `HEARTBEAT_INTERVAL_MS` | Transport |
| Control event | `id: <id>`, then `event: iq:<name>`, then `data: <JSON object>` | Transport |

A data event's `data` is the publisher's `data` exactly, with two exceptions. SSE cannot carry a CR, so a line break in `data` (CR, LF or CRLF) arrives as LF. And a byte that is not UTF-8, or half of an escaped emoji (`"\ud83d"`), arrives as U+FFFD, so one bad character never fails a stream.

### Control events

Each `200` stream ends with exactly one **terminal** control event, written after every data event the subscriber is owed. The server closes the response right after it.

| Event | Data | When |
| --- | --- | --- |
| `iq:end` | `{"lastEventId":42}` | The publisher closed the stream with `end` |
| `iq:fail` | `{"reason":"max_duration","lastEventId":42}` | The stream closed without finishing; `reason` says why |
| `iq:gone` | `{"outcome":"end","lastEventId":42}`, with `reason` when `outcome` is `fail` | The stream is over, and frames this subscriber has not received no longer exist |

`lastEventId` is the number of data frames the stream held.

`iq:gone` has one more outcome, `"unknown"`, without `lastEventId`: the subscriber resumes from frames the server has no record of. The server restarted, or the stream was forgotten after `RETENTION_MS` (sooner when stream limits are set: each app keeps at most ten notes per stream it may run, and the server ten per stream it may hold).

Fail reasons:

| `reason` | Why the stream closed |
| --- | --- |
| `publisher` | The publisher closed it with `fail` |
| `publisher_timeout` | No publisher came within `PENDING_TIMEOUT_MS` |
| `publisher_idle` | The publisher left, and none came back within `STREAM_IDLE_TIMEOUT_MS` |
| `max_duration` | It ran for `MAX_STREAM_DURATION_MS` |
| `too_large` | A frame would have taken its frames past `MAX_STREAM_BYTES` |
| `server_full` | A frame would have taken the server's running streams past `MAX_TOTAL_BYTES` |
| `app_full` | A frame would have taken the app's running streams past `MAX_BYTES_PER_APP` |
| `server_shutdown` | The server stopped, and its shutdown grace period ran out |

Except for `MAX_TOTAL_BYTES` and the shutdown grace period, which hold for the whole server, the settings named here are the defaults: an app can have limits of its own in their place, which then decide (see [Limits per app](../README.md#limits-per-app)).

A client treats a `reason` it does not know as a failure, ignores members it does not know, and ignores `iq:` events it does not know. That is how this protocol grows: new members and new non-terminal `iq:` events are not breaking changes.

### Ids and reconnects

Ids are opaque: a client never parses them, it only sends back the last one it received. `EventSource` does this by itself, with the `Last-Event-ID` header. A client that manages its own connection passes it as the `lastEventId` query parameter. Today a data event's id is its position in the stream (1, 2, 3…), and a terminal event's id marks that it was delivered, but clients must not rely on either form.

Because a terminal event carries an id of its own, a subscriber that received it and reconnects anyway gets `204`, the HTML standard's signal for `EventSource` to stop. One whose connection dropped just before the terminal event reconnects with the last data id, and receives the terminal event then. So a subscriber that keeps reconnecting learns how the stream ended even when its connection drops at the worst moment, as long as it comes back within `RETENTION_MS`.

How the server answers each case:

| Stream | Last id sent | Answer |
| --- | --- | --- |
| Any, known or not | A terminal event's | `204` |
| Running | None, or a data event's | `200`: the frames after that id, the live ones, then the terminal event |
| Running or closed | A data id past the stream's last frame | `200`, then `iq:gone` with `outcome: "unknown"`: a different stream under the same id |
| Closed | The last data id, or none when the stream had no frames | `200`, then `iq:end` or `iq:fail` |
| Closed | An earlier data id, or none | `200`, then `iq:gone` |
| Unknown | None | `200`: the stream waits for its publisher, as a new one |
| Unknown | A data id | `200`, then `iq:gone` with `outcome: "unknown"` |

## Guarantees

For every subscription answered `200`, the subscriber receives the data events it is owed, in order and exactly once each, and then exactly one terminal control event. The server writes them as fast as the subscriber reads, never faster, and never drops a subscriber for reading slowly; it lets it go only once it has taken nothing for `SEND_TIMEOUT_MS`, closing its connection (over HTTP/2, only its stream, which is reset once the client reads again), and closes an HTTP/2 connection once a ping has waited that long, at least 20 s, for its answer behind the data sent before it. That holds when the stream closes while the subscriber is behind too: it goes on receiving the rest at its own pace, for up to `RETENTION_MS` after the close, and then the terminal event.

If the connection drops first, a reconnect with the last id received continues from there while the stream runs. After the close, a reconnect gets the terminal event if it had every frame, and `iq:gone` otherwise, even while the frames are still kept for subscribers that were connected at the close. After `RETENTION_MS`, or after the server lost the stream, a reconnect with a data id gets `iq:gone`, and one that had no frame yet waits for the stream as for a new one.

So a subscriber always ends in one of three states: `iq:end` (it has every frame, and the publisher finished), `iq:fail` (it has every frame there was, and the stream did not finish), or `iq:gone` (frames it never received are lost: load the result from the app's backend).

## Client requirements

A client, such as an `@neuron-core/streaming` adapter that takes an `EventSource` opened on `GET /:id`:

1. Passes every event outside the `iq:` namespace to the data layer, in order. With `EventSource`, that is `message` events, plus `addEventListener` for each `event` name the app's publisher uses.
2. On `iq:end`: closes the source. The transport finished cleanly. Whether the data finished too (say, whether Neuron's `stream.completed` arrived) is for the data layer to judge.
3. On `iq:fail`: closes the source and reports the failure with its `reason`.
4. On `iq:gone`: closes the source and reports that frames are missing, so the app reconciles from its own history.
5. On `error` with `readyState` `CONNECTING`: nothing. The connection dropped, and `EventSource` resumes by itself.
6. On `error` with `readyState` `CLOSED`: reports that the subscription was refused and that the outcome is unknown. A client that closes on every terminal event never meets the `204`, so for it `CLOSED` always means `401`, `403`, `429` or `503`.
7. Ignores unknown `iq:` events, unknown members and unknown reasons as described above, and never parses ids.

A subscriber may connect before the publisher starts: the stream waits for up to `PENDING_TIMEOUT_MS`. An app can therefore open the source, wait for its `open` event, and only then start the execution that publishes.
