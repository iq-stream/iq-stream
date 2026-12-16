# Delivery guarantees

IQ-Stream speaks plain Server-Sent Events, as the HTML standard defines them, so the browser's built-in `EventSource` is the whole client. It connects, parses frames, reconnects after a dropped connection and, when it does, sends the id of the last frame it received. IQ does not look inside frames either: what they carry (text, reasoning, tool calls) belongs to the app and its front-end protocol, such as AG-UI or the Vercel AI SDK's.

What IQ adds on top is a contract for each stream: its frames have an order, a reconnect resumes that order without gaps or repeats, and the stream has an end that every subscriber learns about, even one that comes back too late to see it. IQ says how a stream ended with SSE events of its own, named `iq:…`, never with a frame: every other event is the publisher's, exactly as sent. This page states that contract; [transport-protocol.md](transport-protocol.md) defines the wire format, and [architecture.md](architecture.md) the details of each request.

## Order

Every frame gets an id that is its position in the stream: 1, 2, 3… in the order the server accepted it. A stream has at most one publisher at a time (a second one gets `409 publisher_active`), and a stream published over several sequential requests keeps counting where the previous request stopped, so the order is the publisher's order. Every subscriber of a stream receives the same frames, with the same ids, in increasing order. There is no order between two different streams.

A subscriber may connect before the publisher: the stream waits for it, up to `PENDING_TIMEOUT_MS`.

## Resume

While a stream runs, the server keeps every frame of it. A subscriber that connects late receives every frame from the first. One that reconnects receives exactly the frames after the last id it saw, then the live ones, with nothing missed or repeated in between. `EventSource` does this by itself: after a dropped connection it waits the `retry:` interval the server sends (`RETRY_MS`, 2 s by default), reconnects and sends the `Last-Event-ID` header. A client that manages its own connection can pass the id as the `lastEventId` query parameter instead.

Every subscriber reads at its own pace. The server writes to it a buffer at a time, each once the browser has read the one before, whether it is catching up on frames it missed or following live ones. So a slow browser never holds back another, and is never dropped for being slow: when it falls behind, it gets the frames it missed from the stream as soon as it reads again, in order. A browser that stops reading altogether costs the server one buffer, never the whole stream, and its connection is closed (over HTTP/2, only its stream, which is reset once the client reads again) once it has taken nothing for `SEND_TIMEOUT_MS` (60 s by default) while events wait for it. Over HTTP/2, the server also pings a connection it has heard nothing from for 20 seconds, and closes it if the answer, which arrives after the data sent before it, takes longer than `SEND_TIMEOUT_MS` or 20 seconds, whichever is longer (with its socket full, only its streams end then, and the connection closes up to 90 seconds later). `EventSource` then reconnects and resumes as after any other drop.

So, as long as a stream runs, a subscriber that keeps reconnecting receives every frame, in order, exactly once.

## The end

A publisher ends a stream with a close line, `{"close":"end"}` when it finished or `{"close":"fail"}` when it did not; the server closes it too, for reasons of its own. Either way, every subscriber receives the frames it is owed, then one **terminal event**, and the server closes the response right after it:

| Event | Data | Meaning |
| --- | --- | --- |
| `iq:end` | `{"lastEventId":42}` | The publisher finished |
| `iq:fail` | `{"reason":"…","lastEventId":42}` | The stream closed without finishing |

| `reason` | When |
| --- | --- |
| `publisher` | The publisher closed it with `fail` |
| `publisher_timeout` | No publisher came within `PENDING_TIMEOUT_MS` |
| `publisher_idle` | The publisher left, and none came back within `STREAM_IDLE_TIMEOUT_MS` |
| `max_duration` | The stream ran for `MAX_STREAM_DURATION_MS` |
| `too_large` | A frame would have taken the stream's frames past `MAX_STREAM_BYTES` |
| `server_full` | A frame would have taken the server's running streams past `MAX_TOTAL_BYTES` |
| `app_full` | A frame would have taken the app's running streams past `MAX_BYTES_PER_APP` |
| `server_shutdown` | The server stopped, and the shutdown grace period ran out |

Except for `MAX_TOTAL_BYTES` and the shutdown grace period, which hold for the whole server, the settings named here are the defaults: an app can have limits of its own in their place, which then decide (see [Limits per app](../README.md#limits-per-app)).

A publisher that wants its own protocol's final event delivered (AG-UI's `RUN_FINISHED`, the AI SDK's `[DONE]`) publishes it as a frame before the close line.

A subscriber still behind when the stream closes is not cut off: it goes on receiving the frames it is owed at its own pace, then the terminal event, as long as it keeps reading (`SEND_TIMEOUT_MS`), for up to `RETENTION_MS` after the close. Subscribers that already have every frame get the terminal event at once, without waiting for it.

`EventSource` reconnects after every closed response, so the client should call `close()` when it receives a terminal event. If it does not, its reconnect carries the terminal event's id and gets `204 No Content`, which the HTML standard defines as the signal to stop reconnecting. A connection that drops after the last frame but before the terminal event reconnects with the last frame's id, and receives the terminal event then: the end is never lost to an unlucky drop.

## After the end

Once a stream closes, its frames stay only until the subscribers connected at that moment have read them: the app that published them already has the result. Anyone who connects after the close, a reconnect included, is answered from what the server remembers for `RETENTION_MS` (a minute by default): the last id and how the stream ended, even while the frames are still kept for others. That is enough to answer every subscriber correctly:

| A subscriber that | Gets |
| --- | --- |
| Has every frame, but not the terminal event | The terminal event, `iq:end` or `iq:fail` |
| Missed frames, or arrives after the end | `iq:gone`, `{"outcome":"end","lastEventId":42}`, or `"fail"` with its `reason` |
| Received the terminal event | `204 No Content`: `EventSource` stops |

`iq:gone` means that the answer is over and frames this subscriber never received are no longer here, so the client should load the result from the app's backend.

Taken together: **every subscriber of a stream either receives every frame, in order, exactly once, followed by `iq:end` or `iq:fail`, or receives `iq:gone`.**

## Liveness

Every `HEARTBEAT_INTERVAL_MS` (15 s by default), the server writes a comment line, `: ping`, to every subscriber, so nothing on its way closes a connection that is waiting for a slow model. `EventSource` ignores comments.

## What is not guaranteed

Streams live in the memory of the server process. A restart loses the streams it held: frames and remembered ends alike. A subscriber that reconnects with the id of a frame then gets `iq:gone` with `{"outcome":"unknown"}`, rather than frames of whatever stream starts again under that id. The same happens once a closed stream has been forgotten, after `RETENTION_MS`, or sooner when stream limits are set: each app keeps at most ten notes per stream it may run, and the server ten per stream it may hold. A subscriber that had no frame yet waits for the stream as for a new one. A publisher that continues the stream, sending the `lastEventId` it was last answered as `Last-Event-ID`, gets `409 stream_unknown` rather than a new stream counted from 1 again; so does one that reaches a server that does not hold the stream. The app's backend is the record of every answer; IQ carries it only while it is being written.

A subscriber still behind when the stream closes keeps its frames for its own connection only: if that connection drops before it has them all, the reconnect gets `iq:gone`.

A publisher's `200` means the server accepted and numbered its frames, not that any browser received them. A publisher whose request breaks mid-body does not learn which of its lines were accepted. To continue without repeating any, it can send a `POST` with an empty body, with the `lastEventId` of its last answer as `Last-Event-ID` if an earlier request had one: the answer's `lastEventId` says how many frames the stream holds.

A subscription refused with a status other than `200` (`401`, `403`, `429`, `503`) is final for `EventSource`: the HTML standard makes it give up without reconnecting. Retrying a `503` is up to the client.

## A client

Frames reach `onmessage`, or `addEventListener` for the `event` name their publisher gave them. The terminal events have names of their own, which no frame can have.

```js
const source = new EventSource(`https://stream.example.com/${streamId}?token=${subscribeToken}`);

source.onmessage = (e) => render(e.data);
source.addEventListener('iq:end', () => source.close());
source.addEventListener('iq:fail', (e) => {
  source.close();
  showError(JSON.parse(e.data).reason);
});
source.addEventListener('iq:gone', () => {
  source.close();
  loadResultFromBackend(); // frames this tab missed are gone
});
source.onerror = () => {
  // CONNECTING: the connection dropped, and EventSource is resuming by itself.
  // CLOSED: the server refused the subscription; retry later, or load the result.
  if (source.readyState === EventSource.CLOSED) retryOrLoadResult();
};
```
