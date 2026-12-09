import { randomBytes } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { answerShape, agentRun } from './agui.js';

/** Wall-clock milliseconds with sub-millisecond precision, comparable across worker threads. */
export const clock = () => performance.timeOrigin + performance.now();

// Latency histogram: bucket i counts values in [GROWTH^i, GROWTH^(i+1)) microseconds, so every
// percentile is exact to 2%. 1,100 buckets reach past ten minutes.
const GROWTH = 1.02;
const BUCKETS = 1100;
const LOG_GROWTH = Math.log(GROWTH);

export function newStats() {
  return {
    delivered: 0, // events received by subscribers inside the measurement window, caught-up ones included
    caughtUp: 0, // of those, events a reconnecting subscriber received for its gap
    sent: 0, // events due inside the window that the publisher handed to the server
    generations: 0,
    reconnects: 0,
    reconnectsJudged: 0, // reconnects in runs that were not cut short: those whose outcome counts
    lost: 0, // events a subscriber that never dropped did not receive
    missedOnReconnect: 0, // events a reconnecting subscriber never received: the server did not resume it
    missedInWindow: 0, // of those, the ones due inside the measurement window
    errors: { subscribe: 0, publish: 0, timeout: 0 },
    errorSamples: [],
    maxLatencyMs: 0,
    latency: new Float64Array(BUCKETS),
  };
}

export function mergeStats(into, from) {
  for (const key of ['delivered', 'caughtUp', 'sent', 'generations', 'reconnects', 'reconnectsJudged', 'lost', 'missedOnReconnect', 'missedInWindow']) into[key] += from[key];
  for (const key of Object.keys(into.errors)) into.errors[key] += from.errors[key];
  for (const sample of from.errorSamples) if (into.errorSamples.length < 5 && !into.errorSamples.includes(sample)) into.errorSamples.push(sample);
  into.maxLatencyMs = Math.max(into.maxLatencyMs, from.maxLatencyMs);
  for (let i = 0; i < BUCKETS; i++) into.latency[i] += from.latency[i];
  return into;
}

/** The latency in milliseconds below which a share `p` of the events arrived. */
export function percentile(histogram, p) {
  const total = histogram.reduce((sum, n) => sum + n, 0);
  if (total === 0) return null;
  let seen = 0;
  for (let i = 0; i < BUCKETS; i++) {
    seen += histogram[i];
    if (seen >= p * total) return GROWTH ** (i + 0.5) / 1000;
  }
  return null;
}

function recordLatency(stats, ms) {
  const micros = ms * 1000;
  stats.latency[micros <= 1 ? 0 : Math.min(BUCKETS - 1, Math.floor(Math.log(micros) / LOG_GROWTH))]++;
  if (ms > stats.maxLatencyMs) stats.maxLatencyMs = ms;
}

function noteError(stats, kind, err) {
  stats.errors[kind]++;
  const sample = `${kind}: ${err?.message ?? err}`;
  if (stats.errorSamples.length < 5 && !stats.errorSamples.includes(sample)) stats.errorSamples.push(sample);
}

// Every event carries its due time as its AG-UI `timestamp`, right after its type: the subscriber
// reads latency from it, and tells a replayed event from a new one.
const TIMESTAMP = /^\{"type":"[A-Z_]+","timestamp":([\d.]+)/;
const FINISHED = '{"type":"RUN_FINISHED"';

/**
 * Streams one agent run through the server, the way an app does with AG-UI: the browser subscribes
 * first, then the backend relays the run's events as the model and its tool produce them (see
 * agui.js), and ends the stream. Each event's latency is measured from its due time, not from when
 * it was sent, so a publisher held back by a slow server counts against that server.
 *
 * In a share of the runs (`reconnects`, in percent), one browser's connection drops halfway through
 * the answer's second message, and the browser comes back `reconnectGapMs` later, as EventSource
 * does, with the id of the last event it received. Events it then gets for the gap count as caught
 * up, without a latency, which would only measure the gap; events it never gets count as missed on
 * reconnect.
 * @returns false when the run could not start, so the caller backs off
 */
export async function runGeneration(target, slot, cfg, stats, window) {
  const id = randomBytes(16).toString('base64url');
  const run = agentRun(id, cfg);
  const subscribers = Array.from({ length: cfg.subscribers }, () => ({ seen: new Set(), done: false, gen: 0, handle: null, resumedAt: 0, reconnected: false }));
  let finished = 0;
  let allDone;
  const everyoneDone = new Promise((resolve) => (allDone = resolve));
  const finish = (sub) => {
    if (sub.done) return;
    sub.done = true;
    if (++finished === subscribers.length) allDone();
  };

  // Handlers bound to one connection of the subscriber: once it reconnects, the old one is ignored.
  const handlersOf = (sub, gen) => ({
    onEvent(data) {
      if (gen !== sub.gen) return;
      const t = clock();
      const match = TIMESTAMP.exec(data);
      if (!match) return;
      const due = Number(match[1]);
      if (sub.seen.has(due)) return; // a replay of what it had: not delivered twice
      sub.seen.add(due);
      if (t >= window.start && t < window.end) {
        stats.delivered++;
        if (due >= sub.resumedAt) recordLatency(stats, t - due);
        else stats.caughtUp++;
      }
      if (data.startsWith(FINISHED)) finish(sub);
    },
    onEnd: () => gen === sub.gen && finish(sub),
    onClose: () => gen === sub.gen && finish(sub),
  });

  const subscribed = await Promise.allSettled(subscribers.map((sub, index) => target.subscribe(slot, id, index, handlersOf(sub, 0))));
  subscribed.forEach((s, index) => s.status === 'fulfilled' && (subscribers[index].handle = s.value));
  const refused = subscribed.find((s) => s.status === 'rejected');
  if (refused) {
    noteError(stats, 'subscribe', refused.reason);
    for (const sub of subscribers) sub.handle?.close();
    return false;
  }

  let publisher;
  try {
    publisher = await target.publish(slot, id);
  } catch (err) {
    noteError(stats, 'publish', err);
    for (const sub of subscribers) sub.handle.close();
    return false;
  }

  /** The browser's connection drops; it comes back after the gap, resuming after the last event it had. */
  const reconnect = async (sub, index) => {
    const resume = { lastEventId: sub.handle.lastEventId?.() };
    sub.gen++;
    sub.reconnected = true;
    sub.handle.drop();
    stats.reconnects++;
    await sleep(cfg.reconnectGapMs);
    if (sub.done) return;
    sub.resumedAt = clock();
    try {
      sub.handle = await target.subscribe(slot, id, index, handlersOf(sub, sub.gen), resume);
    } catch (err) {
      noteError(stats, 'subscribe', err);
      finish(sub);
    }
  };
  const dropAt = Math.random() * 100 < cfg.reconnects ? run.dropIndex : -1;
  let reconnecting = null;

  const t0 = clock();
  let lastDue = 0;
  const sentDues = new Float64Array(run.count);
  let sent = 0;
  let cutShort = false;
  let failed = false;
  for (let seq = 0; seq < run.count; seq++) {
    const scheduled = t0 + run.offsets[seq];
    const wait = scheduled - clock();
    if (wait >= 1) await sleep(wait);
    const now = clock();
    // The run is over: the agent's run ends early, with its final event.
    if (now >= window.end && seq < run.count - 1) {
      seq = run.count - 1;
      cutShort = true;
    }
    // Timers have millisecond resolution and may wake a fraction early: then the clock starts now.
    // Each due time is the event's id for the subscriber, so it is kept strictly increasing.
    const due = lastDue = Math.max(Math.round(Math.min(scheduled, now) * 1000) / 1000, lastDue + 0.001);
    if (seq === dropAt) reconnecting = reconnect(subscribers[0], 0);
    try {
      await publisher.send(run.event(seq, due));
    } catch (err) {
      noteError(stats, 'publish', err);
      failed = true;
      break;
    }
    sentDues[sent++] = due;
    if (scheduled >= window.start && scheduled < window.end) stats.sent++;
  }
  if (!failed) {
    try {
      await publisher.end();
    } catch (err) {
      noteError(stats, 'publish', err);
      failed = true;
    }
  }
  if (failed) publisher.abort();

  // Every subscriber should now receive the remaining events and the end.
  const timeout = new AbortController();
  const timedOut = await Promise.race([
    everyoneDone.then(() => false),
    sleep(cfg.endTimeoutMs, true, { signal: timeout.signal }).catch(() => false),
  ]);
  timeout.abort();
  await reconnecting;
  if (timedOut && !failed) noteError(stats, 'timeout', new Error(`run not fully delivered within ${cfg.endTimeoutMs} ms`));
  for (const sub of subscribers) {
    const missing = Math.max(0, sent - sub.seen.size);
    // A run cut short by the end of the measurement can close while its browser is away, which a
    // real run would not do: what that browser then misses says nothing about the server.
    if (!sub.reconnected) stats.lost += missing;
    else if (!cutShort) stats.reconnectsJudged++;
    if (sub.reconnected && !cutShort && missing > 0) {
      stats.missedOnReconnect += missing;
      for (let i = 0; i < sent; i++) {
        if (!sub.seen.has(sentDues[i]) && sentDues[i] >= window.start && sentDues[i] < window.end) stats.missedInWindow++;
      }
    }
  }
  for (const sub of subscribers) sub.handle.close();
  stats.generations++;
  return true;
}

export { answerShape };
