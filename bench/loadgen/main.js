import { availableParallelism } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { parseArgs } from 'node:util';
import { Worker } from 'node:worker_threads';
import { answerShape, clock, mergeStats, newStats, percentile, runGeneration } from './generation.js';
import { createTarget, locate } from './targets/index.js';

// Load generator: runs inside the benchmark's Docker network (bench/compose.yaml), started by
// bench/run.js. It can also run alone against any server, e.g. a local `cargo run --release`:
//   node bench/loadgen/main.js --target iq --host 127.0.0.1 --port 8080 --streams 100

const { values: args } = parseArgs({
  options: {
    target: { type: 'string', default: 'iq' },
    host: { type: 'string' },
    port: { type: 'string' },
    streams: { type: 'string', default: '100' },
    rate: { type: 'string', default: '50' },
    tokens: { type: 'string', default: '400' },
    'tool-ms': { type: 'string', default: '1500' },
    'tool-result-bytes': { type: 'string', default: '8192' },
    reconnects: { type: 'string', default: '10' },
    'reconnect-gap-ms': { type: 'string', default: '1000' },
    subscribers: { type: 'string', default: '1' },
    warmup: { type: 'string', default: '5' },
    duration: { type: 'string', default: '20' },
    threads: { type: 'string' },
    probe: { type: 'boolean', default: false },
  },
});

const cfg = {
  target: args.target,
  // host, port and the address to connect to, looked up once for every thread (see locate())
  ...await locate(args.target, { host: args.host, port: args.port }),
  streams: positive('streams'),
  rate: positive('rate'),
  tokens: positive('tokens'),
  toolMs: whole('tool-ms'),
  toolResultBytes: positive('tool-result-bytes'),
  reconnects: whole('reconnects'), // percent of runs
  reconnectGapMs: whole('reconnect-gap-ms'),
  subscribers: positive('subscribers'),
  endTimeoutMs: 10_000,
};
if (cfg.reconnects > 100) {
  process.stderr.write(`--reconnects is a percentage of runs, at most 100, got ${cfg.reconnects}\n`);
  process.exit(2);
}
const shape = answerShape(cfg);
const phase = (name, extra = {}) => process.stderr.write(`${JSON.stringify({ phase: name, ...extra })}\n`);

if (args.probe) process.exit(await probe());

const warmupMs = positive('warmup') * 1000;
const durationMs = positive('duration') * 1000;
const threads = Math.min(args.threads ? positive('threads') : availableParallelism(), cfg.streams);

// Slots go round-robin to the threads, so each thread's slots start spread over the whole ramp.
const workers = Array.from({ length: threads }, (_, w) => new Worker(new URL('./worker.js', import.meta.url), {
  workerData: { cfg, slots: Array.from({ length: cfg.streams }, (_, i) => i).filter((i) => i % threads === w) },
}));
await Promise.all(workers.map((worker) => new Promise((resolve, reject) => {
  worker.once('message', resolve);
  worker.once('error', reject);
})));

// Starting every stream at once would be a connection storm no real traffic has. The starts are
// spread over one whole run, so that when measuring begins the runs are at every point of their
// course, tool pauses included, as in steady traffic: spread over less, more of them would be in the
// same phase, and the window would see more or fewer pauses than average. Measuring therefore starts
// after the ramp, or after the warm-up if that is longer.
const rampMs = shape.seconds * 1000;
const startAt = clock() + 200;
const measureAfterMs = Math.max(warmupMs, rampMs);
const window = { start: startAt + measureAfterMs, end: startAt + measureAfterMs + durationMs };
const deadline = window.end + cfg.endTimeoutMs + 2000;
phase('started', { threads, streams: cfg.streams });
setTimeout(() => phase('measure_start'), window.start - clock());
setTimeout(() => phase('measure_end'), window.end - clock());

const results = await Promise.all(workers.map((worker) => {
  const done = new Promise((resolve, reject) => {
    worker.once('message', resolve);
    worker.once('error', reject);
  });
  worker.postMessage({ startAt, rampMs, window, deadline });
  return done;
}));
await Promise.all(workers.map((worker) => worker.terminate()));

const stats = results.reduce(mergeStats, newStats());
const seconds = durationMs / 1000;
// Percentiles are bucket midpoints, so the top ones can overshoot the exact maximum by up to 1%.
const ms = (value) => (value === null ? null : Math.round(Math.min(value, stats.maxLatencyMs) * 1000) / 1000);
process.stdout.write(`${JSON.stringify({
  target: cfg.target,
  config: {
    streams: cfg.streams, rate: cfg.rate, tokens: cfg.tokens, toolMs: cfg.toolMs, toolResultBytes: cfg.toolResultBytes,
    reconnects: cfg.reconnects, reconnectGapMs: cfg.reconnectGapMs, subscribers: cfg.subscribers, warmup: measureAfterMs / 1000, duration: seconds, threads,
  },
  eventsPerRun: shape.count,
  runSeconds: shape.seconds,
  // Each run's events over its average length: what the publishers offer per second, all runs together.
  offeredPerSec: Math.round((cfg.streams * cfg.subscribers * shape.count) / shape.seconds),
  deliveredPerSec: Math.round(stats.delivered / seconds),
  sentPerSec: Math.round(stats.sent / seconds),
  delivered: stats.delivered,
  caughtUp: stats.caughtUp,
  generations: stats.generations,
  reconnects: stats.reconnects,
  reconnectsJudged: stats.reconnectsJudged,
  lost: stats.lost,
  missedOnReconnect: stats.missedOnReconnect,
  missedPerSec: Math.round(stats.missedInWindow / seconds),
  errors: stats.errors,
  errorSamples: stats.errorSamples,
  latencyMs: {
    p50: ms(percentile(stats.latency, 0.5)),
    p90: ms(percentile(stats.latency, 0.9)),
    p99: ms(percentile(stats.latency, 0.99)),
    p999: ms(percentile(stats.latency, 0.999)),
    max: ms(stats.maxLatencyMs),
  },
})}\n`);
process.exit(0);

/** Streams short runs until one arrives whole, proving the server is up and the adapter works. */
async function probe() {
  const target = createTarget(cfg.target, cfg);
  const probeCfg = { ...cfg, tokens: 5, rate: 100, toolMs: 0, reconnects: 0, subscribers: 1, endTimeoutMs: 3000 };
  const giveUpAt = Date.now() + 120_000;
  let last;
  while (Date.now() < giveUpAt) {
    const stats = newStats();
    const slot = target.newSlot();
    const ok = await runGeneration(target, slot, probeCfg, stats, { start: 0, end: Infinity });
    target.closeSlot(slot);
    if (ok && stats.lost === 0 && Object.values(stats.errors).every((n) => n === 0)) return 0;
    last = stats.errorSamples[0] ?? `${stats.lost} events lost`;
    await sleep(500);
  }
  process.stderr.write(`probe failed: ${last}\n`);
  return 1;
}

function positive(name) {
  const value = Number(args[name]);
  if (!Number.isInteger(value) || value <= 0) {
    process.stderr.write(`--${name} must be a positive integer, got "${args[name]}"\n`);
    process.exit(2);
  }
  return value;
}

function whole(name) {
  const value = Number(args[name]);
  if (!Number.isInteger(value) || value < 0) {
    process.stderr.write(`--${name} must be a whole number, got "${args[name]}"\n`);
    process.exit(2);
  }
  return value;
}
