#!/usr/bin/env node
import { chown, mkdir, stat, writeFile } from 'node:fs/promises';
import { setTimeout as sleep } from 'node:timers/promises';
import { parseArgs } from 'node:util';
import { compose, composeVisible, containerStats, docker, engineEndpoint, runLoadgen } from './lib/docker.js';
import { bold, bytes, dim, duration, green, integer, parseSize, percent, red, share as shareOf, table, yellow } from './lib/format.js';
import { answerShape } from './loadgen/agui.js';

const SERVERS = ['iq', 'mercure', 'mercure-bolt', 'reverb', 'soketi', 'reverb-scaled', 'soketi-scaled'];
// One process each, so they use one CPU at most: on more, the default runs them scaled out instead,
// a process per CPU with Redis between them. On one CPU, scaling out would add Redis and nothing else.
const SINGLE_PROCESS = ['reverb', 'soketi'];
const SCALED = ['reverb-scaled', 'soketi-scaled'];
// The server the others are compared with.
const REFERENCE = 'iq';
// Concurrent runs per server CPU, so that measurements on different numbers of CPUs compare per CPU.
const STREAMS_PER_CPU = [100, 300, 1000];
const QUICK_STREAMS_PER_CPU = [200];
// A level past those, which the reference server runs alone: the others fall behind well before it,
// so measuring them there would only add minutes.
const ALONE_STREAMS_PER_CPU = [2000];
const HELP = `Usage: bench/run.sh [options]       with Docker alone
       node bench/run.js [options]  with Node.js 22.9 or later

Streams simulated agent runs, as AG-UI events, through each server, one server at a time, and
prints the events per second it delivered, the CPU and memory it used, the latency events saw, and
what browsers missed when they reconnected. See bench/README.md.

Workload
  --streams <n,n,…>    concurrent runs, one measurement per value      (default 100,300,1000 per CPU)
  --iq-streams <n,n,…> more of them, measured on ${REFERENCE} alone              (default 2000 per CPU,
                       none with --streams or --quick)
  --rate <n>           events per second in each run, on average       (default 50)
  --tokens <n>         text deltas in each run                         (default 400)
  --tool-ms <ms>       how long the run's tool call takes              (default 1500)
  --tool-result-bytes <n>  size of the tool call's result              (default 8192)
  --reconnects <pct>   runs in which the browser's connection drops    (default 10)
  --subscribers <n>    browser tabs watching each run                  (default 1)
  --warmup <s>         seconds before measuring, at least one run      (default 5)
  --duration <s>       seconds measured                                (default 20)
  --quick              one short measurement: --streams 200 per CPU, --duration 10

Servers
  --servers <a,b,…>    servers to run                                  (default all)
                       ${SERVERS.join(', ')}
                       on 1 CPU, the default leaves out ${SCALED.join(' and ')}; on more, it
                       runs them in place of ${SINGLE_PROCESS.join(' and ')}, which use one CPU at most
  --cpus <n>           CPUs given to the server under test             (default 1)
                       iq runs a worker thread on each; with SMT, each is a core of its
                       own, its other hyper-threads idle
  --memory <size>      memory limit of the server under test           (default 2g)
  --build              rebuild the images built here (Reverb, the scaled ones) and
                       bench/run.sh's own; iq's is rebuilt from the working tree at every run

Environment
  IQ_FLUSH_INTERVAL_MS how long iq batches a subscriber's events         (default 50; 0, the
                       server's own default, sends each event at once)`;

const { values: opts } = parseArgs({
  options: {
    servers: { type: 'string' }, streams: { type: 'string' }, 'iq-streams': { type: 'string' },
    rate: { type: 'string' }, tokens: { type: 'string' },
    'tool-ms': { type: 'string' }, 'tool-result-bytes': { type: 'string' }, reconnects: { type: 'string' },
    subscribers: { type: 'string' }, warmup: { type: 'string' }, duration: { type: 'string' },
    cpus: { type: 'string' }, memory: { type: 'string' }, quick: { type: 'boolean' }, build: { type: 'boolean' },
    help: { type: 'boolean', short: 'h' },
  },
});
if (opts.help) {
  console.log(HELP);
  process.exit(0);
}

const pick = (name, normal, quick = normal) => opts[name] ?? (opts.quick ? quick : normal);
const cpus = Number(pick('cpus', '1'));
const memory = pick('memory', '2g');
const defaultServers = SERVERS.filter((server) => !(cpus > 1 ? SINGLE_PROCESS : SCALED).includes(server));
const servers = pick('servers', defaultServers.join(',')).split(',').map((s) => s.trim()).filter(Boolean);
const perCpu = (counts) => counts.map((n) => n * cpus).join(',');
const levels = (text) => text.split(',').map((n) => n.trim()).filter(Boolean).map(Number);
const shared = levels(pick('streams', perCpu(STREAMS_PER_CPU), perCpu(QUICK_STREAMS_PER_CPU)));
// The default levels end with one more on the reference server alone; levels chosen with --streams
// are run as given, with those of --iq-streams if any. Without the reference server among those to
// run, there is none; with no other, they are levels like the rest.
const alone = [...new Set(levels(opts['iq-streams'] ?? (opts.streams || opts.quick ? '' : perCpu(ALONE_STREAMS_PER_CPU))))]
  .filter((streams) => servers.includes(REFERENCE) && !shared.includes(streams));
if (servers.length === 1) shared.push(...alone.splice(0));
const steps = [...shared.map((streams) => ({ streams, servers })), ...alone.map((streams) => ({ streams, servers: [REFERENCE] }))];
const workload = {
  rate: Number(pick('rate', '50')),
  tokens: Number(pick('tokens', '400')),
  toolMs: Number(pick('tool-ms', '1500')),
  toolResultBytes: Number(pick('tool-result-bytes', '8192')),
  reconnects: Number(pick('reconnects', '10')),
  subscribers: Number(pick('subscribers', '1')),
  warmup: Number(pick('warmup', '5')),
  duration: Number(pick('duration', '20', '10')),
};
for (const server of servers) if (!SERVERS.includes(server)) fail(`unknown server "${server}", expected one of: ${SERVERS.join(', ')}`);
const { toolMs, reconnects, ...positives } = workload;
if (shared.length === 0) fail('--streams needs at least one number of concurrent runs');
for (const [name, value] of [...Object.entries({ ...positives, cpus }), ...shared.map((n) => ['streams', n]), ...alone.map((n) => ['iqStreams', n])]) {
  if (!Number.isInteger(value) || value <= 0) fail(`--${name.replace(/[A-Z]/g, (c) => `-${c.toLowerCase()}`)} must be a positive integer`);
}
if (!Number.isInteger(toolMs) || toolMs < 0) fail('--tool-ms must be a whole number');
if (!Number.isInteger(reconnects) || reconnects < 0 || reconnects > 100) fail('--reconnects must be a percentage, from 0 to 100');
const shape = answerShape(workload);
parseSize(memory);

// --- Environment --------------------------------------------------------------------------------

await docker(['version', '--format', '{{.Server.Version}}']).catch(() => fail('Docker is not running (docker version failed).'));
const dockerCpus = Number(await docker(['info', '--format', '{{.NCPU}}']));
const baseEnv = { ...process.env, SERVER_MEMORY: memory };
const iqFlushMs = process.env.IQ_FLUSH_INTERVAL_MS || '50';
const endpoint = await engineEndpoint();

const cleanup = () => compose(['down', '--remove-orphans', '--timeout', '0'], { env: baseEnv }).catch(() => {});
process.on('SIGINT', async () => {
  console.log('\nInterrupted: removing the benchmark containers…');
  await cleanup();
  process.exit(130);
});

const config = JSON.parse(await compose(['config', '--format', 'json'], { env: baseEnv }));
await prepareImages(baseEnv);
const machine = await inspectMachine(config.services.loadgen.image);
const placement = placeCpus(machine.cores);
if (placement.loadgen.length === 0) fail(`Docker has ${dockerCpus} CPUs: --cpus ${cpus} leaves none for the load generator.`);
const env = { ...baseEnv, SERVER_CPUSET: cpuSet(placement.server), LOADGEN_CPUSET: cpuSet(placement.loadgen) };
const loadgenCpus = placement.loadgen.length;

console.log(bold('\nIQ-Stream benchmark: relaying AG-UI agent runs\n'));
console.log(`  Workload   ${shared.join(', ')}${alone.length ? ` and, on ${REFERENCE} alone, ${alone.join(', ')}` : ''} concurrent runs, back to back, each ${shape.count} AG-UI events at ${workload.rate}/s on average:`);
console.log(`             ${workload.tokens} text deltas, a tool call that runs ${workload.toolMs / 1000} s and returns ${bytes(workload.toolResultBytes)}, about ${shape.seconds.toFixed(1)} s`);
console.log(`             ${workload.subscribers} subscriber${workload.subscribers > 1 ? 's' : ''} per run; in ${workload.reconnects}% of runs, its connection drops once for 1 s`);
console.log(`  Server     ${cpus === 1 ? 'CPU' : 'CPUs'} ${env.SERVER_CPUSET} (${cpus} of ${dockerCpus}), ${memory} memory, one server at a time;`);
if (placement.idle.length) {
  console.log(`             ${cpus === 1 ? 'a core of its own' : 'a core each'}: the other hyper-thread${placement.idle.length > 1 ? 's' : ''} (${cpuSet(placement.idle)}) left idle`);
}
if (servers.includes('iq')) {
  const batching = iqFlushMs === '0' ? 'sending each event at once' : `batching each subscriber's events for ${iqFlushMs} ms`;
  console.log(`             iq runs ${cpus} worker thread${cpus > 1 ? 's' : ''}, ${batching}`);
}
const singles = servers.filter((server) => SINGLE_PROCESS.includes(server));
if (cpus > 1 && singles.length) console.log(`             ${singles.join(' and ')} run as one process, using at most 1 of the ${cpus} CPUs`);
const scaled = servers.filter((server) => SCALED.includes(server));
if (scaled.length) console.log(`             ${scaled.join(' and ')} run ${cpus === 1 ? 'one process' : `${cpus} processes`} each, with Redis between them`);
console.log(`  Load       CPUs ${env.LOADGEN_CPUSET} (${loadgenCpus} threads), on the same Docker network`);
console.log(`  Timing     ${Math.max(workload.warmup, shape.seconds).toFixed(1)} s warm-up, then ${workload.duration} s measured\n`);
if (loadgenCpus < 2) console.log(yellow('  Only one CPU is left for the load generator: it may limit the results.\n'));
// Too few cores for a core per server CPU and the load generator's: the split fell back to CPU numbers.
const tooFewCores = `Docker has ${machine.cores?.length} cores, too few for ${cpus} for the server and some for the load\n`
  + '  generator. Give Docker more CPUs, or use a machine without SMT.\n';
if (placement.sharedCores?.length) {
  const pairs = placement.sharedCores.map(([server, loadgen]) => `${server} with ${loadgen}`).join(', ');
  console.log(yellow(`  The server's CPUs share cores with the load generator's (SMT: ${pairs}), which then slows the\n`
    + `  server down, so the results understate every server. ${tooFewCores}`));
} else if (placement.serverCores < cpus) {
  console.log(yellow(`  The server's ${cpus} CPUs are hyper-threads of ${placement.serverCores} core${placement.serverCores > 1 ? 's' : ''}, so they do less than ${cpus} cores would.\n  ${tooFewCores}`));
}

// --- Runs ---------------------------------------------------------------------------------------

const nameWidth = Math.max(...servers.map((server) => server.length));

/** Shows what a run is doing on its line, on a terminal only; logs get just the final line. */
function status(server, text) {
  if (process.stdout.isTTY) process.stdout.write(`\r\x1b[K  ${server.padEnd(nameWidth)} ${dim(text)}`);
}

const runs = [];
for (const { streams, servers: measured } of steps) {
  const offered = (streams * workload.subscribers * shape.count) / shape.seconds;
  console.log(bold(`\n${integer(streams)} concurrent runs · ${integer(offered)} events/s offered`) + (measured.length < servers.length ? dim(` · ${measured.join(', ')} alone`) : ''));
  const stepRuns = [];
  for (const server of measured) {
    status(server, 'starting…');
    const result = await measure(server, streams).catch((err) => ({ server, streams, failure: err.message }));
    process.stdout.write(`${process.stdout.isTTY ? '\r\x1b[K' : ''}  ${server.padEnd(nameWidth)} ${summary(result)}\n`);
    stepRuns.push(result);
    runs.push(result);
  }
  console.log(`\n${report(stepRuns, offered)}`);
}

await cleanup();
const resultsDir = new URL('./results/', import.meta.url);
const file = new URL(`${new Date().toISOString().replace(/[:.]/g, '-')}.json`, resultsDir);
await mkdir(resultsDir, { recursive: true });
await writeFile(file, `${JSON.stringify({ date: new Date().toISOString(), workload, cpus, memory, dockerCpus, machine: { ...machine, ...placement }, runs }, null, 2)}\n`);
// Run as root, as bench/run.sh runs it, the file would belong to root: it goes to the owner of the
// results directory instead, which run.sh creates as the user who started it.
if (process.getuid?.() === 0) {
  const { uid, gid } = await stat(resultsDir);
  await chown(file, uid, gid).catch(() => {});
}
console.log(dim(`\nRaw results: bench/results/${file.pathname.split('/').at(-1)}\n`));

// --- Steps --------------------------------------------------------------------------------------

/**
 * Pulls or builds what is missing, with Docker's own progress output. iq's image is built every
 * time, from the working tree: a binary built earlier may not be the code under test. With nothing
 * changed, Docker's cache makes that instant.
 */
async function prepareImages(env) {
  for (const service of new Set([...servers, 'loadgen'])) {
    const { image, build } = config.services[service];
    const present = await docker(['image', 'inspect', image]).then(() => true, () => false);
    if (build && (opts.build || !present || service === REFERENCE)) {
      const slow = service === REFERENCE ? 'a release build takes a few minutes when the code changed' : 'the first time takes a few minutes';
      console.log(dim(`Building the ${service} image (${slow})…`));
      await composeVisible(['build', service], { env });
    } else if (!present) {
      console.log(dim(`Pulling ${image}…`));
      await composeVisible(['pull', service], { env });
    }
  }
}

/**
 * The CPU model, and the cores as lists of their CPUs: more than one each with SMT, where the
 * hyper-threads of a core share its execution units. Both are read in a container, so from the
 * machine the daemon runs on (with Docker Desktop, its VM rather than the host). cores is null where
 * the kernel gives no topology.
 */
async function inspectMachine(image) {
  const script = "grep -m1 '^model name' /proc/cpuinfo; grep -H . /sys/devices/system/cpu/cpu[0-9]*/topology/thread_siblings_list; true";
  const text = await docker(['run', '--rm', '--entrypoint', 'sh', image, '-c', script]).catch(() => '');
  const cpuModel = /^model name\s*:\s*(.+)$/m.exec(text)?.[1].trim() ?? null;
  const cores = new Map();
  for (const [, cpu, list] of text.matchAll(/cpu(\d+)\/topology\/thread_siblings_list:(.+)/g)) {
    if (Number(cpu) < dockerCpus) cores.set(list.trim(), cpuList(list).filter((sibling) => sibling < dockerCpus));
  }
  return { cpuModel, cores: cores.size ? [...cores.values()].sort((a, b) => a[0] - b[0]) : null };
}

/**
 * Which CPUs the server and the load generator get. With SMT, each server CPU is one hyper-thread of
 * a core of its own, the core's other hyper-threads left idle: it is then a whole core, as on a
 * machine without SMT, and the load generator, on the remaining cores, never shares one with it.
 * Without SMT, with no topology, or with too few cores for that, the server takes the first CPUs and
 * the load generator the rest; sharedCores then lists the pairs of a server CPU and a load generator
 * CPU on one core, and serverCores how many cores the server's CPUs span.
 */
function placeCpus(cores) {
  if (cores?.some((core) => core.length > 1) && cores.length > cpus) {
    const own = cores.slice(0, cpus);
    return { server: own.map((core) => core[0]), idle: own.flatMap((core) => core.slice(1)), loadgen: cores.slice(cpus).flat(), sharedCores: [], serverCores: cpus };
  }
  const all = Array.from({ length: dockerCpus }, (_, i) => i);
  const server = all.slice(0, cpus);
  const loadgen = all.slice(cpus);
  const coreOf = (cpu) => cores?.find((core) => core.includes(cpu)) ?? [cpu];
  return {
    server,
    idle: [],
    loadgen,
    sharedCores: cores ? server.flatMap((cpu) => coreOf(cpu).filter((sibling) => loadgen.includes(sibling)).map((sibling) => [cpu, sibling])) : null,
    serverCores: cores ? new Set(server.map((cpu) => coreOf(cpu)[0])).size : cpus,
  };
}

/** The CPUs of a kernel CPU list, such as 0-3,8-11. */
function cpuList(text) {
  return text.trim().split(',').flatMap((range) => {
    const [from, to = from] = range.split('-').map(Number);
    return Array.from({ length: to - from + 1 }, (_, i) => from + i);
  });
}

/** A Docker cpuset for these CPUs, with runs as ranges: [0, 2] is 0,2 and [4, 5, 6, 7] is 4-7. */
function cpuSet(list) {
  const sorted = [...list].sort((a, b) => a - b);
  const runs = [];
  for (const cpu of sorted) {
    const last = runs.at(-1);
    if (last && cpu === last[1] + 1) last[1] = cpu;
    else runs.push([cpu, cpu]);
  }
  return runs.map(([from, to]) => (from === to ? `${from}` : `${from}-${to}`)).join(',');
}

/**
 * One run: a fresh server container, a probe until it streams, an idle memory reading, then the
 * load generator. CPU time is read at the start and end of the measured window; memory every 500 ms.
 */
async function measure(server, streams) {
  const container = `iq-bench-${server}`;
  await docker(['rm', '-f', container]).catch(() => {});
  let sampler;
  try {
    await compose(['up', '-d', '--no-build', server], { env });
    await compose(['run', '--rm', '-T', 'loadgen', '--target', server, '--probe'], { env });
    await sleep(2000); // let startup work settle before reading idle memory
    const idle = await containerStats(endpoint, container);
    const snapshot = () => {
      const both = Promise.all([containerStats(endpoint, container), containerStats(endpoint, 'iq-bench-loadgen')]);
      both.catch(() => {}); // awaited once the load generator is done; a failure must not crash the run before
      return both;
    };
    let first;
    let last;
    let peak = 0;
    const result = await runLoadgen([
      '--target', server, '--streams', streams, '--rate', workload.rate, '--tokens', workload.tokens,
      '--tool-ms', workload.toolMs, '--tool-result-bytes', workload.toolResultBytes, '--reconnects', workload.reconnects,
      '--subscribers', workload.subscribers, '--warmup', workload.warmup, '--duration', workload.duration,
    ].map(String), {
      env,
      onPhase({ phase }) {
        if (phase === 'started') status(server, `warming up for ${Math.max(workload.warmup, shape.seconds).toFixed(0)} s…`);
        if (phase === 'measure_start') {
          status(server, `measuring for ${workload.duration} s…`);
          first = snapshot();
          sampler = setInterval(() => containerStats(endpoint, container).then((s) => (peak = Math.max(peak, s.memBytes)), () => {}), 500);
        }
        if (phase === 'measure_end') {
          clearInterval(sampler);
          last = snapshot();
          status(server, 'letting the last runs finish…');
        }
      },
    });
    const [[serverA, loadA], [serverB, loadB]] = await Promise.all([first, last]);
    const state = await docker(['inspect', '--format', '{{.State.Running}} {{.State.OOMKilled}}', container]);
    const crashed = !state.startsWith('true') ? (state.endsWith('true') ? 'killed: out of memory' : 'crashed') : null;
    const cpuNs = serverB.cpuNs - serverA.cpuNs;
    const usage = (a, b) => ((b.cpuNs - a.cpuNs) / ((b.at - a.at) * 1e6)) * 100;
    return {
      server, streams, ...result, crashed,
      cpuPercent: usage(serverA, serverB),
      cpuMicrosPerEvent: result.delivered > 0 ? cpuNs / 1000 / result.delivered : null,
      memIdleBytes: idle.memBytes,
      memPeakBytes: Math.max(peak, serverA.memBytes, serverB.memBytes),
      loadgenCpuPercent: usage(loadA, loadB),
    };
  } catch (err) {
    clearInterval(sampler);
    // The last line of a failed docker command is its actual error.
    const reason = err.message.trim().split('\n').at(-1);
    const logs = await docker(['logs', '--tail', '3', container]).catch(() => '');
    throw new Error(`${reason}${logs ? ` (server log: ${logs.split('\n').at(-1).slice(0, 200)})` : ''}`);
  } finally {
    await docker(['rm', '-f', container]).catch(() => {});
  }
}

// --- Output -------------------------------------------------------------------------------------

function errorCount(r) {
  return r.lost + Object.values(r.errors).reduce((a, b) => a + b, 0);
}

function summary(r) {
  if (r.failure) return red(`failed: ${r.failure}`);
  return `${integer(r.deliveredPerSec)} events/s, CPU ${percent(r.cpuPercent)}, memory ${bytes(r.memPeakBytes)}, p99 ${duration(r.latencyMs.p99)}`
    + (r.missedPerSec ? yellow(`, ${integer(r.missedPerSec)} events/s missed on reconnect`) : '')
    + (errorCount(r) ? red(`, ${integer(errorCount(r))} errors`) : '') + (r.crashed ? red(` (${r.crashed})`) : '');
}

/**
 * Whether what reconnecting browsers missed says something about the server: only reconnects in runs
 * that ran their course count, and only on a server that kept up, by 90% at least. One far behind
 * holds up its publishers, so little is sent while a browser is away, and relays events seconds
 * late, so a browser can get after it reconnects what was sent before it dropped.
 */
function reconnectsJudged(r, offered) {
  return r.reconnectsJudged > 0 && ((r.deliveredPerSec + r.missedPerSec) / offered) * 100 >= 90;
}

/** The server's memory beyond its idle footprint, per concurrent run. */
function memPerRun(r) {
  return Math.max(0, r.memPeakBytes - r.memIdleBytes) / r.streams;
}

function report(results, offered) {
  const columns = [
    { title: 'Server' }, { title: 'Events/s', right: true }, { title: 'Of offered', right: true }, { title: 'CPU', right: true },
    { title: 'CPU/event', right: true }, { title: 'Mem peak', right: true }, { title: 'Mem/run', right: true },
    { title: 'p50', right: true }, { title: 'p99', right: true }, { title: 'Missed', right: true }, { title: 'Errors', right: true },
  ];
  const rows = results.map((r) => {
    if (r.failure) return [r.server, '–', '–', '–', '–', '–', '–', '–', '–', '–', red('failed')];
    const share = (r.deliveredPerSec / offered) * 100;
    const missed = (r.missedPerSec / offered) * 100;
    const errors = errorCount(r);
    // A server far behind relays events so late that what reconnecting browsers got or missed
    // measures its backlog, not what it keeps: it is left out (see reconnectsJudged()).
    const judged = reconnectsJudged(r, offered);
    return [
      bold(r.server),
      integer(r.deliveredPerSec),
      // Events missed on reconnect are not the server falling behind: they are judged on their own.
      (share + missed >= 99 ? green : share + missed >= 90 ? yellow : red)(shareOf(share)),
      percent(r.cpuPercent),
      r.cpuMicrosPerEvent == null ? '–' : `${r.cpuMicrosPerEvent.toFixed(1)} µs`,
      bytes(r.memPeakBytes),
      bytes(memPerRun(r)),
      duration(r.latencyMs.p50),
      duration(r.latencyMs.p99),
      // Two decimals below 1%, so a few missed events never read as none.
      !judged ? '–' : r.missedPerSec ? yellow(missed < 1 ? `${missed.toFixed(2)}%` : shareOf(missed)) : green('0'),
      r.crashed ? red(r.crashed) : errors ? red(integer(errors)) : green('0'),
    ];
  });
  const notes = [];
  const reference = results.find((r) => r.server === REFERENCE && !r.failure);
  for (const r of results) {
    if (r.failure) {
      notes.push(`${r.server}: ${r.failure}`);
      continue;
    }
    const share = ((r.deliveredPerSec + r.missedPerSec) / offered) * 100;
    if (share < 99) notes.push(`${r.server} could not keep up: it delivered ${shareOf(share)} of the offered events, counting those missed on reconnect.`);
    if (reconnectsJudged(r, offered) && r.missedOnReconnect > 0) {
      const perReconnect = r.missedOnReconnect / r.reconnectsJudged;
      notes.push(`${r.server} did not resume reconnecting browsers: each missed ${perReconnect.toFixed(perReconnect < 10 ? 1 : 0)} events on average, over ${integer(r.reconnectsJudged)} reconnects.`);
    } else if (reconnectsJudged(r, offered) && r.caughtUp > 0) {
      notes.push(`${r.server} resumed all ${integer(r.reconnectsJudged)} reconnecting browsers, with nothing missed.`);
    }
    if (reference && r !== reference && r.cpuMicrosPerEvent && reference.cpuMicrosPerEvent) {
      notes.push(`${r.server} used ${(r.cpuMicrosPerEvent / reference.cpuMicrosPerEvent).toFixed(1)}× the CPU per event `
        + `and ${(r.memPeakBytes / reference.memPeakBytes).toFixed(1)}× the peak memory of ${reference.server}.`);
    }
    if (errorCount(r)) notes.push(`${r.server} errors: ${r.lost} events lost, ${JSON.stringify(r.errors)}${r.errorSamples.length ? `; e.g. ${r.errorSamples.join('; ')}` : ''}`);
    if (r.loadgenCpuPercent > loadgenCpus * 100 * 0.85) {
      notes.push(yellow(`The load generator was near its CPU limit during the ${r.server} run (${percent(r.loadgenCpuPercent)} of ${loadgenCpus} CPUs): its numbers may understate ${r.server}.`));
    }
  }
  return [table(columns, rows), ...notes.map((note) => `  ${note}`)].join('\n');
}

function fail(message) {
  console.error(red(`bench: ${message}`));
  process.exit(1);
}
