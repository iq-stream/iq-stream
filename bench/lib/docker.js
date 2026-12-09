import { execFile, spawn } from 'node:child_process';
import http from 'node:http';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const COMPOSE_FILE = fileURLToPath(new URL('../compose.yaml', import.meta.url));

/** Runs `docker <args>` and returns its stdout. Throws with stderr on a non-zero exit. */
export async function docker(args, { env } = {}) {
  const { stdout } = await run('docker', args, { env, maxBuffer: 64 * 1024 * 1024 });
  return stdout.trim();
}

export const compose = (args, options) => docker(['compose', '-f', COMPOSE_FILE, ...args], options);

/** Runs `docker compose <args>` with its output shown, for slow steps such as pulling and building. */
export function composeVisible(args, { env } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn('docker', ['compose', '-f', COMPOSE_FILE, ...args], { env, stdio: 'inherit' });
    child.on('error', reject);
    child.on('exit', (code) => (code === 0 ? resolve() : reject(new Error(`docker compose ${args.join(' ')} exited with ${code}`))));
  });
}

/**
 * Runs the load generator container. `onPhase` gets each phase marker it writes to stderr as it
 * happens; other stderr lines are kept for error reports. Resolves with its last stdout line, parsed.
 */
export function runLoadgen(args, { env, onPhase }) {
  return new Promise((resolve, reject) => {
    const child = spawn('docker', ['compose', '-f', COMPOSE_FILE, 'run', '--rm', '-T', '--name', 'iq-bench-loadgen', 'loadgen', ...args], { env });
    let stdout = '';
    const stderr = [];
    child.stdout.on('data', (chunk) => (stdout += chunk));
    createInterface({ input: child.stderr }).on('line', (line) => {
      if (line.startsWith('{"phase"')) onPhase(JSON.parse(line));
      else stderr.push(line);
    });
    child.on('error', reject);
    child.on('exit', (code) => {
      const last = stdout.trim().split('\n').at(-1);
      if (code === 0 && last?.startsWith('{')) return resolve(JSON.parse(last));
      reject(new Error(`load generator exited with ${code}: ${stderr.slice(-5).join(' | ')}`));
    });
  });
}

/** Where the Docker Engine API listens, as the docker CLI itself would find it (Docker Desktop, Colima, rootless…). */
export async function engineEndpoint() {
  const host = process.env.DOCKER_HOST || await docker(['context', 'inspect', '--format', '{{.Endpoints.docker.Host}}']);
  if (host.startsWith('unix://')) return { socketPath: host.slice('unix://'.length) };
  if (host.startsWith('tcp://')) {
    const url = new URL(host.replace('tcp://', 'http://'));
    return { host: url.hostname, port: Number(url.port) };
  }
  throw new Error(`cannot read container stats from DOCKER_HOST=${host}: only unix:// and plain tcp:// are supported`);
}

/**
 * A container's cumulative CPU time and current memory, straight from the Engine API: the same
 * cgroup counters `docker stats` shows, but exact, because CPU time is read as a running total.
 * Memory leaves out reclaimable page cache, as `docker stats` does.
 * @returns {Promise<{ at: number, cpuNs: number, memBytes: number }>}
 */
export function containerStats(endpoint, container) {
  const started = performance.now();
  return new Promise((resolve, reject) => {
    const req = http.get({ ...endpoint, path: `/containers/${container}/stats?stream=false&one-shot=true` }, (res) => {
      let body = '';
      res.setEncoding('utf8');
      res.on('data', (chunk) => (body += chunk));
      res.on('end', () => {
        if (res.statusCode !== 200) return reject(new Error(`stats for ${container}: ${res.statusCode} ${body.trim()}`));
        const s = JSON.parse(body);
        const mem = s.memory_stats ?? {};
        const cache = mem.stats?.inactive_file ?? mem.stats?.total_inactive_file ?? 0;
        resolve({
          at: (started + performance.now()) / 2, // the counters were read somewhere in between
          cpuNs: s.cpu_stats?.cpu_usage?.total_usage ?? 0,
          memBytes: cache < mem.usage ? mem.usage - cache : (mem.usage ?? 0),
        });
      });
    });
    req.on('error', reject);
  });
}
