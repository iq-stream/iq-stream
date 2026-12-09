import { lookup } from 'node:dns/promises';
import iq from './iq.js';
import mercure from './mercure.js';
import pusher from './pusher.js';

/** Each server under test: its protocol adapter and where it listens on the benchmark's Docker network. */
export const TARGETS = {
  iq: { create: iq, host: 'iq', port: 8080 },
  mercure: { create: mercure, host: 'mercure', port: 80 },
  'mercure-bolt': { create: mercure, host: 'mercure-bolt', port: 80 },
  reverb: { create: pusher, host: 'reverb', port: 8080 },
  'reverb-scaled': { create: pusher, host: 'reverb-scaled', port: 8080 },
  soketi: { create: pusher, host: 'soketi', port: 6001 },
  'soketi-scaled': { create: pusher, host: 'soketi-scaled', port: 6001 },
};

/**
 * The target's host and port, and the address to connect to, looked up once: an app's HTTP client and
 * the browser cache their lookups too. A lookup per connection would put a query to Docker's DNS in
 * front of every one, through libuv's pool of four threads, and at a few hundred connections a second
 * that queue would set the pace instead of the server: answers then wait seconds to start, and with
 * Reverb and Soketi, which take a connection per token, every token waits. The host stays in the
 * requests' Host headers.
 * @returns {Promise<{ host: string, port: number, address: string }>}
 */
export async function locate(name, { host = TARGETS[name]?.host, port = TARGETS[name]?.port } = {}) {
  if (!TARGETS[name]) throw new Error(`unknown target "${name}", expected one of: ${Object.keys(TARGETS).join(', ')}`);
  const addresses = await lookup(host, { all: true });
  // The servers listen on IPv4 inside Docker; "localhost" may also resolve to ::1 first.
  const { address } = addresses.find((a) => a.family === 4) ?? addresses[0];
  return { host, port: Number(port), address };
}

/** @param {{ host: string, port: number, address: string }} location what locate() returned */
export function createTarget(name, { host, port, address }) {
  return TARGETS[name].create({ host, port, address });
}
