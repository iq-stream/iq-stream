import { setTimeout as sleep } from 'node:timers/promises';
import { parentPort, workerData } from 'node:worker_threads';
import { clock, newStats, runGeneration } from './generation.js';
import { createTarget } from './targets/index.js';

// One load generator thread. Each slot is one chat: one agent run after another, back to back, so the
// number of concurrent streams stays constant while streams keep opening and closing.
const { cfg, slots } = workerData;
const target = createTarget(cfg.target, cfg);
const stats = newStats();

parentPort.once('message', async ({ startAt, rampMs, window, deadline }) => {
  const runSlot = async (index) => {
    // Starts are spread over the ramp, so runs begin and end at random moments, as in real traffic.
    await sleep(startAt + (index / cfg.streams) * rampMs - clock());
    const slot = target.newSlot();
    while (clock() < window.end) {
      if (!(await runGeneration(target, slot, cfg, stats, window))) await sleep(250);
    }
    target.closeSlot(slot);
  };
  // Runs still going at the end get a grace period to deliver their last events.
  await Promise.race([Promise.all(slots.map(runSlot)), sleep(deadline - clock())]);
  parentPort.postMessage(stats);
});

parentPort.postMessage('ready');
