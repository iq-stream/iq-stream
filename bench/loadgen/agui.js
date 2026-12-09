/**
 * One agent run as AG-UI events (https://docs.ag-ui.com/concepts/events), the protocol a browser
 * client of an LLM app reads, and what every server here relays as each event's data:
 *
 *   RUN_STARTED
 *   TEXT_MESSAGE_START, TEXT_MESSAGE_CONTENT × a quarter of `tokens`, TEXT_MESSAGE_END
 *   TOOL_CALL_START, TOOL_CALL_ARGS × 20, TOOL_CALL_END
 *   … the tool runs for `toolMs` …
 *   TOOL_CALL_RESULT, its content `toolResultBytes` of JSON search results
 *   TEXT_MESSAGE_START, TEXT_MESSAGE_CONTENT × the rest of `tokens`, TEXT_MESSAGE_END
 *   RUN_FINISHED
 *
 * Events come as a model streams them, unevenly: each gap is random, between none and twice
 * 1 / `rate`, so some arrive back to back and others after a pause, `rate` per second on average.
 * Every event carries its due time as its `timestamp`, in milliseconds since the epoch.
 */

const ARGS_DELTAS = 20;
const WORDS = [' the', ' server', ' streams', ' each', ' token', ' to', ' browser', ' as', ' it', ' arrives', ',', ' and',
  ' reconnects', ' resume', ' where', ' they', ' left', ' off', '.', ' Events', ' carry', ' an', ' id', ' so', ' nothing', ' is', ' lost'];
const ARGS = JSON.stringify({ query: 'how do server-sent events resume after a dropped connection', max_results: 5, recency_days: 365 });

/** Search results as a tool returns them, as JSON text of up to `bytes`, quotes and all. */
function toolResult(bytes) {
  const item = (i) => ({
    title: `Server-Sent Events: reconnecting and resuming a stream, part ${i}`,
    url: `https://example.com/articles/server-sent-events-reconnection-${i}`,
    snippet: 'When the connection drops, the browser reconnects after the retry interval and sends the id of the last event it received in the Last-Event-ID header, so the server can resume the stream right after it.',
  });
  const results = [item(1)];
  while (JSON.stringify([...results, item(results.length + 1)]).length <= bytes) results.push(item(results.length + 1));
  return JSON.stringify(results);
}

const results = new Map();
const resultOf = (bytes) => results.get(bytes) ?? results.set(bytes, toolResult(bytes)).get(bytes);

/** How many events a run has, and how long it lasts on average. */
export function answerShape({ tokens, rate, toolMs }) {
  const count = tokens + ARGS_DELTAS + 9;
  // Every gap averages 1 / rate, but the one before the tool's result, which is the tool's run.
  return { count, seconds: (count - 2) / rate + toolMs / 1000 };
}

/**
 * The run of stream `id`: `count` events, the offset of each from the run's start in ms, the event
 * the reconnecting browser drops at, and `event(seq, timestamp)`, the JSON of each.
 */
export function agentRun(id, { tokens, rate, toolMs, toolResultBytes }) {
  const before = Math.max(1, Math.round(tokens / 4));
  const after = tokens - before;
  const ids = {
    threadId: `thread_${id}`, runId: `run_${id}`, first: `msg_${id}_1`, second: `msg_${id}_2`, call: `call_${id}`, tool: `msg_${id}_tool`,
  };
  const content = resultOf(toolResultBytes);
  // The events in order, each a function of its timestamp.
  const events = [
    (ts) => ({ type: 'RUN_STARTED', timestamp: ts, threadId: ids.threadId, runId: ids.runId }),
    (ts) => ({ type: 'TEXT_MESSAGE_START', timestamp: ts, messageId: ids.first, role: 'assistant' }),
    ...Array.from({ length: before }, (_, i) => (ts) => ({ type: 'TEXT_MESSAGE_CONTENT', timestamp: ts, messageId: ids.first, delta: WORDS[i % WORDS.length] })),
    (ts) => ({ type: 'TEXT_MESSAGE_END', timestamp: ts, messageId: ids.first }),
    (ts) => ({ type: 'TOOL_CALL_START', timestamp: ts, toolCallId: ids.call, toolCallName: 'web_search', parentMessageId: ids.first }),
    ...Array.from({ length: ARGS_DELTAS }, (_, i) => (ts) => ({
      type: 'TOOL_CALL_ARGS', timestamp: ts, toolCallId: ids.call,
      delta: ARGS.slice(Math.floor((i * ARGS.length) / ARGS_DELTAS), Math.floor(((i + 1) * ARGS.length) / ARGS_DELTAS)),
    })),
    (ts) => ({ type: 'TOOL_CALL_END', timestamp: ts, toolCallId: ids.call }),
    (ts) => ({ type: 'TOOL_CALL_RESULT', timestamp: ts, messageId: ids.tool, toolCallId: ids.call, content, role: 'tool' }),
    (ts) => ({ type: 'TEXT_MESSAGE_START', timestamp: ts, messageId: ids.second, role: 'assistant' }),
    ...Array.from({ length: after }, (_, i) => (ts) => ({ type: 'TEXT_MESSAGE_CONTENT', timestamp: ts, messageId: ids.second, delta: WORDS[(before + i) % WORDS.length] })),
    (ts) => ({ type: 'TEXT_MESSAGE_END', timestamp: ts, messageId: ids.second }),
    (ts) => ({ type: 'RUN_FINISHED', timestamp: ts, threadId: ids.threadId, runId: ids.runId }),
  ];
  const result = 2 + before + 1 + 1 + ARGS_DELTAS + 1; // the index of TOOL_CALL_RESULT
  const interval = 1000 / rate;
  const offsets = new Float64Array(events.length);
  for (let i = 1; i < events.length; i++) {
    offsets[i] = offsets[i - 1] + (i === result ? toolMs : Math.random() * 2 * interval);
  }
  return {
    count: events.length,
    offsets,
    // Somewhere in the first half of the second message: the browser then misses a run of tokens.
    dropIndex: result + 2 + Math.floor(Math.random() * Math.max(1, after / 2)),
    event: (seq, timestamp) => JSON.stringify(events[seq](timestamp)),
  };
}
