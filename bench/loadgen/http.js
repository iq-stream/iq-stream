import http from 'node:http';
import net from 'node:net';

const TIMED_OUT = 'request timed out';

/**
 * One keep-alive HTTP/1.1 connection that sends one request at a time and waits for its answer,
 * like the HTTP client of an application backend that publishes each token with a request.
 * Hand-written on a raw socket because Node's http client costs several times more CPU per
 * request, and the load generator must never be what limits the server under test.
 */
export class KeepAliveClient {
  #socket = null;
  #buffer = '';
  #pending = null;

  constructor(host, port, { timeoutMs = 10_000 } = {}) {
    this.host = host;
    this.port = port;
    this.timeoutMs = timeoutMs;
  }

  /** Sends `head` (request line and headers, without Content-Length) with `body`. Resolves `{ status, body }`. */
  async request(head, body) {
    const reused = this.#socket !== null;
    try {
      return await this.#send(head, body);
    } catch (err) {
      // A kept-alive connection the server closed while idle fails the next request at once; retry once.
      if (!reused || err.message === TIMED_OUT) throw err;
      return this.#send(head, body);
    }
  }

  close() {
    this.#socket?.destroy();
    this.#socket = null;
  }

  #send(head, body) {
    if (this.#pending) return Promise.reject(new Error('request already in flight'));
    const socket = this.#socket ?? this.#connect();
    return new Promise((resolve, reject) => {
      // A server too busy to answer must fail the request, not stall the load generator.
      const timer = setTimeout(() => socket.destroy(new Error(TIMED_OUT)), this.timeoutMs);
      const settle = (fn) => (value) => {
        clearTimeout(timer);
        fn(value);
      };
      this.#pending = { resolve: settle(resolve), reject: settle(reject) };
      socket.write(`${head}Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`);
    });
  }

  #connect() {
    const socket = net.connect(this.port, this.host);
    socket.setNoDelay(true);
    socket.setEncoding('latin1');
    this.#socket = socket;
    this.#buffer = '';
    socket.on('data', (chunk) => {
      this.#buffer += chunk;
      this.#parse();
    });
    const fail = (err) => {
      // A socket already let go (answered with Connection: close) must not fail the next request.
      if (this.#socket !== socket) return;
      this.#socket = null;
      const pending = this.#pending;
      this.#pending = null;
      pending?.reject(err ?? new Error('connection closed'));
    };
    socket.on('error', fail);
    socket.on('close', () => fail());
    return socket;
  }

  #parse() {
    const buf = this.#buffer;
    const headEnd = buf.indexOf('\r\n\r\n');
    if (headEnd === -1 || !this.#pending) return;
    const head = buf.slice(0, headEnd).toLowerCase();
    let bodyEnd;
    const length = /\r\ncontent-length: *(\d+)/.exec(head);
    if (length) {
      bodyEnd = headEnd + 4 + Number(length[1]);
      if (buf.length < bodyEnd) return;
    } else if (head.includes('transfer-encoding: chunked')) {
      const last = buf.indexOf('0\r\n\r\n', headEnd + 4);
      if (last === -1) return;
      bodyEnd = last + 5;
    } else {
      bodyEnd = buf.length; // no framing: tiny bodies only, which is all these APIs send
    }
    const pending = this.#pending;
    this.#pending = null;
    this.#buffer = buf.slice(bodyEnd);
    // HTTP/1.0 (Reverb's API) closes after each answer unless it says otherwise.
    const keepAlive = head.startsWith('http/1.1') ? !/\r\nconnection: *close/.test(head) : /\r\nconnection: *keep-alive/.test(head);
    if (!keepAlive) this.close();
    pending.resolve({ status: Number(buf.slice(9, 12)), body: buf.slice(headEnd + 4, bodyEnd) });
  }
}

/**
 * Opens a Server-Sent Events subscription. Resolves once the server answered 200, which both IQ
 * and Mercure send only after the subscriber is registered. `onEvent(event, data, id)` gets each
 * event, with its id when it has one.
 * @returns {Promise<{ close(): void }>}
 */
export function openEventSource({ host, port, path, headers = {}, timeoutMs = 10_000, onEvent, onClose }) {
  return new Promise((resolve, reject) => {
    const req = http.request({ host, port, path, headers: { Accept: 'text/event-stream', ...headers }, agent: false });
    let open = false;
    const handle = { close: () => req.destroy() };
    const timer = setTimeout(() => req.destroy(new Error('subscribe timed out')), timeoutMs);
    req.on('socket', (socket) => socket.setNoDelay(true));
    req.on('error', (err) => (open ? onClose(err) : reject(err)));
    req.on('response', (res) => {
      clearTimeout(timer);
      if (res.statusCode !== 200) {
        res.resume();
        req.destroy();
        return reject(new Error(`subscribe answered ${res.statusCode}`));
      }
      open = true;
      resolve(handle);
      let buffer = '';
      res.setEncoding('utf8');
      res.on('data', (chunk) => {
        buffer += chunk;
        let start = 0;
        for (let end = buffer.indexOf('\n\n'); end !== -1; end = buffer.indexOf('\n\n', start)) {
          dispatch(buffer.slice(start, end), onEvent);
          start = end + 2;
        }
        buffer = buffer.slice(start);
      });
      res.on('close', () => onClose());
    });
    req.end();
  });
}

function dispatch(block, onEvent) {
  let event = 'message';
  let data = null;
  let id;
  for (const line of block.split('\n')) {
    if (line.startsWith('data: ')) data = data === null ? line.slice(6) : `${data}\n${line.slice(6)}`;
    else if (line.startsWith('event: ')) event = line.slice(7);
    else if (line.startsWith('id: ')) id = line.slice(4);
  }
  if (data !== null) onEvent(event, data, id);
}
