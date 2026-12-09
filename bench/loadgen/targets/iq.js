import { createHmac } from 'node:crypto';
import net from 'node:net';
import { IQ } from '../credentials.js';
import { openEventSource } from '../http.js';

/** Mints a token exactly as an application backend does (README, "Tokens"). */
function mint(scope, stream) {
  const claims = { app_key: IQ.appKey, stream, exp: Math.floor(Date.now() / 1000) + 3600 };
  const body = Buffer.from(JSON.stringify(claims)).toString('base64url');
  return `${body}.${createHmac('sha256', IQ.secret).update(`${scope}.${body}`).digest('base64url')}`;
}

/**
 * IQ-Stream, used as documented: the browser subscribes with EventSource, resuming with Last-Event-ID
 * after a dropped connection, and the backend streams the whole run through one chunked POST, one
 * NDJSON line per AG-UI event. Events are unnamed, as AG-UI clients read them; the stream's end is
 * IQ's own `iq:` event.
 */
export default function iq({ host, port, address }) {
  return {
    newSlot: () => ({}),
    closeSlot() {},

    async subscribe(slot, id, index, handlers, resume = {}) {
      let lastEventId = resume.lastEventId;
      const handle = await openEventSource({
        host: address, port, path: `/${id}?token=${mint('sub', id)}`,
        headers: { Host: `${host}:${port}`, ...(lastEventId === undefined ? {} : { 'Last-Event-ID': lastEventId }) },
        onEvent(event, data, eventId) {
          if (eventId !== undefined) lastEventId = eventId;
          if (event === 'message') handlers.onEvent(data);
          else if (event.startsWith('iq:')) handlers.onEnd();
        },
        onClose: handlers.onClose,
      });
      return { close: handle.close, drop: handle.close, lastEventId: () => lastEventId };
    },

    publish(slot, id) {
      return new Promise((resolve, reject) => {
        const socket = net.connect(port, address);
        socket.setNoDelay(true);
        socket.setEncoding('latin1');
        let response = '';
        let failure = null;
        let settle;
        const answered = new Promise((done) => (settle = done));
        socket.on('data', (chunk) => {
          response += chunk;
          if (isComplete(response)) settle();
        });
        socket.on('error', (err) => (failure = err));
        socket.on('close', () => settle());
        socket.once('connect', () => {
          socket.write(`POST /${id} HTTP/1.1\r\nHost: ${host}\r\nAuthorization: Bearer ${mint('pub', id)}\r\n`
            + 'Content-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n');
          resolve(publisher);
        });
        socket.once('error', reject);

        const chunk = (line) => `${Buffer.byteLength(line).toString(16)}\r\n${line}\r\n`;
        const publisher = {
          send(event) {
            // The server answers early only to refuse the stream, then closes.
            if (socket.destroyed || response) throw failure ?? new Error(`publish refused: ${response.slice(0, 12) || 'closed'}`);
            socket.write(chunk(`{"data":${JSON.stringify(event)}}\n`));
          },
          async end() {
            if (!socket.destroyed) socket.write(`${chunk('{"close":"end"}\n')}0\r\n\r\n`);
            const timer = setTimeout(() => socket.destroy(), 10_000);
            await answered;
            clearTimeout(timer);
            socket.destroy();
            const status = Number(response.slice(9, 12));
            if (status !== 200) throw failure ?? new Error(`publish answered ${status || 'nothing'}`);
          },
          abort: () => socket.destroy(),
        };
      });
    },
  };
}

/** True once `text` holds a whole response: the server sends a Content-Length with every answer. */
function isComplete(text) {
  const headEnd = text.indexOf('\r\n\r\n');
  if (headEnd === -1) return false;
  const length = /\r\ncontent-length: *(\d+)/i.exec(text.slice(0, headEnd));
  return !length || text.length >= headEnd + 4 + Number(length[1]);
}
