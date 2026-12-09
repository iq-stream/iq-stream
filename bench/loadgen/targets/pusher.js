import { createHash, createHmac } from 'node:crypto';
import { PUSHER } from '../credentials.js';
import { KeepAliveClient } from '../http.js';

const SUBSCRIBE_TIMEOUT_MS = 10_000;
const hmacHex = (data) => createHmac('sha256', PUSHER.secret).update(data).digest('hex');

// The name each AG-UI event is broadcast as; its type is in its data, as AG-UI clients read it.
const EVENT = 'ag-ui';

/**
 * A Pusher-protocol server (Laravel Reverb, Soketi), used as Laravel uses it: each browser tab keeps
 * one WebSocket and joins the run's private channel, and the backend sends each AG-UI event with one
 * signed request to the HTTP API, which is what `broadcast()` does through pusher-php-server. Pusher
 * keeps no history: a tab whose connection dropped joins the channel again, and gets only what comes
 * after.
 */
export default function pusher({ host, port, address }) {
  const path = `/apps/${PUSHER.appId}/events`;
  const authority = `${host}:${port}`;
  // WebSocket takes no Host header, so the tabs' sockets carry the address in it: the servers find
  // the app by the key in the path.
  const socketUrl = `ws://${address.includes(':') ? `[${address}]` : address}:${port}/app/${PUSHER.key}`;
  const channelOf = (id) => `private-${id}`;

  /** Opens the tab's WebSocket and resolves once the server sent its socket id. */
  function connect() {
    return new Promise((resolve, reject) => {
      const ws = new WebSocket(`${socketUrl}?protocol=7&client=js&version=8.4.0&flash=false`);
      const conn = { ws, socketId: null, channels: new Map(), closed: false };
      const timer = setTimeout(() => {
        ws.close();
        reject(new Error('connect timed out'));
      }, SUBSCRIBE_TIMEOUT_MS);
      ws.onmessage = ({ data }) => {
        const msg = JSON.parse(data);
        const channel = msg.channel && conn.channels.get(msg.channel);
        switch (msg.event) {
          case EVENT: return channel?.onEvent(msg.data);
          case 'pusher_internal:subscription_succeeded': return channel?.onSubscribed();
          case 'pusher:ping': return ws.send('{"event":"pusher:pong","data":{}}');
          case 'pusher:connection_established':
            clearTimeout(timer);
            conn.socketId = JSON.parse(msg.data).socket_id;
            return resolve(conn);
          case 'pusher:error': return channel?.onClose(new Error(`pusher:error ${JSON.stringify(msg.data)}`));
        }
      };
      ws.onclose = () => {
        conn.closed = true;
        clearTimeout(timer);
        reject(new Error('connection closed'));
        for (const channel of conn.channels.values()) channel.onClose(new Error('connection closed'));
      };
      ws.onerror = () => {}; // onclose follows and reports it
    });
  }

  function sign(body) {
    const query = `auth_key=${PUSHER.key}&auth_timestamp=${Math.floor(Date.now() / 1000)}&auth_version=1.0`
      + `&body_md5=${createHash('md5').update(body).digest('hex')}`;
    return `POST ${path}?${query}&auth_signature=${hmacHex(`POST\n${path}\n${query}`)} HTTP/1.1\r\n`
      + `Host: ${authority}\r\nContent-Type: application/json\r\n`;
  }

  return {
    newSlot: () => ({ http: new KeepAliveClient(address, port), sockets: [] }),
    closeSlot(slot) {
      slot.http.close();
      for (const conn of slot.sockets) conn?.then((c) => c.ws.close(), () => {});
    },

    async subscribe(slot, id, index, handlers) {
      // The tab's socket outlives each answer; it is reopened only if it dropped.
      let pending = slot.sockets[index];
      if (!pending || (await pending.then((c) => c.closed, () => true))) pending = slot.sockets[index] = connect();
      const conn = await pending;
      const channel = channelOf(id);
      return new Promise((resolve, reject) => {
        let subscribed = false;
        const timer = setTimeout(() => fail(new Error('subscribe timed out')), SUBSCRIBE_TIMEOUT_MS);
        const fail = (err) => {
          clearTimeout(timer);
          conn.channels.delete(channel);
          reject(err);
        };
        const handle = {
          close() {
            conn.channels.delete(channel);
            if (!conn.closed) conn.ws.send(JSON.stringify({ event: 'pusher:unsubscribe', data: { channel } }));
          },
          // The network drops the tab's socket; its next subscribe opens another.
          drop: () => conn.ws.close(),
        };
        conn.channels.set(channel, {
          ...handlers,
          onSubscribed() {
            subscribed = true;
            clearTimeout(timer);
            resolve(handle);
          },
          onClose: (err) => (subscribed ? handlers.onClose(err) : fail(err)),
        });
        // The signature the app's /broadcasting/auth endpoint would return for this user.
        const auth = `${PUSHER.key}:${hmacHex(`${conn.socketId}:${channel}`)}`;
        conn.ws.send(JSON.stringify({ event: 'pusher:subscribe', data: { auth, channel } }));
      });
    },

    async publish(slot, id) {
      const channels = [channelOf(id)];
      const post = async (name, data) => {
        const body = JSON.stringify({ name, channels, data });
        const res = await slot.http.request(sign(body), body);
        if (res.status !== 200) throw new Error(`publish answered ${res.status}`);
      };
      return {
        send: (event) => post(EVENT, event),
        end: async () => {}, // RUN_FINISHED, the last event, ends the run: Pusher has no end of its own
        abort: () => slot.http.close(),
      };
    },
  };
}
