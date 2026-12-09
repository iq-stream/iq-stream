import { createHmac } from 'node:crypto';
import { MERCURE } from '../credentials.js';
import { KeepAliveClient, openEventSource } from '../http.js';

const GRANT_TYPE = 'https://mercure.rocks/authorization-detail';

/** An RFC 9068 access token with an RFC 9396 grant, the format Mercure 1.x requires. */
function accessToken(key, audience, action, topic) {
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
  const header = encode({ alg: 'HS256', typ: 'at+jwt' });
  const claims = encode({
    iss: MERCURE.issuer,
    aud: audience,
    exp: Math.floor(Date.now() / 1000) + 3600,
    authorization_details: [{ type: GRANT_TYPE, actions: [action], topics: [{ match: topic }] }],
  });
  return `${header}.${claims}.${createHmac('sha256', key).update(`${header}.${claims}`).digest('base64url')}`;
}

/**
 * Mercure, used as documented: the browser subscribes with EventSource to the run's topic, resuming
 * with Last-Event-ID after a dropped connection, which only a transport with history (Bolt) can
 * serve, and the backend publishes each AG-UI event with one POST to the hub over a kept-alive
 * connection. Updates are private and each subscriber's token grants exactly its topic, as per-user
 * LLM answers need.
 */
export default function mercure({ host, port, address }) {
  const authority = port === 80 ? host : `${host}:${port}`;
  const audience = `http://${authority}/.well-known/mercure`; // the hub derives it from the Host header
  const publisherToken = accessToken(MERCURE.publisherKey, audience, 'publish', '*');
  const publishHead = `POST /.well-known/mercure HTTP/1.1\r\nHost: ${authority}\r\nAuthorization: Bearer ${publisherToken}\r\n`
    + 'Content-Type: application/x-www-form-urlencoded\r\n';
  const topicOf = (id) => `https://bench.local/streams/${id}`;

  return {
    newSlot: () => ({ http: new KeepAliveClient(address, port) }),
    closeSlot: (slot) => slot.http.close(),

    async subscribe(slot, id, index, handlers, resume = {}) {
      const topic = topicOf(id);
      let lastEventId = resume.lastEventId;
      const handle = await openEventSource({
        host: address, port,
        path: `/.well-known/mercure?match=${encodeURIComponent(topic)}`,
        headers: {
          Host: authority, Authorization: `Bearer ${accessToken(MERCURE.subscriberKey, audience, 'subscribe', topic)}`,
          ...(lastEventId === undefined ? {} : { 'Last-Event-ID': lastEventId }),
        },
        onEvent(event, data, eventId) {
          if (eventId !== undefined) lastEventId = eventId;
          if (event === 'message') handlers.onEvent(data);
        },
        onClose: handlers.onClose,
      });
      return { close: handle.close, drop: handle.close, lastEventId: () => lastEventId };
    },

    async publish(slot, id) {
      const topic = `topic=${encodeURIComponent(topicOf(id))}&private=on`;
      const post = async (data) => {
        const res = await slot.http.request(publishHead, `${topic}&data=${encodeURIComponent(data)}`);
        if (res.status !== 200) throw new Error(`publish answered ${res.status}`);
      };
      return {
        send: (event) => post(event),
        end: async () => {}, // RUN_FINISHED, the last event, ends the run: Mercure has no end of its own
        abort: () => slot.http.close(),
      };
    },
  };
}
