# IQ-Stream - AI Agent Streaming Server

IQ-Stream relays the output of an AI agent from your application backend to your users' browsers as it is generated. Your backend publishes each chunk of the answer to IQ-Stream, and every browser following that answer receives it at once, over Server-Sent Events. If a browser loses its connection, it reconnects and continues exactly where it left off, without missing or repeating anything.

This guide explains how to build the server, run it in each of its modes, connect your apps, and operate it. Client libraries and backends that integrate with IQ will find the wire protocol in [docs/transport-protocol.md](docs/transport-protocol.md).

## Build

You need Rust 1.94 or later.

```bash
cargo build --release
```

The server is the single binary `target/release/iq-stream`. Copy it anywhere; it needs no other files. Support for Redis, SQL databases and certificates from Let's Encrypt is included by default; `cargo build --release --no-default-features` builds a smaller binary without them, for setups that only use the single app of the environment and, for HTTPS, certificate files.

Each release is also published as a Docker image: see [Docker](#docker).

## Run a first instance

Every instance needs at least one app: a key that names it, and a secret of at least 32 bytes that only your backend and the server know.

```bash
export APP_KEY=my-app
export APP_SECRET=$(openssl rand -hex 32)
./target/release/iq-stream
```

The server listens on port 8080 and uses every CPU of the machine (see [Worker threads](#worker-threads)). Check that it answers:

```bash
curl http://localhost:8080/healthz
# {"status":"ok"}
```

It is configured entirely through environment variables, read once at startup, which a `.env` file in its working directory can also hold. A value it cannot use stops it with a message naming the variable. The [configuration reference](#configuration-reference) lists them all, and [.env.example](.env.example) is a file to start from.

## Try a stream

A stream is one answer, named by an id your backend chooses: 16 to 128 characters of letters, digits, `-` and `_`, such as 128 random bits in base64url. Your backend signs two tokens for it with the app's secret: a `pub` token to publish, which it keeps, and a `sub` token to subscribe, which it gives to the browser (see [Tokens](#tokens)). For a try from the shell, in the terminal where `APP_KEY` and `APP_SECRET` are set:

```bash
b64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }
token() {  # token <pub|sub> <stream id>
  body=$(printf '{"app_key":"%s","stream":"%s","exp":%s}' "$APP_KEY" "$2" "$(($(date +%s) + 3600))" | b64url)
  echo "$body.$(printf '%s.%s' "$1" "$body" | openssl dgst -sha256 -hmac "$APP_SECRET" -binary | b64url)"
}
STREAM=Q2hhdC1zdHJlYW0tMDAwMQ
PUB=$(token pub $STREAM) SUB=$(token sub $STREAM)
```

Subscribe first, in the background or in another terminal with the same variables:

```bash
curl -N "http://localhost:8080/$STREAM?token=$SUB" &
```

Then publish, in another. Each line is one chunk of the answer, and the last line closes the stream:

```bash
printf '{"event":"token","data":"Hello"}\n{"event":"token","data":" world"}\n{"close":"end"}\n' |
  curl -X POST -H "Authorization: Bearer $PUB" -H 'Content-Type: application/x-ndjson' \
       --data-binary @- "http://localhost:8080/$STREAM"
```

The publish is answered `{"stream":"Q2hhdC1zdHJlYW0tMDAwMQ","lastEventId":2,"closed":true,"outcome":"end"}`, and the subscriber receives:

```text
retry: 2000

id: 1
event: token
data: Hello

id: 2
event: token
data:  world

id: closed
event: iq:end
data: {"lastEventId":2}
```

In a browser, `new EventSource(url)` receives the same events. A backend should publish a whole answer over one `POST`, writing each line as the model produces it, rather than one request per chunk.

## Choose how to run it

Each choice below is one or two environment variables, and they combine freely. None of them changes how backends and browsers use the server.

### HTTPS in the server

Browsers and backends connect to the server directly, so in production it answers HTTPS itself, on a domain or subdomain of its own. Name that domain, and the server gets its certificate from [Let's Encrypt](https://letsencrypt.org) and renews it by itself. The port then answers HTTPS only, with TLS 1.2 and 1.3:

```bash
ACME_DOMAIN=stream.example.com HTTP2=1 PORT=443 ./iq-stream
```

`HTTP2=1` lets a browser follow all its streams over one connection (see [HTTP/2](#http2)). Binding port 443 as a non-root user needs `setcap 'cap_net_bind_service=+ep' iq-stream`; with the image, [Docker](#docker) has the same as one command and as a Compose file. There is nothing else to install or to schedule, and port 80 stays closed. Three things must hold:

- **The domain points at the server**, with an `A` record. If it has an `AAAA` record too, Let's Encrypt tries that address first, so it should reach the server as well: `HOST=::` listens on IPv6 and IPv4.
- **Port 443 is open to the whole internet and reaches the server's port.** To check that the server holds the domain, Let's Encrypt connects to port 443, whatever `PORT` is, from addresses it does not publish.
- **The server can open HTTPS connections to Let's Encrypt.**

The log shows the request, then the certificate with the moment it expires:

```json
{"timestamp":"2026-12-11T22:39:18.504408Z","level":"INFO","message":"certificate_requested","domain":"stream.example.com","authority":"https://acme-v02.api.letsencrypt.org/directory"}
{"timestamp":"2026-12-11T22:39:19.370902Z","level":"INFO","message":"certificate_reloaded"}
{"timestamp":"2026-12-11T22:39:19.371066Z","level":"INFO","message":"certificate_issued","domain":"stream.example.com","not_after":"2027-03-11T22:39:18.000Z"}
```

Until its first certificate arrives, the server refuses HTTPS connections. Setting `ACME_DOMAIN` accepts Let's Encrypt's [Subscriber Agreement](https://letsencrypt.org/repository/).

**What the server keeps.** The certificate and the server's account at Let's Encrypt are files in `ACME_DIR`, which is `/var/lib/iq-stream` unless you name another folder. The folder must belong to the user the server runs as, or the server stops at startup, and it must outlive restarts: a server that finds its certificate there serves it from the first second and asks Let's Encrypt for nothing, while one that starts with an empty folder requests a new certificate every time, and Let's Encrypt issues the same one at most 5 times a week. A certificate the server cannot write there is served all the same, and logged as `certificate_not_kept`: the next start requests another.

**Renewal.** When a third of the certificate's life is left, which is 30 days of Let's Encrypt's 90, the server requests the next one. It needs no restart: new connections get the new certificate and open ones keep theirs.

**Before it asks,** the server tries Let's Encrypt's check itself: it connects to port 443 of the domain, and requests the certificate once that connection reaches it. A setup that is not ready yet, with the port still closed or a load balancer that has not found the server, then costs none of the failed checks Let's Encrypt allows. While nothing answers, the server logs the warning `certificate_check_unanswered` once, with the reason (`error`), and tries again every second. After two minutes it asks Let's Encrypt all the same: some networks never let a server reach its own public address, behind a home router for example, and there the first certificate arrives two minutes after the start.

**When a request fails,** the server keeps running, on the certificate it has if it has one, and logs `certificate_request_failed` with the reason (`error`), in Let's Encrypt's own words when it gave one, and the seconds until it tries again (`retry_in_s`): after 1 minute, then 10 minutes, then 100 minutes, then once a day. A restart tries again at once. The reason tells where to look:

| The reason | What happened | What to do |
| --- | --- | --- |
| ends with `error:dns)` | Let's Encrypt found no address for the domain | Create the domain's `A` record, pointing at the server |
| ends with `error:connection)` | Nothing answered on port 443 of the domain's address: `Timeout during connect (likely firewall problem)`, or `Connection refused` | Open port 443 to every address in the firewall or the security group, and send it to the server's `PORT` |
| ends with `error:tls)` or `error:unauthorized)` | Something else answered on port 443: another web server, a proxy or a CDN in front that decrypts HTTPS itself, or another machine the domain also points at | Point the domain at the server alone, and have anything in front pass the connections on still encrypted |
| ends with `error:rateLimited)` | Too many certificates or failed checks for the domain. The reason says when the next one is allowed | Wait until then; the server tries again by itself |
| starts with `client error` | The server could not reach Let's Encrypt | Let the server open HTTPS connections to the internet, and resolve names |

**A trial run.** Let's Encrypt allows a domain 5 failed checks an hour. To try a setup without spending them, name its staging environment, whose certificates browsers do not trust: `ACME_CA=https://acme-staging-v02.api.letsencrypt.org/directory`. Each authority has a folder of its own in `ACME_DIR`, so once `ACME_CA` is removed the server requests the real certificate at its next start, and never serves the trial one in its place.

**Certificate files.** The server can take its certificate from files instead: for a certificate from another source, such as a company's own authority, for a name Let's Encrypt cannot check, such as one of a private network, and for several servers behind one name. Give it a PEM certificate for the name, followed by its chain as Let's Encrypt's `fullchain.pem` is, and its key, in place of `ACME_DOMAIN`:

```bash
TLS_CERT_FILE=/etc/letsencrypt/live/stream.example.com/fullchain.pem \
TLS_KEY_FILE=/etc/letsencrypt/live/stream.example.com/privkey.pem \
HTTP2=1 PORT=443 ./iq-stream
```

To get those files from Let's Encrypt, `certbot certonly --standalone -d stream.example.com` answers its challenge on port 80, which the server leaves free. Your ACME client renews the files; the server needs no restart. It compares them with what it loaded every minute, and at once on `SIGHUP`, so a renewal hook can run `kill -HUP <pid>`. New connections get the new certificate and open ones keep theirs. A pair it cannot use, such as a new key next to the old certificate halfway through a renewal, is logged as `certificate_reload_failed` and the current certificate stays.

With a client that prefers it, as current browsers do, the key exchange is post-quantum (`X25519MLKEM768`), which protects what is recorded off the wire today from a quantum computer later. Other clients get the classical exchange they ask for. There is nothing to set, and your certificate stays the one you have.

In your own account on a cloud provider, the server can also sit behind the provider's network load balancer, such as AWS's Network Load Balancer or Google Cloud's passthrough Network Load Balancer, with this one server as its target, since a stream's publish and its subscribers must reach the same server (see [Run several servers](#run-several-servers)). A TCP listener on port 443 forwards each connection to the server still encrypted, so the server keeps its certificate and everything above holds. Point the load balancer's health check at `/healthz`, over HTTPS. With `ACME_DOMAIN` that check fails until the first certificate arrives; both load balancers keep sending connections to their only target while it fails, so Let's Encrypt's check still reaches the server.

Backends on the same private network as the server can publish without encryption: `PLAIN_PORT=8080` adds a second port that answers plain HTTP, as the server does without TLS. Keep that port closed to the internet, with a firewall or a security group.

### HTTP/2

```bash
HTTP2=1 ./iq-stream
```

A browser opens at most six HTTP/1.1 connections to one host, so a page following a seventh stream waits; over HTTP/2, one connection carries all of them. With HTTPS in the server, browsers that support HTTP/2 choose it and the others keep HTTP/1.1. Without TLS, the server also accepts HTTP/2 with prior knowledge (h2c) next to HTTP/1.1. A browser that stops reading one stream loses only that stream, never the others its connection carries. A connection that stops answering is pinged after 20 seconds and closed once the ping has waited `SEND_TIMEOUT_MS`, at least 20 seconds, for an answer, or up to 90 seconds later if its socket is full.

### Worker threads

The server is one process that uses one worker thread per available CPU, following a container's CPU limit. `WORKERS` sets another number, from 1 up. Every thread serves every stream, so nothing else needs configuring: no sticky sessions, and the limits hold for the whole server.

### Batching

```bash
FLUSH_INTERVAL_MS=50 ./iq-stream
```

By default each chunk is sent the moment it arrives. With a flush interval, chunks that arrive close together for a browser leave in one write: the server then needs about a fifth less CPU per chunk, and text appears a few chunks at a time, at most 50 ms later. The first chunk after a pause and the end of a stream are never held back.

### Compression

Events are gzipped on their way to every browser that accepts it, and browsers all do: they ask for it with `Accept-Encoding`, as they do for a page, and unpack the events before `EventSource` or `fetch()` sees them. Nothing changes in your code. What an agent streams repeats itself from one event to the next, the same JSON keys and the same message id around a few new characters, and that repetition is what stays behind. In our measurements a stream of AG-UI token events left in about 15% of its size, and tokens published as bare text, which have little to repeat, in about 75%. With `FLUSH_INTERVAL_MS=50` those became 11% and 50%, since chunks that leave together are compressed together.

It costs CPU on every write, between a quarter and a third more per chunk in those measurements and about a sixth more with batching, and a kilobyte of memory per browser. Streams carry `Cache-Control: no-transform`, which tells anything on their way neither to unpack them nor to compress them again.

```bash
COMPRESSION=0 ./iq-stream
```

sends plain text to everyone, as a client that does not ask for gzip always gets.

## Connect your apps

Each app has a key and a secret, and optionally limits of its own. With only `APP_KEY` and `APP_SECRET` set, the server knows that one app. To serve many, keep them in Redis or in a database and set `APPS_REPOSITORY`. With both, the app of the environment is asked first, so it keeps working while the store is down.

### In Redis

```bash
APPS_REPOSITORY=redis APPS_REDIS_URL=redis://:password@redis.internal:6379/0 ./iq-stream
```

```bash
redis-cli SET iq:app:my-app "$(openssl rand -hex 32)"
```

Each app is the string key `<APPS_REDIS_PREFIX><app key>` (the prefix defaults to `iq:app:`). With `APPS_REDIS_HASH=iq:apps`, apps are the fields of one hash instead: `HSET iq:apps my-app <secret>`. Use `rediss://` for TLS, verified against the system's certificate authorities.

### In PostgreSQL or MySQL

```bash
APPS_REPOSITORY=database APPS_DATABASE_URL='postgres://iq:password@db.internal:5432/iq?sslmode=verify-full' ./iq-stream
```

```sql
CREATE TABLE iq_apps (app_key VARCHAR(256) PRIMARY KEY, app_secret VARCHAR(256) NOT NULL);
```

The scheme chooses the engine: `postgres://` or `mysql://`. TLS options go in the URL as each engine names them: `sslmode=verify-full` for PostgreSQL, `ssl-mode=VERIFY_IDENTITY` for MySQL. To use a table of your own, set the query; it takes the app key and returns the secret in its first column, then the key it matched as `app_key`:

```bash
APPS_DATABASE_QUERY='SELECT secret, stream_key AS app_key FROM tenants WHERE stream_key = $1 AND active'   # ? in place of $1 on MySQL
```

A database may match keys more loosely than the server tells apps apart: MySQL compares text without regard to case by default, so the key `MY-APP` also finds `my-app`, which would then run as a second app with limits of its own. Given `app_key`, the server answers `401` to any key but the one stored; without it, whatever the query matches is the app. The query's columns are integers (`SMALLINT`, `INT`, `BIGINT`) or text: the server does not start with a column of a type it cannot read, such as a date, a `DECIMAL` or MySQL's `TINYINT`.

### Checks and caching

The server connects to the store at startup and runs the query once, so a wrong password, table or column stops it before it listens. Answers are cached for `APPS_CACHE_TTL_MS` (one minute), which is also how long a revoked app keeps working. After that, a known app's answer keeps serving for up to `APPS_CACHE_STALE_MS` (five minutes) while it is refreshed in the background, so an outage of the store only affects apps it has not found recently. A key the store does not know is asked about again once its answer is older than `APPS_CACHE_TTL_MS`, and gets `503` while the store is down. A store that does not answer within 3 seconds gets the request `503`, never `401`. Requests for an app that is not cached run at most four lookups at a time and reuse the first answer, so a crowd of browsers reconnecting after a restart costs the store a few queries per app, not one per browser.

A token's signature can only be checked with its app's secret, so a token with a made-up app key always costs a lookup. Keys the store has not confirmed (never looked up, or last answered unknown) are therefore looked up at most `APPS_UNKNOWN_KEY_LOOKUPS_PER_S` times per second (100), in bursts of up to ten seconds' worth (1,000), which covers warming up the cache after a restart: each app's crowd of reconnecting browsers costs up to four. Beyond that, such a request gets `503` without reaching the store, and the server logs `app_lookups_limited` once per flood, a flood ending once ten seconds pass without such lookups. Apps the store has confirmed are never limited. The trade-off: a brand-new app that starts streaming during such a flood can get `503` until it ends. With `APPS_CACHE_TTL_MS=0` nothing is limited.

### Limits per app

The [limit settings](#limits) apply to every app, unless its store gives it values of its own, under these names:

| Name | Stands in for |
| --- | --- |
| `max_streams` | `MAX_STREAMS_PER_APP` |
| `max_bytes` | `MAX_BYTES_PER_APP` |
| `max_stream_subscribers` | `MAX_STREAM_SUBSCRIBERS_PER_APP` |
| `max_stream_bytes` | `MAX_STREAM_BYTES` |
| `max_subscribers_per_stream` | `MAX_SUBSCRIBERS_PER_STREAM` |
| `max_frame_bytes` | `MAX_FRAME_BYTES` |
| `max_stream_duration_ms` | `MAX_STREAM_DURATION_MS` |
| `pending_timeout_ms` | `PENDING_TIMEOUT_MS` |
| `stream_idle_timeout_ms` | `STREAM_IDLE_TIMEOUT_MS` |
| `publish_read_timeout_ms` | `PUBLISH_READ_TIMEOUT_MS` |

In Redis, set `APPS_REDIS_LIMITS_PREFIX=iq:limits:` and keep each app's limits in the hash `iq:limits:<app key>`: `HSET iq:limits:my-app max_streams 100`. In a database, return them as columns after the secret, named after the limit; `NULL` keeps the setting:

```bash
APPS_DATABASE_QUERY='SELECT app_secret, app_key, max_streams, max_stream_duration_ms FROM iq_apps WHERE app_key = $1'
```

A limit's change reaches new streams within `APPS_CACHE_TTL_MS`; running streams keep the limits they started with. A `max_streams` of `0` lifts the app's limit on streams, leaving only `MAX_STREAMS`. Any other value that is not a positive integer gets the app's requests `503`, rather than running them without the limit meant for them, and logs `app_limits_invalid`; its stats on `/healthz` still answer.

## Tokens

Your backend signs a token for each stream and scope with the app's secret, valid until `exp`, a Unix time at most `MAX_TOKEN_TTL_S` ahead:

```text
claims = {"app_key": "<app key>", "stream": "<stream id>", "exp": <unix seconds>}
body   = base64url_nopad(json(claims))
token  = body + "." + base64url_nopad(HMAC_SHA256(app_secret, scope + "." + body))   # scope: "pub" or "sub"
```

```php
function iq_token(string $scope, string $appKey, string $secret, string $stream, int $ttl): string {
    $b64 = fn (string $s) => rtrim(strtr(base64_encode($s), '+/', '-_'), '=');
    $body = $b64(json_encode(['app_key' => $appKey, 'stream' => $stream, 'exp' => time() + $ttl]));
    return $body . '.' . $b64(hash_hmac('sha256', "$scope.$body", $secret, true));
}
```

```js
const { createHmac } = require('node:crypto');
function iqToken(scope, appKey, secret, stream, ttl) {
  const body = Buffer.from(JSON.stringify({ app_key: appKey, stream, exp: Math.floor(Date.now() / 1000) + ttl })).toString('base64url');
  return `${body}.${createHmac('sha256', secret).update(`${scope}.${body}`).digest('base64url')}`;
}
```

A browser reconnects with the same URL, so a `sub` token should stay valid for the expected length of the answer plus `RETENTION_MS`.

## Operate it

**Endpoints.** `POST /<stream id>` publishes, `GET /<stream id>` subscribes (token in `?token=` or `Authorization: Bearer`), `OPTIONS /<stream id>` answers browsers' CORS preflight, and `GET /healthz` (or `HEAD`, or the `OPTIONS` HAProxy sends) answers `200 {"status":"ok"}` while the server serves and `503 {"status":"draining"}` while it shuts down: point your load balancer's health check there. With an app's key and health key, it also gives that app's stats. With `STATS_KEY`, `GET /stats` and `GET /metrics` give the operator every app's stats. `GET /` gives the server's name and its routes, the same for everyone.

**Health.** Without credentials, `/healthz` is the plain check above and reveals nothing about any app. With an app's key and **health key** as HTTP Basic credentials, a `200` also carries that app's stats, and never another app's: its counters now, its totals since `since` and its peaks of the last five minutes, the same values as its entry in `/stats`, with or without `STATS_KEY`:

```bash
curl -u "$APP_KEY:$HEALTH_KEY" https://iq.example.com/healthz
# {"status":"ok","app":"demo-app","streams":2,"subscribers":3,"bytes":9472,"largestStreamBytes":4864,"since":"2026-11-16T08:00:03.418Z","totals":{…},"peaks":[…]}
```

The health key is HMAC-SHA256 of the text `healthz`, keyed with the app's secret, as base64url without padding. Compute it once and give it to your monitoring in place of the secret:

```bash
printf healthz | openssl dgst -sha256 -hmac "$APP_SECRET" -binary | base64 | tr '+/' '-_' | tr -d '='
```

```php
$healthKey = rtrim(strtr(base64_encode(hash_hmac('sha256', 'healthz', $appSecret, true)), '+/', '-_'), '=');
```

```js
const healthKey = require('node:crypto').createHmac('sha256', appSecret).update('healthz').digest('base64url');
```

It reads that app's stats and nothing else: it cannot sign a token, and the secret cannot be worked out from it. It changes with the secret, so rotating the secret revokes it; the secret itself is refused. It does not expire, so send it only over TLS, from your backend or your monitoring, never from a browser. Any `Authorization` header asks for credentials, so wrong ones get `401` with `WWW-Authenticate: Basic`, never the plain check, and a draining server answers `503 {"status":"draining"}` whatever the request carries.

**Stats.** With `STATS_KEY` set, `GET /stats` gives the operator, in one request, each app's counters now, what it did since the server started counting it (streams, publishes, frames and bytes in and out, subscribers, how streams closed, what was refused to it), and the highest its counters reached in each of the last five minutes. A server that answers HTTPS itself adds its certificate's dates:

```bash
curl -H "Authorization: Bearer $STATS_KEY" https://iq.example.com/stats
curl -H "Authorization: Bearer $STATS_KEY" "https://iq.example.com/stats?app=app-a&app=app-b"
```

Reading it changes nothing: the totals only go up, and peaks are kept per minute, so a cron job reading once a minute takes the difference between two reads and stores peaks by minute. `GET /metrics` gives the same stats in the text format Prometheus scrapes, with the same key:

```yaml
scrape_configs:
  - job_name: iq-stream
    scheme: https
    authorization:
      credentials_file: /etc/prometheus/iq-stream-stats-key
    static_configs:
      - targets: ['iq.example.com']
```

[docs/stats.md](docs/stats.md) explains what every value and every metric means, and how to read them.

**Shutdown.** On `SIGTERM` or `SIGINT`, new streams get `503` while running ones get up to `SHUTDOWN_GRACE_MS` (30 s) to finish; those still open then end with `iq:fail` and the reason `server_shutdown`, and the process exits with code 0. Give your supervisor a stop timeout above the grace period. `SIGHUP` stops nothing: it has the certificate files checked at once, when there are any.

**Logs.** One JSON line per event on stdout: `listening` at startup, `stream_closed` for each stream with how it ended, `certificate_requested` and `certificate_issued` when the server gets its own certificate, warnings such as `app_lookup_failed`, `app_lookups_limited`, `app_limits_invalid`, `certificate_check_unanswered`, `certificate_request_failed`, `certificate_reload_failed` or `loop_lagging`, the error `certificate_not_kept`, and `auth_failed` for a `/stats` or `/metrics` request without the right key, or a `/healthz` request with wrong credentials. `LOG_LEVEL=debug` adds stream creation, subscribers and publish answers. Tokens, secrets and stream contents are never logged.

**Capacity.** Each connection takes a file descriptor: the server raises its own limit to the system's hard limit, so raise that one for many connections (`LimitNOFILE` in systemd, `--ulimit nofile` in Docker). Stream contents take memory until each stream ends: unless `MAX_TOTAL_BYTES` says otherwise, the server uses up to half of its container's memory limit, or of the machine's, and refuses new streams with `503` from 90% of it rather than risk running out. It also refuses new streams while it falls behind, so the running ones keep their pace: once it takes more than `MAX_LOOP_LAG_MS` (200 ms by default) on average, over a second, to come back to each connection, which is about how long tokens then wait in it. A connection with no request in flight is closed 30 to 60 seconds after its last request ended, and an HTTP/1.1 connection that carried anything but publishes closes after its answer.

A systemd unit, for example, running as a user `iq-stream`. `StateDirectory` gives that user `/var/lib/iq-stream`, where a server with `ACME_DOMAIN` keeps its certificate; with certificate files instead, the user must be able to read them:

```ini
[Unit]
Description=Neuron IQ Streaming Server
After=network-online.target

[Service]
ExecStart=/usr/local/bin/iq-stream
EnvironmentFile=/etc/iq-stream.env
ExecReload=/bin/kill -HUP $MAINPID
TimeoutStopSec=35
LimitNOFILE=1048576
User=iq-stream
StateDirectory=iq-stream
AmbientCapabilities=CAP_NET_BIND_SERVICE
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

## Run several servers

A server keeps its streams in its own memory, so a stream's publish and its subscribers must reach the same server. iq-stream Enterprise runs several servers as one: see [iq-stream.dev](https://iq-stream.dev). Servers of this free edition behind one name take their certificate from [files](#https-in-the-server): Let's Encrypt's check for `ACME_DOMAIN` could reach a server that did not ask for it. Enterprise's servers share what `ACME_DOMAIN` keeps, so whichever gets the check answers it.

## Docker

Each release publishes the server's image for `linux/amd64` and `linux/arm64` to the GitHub Container Registry, as `ghcr.io/iq-stream/iq-stream`:

```bash
docker run -d --name iq-stream --restart unless-stopped --env-file .env -p 8080:8080 ghcr.io/iq-stream/iq-stream:latest
```

| Tag | Points to |
| --- | --- |
| `X.Y.Z` | Exactly that release |
| `X.Y` | The newest `X.Y.*` patch release |
| `X` | The newest `X.*` release |
| `latest` | The newest release, pre-releases excluded |

Pin `X.Y` to get patch releases on your next pull, or `X.Y.Z` to change versions only on purpose.

The image is built from the [`Dockerfile`](Dockerfile): the server's binary on Google's [distroless](https://github.com/GoogleContainerTools/distroless) image of Debian 13, which holds glibc, the CA certificates and a few libraries the server does not load, but not even a shell. The server runs as its non-root user, uid 65532. To build it yourself:

```bash
docker build -t iq-stream .
docker run -d --name iq-stream --restart unless-stopped --env-file .env -p 8080:8080 iq-stream
```

- **Stop with a grace period:** `docker stop -t 35 iq-stream` (in Compose, `stop_grace_period: 35s`). On `SIGTERM` the server drains for up to `SHUTDOWN_GRACE_MS` (30 s); Docker's default of 10 s would cut running streams.
- **Environment file:** Docker reads `--env-file` itself and takes everything after `=` literally, quotes included, so write the values there without quotes.
- **HTTPS with a certificate from Let's Encrypt:** with `ACME_DOMAIN`, [the server gets its certificate itself](#https-in-the-server) and keeps it in `/var/lib/iq-stream`. Mount a volume there, or every new container would request a new certificate, and Let's Encrypt issues the same one at most 5 times a week. Publish port 443 to the server's port:

  ```bash
  docker run -d --name iq-stream --restart unless-stopped --env-file .env \
    -e ACME_DOMAIN=stream.example.com -e HTTP2=1 \
    -v iq-stream-certificates:/var/lib/iq-stream -p 443:8080 ghcr.io/iq-stream/iq-stream:1
  ```

  A new named volume belongs to the server's user. A folder of the host mounted there instead must belong to uid 65532 (`chown 65532 <folder>`). The same in Compose, as a whole file, with `APP_SECRET` taken from the shell or from a `.env` file next to it:

  ```yaml
  services:
    iq-stream:
      image: ghcr.io/iq-stream/iq-stream:1
      restart: unless-stopped
      stop_grace_period: 35s
      ports: ["443:8080"]
      environment:
        ACME_DOMAIN: stream.example.com
        HTTP2: 1
        APP_KEY: my-app
        APP_SECRET: ${APP_SECRET}
      volumes:
        - certificates:/var/lib/iq-stream

  volumes:
    certificates:
  ```

- **Mounted files,** such as the certificate and key for [HTTPS in the server](#https-in-the-server), must be readable by uid 65532. Mount the directory that holds them, not the files: a file mounted on its own stays as it was when a renewal replaces it. For Let's Encrypt, whose `live/` links into `archive/`, mount `/etc/letsencrypt` whole (`-v /etc/letsencrypt:/etc/letsencrypt:ro`). `docker kill -s HUP iq-stream` makes the server read them again at once.
- **Memory and CPUs:** give the container a memory limit (`--memory`): the server sizes the memory of its streams from it, and without one it assumes the whole machine (see **Capacity** in [Operate it](#operate-it)). It runs one worker thread per CPU of the container's limit (`--cpus`), or as many as `WORKERS` says (see [Worker threads](#worker-threads)).

### Verifying the image

Each release is signed, and carries an SBOM (SPDX) and a SLSA provenance record for every platform. Check the signature with [cosign](https://github.com/sigstore/cosign) against `cosign.pub`, at the root of this repository:

```bash
cosign verify --key cosign.pub ghcr.io/iq-stream/iq-stream:latest
```

Each platform's image is signed too, so a single-platform copy verifies the same way. On a network without access to Sigstore's public transparency log, add `--insecure-ignore-tlog=true`. The signature is still checked against the key; only the log lookup is skipped.

The SBOM lists the crates the server is built from, with their versions, and the packages of the Debian base. Read it, or the provenance, with Docker:

```bash
docker buildx imagetools inspect ghcr.io/iq-stream/iq-stream:latest --format '{{ json (index .SBOM "linux/amd64").SPDX }}' > iq-stream.spdx.json
docker buildx imagetools inspect ghcr.io/iq-stream/iq-stream:latest --format '{{ json (index .Provenance "linux/amd64").SLSA }}'
```

To mirror the image into another registry, use [oras](https://oras.land): unlike `docker pull` and `docker push`, it copies the signatures, SBOM and provenance along with the image. The copy keeps the same digest, so it verifies with the same command:

```bash
oras cp -r ghcr.io/iq-stream/iq-stream:latest registry.example.com/iq-stream:latest
```

For an air-gapped network, copy the image into a folder, carry the folder across, and push it from there:

```bash
oras cp -r ghcr.io/iq-stream/iq-stream:latest --to-oci-layout iq-stream:latest
```

```bash
oras cp -r --from-oci-layout iq-stream:latest registry.internal/iq-stream:latest
```

## Configuration reference

[.env.example](.env.example) lists every variable. The server also reads `.env` from its working directory, when there is one, with [dotenvy](https://crates.io/crates/dotenvy); a variable already set in the environment wins over the file. Quote a value with spaces or quotes, or the server refuses to start, and single-quote one with `$` or `\`: in double quotes or none, `$` refers to another variable and `\` starts an escape. A `.env` the server cannot read or parse stops it, with a message that never quotes the line, since it may hold a secret.

### Server

| Variable | Default | Meaning |
| --- | --- | --- |
| `HOST` | `0.0.0.0` | Address to listen on |
| `PORT` | `8080` | Port to listen on |
| `WORKERS` | CPU count | Worker threads |
| `ACME_DOMAIN` | none | The server gets the certificate of this domain from Let's Encrypt and renews it: with it, HTTPS only |
| `ACME_DIR` | `/var/lib/iq-stream` | Folder where the server keeps the certificate of `ACME_DOMAIN` and its account at the authority |
| `ACME_CA` | Let's Encrypt | URL of the ACME directory of another authority, such as Let's Encrypt's staging |
| `TLS_CERT_FILE`, `TLS_KEY_FILE` | none | Certificate chain and key, in place of `ACME_DOMAIN`: with both, HTTPS only |
| `PLAIN_PORT` | none | With HTTPS in the server, a second port that answers plain HTTP, for backends on a private network |
| `HTTP2` | `0` | `1` adds HTTP/2 |
| `FLUSH_INTERVAL_MS` | `0` | How long a browser's chunks may wait for more, to leave together |
| `COMPRESSION` | `1` | `0` sends events as plain text, even to the clients that accept gzip |
| `CORS_ALLOWED_ORIGINS` | `*` | Comma-separated origins allowed to subscribe from a browser, or `*` alone for every origin |
| `LOG_LEVEL` | `info` | `error`, `warn`, `info`, `debug` or `trace` |
| `SHUTDOWN_GRACE_MS` | `30000` | How long running streams get to finish on shutdown |
| `STATS_KEY` | none | The operator's key to `GET /stats` and `GET /metrics`, sent as `Authorization: Bearer`: at least 32 printable ASCII characters, without spaces. Unset, neither route exists. See [docs/stats.md](docs/stats.md) |

### Apps

| Variable | Default | Meaning |
| --- | --- | --- |
| `APP_KEY`, `APP_SECRET` | none | The app of the environment |
| `APPS_REPOSITORY` | none | `redis` or `database` |
| `APPS_REDIS_URL` | `redis://localhost:6379` | `redis[s]://[[user]:password@]host[:port][/db]` |
| `APPS_REDIS_PREFIX` | `iq:app:` | Prefix of each app's key |
| `APPS_REDIS_HASH` | none | One hash holding every app instead |
| `APPS_REDIS_LIMITS_PREFIX` | none | Prefix of each app's limits hash |
| `APPS_DATABASE_URL` | none | `postgres://…` or `mysql://…` |
| `APPS_DATABASE_QUERY` | `SELECT app_secret, app_key FROM iq_apps WHERE app_key = $1` | `?` in place of `$1` on MySQL |
| `APPS_CACHE_TTL_MS` | `60000` | How long an answer is cached; `0` asks the store every time, four requests at a time |
| `APPS_CACHE_STALE_MS` | `300000` | How much longer a known app's answer serves while refreshed, or while the store fails |
| `APPS_UNKNOWN_KEY_LOOKUPS_PER_S` | `100` | Lookups per second of app keys the store has not confirmed, in bursts of ten seconds' worth; `0` lifts the limit |
| `MAX_TOKEN_TTL_S` | `3600` | Furthest token expiry accepted |

### Streams

| Variable | Default | Meaning |
| --- | --- | --- |
| `RETRY_MS` | `2000` | How long a browser waits before reconnecting |
| `HEARTBEAT_INTERVAL_MS` | `15000` | How often a quiet connection gets a comment, so nothing on its way closes it for being idle |
| `RETENTION_MS` | `60000` | How long a stream that ended is remembered, to answer late reconnects |
| `SEND_TIMEOUT_MS` | `60000` | How long a browser may take none of the events waiting for it before it is let go (its connection is closed, or over HTTP/2 its stream, which is reset once the client reads again), and how long an HTTP/2 connection may leave a ping unanswered (at least 20 seconds) |

### Limits

The first group holds for the whole server; the second is the default of every app, which its store can change.

| Variable | Default | Meaning |
| --- | --- | --- |
| `MAX_STREAMS` | none | Streams at once; `0` lifts the limit |
| `MAX_TOTAL_BYTES` | half the memory limit | Memory of every stream's contents |
| `MAX_LOOP_LAG_MS` | `200` | How late the server may run, on average over a second, before refusing new streams |
| `MAX_STREAMS_PER_APP` | none | Streams of one app at once; `0` lifts the limit |
| `MAX_BYTES_PER_APP` | `MAX_TOTAL_BYTES` | Memory of one app's streams |
| `MAX_STREAM_SUBSCRIBERS_PER_APP` | none | Browsers following one app's streams together |
| `MAX_STREAM_BYTES` | `10485760` | Memory of one stream, which takes at least 4 KiB once it has a frame |
| `MAX_SUBSCRIBERS_PER_STREAM` | `10` | Browsers following one stream |
| `MAX_FRAME_BYTES` | `65536` | Longest line a backend may publish |
| `MAX_STREAM_DURATION_MS` | `3600000` | Longest a stream may run |
| `PENDING_TIMEOUT_MS` | `30000` | How long a stream waits for its backend once a browser follows it |
| `STREAM_IDLE_TIMEOUT_MS` | `120000` | How long a stream may go without its backend |
| `PUBLISH_READ_TIMEOUT_MS` | `60000` | How long a publish may send nothing (an empty line counts) before it is answered `408` |

## Learn more

[docs/transport-protocol.md](docs/transport-protocol.md) defines what publishers and subscribers send and receive, [docs/delivery-guarantees.md](docs/delivery-guarantees.md) what a subscriber can rely on, [docs/architecture.md](docs/architecture.md) how the server works inside, with the details of each request, and [docs/stats.md](docs/stats.md) what `/healthz`, `/stats` and `/metrics` report. `cargo test` runs the tests, and [CONTRIBUTING.md](CONTRIBUTING.md) sets the terms for contributions and explains how to release.

## License

IQ is licensed under the [Business Source License 1.1](LICENSE).
