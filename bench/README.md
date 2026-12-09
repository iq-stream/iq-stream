# Benchmarks

IQ-Stream does one job: relaying an LLM app's events from its backend to browsers. This benchmark checks whether that focus pays off against the best-known general-purpose real-time servers, [Mercure](https://mercure.rocks), [Laravel Reverb](https://reverb.laravel.com) and [Soketi](https://soketi.app), on that job alone, with Mercure run twice: without history, and with the history that lets a reconnecting browser catch up, as IQ does. It streams simulated agent runs, as [AG-UI](https://docs.ag-ui.com/concepts/events) events, through each server, and reports the events per second delivered, the CPU and memory the server used to deliver them, the latency each event saw, and what browsers missed when their connection dropped.

## Results

Measured on AWS (eu-central-1), on Graviton4 instances, each server alone on one of two VM types: a `c8g.medium` (1 vCPU, 2 GiB) and a `c8g.large` (2 vCPUs, 4 GiB). The load generator ran on a VM of its own in the same zone, a `c8g.4xlarge` (16 vCPUs) or larger, and never used half of its CPU. Each server ran as it does in production, which is not the same for all of them, and IQ also as it runs without a proxy:

| Server | HTTPS | Browsers | Backends |
| --- | --- | --- | --- |
| IQ, this repository's server | none: plain HTTP/1.1, as behind a reverse proxy, with `FLUSH_INTERVAL_MS=50` | HTTP/1.1 | HTTP/1.1 |
| IQ with HTTPS, on one vCPU | the server itself (`TLS_CERT_FILE`, `HTTP2=1`), as without a proxy, with `FLUSH_INTERVAL_MS=50` | HTTP/2 | HTTP/1.1 |
| Mercure, with and without history | the server itself: Mercure is built on Caddy | HTTP/2 | HTTP/1.1 |
| Laravel Reverb, Soketi | nginx 1.29 in front, as their documentation deploys them; nginx's CPU and memory count as theirs | WebSocket over HTTP/1.1 | HTTP/1.1 |

**IQ's main figures leave out TLS, which the others paid for**: Mercure itself, and Reverb and Soketi through nginx. IQ with HTTPS, answering TLS and HTTP/2 itself, was measured on one vCPU, where it gives the like-for-like comparison. On two vCPUs, the comparison below still favours IQ by the cost of TLS.

On one vCPU, every server ran as one process. On two, IQ ran its one process with two worker threads, Mercure its one process on both CPUs, and Reverb and Soketi a process per CPU with Redis between them (see [Fairness](#fairness)). IQ had a memory limit of 1,200 MiB on the `c8g.medium` and 3,640 MiB on the `c8g.large`; Mercure, Reverb and Soketi had 1,804 MiB and 3,640 MiB.

IQ's levels come from raising the load until it fell behind: a level holds when at least 99% of the events arrive and the p99 latency stays under 250 ms. On one vCPU, each level ran once for 30 seconds, in steps of 250 runs; on two, each ran twice for 60 seconds, in steps of 100, and held at both repeats. The others ran once at each of the benchmark's levels, 100, 300 and 1,000 concurrent runs per vCPU.

| Server | One vCPU: holds | One vCPU: most delivered | Two vCPUs: holds | Two vCPUs: most delivered |
| --- | ---: | ---: | ---: | ---: |
| **IQ** | **2,500 runs** | **161,917 events/s** | **4,100 runs** | **220,744 events/s** |
| **IQ with HTTPS** | **2,000 runs** | **94,947 events/s** | not measured | not measured |
| Mercure | 100 runs | 6,976 events/s | 200 runs | 12,852 events/s |
| Soketi + nginx | 100 runs | 4,505 events/s | under 200 runs | 6,547 events/s |
| Laravel Reverb + nginx | under 100 runs | 1,910 events/s | under 200 runs | 3,381 events/s |
| Mercure with history (Bolt) | under 100 runs | 463 events/s | under 200 runs | 459 events/s |

For the others, holds is the highest of the benchmark's levels at which they delivered at least 99% with a p99 latency under 250 ms: their limit lies between it and the next level, where they delivered 55% at most. Their most delivered is what they managed while overloaded, with events arriving seconds late, so it is more than they can serve on time.

Without TLS, IQ delivers at most 17 to 23 times as many events per second as Mercure, the fastest of the others, 34 to 36 times as many as Soketi, 65 to 85 times as many as Reverb, and 350 to 480 times as many as Mercure with history. At its limit, each event costs IQ 9 µs of CPU on one vCPU and 11 µs on two. That compares with 135 to 151 µs for Mercure, 212 to 314 µs for Soketi with nginx, and 501 to 597 µs for Reverb with nginx, each with TLS. IQ also resumes browsers: none of the 791 that reconnected at 2,500 runs on one vCPU missed an event, nor any of the 4,801 at 4,100 runs on two. Each browser that reconnected to Mercure or Soketi, which keep nothing, lost about 51 of its run's 429 events.

With HTTPS on both sides, on one vCPU, IQ holds 2,000 runs, 20 times as many as Mercure, delivering 85,171 events/s. Its ramp stopped at the first level that fell behind, 2,250 runs, so its most delivered is that level's, 94,947 events/s: 14 times Mercure's most. TLS and HTTP/2 cost IQ a fifth of the runs it holds without them, 2,000 against 2,500. At its limit, each event costs it 11 µs of CPU, against 9 µs without TLS and 135 to 151 µs for Mercure. None of the browsers that reconnected at 2,000 runs missed an event.

IQ's figures come from December 2026, with this load generator and workload. On one vCPU it was a build that reads each publish in bulk, as this repository's server does. On two vCPUs it was a slightly earlier build, whose publishes hyper read one chunk per pass of the runtime (see [docs/architecture.md](../docs/architecture.md)). That made it fall behind sooner on one vCPU, 2,300 runs against 2,500 by this rule, so this repository's server likely holds more on two vCPUs than the table shows. IQ with HTTPS was a build of the next day, which also reads each publish in bulk, with an ECDSA P-256 certificate and its issuer's, as Let's Encrypt issues them. The others' figures come from November 2026, measured alongside an earlier IQ whose figures no longer apply.

In the tables below, Delivered is the share of the offered events that reached the browsers; below 99%, the server fell behind. Events/s is what reached them. CPU is the server's CPU time, nginx's included, as a share of one vCPU, and CPU per event that time divided by the events delivered. Memory per run is the peak memory beyond what the server used idle, divided by the concurrent runs. p99 latency runs from the moment an event was due to the moment the browser received it. Missed is the share of the offered events that browsers which reconnected never received, left out (–) for a server that delivered under 90%, whose backlog then blurs it.

### One vCPU

On a `c8g.medium`. IQ, which holds 2,500 concurrent runs on one vCPU, and 2,000 with HTTPS, was not run at these levels.

| Concurrent runs | Server | Delivered | Events/s | CPU | CPU per event | Peak memory | Memory per run | p99 latency | Missed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 (4,273 events/s) | Mercure | 99.8% | 4,208 | 57% | 136 µs | 79 MiB | 685 KiB | 43 ms | 1.3% |
|  | Mercure with history (Bolt) | 11% | 454 | 13% | 284 µs | 59 MiB | 487 KiB | 57.8 s | – |
|  | Laravel Reverb + nginx | 45% | 1,910 | 96% | 501 µs | 111 MiB | 177 KiB | 12.1 s | – |
|  | Soketi + nginx | 100% | 4,218 | 92% | 218 µs | 110 MiB | 352 KiB | 73 ms | 1.4% |
| 300 (12,819 events/s) | Mercure | 55% | 6,976 | 94% | 135 µs | 139 MiB | 439 KiB | 8.3 s | – |
|  | Mercure with history (Bolt) | 3.6% | 460 | 13% | 291 µs | 87 MiB | 257 KiB | 63.8 s | – |
|  | Laravel Reverb + nginx | 15% | 1,896 | 96% | 505 µs | 130 MiB | 157 KiB | 53.4 s | – |
|  | Soketi + nginx | 35% | 4,505 | 96% | 212 µs | 137 MiB | 221 KiB | 18.0 s | – |
| 1,000 (42,729 events/s) | Mercure | 16% | 6,775 | 95% | 140 µs | 293 MiB | 289 KiB | 51.3 s | – |
|  | Mercure with history (Bolt) | 1.1% | 463 | 14% | 296 µs | 254 MiB | 248 KiB | 65.1 s | – |
|  | Laravel Reverb + nginx | 4.3% | 1,836 | 96% | 523 µs | 231 MiB | 151 KiB | 57.8 s | – |
|  | Soketi + nginx | 9.8% | 4,210 | 96% | 227 µs | 246 MiB | 161 KiB | 58.9 s | – |

Mercure and Soketi keep up at 100 concurrent runs, at 136 and 218 µs of CPU per event, and neither does at 300: Mercure peaks at 6,976 events/s, and Soketi at 4,505. In front of Soketi, nginx takes 41 to 43% of the CPU, and 28% in front of Reverb. Reverb with nginx delivers 45% at 100, 1,910 events/s at most, at about 500 µs per event; at 1,000, it let 1,115 publishes time out and dropped 20 subscribes. Mercure with history never passes 463 events/s, with its CPU at 13 to 14%: it commits every update to its database file before relaying it, and on the VM's network disk that, not the CPU, sets its pace.

### Two vCPUs

On a `c8g.large`. IQ, which holds 4,100 concurrent runs on two vCPUs, was not run at these levels.

| Concurrent runs | Server | Delivered | Events/s | CPU | CPU per event | Peak memory | Memory per run | p99 latency | Missed |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 200 (8,546 events/s) | Mercure | 99.8% | 8,443 | 126% | 149 µs | 125 MiB | 581 KiB | 21 ms | 1.0% |
|  | Mercure with history (Bolt) | 5.3% | 453 | 15% | 322 µs | 72 MiB | 308 KiB | 61.3 s | – |
|  | Laravel Reverb, scaled out + nginx | 40% | 3,381 | 192% | 569 µs | 203 MiB | 174 KiB | 15.0 s | – |
|  | Soketi, scaled out + nginx | 77% | 6,519 | 193% | 296 µs | 272 MiB | 647 KiB | 3.3 s | – |
| 600 (25,637 events/s) | Mercure | 50% | 12,852 | 190% | 148 µs | 254 MiB | 412 KiB | 10.1 s | – |
|  | Mercure with history (Bolt) | 1.8% | 459 | 15% | 322 µs | 157 MiB | 248 KiB | 65.1 s | – |
|  | Laravel Reverb, scaled out + nginx | 13% | 3,325 | 194% | 582 µs | 260 MiB | 157 KiB | 55.5 s | – |
|  | Soketi, scaled out + nginx | 26% | 6,547 | 193% | 295 µs | 329 MiB | 283 KiB | 28.3 s | – |
| 2,000 (85,458 events/s) | Mercure | 15% | 12,781 | 194% | 151 µs | 558 MiB | 280 KiB | 52.3 s | – |
|  | Mercure with history (Bolt) | 0.5% | 454 | 16% | 361 µs | 494 MiB | 247 KiB | 65.1 s | – |
|  | Laravel Reverb, scaled out + nginx | 3.8% | 3,257 | 195% | 597 µs | 476 MiB | 157 KiB | 61.3 s | – |
|  | Soketi, scaled out + nginx | 7.2% | 6,161 | 194% | 314 µs | 504 MiB | 184 KiB | 60.1 s | – |

Only Mercure keeps up at 200 concurrent runs, and it peaks at 12,852 events/s, 1.8 times its best on one vCPU. Scaled out, Soketi delivers 6,547 events/s at most, 1.5 times its best on one process, and Reverb 3,381, 1.8 times, and each event costs them more than on one process: 295 to 314 µs for Soketi, against 212 to 227, and 569 to 597 µs for Reverb, against 501 to 523. That is the hop through Redis, which hands every event to every process. At 2,000, scaled-out Reverb let 1,301 publishes time out. Mercure with history stays at about 455 events/s, as on one vCPU.

## Running it

You need Docker and at least 2 CPUs available to it (4 or more is better: the server gets 1, the load generator the rest). Nothing else: `bench/run.sh` runs the benchmark in a container of its own, with the Docker CLI and Compose.

`bench/run.sh` runs every server on one machine, in Docker, over plain HTTP: it compares them quickly on any machine, without TLS. The [Results](#results) come from the same load generator and workload, with each server on a VM of its own and set up as described there. There, Mercure's browsers, and IQ's with HTTPS, subscribed over HTTP/2, through an addition to the load generator that is not part of `bench/`; IQ's without TLS subscribed over HTTP/1.1, as here.

```bash
bench/run.sh            # one CPU: 100, 300 and 1,000 concurrent runs on every server, then 2,000 on IQ alone, about 12 minutes
bench/run.sh --cpus 2   # two CPUs: IQ on two worker threads against the others at 200, 600 and 2,000, then alone at 4,000, about 12 minutes
bench/run.sh --quick    # 200 concurrent runs on every server, about 4 minutes
bench/run.sh --servers iq,mercure --streams 2000 --cpus 4
bench/run.sh --help     # every option
```

With `--cpus 2` or more, IQ runs a worker thread per CPU, the default load grows with the CPUs, 100, 300 and 1,000 concurrent runs per CPU, and Reverb and Soketi run scaled out, as `reverb-scaled` and `soketi-scaled`, unless `--servers` names others.

The default levels end with one that IQ runs alone, 2,000 concurrent runs per CPU: the other servers fall behind well before it, so measuring them there would only add minutes. `--iq-streams` sets the levels IQ runs alone, for example `--iq-streams 2000,3000`, and `--iq-streams ''` leaves them out. Levels chosen with `--streams`, and `--quick`, come with none unless `--iq-streams` gives some.

The first run pulls the images and builds the runner, Reverb and IQ images, which takes a few minutes more.

IQ's image is built again before every run, from the working tree, so a run always measures the code as it is ([`servers/iq/Dockerfile`](servers/iq/Dockerfile)). After a change, the release build takes a few minutes and a few GiB of Docker's memory; with nothing changed, Docker's cache makes it instant. IQ batches each subscriber's events for 50 ms, with `FLUSH_INTERVAL_MS=50` (the server's default, 0, sends each event at once); `IQ_FLUSH_INTERVAL_MS` sets another interval, and `0` goes back to that default.

Each run prints one table per load level, then a note per server comparing its CPU and memory with IQ's. The raw numbers of every run are saved in `bench/results/`, which git ignores, with the machine's CPU model, its cores, and the CPUs the server and the load generator had.

### The machine

The load generator plays every backend and every browser, which takes somewhat more CPU per event than IQ takes to relay it: give it at least twice the server's cores. On a machine with SMT (hyper-threading), each of the server's CPUs is one hyper-thread of a core of its own, and the core's other hyper-thread is left idle. Each server CPU is then a whole core, as on a machine without SMT, and the load generator, on the remaining cores, never shares one with the server. Such a machine needs a core per server CPU besides the load generator's: with 6 cores, 12 hyper-threads, it runs both modes. Where there are too few cores, the report says what the server shared. Docker Desktop on Windows has the CPUs of WSL 2, set by `processors` in `%UserProfile%\.wslconfig`.

## The workload

What a server does for an LLM app is unlike chat messages or notifications: an agent run streams a few hundred small JSON events to a browser, a few dozen milliseconds apart and unevenly, with pauses while a tool runs and the odd large event, and runs start and end all the time. The benchmark reproduces that, in [AG-UI](https://docs.ag-ui.com/concepts/events), the event protocol browser clients of LLM apps read, and nothing else.

One **run** is one agent run, as AG-UI events ([`loadgen/agui.js`](loadgen/agui.js)):

| Events | |
| --- | --- |
| `RUN_STARTED` | |
| `TEXT_MESSAGE_START`, `TEXT_MESSAGE_CONTENT` × 100, `TEXT_MESSAGE_END` | the model answers a quarter of its text, then calls a tool |
| `TOOL_CALL_START`, `TOOL_CALL_ARGS` × 20, `TOOL_CALL_END` | the call's JSON arguments, streamed as the model writes them |
| … 1.5 s … | the tool runs, and the stream is idle |
| `TOOL_CALL_RESULT` | the tool's result: 8 KB of JSON search results, the largest event of the run |
| `TEXT_MESSAGE_START`, `TEXT_MESSAGE_CONTENT` × 300, `TEXT_MESSAGE_END` | the rest of the answer |
| `RUN_FINISHED` | |

That is 429 events over about 10 seconds. A text delta is one word, so most events are JSON objects of about 120 bytes, each carrying its due time as its AG-UI `timestamp`, from which the browser measures latency. Events come as a model streams them, unevenly: each gap is random, from none to twice 1 / `--rate`, so some arrive back to back and others after a pause. Every server relays each event's JSON as its data, unnamed where the protocol allows, as AG-UI clients read it; the Pusher protocol needs a name, so Reverb and Soketi broadcast every event as `ag-ui`.

The browser subscribes first; then the backend relays the run's events as they are due, and ends the stream. Each simulated chat runs one after another, so the number of concurrent runs stays constant while streams keep starting and ending. Starts are spread over one run's length, and measuring begins only after it, so the runs are at every point of their course, tool pauses included, as in steady traffic.

**Reconnects.** In 10% of runs, the browser's connection drops once, in the first half of the second message, and comes back a second later, as `EventSource` does after a network blip, with the id of the last event it received; a Pusher tab opens a new WebSocket and joins the channel again. IQ and Mercure with history resume the browser where it left off. Mercure without history, Reverb and Soketi keep nothing, so it misses what was sent while it was away. Events a browser catches up on count as delivered, without a latency, which would only measure the gap; events it never gets count as missed, in a column of their own, since they say what a server keeps, not how fast it is.

| Setting | Default | Why |
| --- | --- | --- |
| `--rate` | 50 events/s | The streaming speed of today's frontier models, 40 to 100 tokens/s, one event per token |
| `--tokens` | 400 | A medium answer: with the tool call and the run's other events, 429 events over about 10 seconds |
| `--tool-ms` | 1500 | An agent's tool call, a web search: the run sends nothing meanwhile |
| `--tool-result-bytes` | 8192 | A tool result, the largest event a run sends, under the Pusher protocol's 10 KB per event |
| `--reconnects` | 10% | Mobile networks and laptops waking up: one dropped connection in every ten runs |
| `--subscribers` | 1 | One browser tab per run |
| `--streams` | 100, 300, 1000 per CPU | From a busy app to the limit of one CPU, times the server's CPUs |
| `--iq-streams` | 2000 per CPU | Twice the last of those, on IQ alone: the other servers fall behind long before it |

Each server is used the way its own documentation and ecosystem use it, so the comparison includes the cost of each design:

| Server | The browser | The backend |
| --- | --- | --- |
| IQ | `EventSource` on the run's stream, resuming with `Last-Event-ID` | One chunked `POST` for the whole run, one NDJSON line per event |
| Mercure, Mercure Bolt | `EventSource` on the run's topic, resuming with `Last-Event-ID` | One `POST` to the hub per event, over a kept-alive connection |
| Reverb, Soketi | One WebSocket per tab, joining the run's private channel | One signed request to the Pusher HTTP API per event, which is what Laravel's `broadcast()` does |

Every server checks that a subscriber may read the stream it asks for, as per-user runs require: IQ with its stream tokens, Mercure with private updates and a subscriber token granting only that topic, Reverb and Soketi with private channels.

Reverb's HTTP API answers in HTTP/1.0 and closes the connection after each request, and Soketi's answers with `Connection: close`. A backend that publishes an event per request therefore opens one TCP connection per event with them, whatever its HTTP client. The benchmark does the same, since that is part of what they cost.

The load generator looks up each server's address once, as an app's HTTP client and the browser cache their lookups. A lookup per connection would queue a query to Docker's DNS, through Node's pool of four threads, in front of every connection, and at a few hundred connections a second that queue, not the server, would set the pace.

## What is measured

| Column | Meaning |
| --- | --- |
| Events/s | AG-UI events that reached subscribers during the measured window, per second, those caught up after a reconnect included |
| Of offered | That number as a share of what the publishers were asked to send. Below 99%, counting the events missed on reconnect, the server fell behind |
| CPU | The server container's CPU time during the window, as a percentage of one CPU |
| CPU/event | That CPU time divided by the events delivered: the server's efficiency, comparable across load levels |
| Mem peak | The highest memory seen during the window, sampled every 500 ms |
| Mem/run | The peak minus the memory after start-up, before any load, per concurrent run: what each run in flight costs the server |
| p50, p99 | From the moment an event was due (when the model produced it) to the moment the subscriber received it, events caught up after a reconnect aside |
| Missed | Events that reconnecting browsers never received, as a share of the offered ones: what a server without history loses |
| Errors | Events lost by browsers that never disconnected, failed subscribes and publishes, and runs whose end did not arrive within 10 seconds |

CPU and memory come from the container's cgroup counters, read through the Docker Engine API: CPU time as a running total at both ends of the window, so its average is exact, and memory without reclaimable page cache, like `docker stats`. They cover every process in the container, Redis included for the scaled-out servers.

Latency is measured from the event's due time, not from when the publisher managed to send it. A server that holds up its publishers, because each event waits for the previous request's answer, therefore shows that delay in its latency instead of hiding it.

## Fairness

**One server at a time, on the same resources.** Each run starts a fresh container, pinned to the same CPUs (`--cpus`, 1 by default) and with the same memory limit (`--memory`, 2g). The load generator runs on the other CPUs, inside the same Docker network: on Docker Desktop this keeps traffic inside its Linux VM, away from the slow port forwarding. If the load generator comes close to its CPU limit, the report says so, since it could then be what limits the server. For the [Results](#results) on AWS, each server had a VM of its own, of the same type and with the same memory limit, and the load generator another.

**Each competitor in its fastest setup, and Mercure also doing IQ's job.** `mercure` uses the in-memory `local` transport, Mercure's fastest: it relays each update and forgets it, so a browser that reconnects gets nothing it missed. `mercure-bolt` keeps Mercure's default transport, Bolt, which also writes every update to a database file, so a reconnecting browser gets what it missed, as with IQ. Bolt commits every update to that file before relaying it, so its numbers depend on the disk as much as on the CPU: in the results above it never passed 463 events/s, with its CPU never above 16%. Reverb runs in a fresh Laravel app with the `ext-uv` event loop its docs require past 1,024 connections, OPcache with JIT, and production settings. Soketi runs its official image as configured by default. IQ runs the working tree's code, built in release mode in its own image ([`servers/iq/Dockerfile`](servers/iq/Dockerfile)), with its default settings but `FLUSH_INTERVAL_MS=50`. It is one process, whose Tokio runtime has a worker thread per CPU it is given. Every thread serves every stream, so an answer's backend and browsers meet in the same memory whichever threads their connections land on, and no connection is handed between processes.

**Reverb and Soketi scaled out, on more than one CPU.** Each runs one event loop per process, and their documentation scales them out with several processes behind a load balancer, which relay events to one another through Redis: `REVERB_SCALING_ENABLED` for Reverb, the Redis adapter for Soketi. `reverb-scaled` and `soketi-scaled` do that on the server's CPUs, in one container: a process per CPU, Redis on localhost with persistence off, and every process listening on the same port with `SO_REUSEPORT`, so that the kernel spreads connections across them. That is the cheapest load balancer there is, with no proxy copying their frames. The container's CPU and memory include Redis. An event goes to whichever process took the backend's request, which publishes it to Redis, and the process that holds the browser's socket delivers it: one Redis `PUBLISH` per event, as counted during a run. Reverb's image has Redis 8, from Alpine; Soketi's has Redis 6.0, the newest its Debian 11 base offers.

**What the numbers do not say.**

- One CPU measures efficiency per core. With `--cpus 2` or more, IQ and Mercure use every core from one server, while Reverb and Soketi need Redis between their processes, and their numbers include it.
- IQ keeps each running run's events in memory, so a browser that reconnects resumes where it left off, and Mem/run includes them; `mercure-bolt` keeps its history on disk, and the others keep nothing, which their Missed column shows.
- Node.js (Soketi's runtime) and Go (Mercure's) grow their heaps lazily, so peak memory partly depends on when the garbage collector ran. Rust (IQ's language) and PHP (Reverb's) free memory as soon as nothing refers to it, so their peaks follow the load more closely.
- In the [Results](#results), Reverb's and Soketi's numbers include nginx in front of them for HTTPS, as their documentation deploys them, and Mercure answers HTTPS itself. IQ's have no TLS at all, as behind a reverse proxy, but for IQ with HTTPS, which answers HTTPS itself, as Mercure does.
- IQ with HTTPS opened new TLS connections for every run, each with a full handshake, where browsers reuse theirs. Its TLS, rustls with the `ring` provider, has no post-quantum key exchange, so those handshakes used X25519.
- On AWS, IQ's levels come from runs of its own at a finer step, a month after the others' single runs at each of the benchmark's levels. All ran on VMs of the same types with the same load generator.
- Absolute numbers depend on the CPU; compare servers within one run, on one machine. Linux gives the most stable numbers.

## Layout

```
run.sh               runs run.js in the runner image, so the benchmark needs Docker alone
runner/              the runner image: Node.js and the Docker CLI with Compose
run.js               the command: starts each server, samples its CPU and memory, runs the load, prints the tables
compose.yaml         the servers and the load generator, with CPU pinning and memory limits
lib/                 Docker helpers (compose, Engine API stats) and table formatting
loadgen/main.js      the load generator: spreads the runs over worker threads, merges their results
loadgen/agui.js      one agent run as AG-UI events: their order, sizes and timing
loadgen/generation.js  one run from subscribe to end, reconnects, and the latency histogram
loadgen/targets/     one adapter per protocol: iq.js, mercure.js, pusher.js (Reverb and Soketi, scaled out or not)
servers/reverb/      the Reverb images: a fresh Laravel app with laravel/reverb, ext-uv and OPcache JIT, and it scaled out
servers/soketi/      the scaled-out Soketi image: Soketi's own, with Redis and a process per CPU
servers/iq/          the IQ image: this repository's server, built from the working tree in release mode
```

The load generator has no dependencies. It can also run alone, against any server outside Docker, for example while working on IQ:

```bash
APP_KEY=bench-app APP_SECRET=bench-app-secret-0123456789abcdef0123456789 cargo run --release
node bench/loadgen/main.js --target iq --host 127.0.0.1 --port 8080 --streams 200
```

`MERCURE_IMAGE` and `SOKETI_IMAGE` replace those images, for example to try another release. Containers get 65,536 open files; where Docker refuses that (its own limit is lower), set `BENCH_NOFILE` to what it allows.

`bench/run.sh` drives Docker through the daemon's socket, mounted into its container, and mounts the repository at its own path, read-only except `bench/results/`, so the paths in `compose.yaml` stay the host's. That takes a daemon on the same machine. The socket is mounted from where the daemon sees it: `/var/run/docker.sock` for Docker Engine, Docker Desktop and Colima, the user's own socket for rootless Docker; `BENCH_DOCKER_SOCKET` overrides that guess. Where it cannot work, for example with a remote daemon, `node bench/run.js` takes the same options and runs on the host instead, with Node.js 22.9 or later and Docker Compose v2.
