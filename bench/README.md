# Benchmarks

IQ-Stream does one job: relaying an LLM app's events from its backend to browsers. This benchmark checks whether that focus pays off against the best-known general-purpose real-time servers, [Mercure](https://mercure.rocks), [Laravel Reverb](https://reverb.laravel.com) and [Soketi](https://soketi.app), on that job alone, with Mercure run twice: without history, and with the history that lets a reconnecting browser catch up, as IQ does. It streams simulated agent runs, as [AG-UI](https://docs.ag-ui.com/concepts/events) events, through each server, and reports the events per second delivered, the CPU and memory the server used to deliver them, the latency each event saw, and what browsers missed when their connection dropped.

## Results

Measured on AWS on 9 December 2026, on one vCPU, with every server answering plain HTTP itself: no TLS, and no proxy or load balancer in front of any of them. IQ held every level it was given, up to 3,500 concurrent runs. Soketi held 300 and Mercure 100; Laravel Reverb and Mercure with history did not hold 100, the lowest level.

| Server | Holds | First level that did not hold | Most delivered | CPU per event |
| --- | ---: | --- | ---: | ---: |
| **IQ** | **3,500 runs** | none, up to 3,500 runs | **148,272 events/s** | 6.4 to 7.6 µs |
| Soketi | 300 runs | 600 runs: 49% delivered | 12,651 events/s | 68 to 78 µs |
| Mercure | 100 runs | 300 runs: 79% delivered | 10,141 events/s | 97 to 100 µs |
| Laravel Reverb | under 100 runs | 100 runs: 96.9% delivered, with a p99 latency of 443 ms | 4,140 events/s | 238 to 243 µs |
| Mercure with history (Bolt) | under 100 runs | 100 runs: 11% delivered | 490 events/s | 201 µs |

A level holds when at least 99% of the offered events arrive, with a p99 latency of 250 ms at most. Events a browser missed while it reconnected, on a server that keeps no history, count as arrived for that rule: they say what a server keeps, not whether it keeps up, and have a column of their own below.

The levels were 100, 300, 600, 1,000, 2,000, 2,500 and 3,000 concurrent runs, and 3,500 on IQ alone. Each ran once, for 30 seconds, after a ramp of one run's length, about 10 seconds. A server's levels stopped at the first that clearly fell behind: under 95% delivered, or a p99 latency over a second.

### The environment

| | |
| --- | --- |
| Where | AWS, eu-central-1: two VMs in the same zone, the load generator reaching the server at its private address |
| The server's VM | `c8g.medium`: one Graviton4 vCPU, 2 GiB, a 20 GiB gp3 volume at its defaults (3,000 IOPS, 125 MiB/s) |
| The load generator's VM | `c8g.4xlarge`: 16 vCPUs, 32 GiB. It used 20% of its CPU at most, and its busiest thread 20% of a vCPU |
| System | Amazon Linux 2023, kernel 6.18, and Docker 25.0.18, on both |
| Network | plain HTTP/1.1, from the load generator straight to the server's port, for browsers and backends alike. Containers on the host's network, and Docker with no bridge and no firewall rules (`"bridge": "none"`, `"iptables": false`), so the kernel tracks no connection |
| Kernel settings | on the server, `net.core.somaxconn` and `net.ipv4.tcp_max_syn_backlog` at 65,535; on the load generator, `net.ipv4.ip_local_port_range = 1024 65535` and `net.ipv4.tcp_tw_reuse = 1` |
| Each server | alone on the VM, as one process, in a fresh container for every level: `docker run --network host --memory 1500m --ulimit nofile=65536:65536`, with the image and the environment of [`compose.yaml`](compose.yaml) |
| The load generator | [`loadgen/`](loadgen) as it is, in `node:24-slim` (Node.js 24.24.0) on the host's network: `node main.js --target <server> --host <the server's address> --port <its port> --streams <runs> --duration 30` |
| The workload | the defaults of [The workload](#the-workload): 429 events per run at 50 a second, one browser per run, and a dropped connection in 10% of runs |

| Server | Version | Image |
| --- | --- | --- |
| IQ | 1.0.0, with `FLUSH_INTERVAL_MS=50` | `ghcr.io/neuron-core/iq-stream:1.0.0`, the release's image rather than one built from the working tree |
| Mercure, with and without history | 1.1.6 | `dunglas/mercure:v1.1.6`, with its default transport, Bolt, and with `transport local` |
| Laravel Reverb | 1.15.0, on Laravel 13.46.0 and PHP 8.3.37 with ext-uv and OPcache JIT | built from [`servers/reverb`](servers/reverb/Dockerfile) |
| Soketi | 1.6 | `quay.io/soketi/soketi:1.6-16-debian` |

`bench/run.sh` runs the server and the load generator on one machine, so it was not what ran here: the commands above did, one on each VM. The server's CPU is its container's CPU time over the 30 seconds, and its memory the most the container held, reclaimable page cache aside, read every half second, both from its cgroup. Neither VM went past one of EC2's network allowances (bandwidth, packets, tracked connections) at any level.

### Every level

Delivered is the share of the offered events that reached the browsers, and Missed the share that browsers which reconnected never received: a level needs 99% from the two together. Missed is left out (–) for a server that delivered under 90%, whose backlog then blurs it. Events/s is what reached the browsers. CPU is the server's CPU time as a share of the vCPU, and CPU per event that time divided by the events delivered. Peak memory is the most the server held during the measurement. Latency runs from the moment an event was due to the moment the browser received it.

| Concurrent runs | Server | Holds | Delivered | Missed | Events/s | CPU | CPU per event | Peak memory | p50 latency | p99 latency |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 (4,273 events/s) | IQ | yes | 99.95% | 0 | 4,271 | 3% | 6.5 µs | 17 MiB | 26 ms | 51 ms |
|  | Soketi | yes | 99.11% | 0.84% | 4,235 | 29% | 68 µs | 86 MiB | 0.4 ms | 1.2 ms |
|  | Mercure | yes | 98.92% | 1.01% | 4,227 | 42% | 100 µs | 39 MiB | 0.2 ms | 2.1 ms |
|  | Laravel Reverb | no | 96.89% | 0.91% | 4,140 | 99% | 238 µs | 60 MiB | 73 ms | 443 ms |
|  | Mercure with history (Bolt) | no | 11% | – | 490 | 10% | 201 µs | 33 MiB | 16.9 s | 31.3 s |
| 300 (12,819 events/s) | IQ | yes | 99.86% | 0 | 12,801 | 8% | 6.4 µs | 44 MiB | 26 ms | 51 ms |
|  | Soketi | yes | 98.69% | 0.99% | 12,651 | 92% | 73 µs | 71 MiB | 1.1 ms | 46 ms |
|  | Mercure | no | 79% | – | 10,141 | 99% | 97 µs | 67 MiB | 939 ms | 4.2 s |
|  | Laravel Reverb | no | 32% | – | 4,095 | 99% | 243 µs | 61 MiB | 7.1 s | 20.2 s |
| 600 (25,637 events/s) | IQ | yes | 100% | 0 | 25,643 | 17% | 6.6 µs | 86 MiB | 26 ms | 51 ms |
|  | Soketi | no | 49% | – | 12,634 | 99% | 78 µs | 81 MiB | 3.4 s | 9.9 s |
| 1,000 (42,729 events/s) | IQ | yes | 99.98% | 0 | 42,721 | 30% | 7.0 µs | 142 MiB | 26 ms | 51 ms |
| 2,000 (85,458 events/s) | IQ | yes | 99.98% | 0 | 85,438 | 63% | 7.4 µs | 280 MiB | 26 ms | 51 ms |
| 2,500 (106,823 events/s) | IQ | yes | 100% | 0 | 106,832 | 81% | 7.6 µs | 352 MiB | 26 ms | 51 ms |
| 3,000 (128,187 events/s) | IQ | yes | 99.67% | 0 | 127,769 | 97% | 7.6 µs | 424 MiB | 37 ms | 79 ms |
| 3,500 (149,552 events/s) | IQ | yes | 99.14% | 0 | 148,272 | 96% | 6.5 µs | 492 MiB | 59 ms | 113 ms |

**IQ** keeps up at every level. Up to 2,500 runs, its latency is that of its batching alone: with `FLUSH_INTERVAL_MS=50` it holds each browser's events for up to 50 ms, so half arrive within 26 ms and 99% within 51 ms. At 3,000 runs its vCPU is full, and the p99 rises to 79 ms. At 3,500 it delivers 99.14%, 0.14 points above the line, with a p99 of 113 ms. No level it ran fell behind, so its limit is at 3,500 runs or a little past it. Each event costs it 6.4 to 7.6 µs of CPU, and each run in flight about 144 KiB of memory, the run's events included. None of the 3,859 browsers that reconnected to it, over the eight levels, missed an event.

**Soketi** keeps up at 100 and 300 runs, at 68 to 73 µs per event, with its vCPU at 92% at 300, and delivers half of 600: about 12,650 events/s is the most it relays. **Mercure** keeps up at 100 runs, at 100 µs per event, and delivers 79% of 300, with events arriving seconds late. **Laravel Reverb** has its vCPU full at 100 runs, at 238 µs per event: it delivers 96.9% of them, with a p99 of 443 ms, and a third of 300. **Mercure with history** delivers 490 events/s at 100 runs with its CPU at 10%: it commits every update to its database file before relaying it, and on the VM's network disk that, not the CPU, sets its pace.

At its highest level, IQ delivers 12 times as many events per second as Soketi at its best, 15 times as many as Mercure, 36 times as many as Reverb and 300 times as many as Mercure with history. Each browser that reconnected to Soketi, Mercure or Reverb, which keep nothing, lost about 50 of its run's 429 events.

No server refused a subscribe or a publish, and no browser that stayed connected lost an event. On Soketi and Mercure, 2 to 4 runs per level did not see their end within 10 seconds, and one on Reverb at 300 runs; on IQ, none.

## Running it

You need Docker and at least 2 CPUs available to it (4 or more is better: the server gets 1, the load generator the rest). Nothing else: `bench/run.sh` runs the benchmark in a container of its own, with the Docker CLI and Compose.

`bench/run.sh` runs every server on one machine, in Docker, over plain HTTP: it compares them quickly on any machine, without TLS. The [Results](#results) come from the same servers, load generator and workload, over plain HTTP too, with the server on a VM of its own and the load generator on another.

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

**One server at a time, on the same resources.** Each run starts a fresh container, pinned to the same CPUs (`--cpus`, 1 by default) and with the same memory limit (`--memory`, 2g). The load generator runs on the other CPUs, inside the same Docker network: on Docker Desktop this keeps traffic inside its Linux VM, away from the slow port forwarding. If the load generator comes close to its CPU limit, the report says so, since it could then be what limits the server. For the [Results](#results) on AWS, the servers ran one at a time on the same VM, with the same memory limit, and the load generator on another.

**Each competitor in its fastest setup, and Mercure also doing IQ's job.** `mercure` uses the in-memory `local` transport, Mercure's fastest: it relays each update and forgets it, so a browser that reconnects gets nothing it missed. `mercure-bolt` keeps Mercure's default transport, Bolt, which also writes every update to a database file, so a reconnecting browser gets what it missed, as with IQ. Bolt commits every update to that file before relaying it, so its numbers depend on the disk as much as on the CPU: in the results above it delivered 490 events/s, with its CPU at 10%. Reverb runs in a fresh Laravel app with the `ext-uv` event loop its docs require past 1,024 connections, OPcache with JIT, and production settings. Soketi runs its official image as configured by default. IQ runs the working tree's code, built in release mode in its own image ([`servers/iq/Dockerfile`](servers/iq/Dockerfile)), with its default settings but `FLUSH_INTERVAL_MS=50`. It is one process, whose Tokio runtime has a worker thread per CPU it is given. Every thread serves every stream, so an answer's backend and browsers meet in the same memory whichever threads their connections land on, and no connection is handed between processes.

**Reverb and Soketi scaled out, on more than one CPU.** Each runs one event loop per process, and their documentation scales them out with several processes behind a load balancer, which relay events to one another through Redis: `REVERB_SCALING_ENABLED` for Reverb, the Redis adapter for Soketi. `reverb-scaled` and `soketi-scaled` do that on the server's CPUs, in one container: a process per CPU, Redis on localhost with persistence off, and every process listening on the same port with `SO_REUSEPORT`, so that the kernel spreads connections across them. That is the cheapest load balancer there is, with no proxy copying their frames. The container's CPU and memory include Redis. An event goes to whichever process took the backend's request, which publishes it to Redis, and the process that holds the browser's socket delivers it: one Redis `PUBLISH` per event, as counted during a run. Reverb's image has Redis 8, from Alpine; Soketi's has Redis 6.0, the newest its Debian 11 base offers.

**What the numbers do not say.**

- One CPU measures efficiency per core. With `--cpus 2` or more, IQ and Mercure use every core from one server, while Reverb and Soketi need Redis between their processes, and their numbers include it.
- IQ keeps each running run's events in memory, so a browser that reconnects resumes where it left off, and Mem/run includes them; `mercure-bolt` keeps its history on disk, and the others keep nothing, which their Missed column shows.
- Node.js (Soketi's runtime) and Go (Mercure's) grow their heaps lazily, so peak memory partly depends on when the garbage collector ran. Rust (IQ's language) and PHP (Reverb's) free memory as soon as nothing refers to it, so their peaks follow the load more closely.
- The [Results](#results) have no TLS, for any server. In production the server, or a proxy in front of it, ends TLS, at a cost of its own.
- In the [Results](#results), each level ran once, for 30 seconds: a level within a point or two of the line, as Reverb's at 100 runs and IQ's at 3,500, could land on the other side on another run.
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
