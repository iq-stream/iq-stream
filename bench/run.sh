#!/bin/sh
# Runs the benchmark with nothing but Docker: bench/run.js runs in a container of its own (the image
# in bench/runner), as the load generator already does, and drives Docker through its socket.
# Every argument goes to run.js:
#
#   bench/run.sh            100, 300 and 1,000 concurrent answers on every server, and 2,000 on IQ alone
#   bench/run.sh --quick    200 concurrent answers on every server
#   bench/run.sh --help     every option
#
# `node bench/run.js` runs the same command without this container, with Node.js 22.9 or later.
set -eu

bench=$(cd "$(dirname "$0")" && pwd -P)
root=$(dirname "$bench")
image=iq-bench/runner

fail() {
  printf 'bench: %s\n' "$1" >&2
  exit 1
}

info=$(docker info --format '{{.NCPU}} {{range .SecurityOptions}}{{.}} {{end}}' 2>/dev/null) \
  || fail 'Docker is not running (docker info failed).'

# The socket is mounted from where the daemon sees it, which is not always where this machine's CLI
# reaches it: Docker Desktop, Colima and a rootful Engine have it at /var/run/docker.sock, while
# rootless Docker listens on the user's own socket. BENCH_DOCKER_SOCKET overrides the guess.
endpoint=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}
case $endpoint in
  unix://*) ;;
  *) fail "Docker is reached at $endpoint, and bench/run.sh needs a local daemon on a Unix socket. Run node bench/run.js instead." ;;
esac
case $info in
  *name=rootless*) socket=${endpoint#unix://} ;;
  *) socket=/var/run/docker.sock ;;
esac
socket=${BENCH_DOCKER_SOCKET:-$socket}

# Built the first time, then again with --build, like the images of the servers.
build=
for arg in "$@"; do
  case $arg in --build) build=1 ;; esac
done
if [ -n "$build" ] || ! docker image inspect "$image" >/dev/null 2>&1; then
  printf 'Building the benchmark runner image…\n'
  docker build --tag "$image" "$bench/runner"
fi

# On a terminal, run.js shows its live status line and colours, and Ctrl-C reaches it as on the host.
tty=
if [ -t 0 ] && [ -t 1 ]; then tty=-it; fi

# The repository is mounted read-only at its own path, so the relative paths in compose.yaml resolve
# to the host paths the daemon mounts; only bench/results is writable. run.js gets the last CPU,
# which always belongs to the load generator, never to the server under test.
mkdir -p "$bench/results"
exec docker run --rm --init $tty --name iq-bench-runner \
  --cpuset-cpus "$((${info%% *} - 1))" \
  --volume "$socket:/var/run/docker.sock" --env DOCKER_HOST=unix:///var/run/docker.sock \
  --volume "$root:$root:ro" --volume "$bench/results:$bench/results" --workdir "$root" \
  --env MERCURE_IMAGE --env SOKETI_IMAGE --env IQ_FLUSH_INTERVAL_MS --env BENCH_NOFILE --env NO_COLOR \
  "$image" node bench/run.js "$@"
