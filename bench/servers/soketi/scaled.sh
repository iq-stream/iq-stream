#!/bin/sh
# Soketi scaled out on the CPUs this container may use: one Soketi process per CPU, all listening on
# port 6001 (uWebSockets binds with SO_REUSEPORT, so the kernel spreads connections across them), and
# Redis on localhost, through which the Redis adapter relays each event to the other processes
# (SOKETI_ADAPTER_DRIVER, set in bench/compose.yaml). Each process gets a metrics port of its own.
set -eu

redis-server --bind 127.0.0.1 --save '' --appendonly no --daemonize yes --logfile ''
until redis-cli ping >/dev/null 2>&1; do sleep 0.1; done

i=1
while [ "$i" -lt "$(nproc)" ]; do
  SOKETI_METRICS_SERVER_PORT=$((9601 + i)) node /app/bin/server.js start &
  i=$((i + 1))
done
exec node /app/bin/server.js start
