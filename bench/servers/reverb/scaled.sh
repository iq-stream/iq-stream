#!/bin/sh
# Reverb scaled out on the CPUs this container may use: one Reverb process per CPU, all listening on
# port 8080 (SO_REUSEPORT, see reverb-scaled.php), and Redis on localhost, through which each process
# relays the events it receives to the others (REVERB_SCALING_ENABLED, set in bench/compose.yaml).
set -eu

redis-server --bind 127.0.0.1 --save '' --appendonly no --daemonize yes --logfile ''
until redis-cli ping >/dev/null 2>&1; do sleep 0.1; done

for _ in $(seq 2 "$(nproc)"); do
  php artisan reverb:start --host=0.0.0.0 --port=8080 --no-interaction &
done
exec php artisan reverb:start --host=0.0.0.0 --port=8080 --no-interaction
