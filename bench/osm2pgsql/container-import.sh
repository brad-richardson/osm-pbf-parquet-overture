#!/bin/sh
# Hold the container after osm2pgsql exits so the host can take final cgroup
# CPU and memory readings before Docker destroys the cgroup.
set -u

RESULTS=/work/results
touch "$RESULTS/ready"
while [ ! -e "$RESULTS/start" ]; do
    sleep 0.05
done

cut -d' ' -f1 /proc/uptime > "$RESULTS/started_monotonic_s"
osm2pgsql "$@" > "$RESULTS/osm2pgsql.log" 2>&1
status=$?
cut -d' ' -f1 /proc/uptime > "$RESULTS/finished_monotonic_s"
printf '%s\n' "$status" > "$RESULTS/import.status"
touch "$RESULTS/done"

while [ ! -e "$RESULTS/release" ]; do
    sleep 0.1
done
# The host records and propagates the osm2pgsql status. The wrapper itself
# exits successfully so Docker's control-plane status is unambiguous.
exit 0
