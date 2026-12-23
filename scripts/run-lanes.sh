#!/usr/bin/env bash
# Runs lanes of tests/lanes.txt on the docker host, one after the other, each on its own compose project (pgc-<lane>) and
# cleaned up after. Without arguments: every n-* and p-* lane, a full pass. With arguments: the lanes named.
# PGC_NET (default 172.20) is the first two octets of the cluster network; p-* lanes always run on 172.20.
# Each lane's output goes to test-results/lanes/<lane>.log; the exit status is 0 only when every lane passed.
set -uo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo"
mkdir -p test-results/lanes
if [ $# -eq 0 ]; then
  mapfile -t wanted < <(grep -E '^[np]-' tests/lanes.txt | cut -d'|' -f1)
else
  wanted=("$@")
fi
failed=0
for lane in "${wanted[@]}"; do
  args="$(grep -E "^$lane\|" tests/lanes.txt | cut -d'|' -f2-)"
  if [ -z "$args" ]; then
    echo "$lane: no such lane in tests/lanes.txt"
    failed=1
    continue
  fi
  net="${PGC_NET:-172.20}"
  case "$lane" in p-*) net=172.20 ;; esac
  export PGC_PROJECT="pgc-$lane" PGC_NET="$net"
  eval "set -- $args"
  ./scripts/run-tests.sh "$@" -v > "test-results/lanes/$lane.log" 2>&1
  status=$?
  docker compose -f docker-compose.yml -f docker-compose.test.yml down -v --remove-orphans >/dev/null 2>&1
  docker ps -aq --filter "name=pgc-$lane-test-node" | xargs -r docker rm -f >/dev/null 2>&1
  docker network rm "pgc-${lane}_cluster_network" >/dev/null 2>&1
  echo "$lane: exit $status $(grep -aE '^=+ .*(passed|failed|error)' "test-results/lanes/$lane.log" | tail -n 1)"
  [ "$status" -eq 0 ] || failed=1
done
exit "$failed"
