#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Starts a throw-away NATS and a throw-away Redis server in Docker, runs the acceptance test of each connector
# against them and stops the containers, on success, error and interrupt.
#
#   tests/scripts/queue_servers.sh
#
# The containers are named krishiv-test-<system>-<pid>, bind 127.0.0.1 and remove themselves when they stop. The
# tests restart them, so the port is chosen here: Docker gives a restarted container another free port. The images
# are overridable and pinned by digest in CI: NATS_IMAGE, REDIS_IMAGE.
set -euo pipefail

NATS_IMAGE="${NATS_IMAGE:-nats:2.12}"
REDIS_IMAGE="${REDIS_IMAGE:-redis:8.4}"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }
cd "$(git rev-parse --show-toplevel)"

nats="krishiv-test-nats-$$"
redis="krishiv-test-redis-$$"
cleanup() {
  status=$?
  for name in "$nats" "$redis"; do
    docker inspect "$name" >/dev/null 2>&1 || continue
    if [ "$status" -ne 0 ]; then
      echo "--- $name log (last 25 lines) ---" >&2
      docker logs --tail 25 "$name" >&2 2>&1 || true
    fi
    docker stop -t 5 "$name" >/dev/null 2>&1 || true
  done
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

free_port() {
  python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

nats_port="$(free_port)"
docker run -d --rm --name "$nats" -p "127.0.0.1:${nats_port}:4222" "$NATS_IMAGE" \
  -js -sd /tmp/jetstream --user krishiv --pass hunter2 >/dev/null
redis_port="$(free_port)"
docker run -d --rm --name "$redis" -p "127.0.0.1:${redis_port}:6379" "$REDIS_IMAGE" \
  redis-server --appendonly yes --requirepass hunter2 >/dev/null

wait_for() { # <container> <what its log says when it is ready>
  for _ in $(seq 60); do
    if docker logs "$1" 2>&1 | grep -q "$2"; then return; fi
    sleep 1
  done
  echo "$1 did not start" >&2
  exit 1
}
wait_for "$nats" "Server is ready"
wait_for "$redis" "Ready to accept connections"

export KRISHIV_TEST_NATS_ADDRESS="127.0.0.1:${nats_port}" KRISHIV_TEST_NATS_CONTAINER="$nats"
export KRISHIV_TEST_REDIS_ADDRESS="127.0.0.1:${redis_port}" KRISHIV_TEST_REDIS_CONTAINER="$redis"
cargo nextest run --locked -p krishiv-connectors-nats -p krishiv-connectors-redis \
  -E 'binary(real_server)' --run-ignored only --no-tests=fail
