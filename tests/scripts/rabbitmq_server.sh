#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Starts a throw-away RabbitMQ broker in Docker, runs the acceptance tests of krishiv-connectors-rabbitmq against it and
# stops the container, on success, error and interrupt.
#
#   tests/scripts/rabbitmq_server.sh
#
# The container is named krishiv-test-rabbitmq-<pid> and binds 127.0.0.1. This script removes it at the end, not
# `docker run --rm`, so the log of a broker that stopped by itself is still there to print. The tests restart it, so the ports are chosen here: Docker gives a restarted container other free ports. RABBITMQ_IMAGE
# overrides the image; CI pins it by digest.
set -euo pipefail

RABBITMQ_IMAGE="${RABBITMQ_IMAGE:-rabbitmq:4.2.2}"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }
cd "$(git rev-parse --show-toplevel)"

name="krishiv-test-rabbitmq-$$"
cleanup() {
  status=$?
  if docker inspect "$name" >/dev/null 2>&1; then
    if [ "$status" -ne 0 ]; then
      echo "--- $name log (last 25 lines) ---" >&2
      docker logs --tail 25 "$name" >&2 2>&1 || true
    fi
    docker stop -t 5 "$name" >/dev/null 2>&1 || true
    docker rm -v "$name" >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM

# Both at once: the first socket stays bound, so the second port is another one.
ports="$(python3 -c 'import socket
a, b = socket.socket(), socket.socket()
a.bind(("127.0.0.1", 0))
b.bind(("127.0.0.1", 0))
print(a.getsockname()[1], b.getsockname()[1])')"
read -r port stream_port <<<"$ports"
docker run -d --name "$name" -p "127.0.0.1:${port}:5672" -p "127.0.0.1:${stream_port}:5552" \
  "$RABBITMQ_IMAGE" >/dev/null

ready=
for _ in $(seq 120); do
  if docker exec "$name" rabbitmqctl await_startup --timeout 5 >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.5
done
[ -n "$ready" ] || { echo "$name did not start" >&2; exit 1; }
# The container keeps the list of plugins over a restart.
docker exec "$name" rabbitmq-plugins enable rabbitmq_stream >/dev/null

export KRISHIV_TEST_RABBITMQ_PORT="$port" KRISHIV_TEST_RABBITMQ_STREAM_PORT="$stream_port"
export KRISHIV_TEST_RABBITMQ_CONTAINER="$name"
# One at a time: a test restarts the broker the others use.
cargo nextest run --locked -p krishiv-connectors-rabbitmq -E 'binary(real_server)' --run-ignored only --no-tests=fail -j 1
