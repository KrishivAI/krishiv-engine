#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Starts a throw-away Mosquitto broker in Docker, runs the acceptance tests of krishiv-connectors-mqtt against it and
# stops the container, on success, error and interrupt.
#
#   tests/scripts/mqtt_server.sh
#
# The container is named krishiv-test-mqtt-<pid>, binds 127.0.0.1 and removes itself when it stops. The tests
# restart it, so the port is chosen here: Docker gives a restarted container another free port. MQTT_IMAGE
# overrides the image; CI pins it by digest.
set -euo pipefail

MQTT_IMAGE="${MQTT_IMAGE:-eclipse-mosquitto:2.0.22}"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }
cd "$(git rev-parse --show-toplevel)"

name="krishiv-test-mqtt-$$"
cleanup() {
  status=$?
  if docker inspect "$name" >/dev/null 2>&1; then
    if [ "$status" -ne 0 ]; then
      echo "--- $name log (last 25 lines) ---" >&2
      docker logs --tail 25 "$name" >&2 2>&1 || true
    fi
    docker stop -t 5 "$name" >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT INT TERM

port="$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')"
# The limit on queued messages is lifted: above it a broker drops messages without a notice.
docker run -d --rm --name "$name" -p "127.0.0.1:${port}:${port}" "$MQTT_IMAGE" sh -c "
  printf '%s\n' 'listener ${port}' 'allow_anonymous true' 'persistence true' 'persistence_location /mosquitto/data/' \
    'max_queued_messages 0' > /tmp/krishiv.conf
  exec mosquitto -c /tmp/krishiv.conf" >/dev/null

ready=
for _ in $(seq 60); do
  if docker exec "$name" mosquitto_pub -p "$port" -t ready -n >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.5
done
[ -n "$ready" ] || { echo "$name did not start" >&2; exit 1; }

export KRISHIV_TEST_MQTT_PORT="$port" KRISHIV_TEST_MQTT_CONTAINER="$name"
# One at a time: a test restarts the broker the others use.
cargo nextest run --locked -p krishiv-connectors-mqtt -E 'binary(real_server)' --run-ignored only --no-tests=fail -j 1
