#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Starts a throw-away Pulsar broker in Docker, runs the acceptance test of krishiv-connectors-pulsar against it and
# stops the container, on success, error and interrupt.
#
#   tests/scripts/pulsar_server.sh
#
# The container is named krishiv-test-pulsar-<pid>, binds 127.0.0.1 and removes itself when it stops. The test
# restarts it, so the port is chosen here: Docker gives a restarted container another free port. PULSAR_IMAGE
# overrides the image; CI pins it by digest. The image is over 1 GB.
set -euo pipefail

PULSAR_IMAGE="${PULSAR_IMAGE:-apachepulsar/pulsar:5.0.2}"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }
cd "$(git rev-parse --show-toplevel)"

name="krishiv-test-pulsar-$$"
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
# The broker tells its clients its own address, so it listens on the port they use. --no-functions-worker: not needed.
docker run -d --rm --name "$name" -p "127.0.0.1:${port}:${port}" \
  -e "PULSAR_PREFIX_brokerServicePort=${port}" -e PULSAR_STANDALONE_USE_ZOOKEEPER=0 "$PULSAR_IMAGE" \
  bash -c "bin/apply-config-from-env.py conf/standalone.conf && exec bin/pulsar standalone --no-functions-worker --advertised-address 127.0.0.1" \
  >/dev/null

ready=
for _ in $(seq 120); do
  if docker exec "$name" bin/pulsar-admin namespaces list public 2>/dev/null | grep -q public/default; then
    ready=1
    break
  fi
  sleep 1
done
[ -n "$ready" ] || { echo "$name did not start" >&2; exit 1; }

export KRISHIV_TEST_PULSAR_URL="pulsar://127.0.0.1:${port}" KRISHIV_TEST_PULSAR_CONTAINER="$name"
cargo nextest run --locked -p krishiv-connectors-pulsar -E 'binary(real_server)' --run-ignored only --no-tests=fail
