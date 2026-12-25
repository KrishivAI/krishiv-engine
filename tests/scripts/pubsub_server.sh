#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Starts Google's Pub/Sub emulator in Docker, makes the topics and subscriptions of the acceptance tests of
# krishiv-connectors-pubsub, runs the tests and stops the container, on success, error and interrupt.
#
#   tests/scripts/pubsub_server.sh
#
# The container is named krishiv-test-pubsub-<pid>, binds a free port of 127.0.0.1 and removes itself when it
# stops. PUBSUB_IMAGE overrides the image; CI pins it by digest.
set -euo pipefail

PUBSUB_IMAGE="${PUBSUB_IMAGE:-gcr.io/google.com/cloudsdktool/google-cloud-cli:548.0.0-emulators}"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }
cd "$(git rev-parse --show-toplevel)"

name="krishiv-test-pubsub-$$"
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

docker run -d --rm --name "$name" -p 127.0.0.1::8085 "$PUBSUB_IMAGE" \
  gcloud beta emulators pubsub start --host-port=0.0.0.0:8085 --project=krishiv-test >/dev/null
port="$(docker port "$name" 8085/tcp | head -n 1 | sed 's/.*://')"

# Waits for the emulator, then makes each topic with its subscription.
python3 - "$port" <<'PY'
import json
import sys
import time
import urllib.request

base = f"http://127.0.0.1:{sys.argv[1]}/v1/projects/krishiv-test"


def put(path, body):
    data = json.dumps(body).encode()
    request = urllib.request.Request(f"{base}/{path}", data, {"Content-Type": "application/json"}, method="PUT")
    urllib.request.urlopen(request, timeout=10).close()


for attempt in range(120):
    try:
        urllib.request.urlopen(f"{base}/topics", timeout=5).close()
        break
    except OSError:
        if attempt == 119:
            sys.exit("the emulator did not start")
        time.sleep(0.5)

for topic, ordered in [("one", False), ("many", False), ("ordered", True)]:
    put(f"topics/{topic}", {})
    subscription = {"topic": f"projects/krishiv-test/topics/{topic}", "enableMessageOrdering": ordered}
    put(f"subscriptions/{topic}-sub", subscription)
PY

export KRISHIV_TEST_PUBSUB_PORT="$port"
cargo nextest run --locked -p krishiv-connectors-pubsub -E 'binary(real_server)' --run-ignored only --no-tests=fail -j 1
