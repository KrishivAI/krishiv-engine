#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Starts a throw-away Apache Iceberg REST fixture in Docker, reads tables with Krishiv's own planning and with the
# server's plan (the scan planning endpoints), compares the rows and removes the container and the files.
#
#   tests/scripts/iceberg_rest_plan.sh
#
# The newest release tag of the image (1.10.x) has no planning endpoints, so this pins a build of Iceberg's main
# (f7ea01160a, 2026-12-31) by digest. Replace it with the first release tag that has them: ICEBERG_REST_PLAN_IMAGE.
set -euo pipefail

IMAGE="${ICEBERG_REST_PLAN_IMAGE:-apache/iceberg-rest-fixture@sha256:b7ee46b51454ab6fdbe147ed61ae2fa938111ab06f6e9159038f4f98440ec093}"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }
cd "$(git rev-parse --show-toplevel)"

name="krishiv-test-iceberg-plan-$$"
work="$(mktemp -d)"
cleanup() {
  status=$?
  if [ "$status" -ne 0 ] && docker inspect "$name" >/dev/null 2>&1; then
    echo "--- iceberg-rest-fixture log (last 25 lines) ---" >&2
    docker logs --tail 25 "$name" >&2 2>&1 || true
  fi
  docker rm -f "$name" >/dev/null 2>&1 || true
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT INT TERM

# The warehouse is at the same path on the host and in the container: both read and write its files. The container
# gets the host's user names: Hadoop's login fails for a user without one (HTTP 500 at the first table).
docker run -d --rm --name "$name" --user "$(id -u)" -p 127.0.0.1::8181 -v "$work:$work" -v /etc/passwd:/etc/passwd:ro \
  -e CATALOG_WAREHOUSE="file://$work" "$IMAGE" >/dev/null
port="$(docker port "$name" 8181/tcp | head -n1 | sed 's/.*://')"
url="http://127.0.0.1:${port}"
python3 -I - "$url/v1/config" <<'PY'
import sys, time, urllib.request

for _ in range(60):
    try:
        urllib.request.urlopen(sys.argv[1], timeout=2)
        sys.exit(0)
    except OSError:
        time.sleep(1)
sys.exit("the fixture did not start")
PY

KRISHIV_ICEBERG_REST_PLAN_URL="$url" cargo nextest run -p krishiv-catalogs --features session \
  -E 'test(a_real_server_plans_the_rows_krishiv_plans)' --no-tests=fail
