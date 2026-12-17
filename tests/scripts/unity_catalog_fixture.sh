#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Starts a throw-away open-source Unity Catalog server in Docker, runs the krishiv-catalogs Unity client acceptance
# against it (UC-2) and removes the container, on success, error and interrupt.
#
#   tests/scripts/unity_catalog_fixture.sh
#
# The container is named krishiv-test-unity-<pid> and binds 127.0.0.1 on a free port; only that name is ever removed.
# UNITY_CATALOG_IMAGE overrides the image; the default is unitycatalog/unitycatalog v0.7.0, pinned by digest. The server
# runs with its default configuration (authorization off), so the acceptance says nothing about tokens.
set -euo pipefail

UNITY_CATALOG_IMAGE="${UNITY_CATALOG_IMAGE:-unitycatalog/unitycatalog@sha256:cdacdc5e7624795e7b2a18ece0d7357c5a1ec640db17fccb4d0fb208dd0d335b}"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }
cd "$(git rev-parse --show-toplevel)"

name="krishiv-test-unity-$$"
cleanup() {
  status=$?
  if [ "$status" -ne 0 ] && docker inspect "$name" >/dev/null 2>&1; then
    echo "--- unity-catalog log (last 40 lines) ---" >&2
    docker logs --tail 40 "$name" >&2 2>&1 || true
  fi
  docker rm -f "$name" >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT INT TERM

docker run -d --rm --name "$name" -p 127.0.0.1::8080 "$UNITY_CATALOG_IMAGE" >/dev/null
port="$(docker port "$name" 8080/tcp | head -n1 | sed 's/.*://')"
url="http://127.0.0.1:${port}"
ready="${url}/api/2.1/unity-catalog/catalogs"
# Each probe is bounded (--max-time) and the loop has a wall-clock deadline, so a server that accepts and stays
# silent still reaches the failure and cleanup path.
deadline=$((SECONDS + 120))
while [ "$SECONDS" -lt "$deadline" ]; do
  curl -sf --max-time 5 "$ready" >/dev/null && break
  sleep 1
done
curl -sf --max-time 5 "$ready" >/dev/null || { echo "the fixture did not start" >&2; exit 1; }

# --no-capture: the probes print what this server does, which later bundles read from the job log.
KRISHIV_UNITY_URL="$url" cargo nextest run -p krishiv-catalogs --features unity,iceberg-rest \
  -E 'test(fixture_lists_and_loads_what_the_uc_server_holds)' --no-tests=fail --no-capture
