#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Starts a throw-away open-source Unity Catalog server and the S3-compatible store (MinIO) its tables are on, in
# Docker, runs the krishiv-catalogs tests that read and write there with the keys the server vends, and removes both,
# on success, error and interrupt.
#
#   tests/scripts/unity_catalog_s3_fixture.sh
#
# Containers and network are named krishiv-test-ucs3-<pid>*; only those are ever stopped. The server binds 127.0.0.1 on
# a free port and knows the store by its name on the Docker network, which this machine can't resolve, as with a compose
# file; the tests reach the store at its address on that network (Linux only). UNITY_CATALOG_IMAGE (default v0.8.0, the
# first release that vends keys for S3-compatible storage) and MINIO_IMAGE override the images. Authorization is off, as
# in unity_catalog_fixture.sh.
set -euo pipefail

UNITY_CATALOG_IMAGE="${UNITY_CATALOG_IMAGE:-unitycatalog/unitycatalog@sha256:204992385962d650fc452e109a545cb16a83968dde5085b4b717661040957831}"
MINIO_IMAGE="${MINIO_IMAGE:-cgr.dev/chainguard/minio@sha256:a1ac4589a5f8136b616e667b48a0bea9719bb10bd45799ea946f24bbedfafde4}"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }
cd "$(git rev-parse --show-toplevel)"

name="krishiv-test-ucs3-$$"
work="$(mktemp -d)"
cleanup() {
  status=$?
  for c in "$name-uc" "$name-store"; do
    docker inspect "$c" >/dev/null 2>&1 || continue
    if [ "$status" -ne 0 ]; then
      echo "--- $c log (last 40 lines) ---" >&2
      docker logs --tail 40 "$c" >&2 2>&1 || true
    fi
    docker stop "$c" >/dev/null 2>&1 || true # started with --rm
  done
  docker network rm "$name" >/dev/null 2>&1 || true
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT INT TERM

# wait_log CONTAINER TEXT: until the container's log has TEXT, for at most two minutes.
wait_log() {
  local deadline=$((SECONDS + 120))
  until docker logs "$1" 2>&1 | grep -F "$2" >/dev/null; do
    [ "$SECONDS" -lt "$deadline" ] || { echo "$1 did not start" >&2; exit 1; }
    sleep 1
  done
}

docker network create "$name" >/dev/null
key=krishivtest
secret="$(head -c 24 /dev/urandom | base64 | tr -d '/+=')"
# A bucket is a directory of the store's data directory; one per test, each also the name of its UC catalog.
mkdir -p "$work/data/native" "$work/data/ice"
docker run -d --rm --name "$name-store" --network "$name" --user "$(id -u):$(id -g)" -v "$work/data:/data" \
  -e MINIO_ROOT_USER="$key" -e MINIO_ROOT_PASSWORD="$secret" "$MINIO_IMAGE" server /data >/dev/null
docker run -d --rm --name "$name-uc" --network "$name" -p 127.0.0.1::8080 \
  -e UC_SERVER_CREDENTIAL_ENCRYPTION_KEY="$(head -c 32 /dev/urandom | base64)" "$UNITY_CATALOG_IMAGE" >/dev/null
wait_log "$name-store" "API: http"
wait_log "$name-uc" "###"
address="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$name-store")"
port="$(docker port "$name-uc" 8080/tcp | head -n1 | sed 's/.*://')"

# The AWS settings of this shell would win over the store's, and hide that a session has no endpoint or uses no vended key.
unset AWS_ENDPOINT AWS_ENDPOINT_URL AWS_ENDPOINT_URL_S3 AWS_PROFILE AWS_REGION AWS_DEFAULT_REGION \
  AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
# --no-capture: the probes print what the server and the errors say, which the job log keeps.
KRISHIV_UNITY_S3_URL="http://127.0.0.1:${port}" KRISHIV_UNITY_S3_ENDPOINT="http://${address}:9000" \
  KRISHIV_UNITY_S3_SERVER_ENDPOINT="http://${name}-store:9000" \
  KRISHIV_UNITY_S3_KEY="$key" KRISHIV_UNITY_S3_SECRET="$secret" \
  cargo nextest run -p krishiv-catalogs --all-features --locked -E 'test(unity_live_tests)' --no-tests=fail --no-fail-fast --no-capture
