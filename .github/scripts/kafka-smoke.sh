#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Release check: a released package reads and writes topics of a real Kafka broker with `format("kafka")`.
#
#   kafka-smoke.sh server BINARY        a pyspark client (bench/'s pinned pyspark) of `BINARY server`
#   kafka-smoke.sh wheel PYTHON DIST    the embedded session of the wheel in DIST, in a fresh venv of PYTHON
#
# Starts one Apache Kafka broker in a container of its own (Linux with Docker) and removes it at the end. For the
# server it also checks the egress policy: without `krishiv.io.egress.allowedCidrs` a broker on a private address is
# refused, with it the same query reads.
set -euo pipefail
kind=${1:?server or wheel}
image=apache/kafka:4.0.0@sha256:3f7b939115cd4872e9cee9369d80bd69712fde55f9902f46d793f64848dedc75
repo=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
broker=krishiv-kafka-smoke-$$
pid=
stop_server() {
  if [ -n "$pid" ]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    pid=
  fi
}
cleanup() {
  stop_server
  docker rm -f -v "$broker" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
# The listener has the same port inside and outside, so the advertised address works from both.
docker run -d --name "$broker" -p "127.0.0.1:$port:$port" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e "KAFKA_LISTENERS=PLAINTEXT://:$port,CONTROLLER://:9093" \
  -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$port" \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  "$image" >/dev/null
tool() { docker exec -i "$broker" "/opt/kafka/bin/$1" --bootstrap-server "127.0.0.1:$port" "${@:2}"; }
ready=
for _ in $(seq 1 60); do
  if tool kafka-topics.sh --create --if-not-exists --topic smoke --partitions 2 >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[ -n "$ready" ] || { echo "::error::the Kafka broker did not start"; docker logs "$broker" 2>&1 | tail -n 40; exit 1; }
seq 1 100 | tool kafka-console-producer.sh --topic smoke
tool kafka-topics.sh --create --if-not-exists --topic smoke-copy --partitions 2 >/dev/null

export SMOKE_BROKER="127.0.0.1:$port"
case "$kind" in
  wheel)
    python=${2:?the Python of the venv}
    dist=${3:?the folder of the wheel}
    "$python" -m venv "$work/venv"
    "$work/venv/bin/python" -m pip install --quiet "$dist"/*.whl
    cd "$work"
    timeout 300 "$work/venv/bin/python" -I "$repo/.github/scripts/kafka_smoke.py" read
    ;;
  server)
    bin=$(realpath "${2:?the krishiv binary}")
    # Starts the server with the given settings and sets SMOKE_REMOTE.
    start_server() {
      : >"$work/out"
      "$bin" server --port 0 --connect-port 0 "$@" >"$work/out" 2>"$work/err" &
      pid=$!
      local connect=
      for _ in $(seq 1 150); do
        connect=$(sed -n 's/^krishiv server: Spark Connect on \(sc:\/\/[^ ]*\)$/\1/p' "$work/out" | head -n 1)
        [ -n "$connect" ] && break
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.2
      done
      [ -n "$connect" ] || { echo "::error::krishiv server did not start"; cat "$work/out" "$work/err"; exit 1; }
      export SMOKE_REMOTE=${connect%%\?*}
    }
    client() {
      timeout 300 uv run --quiet --frozen --project "$repo/bench" python -I "$repo/.github/scripts/kafka_smoke.py" "$1" \
        || { echo "::error::the $1 check failed"; cat "$work/err"; exit 1; }
    }
    start_server
    client refused
    stop_server
    start_server --conf krishiv.io.egress.allowedCidrs=127.0.0.0/8
    client read
    ;;
  *) echo "::error::$kind is neither server nor wheel"; exit 1 ;;
esac
echo "kafka-smoke: $kind reads and writes topics of $image"
