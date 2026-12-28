#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Runs tests/agent_check.py against `krishiv server`, with the krishiv package installed by CI.
#
#   ./run.sh --server-bin ../../target/debug/krishiv   # a `krishiv server` with `delta` and `flight-sql`
set -euo pipefail

if [ $# -ne 2 ] || [ "$1" != --server-bin ]; then
  echo "usage: run.sh --server-bin PATH" >&2
  exit 2
fi
server_bin="$(realpath "$2")"
project="$(cd "$(dirname "$0")" && pwd)"

work="$(mktemp -d)"
server_pid=""
cleanup() {
  if [ -n "$server_pid" ]; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT

# A free port for each of the two listeners.
read -r port admin < <(python3 -c '
import socket
s = [socket.create_server(("127.0.0.1", 0)) for _ in range(2)]
print(*(x.getsockname()[1] for x in s))')
"$server_bin" server --connect-port "$port" --port "$admin" --conf spark.sql.warehouse.dir="$work/warehouse" \
  >"$work/server.log" 2>&1 &
server_pid=$!
for i in $(seq 1 60); do
  if python3 -c "import socket; socket.create_connection(('127.0.0.1', $port), 1)" 2>/dev/null; then break; fi
  kill -0 "$server_pid" 2>/dev/null || { cat "$work/server.log" >&2; exit 1; }
  [ "$i" != 60 ] || { echo "the server did not open port $port in 60 s" >&2; cat "$work/server.log" >&2; exit 1; }
  sleep 1
done

KRISHIV_PORT="$port" uv run --no-sync --project "$project" python "$project/tests/agent_check.py"
