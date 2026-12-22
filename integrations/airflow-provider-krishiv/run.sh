#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Runs the DAG of tests/dag_check.py with `dag.test()` against `krishiv server`, under an Airflow home of its own.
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

mkdir -p "$work/airflow/dags"
cp "$project/tests/dag_check.py" "$work/airflow/dags/"
export AIRFLOW_HOME="$work/airflow"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW_CONN_KRISHIV_DEFAULT="{\"conn_type\": \"krishiv\", \"host\": \"127.0.0.1\", \"port\": $port}"
airflow() { uv run --frozen --project "$project" "$@"; }
airflow airflow db migrate >"$work/migrate.log" 2>&1 || { cat "$work/migrate.log" >&2; exit 1; }
airflow python "$work/airflow/dags/dag_check.py"
