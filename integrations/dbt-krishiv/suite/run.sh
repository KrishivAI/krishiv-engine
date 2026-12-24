#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Runs dbt-spark's functional tests with the dbt-krishiv adapter. What may fail, and why: expectations.toml.
#
#   suite/run.sh --server-bin ../../target/debug/krishiv   # a `krishiv server` with `delta`, `flight-sql` and `catalog-sql`
#   suite/run.sh --server localhost:15002                  # a server that runs already, with a `dbt_lake` catalog
#   suite/run.sh --collect-only                            # no server: checks that expectations.toml fits the suite
#
# Options: --out DIR (default target/dbt-suite in the repository)   --workers N (default 4)
#          --suite DIR  a checkout of dbt-labs/dbt-adapters, instead of fetching the pinned commit
# What follows `--` goes to pytest: -- -k snapshot
set -euo pipefail

# dbt-labs/dbt-adapters, Apache-2.0. It goes with dbt-spark 1.11 and dbt-tests-adapter 1.20 of pyproject.toml.
SUITE_REPO="https://github.com/dbt-labs/dbt-adapters"
SUITE_COMMIT="a424cc94028655933d5bd3c1a278b1a9e96cd7b1"

here="$(cd "$(dirname "$0")" && pwd)"
project="$(dirname "$here")"
out="$project/../../target/dbt-suite"
workers=4
server=""
server_bin=""
suite=""
collect_only=""
while [ $# -gt 0 ]; do
  case "$1" in
    --server-bin) server_bin="$(realpath "$2")"; shift 2 ;;
    --server) server="$2"; shift 2 ;;
    --suite) suite="$(realpath "$2")"; shift 2 ;;
    --out) out="$2"; shift 2 ;;
    --workers) workers="$2"; shift 2 ;;
    --collect-only) collect_only=1; shift ;;
    --) shift; break ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done
if [ -z "$server$server_bin$collect_only" ]; then
  echo "give --server-bin PATH, --server HOST:PORT or --collect-only" >&2
  exit 2
fi
mkdir -p "$out"
out="$(cd "$out" && pwd)"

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

if [ -z "$suite" ]; then
  suite="$work/dbt-adapters"
  git init -q "$suite"
  git -C "$suite" sparse-checkout set dbt-spark/tests
  git -C "$suite" fetch -q --depth 1 --filter=blob:none "$SUITE_REPO" "$SUITE_COMMIT"
  git -C "$suite" checkout -q FETCH_HEAD
fi
cp -r "$suite/dbt-spark/tests" "$work/tests"
cp "$here/pytest.ini" "$work/"
cp "$here/conftest.py" "$here/expectations.toml" "$here/test_krishiv.py" "$work/tests/functional/adapter/"

suite_pytest() {
  # The suite builds a Databricks address when it is imported, whatever it runs on. It compares a timestamp, which the
  # adapter gives in this process's time zone, with UTC.
  (cd "$work" && TZ=UTC DBT_DATABRICKS_HOST_NAME=unused KRISHIV_SUITE_SERVER="$server" \
    uv run --frozen --project "$project" python -m pytest -c pytest.ini "$@" tests/functional/adapter)
}

# Entries for tests that do not exist are an error; only the whole suite, in one process, can tell.
KRISHIV_SUITE_WHOLE=1 suite_pytest --collect-only -q >"$out/collected.txt" || { grep -v '::' "$out/collected.txt" >&2; exit 1; }
tail -n 1 "$out/collected.txt"
[ -z "$collect_only" ] || exit 0

if [ -n "$server_bin" ]; then
  # A free port for each of the two listeners.
  read -r port admin < <(python3 -c '
import socket
s = [socket.create_server(("127.0.0.1", 0)) for _ in range(2)]
print(*(x.getsockname()[1] for x in s))')
  "$server_bin" server --connect-port "$port" --port "$admin" --conf spark.sql.warehouse.dir="$work/warehouse" \
    --conf krishiv.io.local.allowedRoots="$work" \
    --conf krishiv.catalog.dbt_lake.type=sqlite --conf krishiv.catalog.dbt_lake.uri="sqlite:///$work/lake.db" \
    --conf krishiv.catalog.dbt_lake.warehouse="$work/lake" \
    >"$out/server.log" 2>&1 &
  server_pid=$!
  server="127.0.0.1:$port"
  for i in $(seq 1 60); do
    if python3 -c "import socket; socket.create_connection(('127.0.0.1', $port), 1)" 2>/dev/null; then break; fi
    kill -0 "$server_pid" 2>/dev/null || { echo "the server exited; see $out/server.log" >&2; exit 1; }
    [ "$i" != 60 ] || { echo "the server did not open port $port in 60 s; see $out/server.log" >&2; exit 1; }
    sleep 1
  done
fi
echo "server: $server"
suite_pytest -n "$workers" --junitxml="$out/junit.xml" "$@" 2>&1 | tee "$out/report.txt"
