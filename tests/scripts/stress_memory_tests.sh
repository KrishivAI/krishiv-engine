#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Stress loop for the tests whose budget is a fixed memory limit: each runs N times (default 50), 5 at a
# time, while one busy loop per core keeps the machine loaded. Both failed on a 24-thread host before their
# thread/partition counts were pinned (the limit was split once per core). Usage: stress_memory_tests.sh [N]
set -euo pipefail
n="${1:-50}"
cd "$(dirname "$0")/../.."
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT
for _ in $(seq 1 "$(nproc)"); do
  (while :; do :; done) &
  pids+=("$!")
done
bin() { # package suite -> test binary path
  cargo nextest list -p "$1" --test "$2" --message-format json 2>/dev/null |
    python3 -c "import sys,json;print(json.load(sys.stdin)['rust-suites']['$1::$2']['binary-path'])"
}
cargo nextest run -p krishiv-exec --test planner --no-run
cargo nextest run -p krishiv-session --test it --no-run
exec_bin="$(bin krishiv-exec planner)"
session_bin="$(bin krishiv-session it)"
fail=0
run() { # binary test
  seq 1 "$n" | xargs -P5 -I{} sh -c '"$0" "$1" --exact >/dev/null 2>&1 || echo FAIL' "$1" "$2" | sort | uniq -c
}
for spec in "$exec_bin split_order::a_map_keeps_the_order_when_its_results_spill" \
  "$session_bin spill::a_spilling_query_past_its_time_limit_releases_its_memory_and_spill_files"; do
  # shellcheck disable=SC2086
  out="$(run $spec)"
  echo "$spec: ${out:-all $n passed}"
  [ -z "$out" ] || fail=1
done
exit "$fail"
