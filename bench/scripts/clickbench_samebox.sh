#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# ClickBench on one box for every entry we compare with: the board's own benchmark.sh of each entry directory of
# one ClickBench checkout, one entry after the other, then the same-box tables (krishiv_bench.clickbench_samebox:
# cold and hot seconds per query, sums, ratios to the base entry, the board's summary formula among these entries,
# and the factor to each entry's published file).
#
#   bench/scripts/clickbench_samebox.sh <ClickBench checkout> <out dir> [entry dir name]...
#
# Meant for a throwaway machine (a guest): the board's scripts install packages and drop the page cache with sudo
# before each query, so the script refuses to start without passwordless sudo. It also refuses above CB_MAX_LOAD
# (1-minute load, default 2) and writes the load before and after each entry to <out dir>/samebox.log, with the
# checkout's commit. It takes no lock: hold the machine's benchmark lock around it where one exists.
#
#   CB_ENTRIES            entries in run order (default: duckdb-parquet polars datafusion spark krishiv); the
#                         arguments after <out dir> replace it
#   CB_KRISHIV_ENTRY      our entry directory; copied into the checkout as krishiv/ before the run
#                         (refused unless it has an executable benchmark.sh and query; the checkout's own
#                         krishiv/ may be named and is then used as it is)
#   CB_MACHINE            label of this box in the JSONs and the report (default: samebox)
#   CB_PUBLISHED_MACHINE  published files to calibrate against (default: c6a.4xlarge; empty: no calibration)
#   CB_BASE               entry the ratios are taken against (default: duckdb-parquet)
#   CB_ANSWERS            1 (default): after an entry's run, each query twice more, the first run's text kept in
#                         <out dir>/answers/<entry>/qNN.txt (the board's driver discards it); 0: skip.
#                         The same pass measures CPU time per query (cpu.tsv beside the texts): the busy time of
#                         the whole machine around ./query, cold (after a cache drop) and hot (the next run)
#   CB_IDLE_SECONDS       seconds the machine's busy time is read for with the entry started and no query running,
#                         before its answers pass (default: 5; 0: skip). The report shows it, nothing is subtracted
#   CB_MAX_LOAD           highest 1-minute load to start at (default: 2)
#   CB_HITS               a complete hits.parquet (the board's "athena" single file). The board's download script
#                         runs wget --continue in each entry's own directory, so without this every entry
#                         downloads the 14.8 GB file again. With it the file is hard-linked (copied across file
#                         systems) into the entry before its run and removed after its answers pass.
#   BENCH_*               passed on to the board's driver (BENCH_TRIES, BENCH_QUERY_TIMEOUT, ...).
#                         BENCH_CONCURRENT_DURATION defaults to 0 here: the driver's 10-connection, 600 s phase
#                         is off in four of the five default entries' own benchmark.sh and is no part of a time
#                         comparison; set it to run that phase.
#
# Per entry it keeps <entry>.log (what the driver printed), <entry>.err and <entry>.result.csv; the report is
# <out dir>/samebox.md and <entry>.json is the entry's result in the board's form. The exit code is 1 if an entry's
# benchmark.sh failed or a try has no time.
set -euo pipefail

usage='usage: clickbench_samebox.sh <ClickBench checkout> <out dir> [entry]...'
checkout=${1:?$usage}
out=${2:?$usage}
shift 2
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
checkout=$(cd "$checkout" && pwd)
mkdir -p "$out"
out=$(cd "$out" && pwd)

if [ "$#" -gt 0 ]; then
  entries=("$@")
else
  read -r -a entries <<<"${CB_ENTRIES:-duckdb-parquet polars datafusion spark krishiv}"
fi
machine=${CB_MACHINE:-samebox}
published=${CB_PUBLISHED_MACHINE-c6a.4xlarge}
max_load=${CB_MAX_LOAD:-2}

# The CPU readings take their elapsed time from EPOCHREALTIME (bash 5.0). In an older bash it is empty, every
# elapsed time would be 0 and every reading would count as clean.
if [ -z "${EPOCHREALTIME:-}" ]; then
  echo "bash ${BASH_VERSION} has no EPOCHREALTIME (bash 5.0 or newer is needed): nothing was run" >&2
  exit 3
fi
if [ ! -x "$checkout/lib/benchmark-common.sh" ]; then
  echo "$checkout has no lib/benchmark-common.sh: not a ClickBench checkout, nothing was run" >&2
  exit 3
fi
if ! sudo -n true 2>/dev/null; then
  echo "no passwordless sudo: the board's driver drops the page cache with it; nothing was run" >&2
  exit 3
fi
load=$(cut -d' ' -f1 /proc/loadavg)
if awk -v l="$load" -v m="$max_load" 'BEGIN { exit !(l > m) }'; then
  echo "load $load is above $max_load: not a quiet box, nothing was run" >&2
  exit 3
fi

if [ -n "${CB_KRISHIV_ENTRY:-}" ]; then
  # Checked before anything in the checkout is touched: a mistyped path must not cost the copy already there.
  if [ ! -d "$CB_KRISHIV_ENTRY" ] || [ ! -x "$CB_KRISHIV_ENTRY/benchmark.sh" ] || [ ! -x "$CB_KRISHIV_ENTRY/query" ]; then
    echo "CB_KRISHIV_ENTRY=$CB_KRISHIV_ENTRY is not an entry directory (benchmark.sh and query, executable): nothing was run" >&2
    exit 3
  fi
  # The entry may already be the checkout's own krishiv/ (a second run): then there is nothing to copy.
  if [ "$(realpath "$CB_KRISHIV_ENTRY")" != "$(realpath -m "$checkout/krishiv")" ]; then
    staged="$checkout/.krishiv.staged.$$"
    rm -rf "$staged"
    # "/." copies the directory itself when the name given is a symbolic link to it.
    cp -a "$CB_KRISHIV_ENTRY/." "$staged"
    rm -rf "$checkout/krishiv"
    mv "$staged" "$checkout/krishiv"
  fi
fi

export BENCH_CONCURRENT_DURATION=${BENCH_CONCURRENT_DURATION:-0}
hits=${CB_HITS:-}
if [ -n "$hits" ] && [ ! -f "$hits" ]; then
  echo "CB_HITS=$hits is no file, nothing was run" >&2
  exit 3
fi
# Run in an entry's directory: the data file where the board's download script would leave it.
place_hits() {
  [ -n "$hits" ] || return 0
  [ ! -e hits.parquet ] || return 0
  ln "$hits" hits.parquet 2>/dev/null || cp "$hits" hits.parquet
}

log="$out/samebox.log"
note() { echo "$(date -Is) $* load=$(cut -d' ' -f1-3 /proc/loadavg)" >>"$log"; }
note "start checkout=$(git -C "$checkout" rev-parse HEAD 2>/dev/null || echo unknown) machine=$machine" \
  "cpus=$(nproc) mem_kb=$(awk '/^MemTotal/ { print $2 }' /proc/meminfo) entries=\"${entries[*]}\""

# CPU ticks this machine has been busy since boot: user, nice, system, irq and softirq of every CPU. Not idle, not
# waiting for a disk, and not "steal" (a guest's CPU that its host gave to others). The board's driver is not ours to
# change and some entries answer from a server, so the machine is measured, not a process. Reading forks nothing.
busy_ticks() {
  local _ user nice system idle iowait irq softirq
  read -r _ user nice system idle iowait irq softirq _ </proc/stat
  busy=$((user + nice + system + irq + softirq))
}
hertz=$(getconf CLK_TCK)
seconds() { awk -v t="$1" -v hz="$hertz" 'BEGIN { printf "%.2f", t / hz }'; }
# begin ... finish: the CPU seconds (used) and the elapsed seconds (took) of what ran in between.
begin() {
  began=${EPOCHREALTIME/[.,]/}
  busy_ticks
  before=$busy
}
finish() {
  busy_ticks
  local ended=${EPOCHREALTIME/[.,]/}
  used=$(seconds $((busy - before)))
  took=$(awk -v us=$((ended - began)) 'BEGIN { printf "%.3f", us / 1e6 }')
}

# Each query twice more: the first run, after a cache drop, keeps its text; the CPU time of both goes to cpu.tsv
# (query, CPU seconds cold and hot, elapsed seconds cold and hot; "-" for a run that failed). The elapsed time tells the
# report how much of a reading is the machine's background. The entry is started and stopped as the driver does it. An
# entry with BENCH_DURABLE=no keeps its data in the server's memory and the driver removes its data file at the end, so
# the file is put back (CB_HITS) and ./load runs again, as the driver does before each of that entry's queries.
answers() {
  local entry=$1 dir="$out/answers/$1" n=0 query waited=0 pause=${CB_IDLE_SECONDS:-5}
  local busy before began used took cold hot cold_s hot_s
  mkdir -p "$dir"
  rm -f "$dir/cpu.tsv"
  place_hits
  ./start >/dev/null 2>&1 || true
  until ./check >/dev/null 2>&1; do
    waited=$((waited + 1))
    if [ "$waited" -gt "${BENCH_CHECK_TIMEOUT:-300}" ]; then
      note "answers entry=$entry not started"
      return 0
    fi
    sleep 1
  done
  if grep -Eq '^(export )?BENCH_DURABLE=no' benchmark.sh; then
    ./load >/dev/null 2>&1 || note "answers entry=$entry load failed"
  fi
  if [ "$pause" -gt 0 ]; then
    begin
    sleep "$pause"
    finish
    printf 'idle\t%s\t%s\n' "$used" "$took" >"$dir/cpu.tsv"
  fi
  while IFS= read -r query || [ -n "$query" ]; do
    # The driver skips blank lines, so they take no number here either.
    [ -z "$query" ] && continue
    local file
    file=$(printf '%s/q%02d.txt' "$dir" "$n")
    cold=- hot=- cold_s=- hot_s=-
    sync
    echo 3 | sudo -n tee /proc/sys/vm/drop_caches >/dev/null || note "answers entry=$entry cache not dropped"
    begin
    if printf '%s\n' "$query" | ./query >"$file" 2>/dev/null; then
      finish
      cold=$used cold_s=$took
      begin
      if printf '%s\n' "$query" | ./query >/dev/null 2>&1; then
        finish
        hot=$used hot_s=$took
      fi
    else
      rm -f "$file"
    fi
    printf 'q%02d\t%s\t%s\t%s\t%s\n' "$n" "$cold" "$hot" "$cold_s" "$hot_s" >>"$dir/cpu.tsv"
    n=$((n + 1))
  done <"${BENCH_QUERIES_FILE:-queries.sql}"
  ./stop >/dev/null 2>&1 || true
}

failed=0
ran=()
for entry in "${entries[@]}"; do
  if [ ! -x "$checkout/$entry/benchmark.sh" ]; then
    note "skip entry=$entry (no benchmark.sh)"
    failed=1
    continue
  fi
  note "begin entry=$entry"
  status=0
  (cd "$checkout/$entry" && place_hits && ./benchmark.sh) >"$out/$entry.log" 2>"$out/$entry.err" || status=$?
  [ "$status" -eq 0 ] || failed=1
  if [ -f "$checkout/$entry/result.csv" ]; then
    cp "$checkout/$entry/result.csv" "$out/$entry.result.csv"
  fi
  note "end entry=$entry status=$status"
  if [ "${CB_ANSWERS:-1}" = 1 ]; then
    (cd "$checkout/$entry" && answers "$entry") || true
    note "answers entry=$entry files=$(find "$out/answers/$entry" -name 'q*.txt' 2>/dev/null | wc -l)"
  fi
  [ -z "$hits" ] || rm -f "$checkout/$entry/hits.parquet"
  ran+=("$entry")
done

args=(--checkout "$checkout" --out "$out" --machine "$machine" --base "${CB_BASE:-duckdb-parquet}")
args+=(--entries "$(IFS=,; echo "${ran[*]}")")
[ -z "$published" ] || args+=(--published-machine "$published")
[ "${CB_ANSWERS:-1}" != 1 ] || args+=(--answers)
# The report module needs only the standard library, so the box does not need the bench environment.
PYTHONPATH="$here/../src" python3 -m krishiv_bench.clickbench_samebox "${args[@]}" >"$out/samebox.md" || failed=1
note "end failed=$failed"
echo "report: $out/samebox.md"
exit "$failed"
