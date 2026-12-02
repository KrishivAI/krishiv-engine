#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# db-benchmark on one box for every solution we compare with: dryrun.sh with duckdb, polars, datafusion, spark and
# krishiv, the benchmark's Small machine label (MACHINE_TYPE=c6id.4xlarge, so each solution takes its own
# small-machine path) and a 32 GB container without swap, then the answer check and the same-box tables
# (krishiv_bench.dbbench_samebox: first and second run per question, sums, ratios, the seconds of each script
# outside its questions = the load, and the factor to the published Small-machine times).
#
#   bench/dbbench/samebox.sh <work dir> <rows: 1e7|1e8|1e9> [groupby|join]...
#
# The box must be quiet: the script refuses to start above DBB_MAX_LOAD (1-minute load, default 2) and writes the
# load before and after to <work dir>/samebox-load.log. It takes no lock: hold the machine's benchmark lock around
# it where one exists. Every variable of dryrun.sh applies (KRISHIV_WHEEL, KRISHIV_MEMORY_LIMIT, DBB_DATA,
# DBB_DATA_DIR, ...); DBB_SOLUTIONS, DBB_MACHINE_TYPE and DBB_RUN_MEMORY default to the same-box values here.
# The report is written to <work dir>/samebox-<rows>.md; the exit code is 1 if a solution or an answer failed.
set -euo pipefail

work=${1:?usage: samebox.sh <work dir> <rows> [groupby|join]...}
rows=${2:?usage: samebox.sh <work dir> <rows> [groupby|join]...}
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
mkdir -p "$work"
work=$(cd "$work" && pwd)

export DBB_SOLUTIONS=${DBB_SOLUTIONS:-duckdb polars datafusion spark krishiv}
export DBB_MACHINE_TYPE=${DBB_MACHINE_TYPE:-c6id.4xlarge}
export DBB_RUN_MEMORY=${DBB_RUN_MEMORY:-32g}

load=$(cut -d' ' -f1 /proc/loadavg)
if awk -v l="$load" -v m="${DBB_MAX_LOAD:-2}" 'BEGIN { exit !(l > m) }'; then
  echo "load $load is above ${DBB_MAX_LOAD:-2}: not a quiet box, nothing was run" >&2
  exit 3
fi
echo "$(date -Is) start rows=$rows solutions=\"$DBB_SOLUTIONS\" machine=$DBB_MACHINE_TYPE memory=$DBB_RUN_MEMORY" \
  "load=$(cut -d' ' -f1-3 /proc/loadavg)" >>"$work/samebox-load.log"

failed=0
"$here/dryrun.sh" "$@" || failed=1
echo "$(date -Is) end rows=$rows failed=$failed load=$(cut -d' ' -f1-3 /proc/loadavg)" >>"$work/samebox-load.log"

cd "$here/.."
uv run -q python -m krishiv_bench.dbbench_report --ours "$work/db-benchmark/time.csv" --check duckdb || failed=1
uv run -q python -m krishiv_bench.dbbench_samebox --checkout "$work/db-benchmark" \
  --machine-type "$DBB_MACHINE_TYPE" >"$work/samebox-$rows.md"
echo "report: $work/samebox-$rows.md"
exit "$failed"
