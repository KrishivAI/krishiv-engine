#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs one experiment of EXPERIMENTS.md: `KRISHIV_PROTO_DATA=<tpch folder> experiment.sh scale|x4|x8|x12b|x14|e14|e14-codecs [OUT]`.
# OUT (default: target/experiments/<name>-<time>) gets the result, the log and what was run. Exit status 0: passed.
set -euo pipefail

name=${1:-}
case $name in
scale) test=exp_scale ;;
x4) test=exp_x4_slow_worker ;;
x8) test=exp_x8_exchange_mode ;;
x12b) test=exp_x12b_leader_loss ;;
x14) test=exp_x14_mixed_versions ;;
e14) test=e14::exp_e14_queries ;;
e14-codecs) test=e14::exp_e14_codecs ;;
*)
  sed -n 3,4p "$0" >&2
  exit 2
  ;;
esac
: "${KRISHIV_PROTO_DATA:?the folder with the Parquet files of TPC-H}"
[ -e "$KRISHIV_PROTO_DATA/lineitem.parquet" ] || { echo "no lineitem.parquet in $KRISHIV_PROTO_DATA" >&2; exit 2; }
cd "$(dirname "$0")/../.."
out=${2:-${CARGO_TARGET_DIR:-target}/experiments/$name-$(date +%Y%m%d-%H%M%S)}
mkdir -p "$out"
KRISHIV_PROTO_RESULTS=$(realpath "$out")
KRISHIV_PROTO_DATA=$(realpath "$KRISHIV_PROTO_DATA")
export KRISHIV_PROTO_RESULTS KRISHIV_PROTO_DATA
export KRISHIV_PROTO_MAX_PARTITION_BYTES=${KRISHIV_PROTO_MAX_PARTITION_BYTES:-134217728}
export KRISHIV_PROTO_TEST_WAIT=${KRISHIV_PROTO_TEST_WAIT:-900}
{
  echo "commit $(git rev-parse HEAD)"
  echo "changed files $(git status --porcelain --untracked-files=no | wc -l)"
  echo "machine $(uname -srm), $(nproc) CPUs, load $(cut -d' ' -f1-3 /proc/loadavg)"
  env | grep '^KRISHIV_PROTO_' | sort
} | tee "$out/run.txt"
# One test, no second try: a run that fails is a result.
status=0
cargo test --release --locked -p krishiv-proto --test processes -- --ignored --exact "experiments::$test" --nocapture \
  >"$out/log.txt" 2>&1 || status=$?
echo "load at the end $(cut -d' ' -f1-3 /proc/loadavg)" >>"$out/run.txt"
if [ -e "$out/$name.json" ]; then
  grep -m1 '"outcome"' "$out/$name.json"
else
  echo "no result, see $out/log.txt"
  [ "$status" -ne 0 ] || status=1
fi
echo "$out"
exit "$status"
