#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# A dry run of db-benchmark (https://github.com/duckdblabs/db-benchmark) with its own launcher, for the duckdb and
# krishiv solutions (or the ones DBB_SOLUTIONS names), in a container. One data set at a time: the benchmark's R generator writes the CSVs, the
# benchmark's run.sh runs the solutions on them, the CSVs are deleted. Results add up in <work>/db-benchmark/
# time.csv and logs.csv; compare the answers afterwards with
#   uv run python -m krishiv_bench.dbbench_report --ours <work>/db-benchmark/time.csv --check duckdb
#
#   bench/dbbench/dryrun.sh <work dir> <rows: 1e7|1e8|1e9> [groupby|join]...
#
# Environment:
#   DBB_SOLUTIONS         the solutions to run, in the launcher's order (default "duckdb krishiv"; also polars,
#                         datafusion, spark). A solution is installed with the benchmark's own setup script the
#                         first time it is named; samebox.sh runs all five
#   DBB_MACHINE_TYPE      the MACHINE_TYPE the solutions see (default c6id.metal; c6id.4xlarge makes each solution
#                         take its small-machine path at 1e9: on-disk, streaming or a smaller heap)
#   KRISHIV_WHEEL         a wheel file to install instead of the released package (copied into the work dir)
#   KRISHIV_MEMORY_LIMIT  krishiv.memory.limit of the solution (default: the engine's own default)
#   DBB_RUN_MEMORY        memory of the container that runs the solutions (default 16g); the answer a solution
#                         holds is outside the engine's limit, so keep the limit well below this
#                         (measured with 0.3.0: the 1e8 join with an 8g limit reaches 16g and one set is
#                         killed there; give the 1e8 join 24g)
#   DBB_GEN_MEMORY        memory of the container that generates data (default 24g; 1e9 needs far more: the R
#                         generator holds the whole table)
#   DBB_COMMIT            the benchmark commit to check out (default: the one below)
#   DBB_DATA_DIR          a directory that already holds the CSVs (the benchmark's file names): nothing is
#                         generated or deleted, and a data set whose CSV is missing is skipped
#   DBB_DATA              only data sets whose name matches this extended regular expression
# Disk: a 1e8 group-by CSV is 5 GB, a 1e9 one about 50 GB; each solution keeps its own copy while it runs.
set -euo pipefail

work=${1:?usage: dryrun.sh <work dir> <rows> [groupby|join]...}
rows=${2:?usage: dryrun.sh <work dir> <rows> [groupby|join]...}
shift 2
tasks=("$@")
[[ ${#tasks[@]} -gt 0 ]] || tasks=(groupby join)
case "$rows" in 1e7 | 1e8 | 1e9) ;; *) echo "rows must be 1e7, 1e8 or 1e9" >&2; exit 2 ;; esac

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
image=${DBB_IMAGE:-krishiv-dbbench:2}
machine=${DBB_MACHINE_TYPE:-c6id.metal}
case "$machine" in c6id.metal | c6id.8xlarge | c6id.4xlarge) ;; *) echo "unknown DBB_MACHINE_TYPE $machine" >&2; exit 2 ;; esac
read -r -a solutions <<<"${DBB_SOLUTIONS:-duckdb krishiv}"
for s in "${solutions[@]}"; do
  case "$s" in duckdb | polars | datafusion | spark | krishiv) ;; *) echo "unknown solution $s" >&2; exit 2 ;; esac
done
commit=${DBB_COMMIT:-2f05a6f}
mkdir -p "$work"
work=$(cd "$work" && pwd)
board=$work/db-benchmark

docker image inspect "$image" >/dev/null 2>&1 || docker build -q -t "$image" "$here"

wheel=
if [[ -n ${KRISHIV_WHEEL:-} ]]; then
  cp -f "$KRISHIV_WHEEL" "$work/"
  wheel=/dbb/$(basename "$KRISHIV_WHEEL")
fi

data_mount=()
if [[ -n ${DBB_DATA_DIR:-} ]]; then data_mount=(-v "$(cd "$DBB_DATA_DIR" && pwd):/work/data:ro"); fi

# box <memory> <command...>: run a command in the container, in the benchmark checkout, as this user.
box() {
  local mem=$1
  shift
  docker run --rm --user "$(id -u):$(id -g)" --memory "$mem" --memory-swap "$mem" \
    -v "$board:/work" -v "$work:/dbb:ro" "${data_mount[@]}" -w /work \
    -e HOME=/work/.home -e IGNORE_SWAP=true -e TEST_RUN=true -e TEST_MOUNT_DIR=/work/mount \
    -e MACHINE_TYPE="$machine" -e KRISHIV_WHEEL="$wheel" -e KRISHIV_ON_DISK -e KRISHIV_MEMORY_LIMIT \
    "$image" "$@"
}

if [[ ! -d $board ]]; then
  git clone -q https://github.com/duckdblabs/db-benchmark "$board"
  git -C "$board" checkout -q "$commit"
  (cd "$here/.." && uv run -q python -m krishiv_bench.dbbench_solution --checkout "$board")
  sed -i -e 's/^export DO_REPORT=.*/export DO_REPORT=false/' -e 's/^export DO_PUBLISH=.*/export DO_PUBLISH=false/' \
    -e 's/^export FORCE_RUN=.*/export FORCE_RUN=true/' "$board/run.conf"
  mkdir -p "$board/.home" "$board/mount" "$board/data"
  # The checkout carries the published results; the dry run's files start with the header alone.
  for f in time logs; do
    mv "$board/$f.csv" "$board/$f.published.csv"
    head -1 "$board/$f.published.csv" >"$board/$f.csv"
  done
fi
sed -i "s/^export RUN_SOLUTIONS=.*/export RUN_SOLUTIONS=\"${solutions[*]}\"/" "$board/run.conf"
for s in "${solutions[@]}"; do
  # A setup that ended well leaves <solution>/.setup-done and is kept. The virtualenv <solution>/py-<solution>
  # alone does not say so: the setup scripts make it before they install, so a setup that failed half way has one.
  if [[ ! -e $board/$s/.setup-done ]]; then
    box 4g "./$s/setup-$s.sh"
    touch "$board/$s/.setup-done"
  fi
done

# one <task> <generator> <data set> <nrow,k,na,sort> <generator arguments...>
one() {
  local task=$1 gen=$2 name=$3 fields=$4
  shift 4
  if [[ -n ${DBB_DATA:-} && ! $name =~ $DBB_DATA ]]; then return 0; fi
  echo "=== $name $(date +%H:%M:%S), free $(df -BG --output=avail "$work" | tail -1 | tr -d ' ')"
  if [[ -n ${DBB_DATA_DIR:-} ]]; then
    # A join reads three more tables, named as the benchmark's helpers name them (rows / 1e6, / 1e3 and rows).
    local need=("$name") e=${rows#1e} f
    if [[ $task == join ]]; then need+=("${name/NA/1e$((e - 6))}" "${name/NA/1e$((e - 3))}" "${name/NA/$rows}"); fi
    for f in "${need[@]}"; do
      if [[ ! -f $DBB_DATA_DIR/$f.csv ]]; then
        echo "SKIPPED: no $f.csv in $DBB_DATA_DIR"
        return 0
      fi
    done
  elif ! box "${DBB_GEN_MEMORY:-24g}" bash -c "cd data && Rscript ../_data/$gen $*"; then
    echo "GENERATOR FAILED: $name"
    rm -f "$board"/data/*_"${rows}"_*.csv
    failed=1
    return 0
  fi
  sed -i "s/^export RUN_TASKS=.*/export RUN_TASKS=\"$task\"/" "$board/run.conf"
  printf 'task,data,nrow,k,na,sort,active\n%s,%s,%s,1\n' "$task" "$name" "$fields" >"$board/_control/data.csv"
  # The launcher removes a solution's .ret only when it starts that solution, and the checkout outlives this run:
  # a .ret of an earlier run must not stand in for a solution that never started.
  rm -f "$board/run.lock" "$board"/out/run_*_"${task}"_"${name}".ret
  box "${DBB_RUN_MEMORY:-16g}" bash -c "$sampled_run" 2>&1 | grep -E '^(start|finish|# Bench)|error|Error|timed out|Killed' || true
  for s in "${solutions[@]}"; do
    if [[ $(cat "$board/out/run_${s}_${task}_${name}.ret" 2>/dev/null) != 0 ]]; then
      echo "FAILED: $s $task $name (see $board/out/run_${s}_${task}_${name}.err)"
      failed=1
    fi
  done
  [[ -n ${DBB_DATA_DIR:-} ]] || rm -f "$board"/data/*_"${rows}"_*.csv
  rm -rf "$board"/mount/*
}

# run.sh with the container's CPU counter beside it: "<epoch seconds> <usage in microseconds>" five times a second in
# cpu.samples of the checkout. dbbench_samebox cuts each question's window out of it. The solutions' scripts stay as
# they are, and the loop waits on a pipe nobody writes to, so it starts no process once it runs. No samples without
# cgroup v2, or when the container sees the host's groups (--cgroupns=host): the counter there is the whole machine's.
# The file is appended to across runs of one checkout, as the benchmark's own time.csv is: the report reads both.
# shellcheck disable=SC2016  # expanded by the bash in the container
sampled_run='
stat=/sys/fs/cgroup/cpu.stat
sample() {
  local LC_ALL=C key usage
  exec 9<> <(:)
  while read -r key usage <"$stat"; do
    echo "$EPOCHREALTIME $usage"
    read -r -t 0.2 -u 9 || true
  done
}
pid= group=
read -r group </proc/self/cgroup || true
if [[ $group == 0::/ && -r $stat ]]; then sample >>cpu.samples 2>/dev/null & pid=$!; fi
status=0
./run.sh || status=$?
[[ -z $pid ]] || kill "$pid"
exit "$status"'

failed=0
for task in "${tasks[@]}"; do
  case "$task" in
    groupby)
      one groupby groupby-datagen.R "G1_${rows}_1e2_0_0" "$rows,1e2,0,0" "$rows" 1e2 0 0
      one groupby groupby-datagen.R "G1_${rows}_1e1_0_0" "$rows,1e1,0,0" "$rows" 1e1 0 0
      one groupby groupby-datagen.R "G1_${rows}_2e0_0_0" "$rows,2e0,0,0" "$rows" 2e0 0 0
      one groupby groupby-datagen.R "G1_${rows}_1e2_0_1" "$rows,1e2,0,1" "$rows" 1e2 0 1
      one groupby groupby-datagen.R "G1_${rows}_1e2_5_0" "$rows,1e2,5,0" "$rows" 1e2 5 0
      ;;
    join)
      one join join-datagen.R "J1_${rows}_NA_0_0" "$rows,NA,0,0" "$rows" 0 0 0
      one join join-datagen.R "J1_${rows}_NA_5_0" "$rows,NA,5,0" "$rows" 0 5 0
      one join join-datagen.R "J1_${rows}_NA_0_1" "$rows,NA,0,1" "$rows" 0 0 1
      ;;
    *) echo "unknown task $task" >&2; exit 2 ;;
  esac
done
echo "=== done $(date +%H:%M:%S), failed=$failed"
exit "$failed"
