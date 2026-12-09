#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Re-runs the failed jobs of one workflow run, once, when every one of them failed because GitHub lost
# the runner or the service broke (0.3.1: a hosted runner was lost mid-build of a CLI binary). A job
# with any other failure annotation (a test, a build error, a timeout) means nothing is re-run. The
# summary jobs of ci.yml (`test`, `hack`, `wheels-ok`) only repeat their needs' result and are not counted.
# Usage: rerun-lost-runners.sh RUN_ID   (env: GH_TOKEN, GITHUB_REPOSITORY)
set -euo pipefail

run_id="${1:?usage: rerun-lost-runners.sh RUN_ID}"
[[ "$run_id" =~ ^[0-9]+$ ]] || { echo "::error::run id is not a number" >&2; exit 2; }
repo="${GITHUB_REPOSITORY:?}"
polls="${POLLS:-60}"
poll_secs="${POLL_SECS:-15}"

# The run that dispatched this one is still finishing: wait for it.
for ((i = 0; ; i++)); do
  state=$(gh api "repos/$repo/actions/runs/$run_id" --jq '[.status, .run_attempt, .conclusion // "none"] | @tsv') ||
    { echo "::error::could not read run $run_id; nothing re-run" >&2; exit 1; }
  read -r status attempt conclusion <<<"$state"
  [ "$status" = completed ] && break
  [ "$i" -lt "$polls" ] || { echo "::error::run $run_id did not finish; nothing re-run" >&2; exit 1; }
  sleep "$poll_secs"
done

if [ "$attempt" != 1 ]; then
  echo "run $run_id is at attempt $attempt: only the first attempt is re-run automatically"
  exit 0
fi
if [ "$conclusion" != failure ]; then
  echo "run $run_id concluded $conclusion: nothing to re-run"
  exit 0
fi

# One line per job that did not succeed or skip: "<id> <conclusion> <summary|job>".
jobs=$(gh api --paginate "repos/$repo/actions/runs/$run_id/jobs?filter=latest&per_page=50" \
  --jq '.jobs[] | select(.conclusion != "success" and .conclusion != "skipped")
    | "\(.id) \(.conclusion) \(if .name | test("(^| / )(test|hack|wheels-ok)$") then "summary" else "job" end)"')

# One line per failure annotation: "infra", "companion" (what a lost runner also prints), "summary"
# (a failed step, all a summary job prints), "timeout" or "other".
classify='.[] | select(.annotation_level == "failure") | .message
  | if test("^(The (hosted|self-hosted) runner(?::? [^\n]*)? lost communication with the server|The runner has received a shutdown signal|The job was not acquired by Runner of type hosted|GitHub Actions has encountered an internal error)")
    then "infra"
    elif test("^(The operation was canceled\\.|Process completed with exit code 143\\.)")
    then "companion"
    elif test("^Process completed with exit code 1\\.")
    then "summary"
    elif test("exceeded the maximum execution time")
    then "timeout"
    else "other" end'

lost=0
while read -r job result role; do
  [ -n "$job" ] || continue
  kinds=$(gh api --paginate "repos/$repo/check-runs/$job/annotations?per_page=100" --jq "$classify")
  if [ "$result" = cancelled ]; then
    # Cancelled beside a failure (fail-fast, a newer run) is fine; a job stopped by its time limit is not.
    grep -qx timeout <<<"$kinds" || continue
  elif [ "$role" = summary ] && grep -qx summary <<<"$kinds" && ! grep -qvx summary <<<"$kinds"; then
    continue
  elif grep -qx infra <<<"$kinds" && ! grep -qvxE 'infra|companion' <<<"$kinds"; then
    lost=$((lost + 1))
    continue
  fi
  echo "job $job did not fail only on infrastructure: nothing re-run"
  exit 0
done <<<"$jobs"
[ "$lost" -gt 0 ] || { echo "run $run_id has no job that lost its runner: nothing re-run"; exit 0; }

echo "every failed job of run $run_id lost its runner or hit a service error: re-running them once"
gh api -X POST "repos/$repo/actions/runs/$run_id/rerun-failed-jobs" >/dev/null
