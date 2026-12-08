#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Re-runs the failed jobs of one workflow run, once, when every one of them failed because GitHub lost
# the runner or the service broke (0.3.1: a hosted runner was lost mid-build of a CLI binary). A job
# with any other failure annotation (a test, a build error, a timeout) means nothing is re-run.
# Usage: rerun-lost-runners.sh RUN_ID   (env: GH_TOKEN, GITHUB_REPOSITORY)
set -euo pipefail

run_id="${1:?usage: rerun-lost-runners.sh RUN_ID}"
[[ "$run_id" =~ ^[0-9]+$ ]] || { echo "::error::run id is not a number" >&2; exit 2; }
repo="${GITHUB_REPOSITORY:?}"
polls="${POLLS:-60}"
poll_secs="${POLL_SECS:-15}"

# The run that dispatched this one is still finishing: wait for it.
for ((i = 0; ; i++)); do
  read -r status attempt conclusion < <(gh api "repos/$repo/actions/runs/$run_id" \
    --jq '[.status, .run_attempt, .conclusion // "none"] | @tsv')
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

failed=$(gh api --paginate "repos/$repo/actions/runs/$run_id/jobs?filter=latest&per_page=50" \
  --jq '.jobs[] | select(.conclusion != "success" and .conclusion != "skipped" and .conclusion != "cancelled") | .id')
[ -n "$failed" ] || { echo "run $run_id has no failed job"; exit 0; }

# One line per failure annotation: "infra", "companion" (what a lost runner also prints) or "other".
classify='.[] | select(.annotation_level == "failure") | .message
  | if test("^(The (hosted|self-hosted) runner(:? [^\n]*)? lost communication with the server|The runner has received a shutdown signal|The job was not acquired by Runner of type hosted|GitHub Actions has encountered an internal error)")
    then "infra"
    elif test("^(The operation was canceled\\.|Process completed with exit code 143\\.)")
    then "companion"
    else "other" end'

for job in $failed; do
  kinds=$(gh api "repos/$repo/check-runs/$job/annotations?per_page=100" --jq "$classify")
  if ! grep -qx infra <<<"$kinds" || grep -qx other <<<"$kinds"; then
    echo "job $job did not fail only on infrastructure: nothing re-run"
    exit 0
  fi
done

echo "every failed job of run $run_id lost its runner or hit a service error: re-running them once"
gh api -X POST "repos/$repo/actions/runs/$run_id/rerun-failed-jobs" >/dev/null
