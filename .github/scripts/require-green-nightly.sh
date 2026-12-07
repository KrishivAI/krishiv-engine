#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Fails unless a recent completed nightly run (nightly.yml; scheduled on main, or dispatched on a release commit) is green for the jobs that gate a
# release: every job of the `ci` call (the former scheduled ci.yml run) must have succeeded or been skipped, and the
# run must cover $GITHUB_SHA. The heavy nightly jobs (fuzz, coverage floors, golden ratchet) are reported by their own
# issues and do not block binaries or a TestPyPI rehearsal. Needs GH_TOKEN and GITHUB_REPOSITORY / GITHUB_SHA.
set -euo pipefail

: "${GITHUB_REPOSITORY:?}" "${GITHUB_SHA:?}"

# list_jobs <run id> [<jq filter>]: the jobs of a run as TSV (name, conclusion). 50 per page, because GitHub answered
# 502 for 100 per page on a run with 87 jobs; a 5xx is retried (3 tries, 5 s then 15 s apart), any other failure is
# final. Non-zero when the list could not be read, so a partial list never looks green.
list_jobs() {
  local run=$1 filter=${2:-'.jobs[] | [.name, .conclusion] | @tsv'} out err try=1
  err=$(mktemp)
  while :; do
    if out=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run/jobs?per_page=50" --paginate --jq "$filter" 2>"$err"); then
      rm -f "$err"; printf '%s\n' "$out"; return 0
    fi
    if [ "$try" -lt 3 ] && grep -q 'HTTP 5[0-9][0-9]' "$err"; then
      echo "gh: $(head -n1 "$err"); retrying the job list of run $run ($try of 3)" >&2
      sleep $((try == 1 ? 5 : 15)); try=$((try + 1))
    else
      cat "$err" >&2; rm -f "$err"; return 1
    fi
  done
}

# One-time written waiver (release.yml input `nightly_waiver`, "run=<id> jobs=<a,b> reason=<text>"). Narrow on purpose:
# the named run must be a Nightly (heavy) run of nightly.yml on a release/ branch whose head is an ancestor of (or
# equal to) $GITHUB_SHA, and EVERY job of it that is not named must have succeeded or been skipped. The named jobs may
# fail. The waiver is printed into the job summary. Without the input nothing below changes.
if [ -n "${NIGHTLY_WAIVER:-}" ]; then
  if [[ ! "$NIGHTLY_WAIVER" =~ ^run=([0-9]+)[[:space:]]+jobs=([A-Za-z0-9_.,/() -]+)[[:space:]]+reason=(.+)$ ]]; then
    echo "::error::nightly_waiver must read: run=<id> jobs=<a,b> reason=<text>"
    exit 1
  fi
  w_run=${BASH_REMATCH[1]}; w_jobs=${BASH_REMATCH[2]}; w_reason=${BASH_REMATCH[3]}
  info=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$w_run" --jq '[.path, .head_branch, .head_sha, .status, .html_url] | @tsv')
  IFS=$'\t' read -r w_path w_branch w_sha w_status w_url <<<"$info"
  [ "$w_path" = ".github/workflows/nightly.yml" ] || { echo "::error::waiver run $w_run is not a nightly.yml run ($w_path)"; exit 1; }
  [ "$w_status" = completed ] || { echo "::error::waiver run $w_run is not completed ($w_status)"; exit 1; }
  case "$w_branch" in release/*) ;; *) echo "::error::waiver run $w_run is on $w_branch, not a release/ branch"; exit 1 ;; esac
  rel=$(gh api "repos/$GITHUB_REPOSITORY/compare/$w_sha...$GITHUB_SHA" --jq .status)
  case "$rel" in identical | ahead) ;; *) echo "::error::waiver run $w_run ($w_sha) is not an ancestor of $GITHUB_SHA ($rel)"; exit 1 ;; esac
  all=$(list_jobs "$w_run") || { echo "::error::could not list the jobs of waiver run $w_run"; exit 1; }
  [ -n "$all" ] || { echo "::error::waiver run $w_run has no jobs"; exit 1; }
  bad=$(printf '%s\n' "$all" | awk -F'\t' -v named="$w_jobs" 'BEGIN { n = split(named, a, ","); for (i = 1; i <= n; i++) skip[a[i]] = 1 }
    !($1 in skip) && $2 != "success" && $2 != "skipped" { print $1 " (" $2 ")" }')
  if [ -n "$bad" ]; then
    echo "::error::jobs outside the waiver are not green in $w_url"
    printf '%s\n' "$bad"
    exit 1
  fi
  {
    echo "### Nightly waiver (one-time, owner-approved)"
    echo "- run: $w_url (head $w_sha, ancestor of $GITHUB_SHA)"
    echo "- waived jobs: $w_jobs"
    echo "- reason: $w_reason"
  } | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
  exit 0
fi

# 1. A completed Nightly (heavy) run on exactly $GITHUB_SHA decides, scheduled or dispatched by hand (a release branch has
#    no schedule; `gh workflow run nightly.yml --ref <release branch>`, RELEASING.md). The newest such run wins, red or
#    green: a failed run on the release commit is not outvoted by a later green run of other commits.
# 2. Without one: the latest scheduled runs on main that are green and cover $GITHUB_SHA (the run is at or after it).
#    A run dispatched by hand counts only when it ran on exactly the commit (or, for a publish tag, its parent), never
#    when it is merely ahead: a branch with a fix or a skipped job would otherwise cover a broken commit.
nightly="repos/$GITHUB_REPOSITORY/actions/workflows/nightly.yml/runs"

# run_failures <run id>: prints the `ci /` jobs that are neither successful nor skipped; returns 2 when it has no `ci /` jobs.
run_failures() {
  local jobs
  # a failed page request must not leave a partial list that looks green
  jobs=$(list_jobs "$1" '.jobs[] | select(.name | startswith("ci / ")) | [.name, .conclusion] | @tsv') \
    || { echo "::error::could not list the jobs of nightly run $1"; exit 1; }
  [ -n "$jobs" ] || return 2
  printf '%s\n' "$jobs" | awk -F'\t' '$2 != "success" && $2 != "skipped" {print $1 " (" $2 ")"}'
}

# exact_run_decides <sha>: the newest completed nightly run on exactly <sha> decides, red or green. Exits 1 when it is red
# or has no `ci /` jobs; returns 0 when it is green; returns 1... never: returns 3 when there is no run on <sha>.
exact_run_decides() {
  local sha=$1 exact run_id url event rc bad
  # a failed request is not "no run": exit, so a later green run cannot outvote an unread red one
  exact=$(gh api "$nightly?status=completed&head_sha=$sha&per_page=20" \
    --jq '[.workflow_runs[] | select(.event == "schedule" or .event == "workflow_dispatch")] | sort_by(.created_at) | reverse | .[0] | select(. != null) | [.id, .html_url, .event] | @tsv') \
    || { echo "::error::could not list the nightly runs on $sha"; exit 1; }
  [ -n "$exact" ] || return 3
  IFS=$'\t' read -r run_id url event <<<"$exact"
  echo "nightly run on exactly $sha ($event): $url"
  rc=0; bad=$(run_failures "$run_id") || rc=$?
  if [ "$rc" = 2 ]; then echo "::error::the nightly run has no 'ci /' jobs: $url"; exit 1; fi
  if [ -n "$bad" ]; then
    echo "::error::the newest nightly run on $sha has failing CI jobs: $url"
    printf '%s\n' "$bad"
    exit 1
  fi
  echo "the nightly run is green on $sha"
  return 0
}

# The candidate list is read BEFORE the exact-commit checks, so a run on the commit that completes meanwhile is seen by
# them and cannot be outvoted by an older green scheduled run. Scheduled runs on main only, filtered in the request.
runs_failed=0
runs=$(gh api "$nightly?status=completed&event=schedule&branch=main&per_page=30" \
  --jq '.workflow_runs[] | select(.event == "schedule" and .head_branch == "main") | [.id, .head_sha, .html_url, .event] | @tsv') \
  || runs_failed=1 # fatal only when the exact-commit checks below do not decide

rc=0; exact_run_decides "$GITHUB_SHA" || rc=$?
[ "$rc" = 0 ] && exit 0

# A publish tag (RELEASING.md "Publish tag"): exactly one commit that changes only files under .github/, whose
# parent the run covers. The file list is paginated at 300: refuse longer.
tag=$(gh api "repos/$GITHUB_REPOSITORY/commits/$GITHUB_SHA" --jq '[(.parents | length), (.parents[0].sha // ""), ([.files[] | (.filename, (.previous_filename // empty)) | select(startswith(".github/") | not)] | length), (.files | length)] | @tsv')
IFS=$'\t' read -r nparents parent outside nfiles <<<"$tag"
publish_tag=0
if [ "$nparents" = 1 ] && [ "$outside" = 0 ] && [ "$nfiles" -lt 300 ]; then publish_tag=1; fi
if [ "$publish_tag" = 1 ]; then
  # a completed run on exactly the parent decides for the publish tag, red or green
  rc=0; exact_run_decides "$parent" || rc=$?
  if [ "$rc" = 0 ]; then echo "$GITHUB_SHA is one .github-only commit on $parent"; exit 0; fi
fi

if [ "$runs_failed" = 1 ]; then
  echo "::error::could not list the scheduled nightly runs"
  exit 1
fi
if [ -z "$runs" ]; then
  echo "::error::no completed scheduled nightly run on main and none on the release commit; run the nightly on the release commit and retry"
  exit 1
fi

first_problem=""
while IFS=$'\t' read -r run_id run_sha url event; do
  [ -n "$run_id" ] || continue
  echo "candidate nightly run ($event): $run_sha ($url)"
  rc=0; bad=$(run_failures "$run_id") || rc=$?
  if [ "$rc" = 2 ]; then
    first_problem=${first_problem:-"the nightly run has no 'ci /' jobs: $url"}
    continue
  fi
  if [ -n "$bad" ]; then
    first_problem=${first_problem:-"the nightly run has failing CI jobs: $url"$'\n'"$bad"}
    continue
  fi
  # covers <base>: this scheduled run on main is at <base> or ahead of it
  covers() {
    local st
    st=$(gh api "repos/$GITHUB_REPOSITORY/compare/$1...$run_sha" --jq .status)
    [ "$st" = identical ] || [ "$st" = ahead ]
  }
  if covers "$GITHUB_SHA"; then
    echo "the nightly run covers $GITHUB_SHA"
    exit 0
  fi
  if [ "$publish_tag" = 1 ] && covers "$parent"; then
    echo "$GITHUB_SHA is one .github-only commit on $parent, which the nightly run ($run_sha) covers"
    exit 0
  fi
  first_problem=${first_problem:-"the green nightly run ($run_sha) does not cover $GITHUB_SHA; run the nightly on the release commit (gh workflow run nightly.yml --ref <branch>) or wait for the next scheduled one"}
done <<<"$runs"

echo "::error::$first_problem"
exit 1
