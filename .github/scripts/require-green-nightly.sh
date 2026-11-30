#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Fails unless a recent completed nightly run (nightly.yml; scheduled on main, or dispatched on a release commit) is green for the jobs that gate a
# release: every job of the `ci` call (the former scheduled ci.yml run) must have succeeded or been skipped, and the
# run must cover $GITHUB_SHA. The heavy nightly jobs (fuzz, coverage floors, golden ratchet) are reported by their own
# issues and do not block binaries or a TestPyPI rehearsal. Needs GH_TOKEN and GITHUB_REPOSITORY / GITHUB_SHA.
set -euo pipefail

: "${GITHUB_REPOSITORY:?}" "${GITHUB_SHA:?}"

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
  all=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$w_run/jobs?per_page=100" --paginate --jq '.jobs[] | [.name, .conclusion] | @tsv')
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

# A completed Nightly (heavy) run on exactly $GITHUB_SHA counts whether it was scheduled or dispatched by hand (a release
# branch has no schedule); its `ci /` jobs are checked below like any other run. Otherwise the latest scheduled run on main.
# Candidates: the latest completed nightly runs, scheduled (on main) or dispatched by hand on a release commit
# (`gh workflow run nightly.yml --ref <release branch>`, RELEASING.md). The first one that is green and covers
# $GITHUB_SHA wins; the newest failure is reported when none does.
runs=$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/nightly.yml/runs?status=completed&per_page=30" \
  --jq '.workflow_runs[] | select(.event == "schedule" or .event == "workflow_dispatch") | [.id, .head_sha, .html_url, .event] | @tsv')
if [ -z "$runs" ]; then
  echo "::error::no completed nightly run (scheduled or dispatched); run the nightly on the release commit and retry"
  exit 1
fi

# A publish tag (RELEASING.md "Publish tag"): exactly one commit that changes only files under .github/, whose
# parent the run covers. The file list is paginated at 300: refuse longer.
tag=$(gh api "repos/$GITHUB_REPOSITORY/commits/$GITHUB_SHA" --jq '[(.parents | length), (.parents[0].sha // ""), ([.files[] | (.filename, (.previous_filename // empty)) | select(startswith(".github/") | not)] | length), (.files | length)] | @tsv')
IFS=$'\t' read -r nparents parent outside nfiles <<<"$tag"

first_problem=""
while IFS=$'\t' read -r run_id run_sha url event; do
  [ -n "$run_id" ] || continue
  echo "candidate nightly run ($event): $run_sha ($url)"
  jobs=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run_id/jobs?per_page=100" --paginate --jq '.jobs[] | select(.name | startswith("ci / ")) | [.name, .conclusion] | @tsv')
  if [ -z "$jobs" ]; then
    first_problem=${first_problem:-"the nightly run has no 'ci /' jobs: $url"}
    continue
  fi
  bad=$(printf '%s\n' "$jobs" | awk -F'\t' '$2 != "success" && $2 != "skipped" {print $1 " (" $2 ")"}')
  if [ -n "$bad" ]; then
    first_problem=${first_problem:-"the nightly run has failing CI jobs: $url"$'\n'"$bad"}
    continue
  fi
  status=$(gh api "repos/$GITHUB_REPOSITORY/compare/$GITHUB_SHA...$run_sha" --jq .status)
  case "$status" in
    identical | ahead)
      echo "the nightly run covers $GITHUB_SHA ($status)"
      exit 0
      ;;
  esac
  if [ "$nparents" = 1 ] && [ "$outside" = 0 ] && [ "$nfiles" -lt 300 ]; then
    covered=$(gh api "repos/$GITHUB_REPOSITORY/compare/$parent...$run_sha" --jq .status)
    if [ "$covered" = identical ] || [ "$covered" = ahead ]; then
      echo "$GITHUB_SHA is one .github-only commit on $parent, which the nightly run ($run_sha) covers"
      exit 0
    fi
  fi
  first_problem=${first_problem:-"the green nightly run ($run_sha) does not include $GITHUB_SHA ($status); run the nightly on the release commit (gh workflow run nightly.yml --ref <branch>) or wait for the next one"}
done <<<"$runs"

echo "::error::$first_problem"
exit 1
