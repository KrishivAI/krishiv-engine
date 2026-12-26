#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Decides whether a push to main must be measured (main-measure.yml): it must when
# one of the pushed commits came from a pull request whose growth an owner approved
# (label `budget-approved` or `unsafe-reviewed`). Until main is measured after such
# a merge, later pull requests are compared with the older measurement and fail on
# growth they did not add. A merge queue pushes several commits at once, so every
# commit of BEFORE_SHA..AFTER_SHA is looked up. Prints `true` or `false` on stdout;
# an API failure fails the script.
# Env: GH_TOKEN, REPO, BEFORE_SHA, AFTER_SHA, RETRY_SLEEP (default 5). Runs in a
# checkout with the history between the two commits.
set -euo pipefail
for v in GH_TOKEN REPO BEFORE_SHA AFTER_SHA; do
  if [ -z "${!v:-}" ]; then
    echo "::error::$v is required" >&2
    exit 1
  fi
done

commits=$(git rev-list "$BEFORE_SHA..$AFTER_SHA")
for sha in $commits; do
  # Three tries, 5 and 10 seconds apart (transient API errors).
  n=1
  until labels=$(gh api "repos/$REPO/commits/$sha/pulls" \
    --jq '.[] | select(.merged_at != null) | .number as $n | .labels[] | "\($n) \(.name)"'); do
    if [ "$n" -ge 3 ]; then
      echo "::error::cannot read the pull requests of $sha" >&2
      exit 1
    fi
    sleep $((${RETRY_SLEEP:-5} * n))
    n=$((n + 1))
  done
  while read -r number label; do
    case "$label" in
      budget-approved | unsafe-reviewed)
        echo "measuring main: #$number merged in ${sha:0:12} carries $label" >&2
        echo true
        exit 0
        ;;
    esac
  done <<< "$labels"
done
echo "no pushed commit carries an approved-growth label; the nightly measurement covers it" >&2
echo false
