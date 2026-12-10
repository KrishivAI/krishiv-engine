#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# The code-scanning gate of a release (0.3.1 retro RR-11(d)): no open high or critical
# alert, and no medium one that is not documented. Run daily on every open release branch by
# release-branch-daily.yml (its digest goes to the release captain) and at T-3 by hand:
#
#   gh api --paginate "repos/KrishivAI/krishiv-engine/code-scanning/alerts?state=open" --jq '.[]' |
#     bash .github/scripts/code-scanning-gate.sh
#
# Reads the open alerts on stdin as JSON objects (one array, or the objects one after the other)
# and prints a Markdown digest. The level of an alert is its rule's security severity
# (`low`, `medium`, `high`, `critical`); a rule without one (a lint, not a vulnerability) takes
# it from its plain severity: `error` is high, `warning` medium, anything else low.
#
# A medium alert is documented by an entry in the waiver file (default
# .github/code-scanning-mediums.json): `{"alerts": [{"number": 136, "reason": "...",
# "review_by": "YYYY-MM-DD"}]}`. An entry past its review date, or whose review_by is not such a date,
# documents nothing. High and
# critical alerts are never waived: fix them or dismiss them on GitHub with a written reason.
#
# Exit status: 0 when the gate passes, 1 when it fails, 2 on a usage or input error.
set -euo pipefail

usage() {
  echo "usage: <open alerts JSON> | $0 [--waivers FILE] [--today YYYY-MM-DD]" >&2
  exit 2
}

waivers="$(cd "$(dirname "$0")/.." && pwd)/code-scanning-mediums.json"
today=$(date -u +%F)
while [ $# -gt 0 ]; do
  case "$1" in
    --waivers) [ $# -ge 2 ] || usage; waivers=$2; shift 2 ;;
    --today) [ $# -ge 2 ] || usage; today=$2; shift 2 ;;
    *) usage ;;
  esac
done
case "$today" in
  [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]) ;;
  *) usage ;;
esac

if [ -f "$waivers" ]; then
  waiver_json=$(jq -c '.alerts // []' "$waivers") || { echo "bad waiver file $waivers" >&2; exit 2; }
else
  waiver_json='[]'
fi

# One alert per line: level, number, tool, rule, path, URL, waiver state.
rows=$(jq -s -r --argjson waivers "$waiver_json" --arg today "$today" '
  [.[] | if type == "array" then .[] else . end]
  | sort_by(.number)
  | .[]
  | (.rule.security_severity_level // (
      if .rule.severity == "error" then "high"
      elif .rule.severity == "warning" then "medium"
      else "low" end)) as $level
  | .number as $n
  | ([$waivers[] | select(.number == $n)][0]) as $w
  | (if $level != "medium" then "-"
     elif $w == null then "undocumented"
     elif (($w.review_by // "") | tostring | test("^[0-9]{4}-[0-9]{2}-[0-9]{2}$") | not)
       then "undocumented (review_by \(($w.review_by // "(none)") | tostring) is not YYYY-MM-DD)"
     elif ($w.review_by // "") < $today then "expired \($w.review_by // "(no date)")"
     else "documented until \($w.review_by): \($w.reason // "")" end) as $state
  | [$level, ($n | tostring), (.tool.name // "?"), (.rule.id // "?"),
     (.most_recent_instance.location.path // "-"), (.html_url // "-"), $state]
  | @tsv
') || { echo "the alerts on stdin are not JSON" >&2; exit 2; }

count() { printf '%s\n' "$rows" | awk -F'\t' -v p="$1" 'NF && $1 ~ p' | wc -l | tr -d ' '; }
critical=$(count '^critical$')
high=$(count '^high$')
medium=$(count '^medium$')
low=$(count '^low$')
undocumented=$(printf '%s\n' "$rows" | awk -F'\t' 'NF && $1 == "medium" && $7 !~ /^documented/' | wc -l | tr -d ' ')

echo "## Code-scanning gate, $today"
echo
echo "Open alerts: $critical critical, $high high, $medium medium ($undocumented undocumented), $low low."
echo
if [ -n "$rows" ]; then
  echo "| Level | Alert | Tool | Rule | Path | Medium waiver |"
  echo "| --- | --- | --- | --- | --- | --- |"
  printf '%s\n' "$rows" | awk -F'\t' 'NF {
    alert = ($6 == "-") ? "#" $2 : "[#" $2 "](" $6 ")"
    gsub(/\|/, "\\|", $7)
    print "| " $1 " | " alert " | " $3 " | " $4 " | " $5 " | " $7 " |"
  }'
  echo
fi

if [ $((critical + high + undocumented)) -gt 0 ]; then
  echo "**FAIL**: fix each high or critical alert (or dismiss it on GitHub with a written reason);"
  echo "document each medium one in .github/code-scanning-mediums.json (reason, review date) or fix it."
  exit 1
fi
echo "**PASS**: no open high or critical alert, every medium alert documented."
