#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Shell test for .github/scripts/code-scanning-gate.sh. Run: bash
# .github/scripts/test-code-scanning-gate.sh (also run by `cargo nextest` via xtask).
set -euo pipefail

script="$(cd "$(dirname "$0")" && pwd)/code-scanning-gate.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail=0

cat > "$tmp/waivers.json" <<'JSON'
{"alerts": [
  {"number": 7, "reason": "a tarball built in the same job", "review_by": "2027-03-01"},
  {"number": 8, "reason": "old", "review_by": "2026-12-01"},
  {"number": 10, "reason": "for ever", "review_by": "never"}
]}
JSON

# check NAME EXPECTED_STATUS GREP_PATTERN INPUT
check() {
  local name=$1 expected=$2 pattern=$3 input=$4 got=0 out
  out=$(printf '%s' "$input" | bash "$script" --waivers "$tmp/waivers.json" --today 2026-12-07) || got=$?
  # A here-string, not `printf | grep -q`: grep -q exits at the first match and, under pipefail, the writer's SIGPIPE
  # fails the check although the pattern matched.
  if [ "$got" = "$expected" ] && grep -qE "$pattern" <<<"$out"; then
    echo "ok   $name"
  else
    echo "FAIL $name: status $got (expected $expected), output:"
    printf '%s\n' "$out"
    fail=1
  fi
}

alert() { # number security_severity severity
  local sec=null
  [ "$2" = "-" ] || sec="\"$2\""
  printf '{"number":%s,"rule":{"id":"r%s","security_severity_level":%s,"severity":"%s"},"tool":{"name":"osv"},"html_url":"https://x/%s","most_recent_instance":{"location":{"path":"Cargo.lock"}}}\n' \
    "$1" "$1" "$sec" "$3" "$1"
}

check "no alert passes" 0 'Open alerts: 0 critical, 0 high, 0 medium \(0 undocumented\), 0 low\.' ''
check "an empty array passes" 0 '\*\*PASS\*\*' '[]'
check "low alerts pass" 0 '\*\*PASS\*\*' "$(alert 1 low warning)"
check "a high alert fails" 1 '0 critical, 1 high' "$(alert 2 high error)"
check "a critical alert fails" 1 '1 critical, 0 high' "$(alert 3 critical error)"
check "an undocumented medium fails" 1 '1 medium \(1 undocumented\)' "$(alert 4 medium warning)"
check "a documented medium passes" 0 'documented until 2027-03-01: a tarball built' "$(alert 7 medium warning)"
check "an expired waiver fails" 1 'expired 2026-12-01' "$(alert 8 medium warning)"
check "a waiver whose review_by is not a date fails" 1 'review_by never is not YYYY-MM-DD' "$(alert 10 medium warning)"
check "a waiver never covers a high alert" 1 '0 critical, 1 high' "$(alert 7 high error)"
check "no security level: error is high" 1 '0 critical, 1 high' "$(alert 5 - error)"
check "no security level: warning is medium" 1 '1 medium \(1 undocumented\)' "$(alert 6 - warning)"
check "no security level: note is low" 0 '1 low' "$(alert 9 - note)"
check "an array of alerts is read" 1 '\| high \| \[#2\]\(https://x/2\) \| osv \| r2 \| Cargo.lock \| - \|' \
  "[$(alert 2 high error),$(alert 1 low note)]"

got=0
printf 'not json' | bash "$script" --waivers "$tmp/waivers.json" >/dev/null 2>&1 || got=$?
if [ "$got" = 2 ]; then echo "ok   bad input is a usage error"; else echo "FAIL bad input: status $got"; fail=1; fi
got=0
bash "$script" --today yesterday </dev/null >/dev/null 2>&1 || got=$?
if [ "$got" = 2 ]; then echo "ok   a bad date is a usage error"; else echo "FAIL bad date: status $got"; fail=1; fi

exit "$fail"
