#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Shell test for .github/scripts/open-release-branches.sh. Run: bash
# .github/scripts/test-open-release-branches.sh (also run by `cargo nextest` via xtask).
set -euo pipefail

script="$(cd "$(dirname "$0")" && pwd)/open-release-branches.sh"
fail=0

check() {
  local name=$1 expected=$2 input=$3 got
  shift 3
  got=$(printf '%s' "$input" | bash "$script" "$@")
  if [ "$got" = "$expected" ]; then
    echo "ok   $name"
  else
    echo "FAIL $name: expected $expected, got $got"
    fail=1
  fi
}

h=0123456789abcdef0123456789abcdef01234567

check "no release branch" '[]' "$h	refs/heads/main
$h	refs/tags/v0.3.0
"
check "no release branch, with main" '["main"]' "$h	refs/heads/main
" --with-main
check "released branches are closed, an RC tag does not close one" '["release/0.3.1"]' "$h	refs/heads/main
$h	refs/heads/release/0.3.0
$h	refs/heads/release/0.3.1
$h	refs/tags/v0.3.0
$h	refs/tags/v0.3.0^{}
$h	refs/tags/v0.3.1-rc3
$h	refs/tags/v0.3.1-rc3^{}
"
check "a peeled tag alone closes the branch" '[]' "$h	refs/heads/release/0.3.1
$h	refs/tags/v0.3.1^{}
"
check "newest version first, main first" '["main","release/0.10.0","release/0.4.1","release/0.4.0"]' "$h	refs/heads/release/0.4.0
$h	refs/heads/release/0.10.0
$h	refs/heads/release/0.4.1
" --with-main
check "names that are not release/X.Y.Z are ignored" '["release/1.0.0"]' "$h	refs/heads/release/1.0.0
$h	refs/heads/release/notes
$h	refs/heads/release/1.0.0/fix
$h	refs/heads/p3/release/2.0.0
$h	refs/heads/release/1.0
"

if bash "$script" --bogus < /dev/null > /dev/null 2>&1; then
  echo "FAIL an unknown argument is refused"
  fail=1
else
  echo "ok   an unknown argument is refused"
fi

exit $fail
