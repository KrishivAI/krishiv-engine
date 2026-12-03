#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Shell test for .github/scripts/main-measure-needed.sh with a fake `gh` on PATH.
# Run: bash .github/scripts/test-main-measure-needed.sh (also run by `cargo nextest` via xtask).
set -euo pipefail

dir="$(cd "$(dirname "$0")" && pwd)"
script="$dir/main-measure-needed.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/bin" "$tmp/pulls"

# The fake serves repos/R/commits/SHA/pulls from $tmp/pulls/SHA (default: none),
# through the real --jq filter; FAKE_FAILS=true fails every call.
cat > "$tmp/bin/gh" <<'FAKE'
#!/usr/bin/env bash
set -euo pipefail
[ "$1" = api ] || exit 2
[ "${FAKE_FAILS:-false}" = true ] && exit 1
sha=${2#*/commits/}
file="$FAKE_PULLS/${sha%/pulls}"
if [ -f "$file" ]; then jq -r "$4" "$file"; fi
FAKE
chmod +x "$tmp/bin/gh"

git init -q "$tmp/repo"
cd "$tmp/repo"
git config user.email t@example.com
git config user.name t
commit() { echo "$1" > f; git add f; git commit -q -m "$1"; git rev-parse HEAD; }
base=$(commit base)
first=$(commit first)
second=$(commit second)

pull() { # sha merged_at(JSON) label...
  local sha=$1 merged=$2
  shift 2
  jq -n --argjson merged "$merged" \
    '[{number: 7, merged_at: $merged, labels: ($ARGS.positional | map({name: .}))}]' \
    --args "$@" > "$tmp/pulls/$sha"
}

check() { # name expected
  local got
  got=$(PATH="$tmp/bin:$PATH" FAKE_PULLS="$tmp/pulls" RETRY_SLEEP=0 GH_TOKEN=x REPO=o/r \
    BEFORE_SHA=$base AFTER_SHA=$second bash "$script" 2>/dev/null) || got="exit $?"
  if [ "$got" != "$2" ]; then
    echo "FAIL $1: want '$2', got '$got'" >&2
    exit 1
  fi
  echo "ok $1"
}

merged='"2026-01-01T00:00:00Z"'
check "no pull request" false
pull "$first" "$merged" documentation size-approved
check "other labels" false
pull "$first" "$merged"
check "no labels" false
pull "$first" "$merged" budget-approved
check "budget-approved on an earlier commit of the push" true
pull "$first" "$merged"
pull "$second" "$merged" bug unsafe-reviewed
check "unsafe-reviewed among other labels" true
pull "$second" null unsafe-reviewed
check "an unmerged pull request does not count" false
pull "$base" "$merged" budget-approved
check "the commit already on main is not looked up" false
FAKE_FAILS=true check "an API failure fails" "exit 1"
