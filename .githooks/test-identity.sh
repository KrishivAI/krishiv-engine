#!/usr/bin/env sh
# SPDX-License-Identifier: Apache-2.0
# Shell test for .githooks/check-identity.sh with the real allowlist (also run by xtask/tests/policy.rs).
set -eu
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR KRISHIV_ALLOWED_EMAILS_FILE
hooks=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git init -q -b main "$tmp/work"
cd "$tmp/work"
mkdir -p .githooks
cp "$hooks/check-identity.sh" "$hooks/allowed-emails.txt" .githooks/
GOOD=44522021+techgopal@users.noreply.github.com
TYPO=44521022+techgopal@users.noreply.github.com
fail() { echo "FAIL: $*" >&2; exit 1; }
msg() { printf 'subject\n\n%s\n' "$1" > "$tmp/m"; }
run() { GIT_AUTHOR_NAME=a GIT_AUTHOR_EMAIL=$1 GIT_COMMITTER_NAME=a GIT_COMMITTER_EMAIL=$1 sh .githooks/check-identity.sh message "$tmp/m" 2>&1; }

msg "Signed-off-by: a <$GOOD>"
run "$GOOD" >/dev/null || fail "allowed author and trailer refused"
echo "ok: allowed identity accepted"
msg "Signed-off-by: s <343708768+shehatathe@users.noreply.github.com>"
run "$GOOD" >/dev/null || fail "second allowed identity refused"
echo "ok: second allowed identity accepted"

out=$(run "$TYPO") && fail "typo author accepted"
case "$out" in *"author: $TYPO"*) echo "ok: 44521022 typo author refused, named" ;; *) fail "no message naming it: $out" ;; esac
msg "Signed-off-by: IG-ABHINAV <IG-ABHINAV@users.noreply.github.com>"
out=$(run "$GOOD") && fail "unlisted contributor accepted"
case "$out" in *"ig-abhinav@users.noreply.github.com"*|*"IG-ABHINAV@users.noreply.github.com"*) echo "ok: unlisted contributor refused, named" ;; *) fail "unnamed: $out" ;; esac
msg "Signed-off-by: a <$TYPO>"
out=$(run "$GOOD") && fail "typo sign-off accepted"
case "$out" in *"$TYPO"*) echo "ok: 44521022 typo sign-off refused, named" ;; *) fail "unnamed: $out" ;; esac
msg "co-authored-by: Z <z@example.com>"
out=$(run "$GOOD") && fail "foreign Co-authored-by accepted"
case "$out" in *"z@example.com"*) echo "ok: foreign Co-authored-by refused" ;; *) fail "unnamed: $out" ;; esac
msg "Signed-off-by: A <$(echo "$GOOD" | tr a-z A-Z)>"
run "$GOOD" >/dev/null || fail "case-different allowed email refused"
echo "ok: comparison ignores case"
GIT_AUTHOR_NAME=a GIT_AUTHOR_EMAIL=$TYPO sh .githooks/check-identity.sh author 2>/dev/null && fail "pre-commit mode accepted typo"
echo "ok: pre-commit mode refuses the typo author"
msg "Signed-off-by: Stranger <>"
out=$(run "$GOOD") && fail "empty trailer email accepted"
echo "ok: empty trailer email refused"
GIT_AUTHOR_NAME=a GIT_AUTHOR_EMAIL= sh .githooks/check-identity.sh author 2>/dev/null && fail "empty author email accepted"
echo "ok: empty author email refused"
