#!/usr/bin/env sh
# SPDX-License-Identifier: Apache-2.0
# Shell test for .githooks/pre-push (P2-T134): pushes to a local bare remote.
# Run: sh .githooks/test-pre-push.sh   (also run by `cargo nextest` via xtask).
set -eu

hooks=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export GIT_AUTHOR_NAME=T GIT_AUTHOR_EMAIL=t@example.com GIT_COMMITTER_NAME=T GIT_COMMITTER_EMAIL=t@example.com
unset KRISHIV_ALLOW_MAIN_PUSH || true

git init -q --bare "$tmp/remote.git"
git init -q -b main "$tmp/work"
cd "$tmp/work"
mkdir "$tmp/hooks" && cp "$hooks/pre-push" "$hooks/scope.sh" "$tmp/hooks/"
git config core.hooksPath "$tmp/hooks"
git config commit.gpgsign false
git remote add origin "$tmp/remote.git"
echo 1 > f && git add f && git commit -q -m one

fail() { echo "FAIL: $*" >&2; exit 1; }
expect_refused() {
  desc=$1; shift
  if out=$("$@" 2>&1); then fail "$desc was allowed"; fi
  case "$out" in *"pre-push: refusing"*) ;; *) fail "$desc was not refused by the hook: $out" ;; esac
  echo "ok: $desc refused by the hook"
}
expect_ok() { desc=$1; shift; "$@" >/dev/null 2>&1 || fail "$desc was refused"; echo "ok: $desc allowed"; }

expect_refused "push to main" git push origin main
expect_refused "push HEAD:main" git push origin HEAD:main

git switch -q -c feature/x
expect_ok "feature push" git push origin feature/x
echo 2 >> f && git commit -q -am two
expect_ok "feature fast-forward push" git push origin feature/x

# Rewrite history locally, then force.
git reset -q --hard HEAD~1
echo 3 >> f && git commit -q -am three
if git push origin feature/x >/dev/null 2>&1; then fail "plain non-ff push was allowed"; fi
echo "ok: plain non-ff push rejected (by git itself)"
expect_refused "--force push" git push --force origin feature/x
expect_refused "--force-with-lease push" git push --force-with-lease origin feature/x
expect_ok "feature delete" git push origin --delete feature/x

KRISHIV_ALLOW_MAIN_PUSH=1 git push -q origin main >/dev/null 2>&1 || fail "override did not allow main push"
echo "ok: override allows main push"
git switch -q -c feature/y
git push -q origin feature/y >/dev/null 2>&1
git reset -q --hard HEAD~0 && echo 4 >> f && git commit -q --amend -am four
KRISHIV_ALLOW_MAIN_PUSH=1 git push -q --force origin feature/y >/dev/null 2>&1 || fail "override did not allow force push"
echo "ok: override allows force push"

# Pinned ruff on changed Python files, with a fake uvx that records its calls.
git switch -q main
mkdir -p python "$tmp/fakebin"
printf '[[package]]\nname = "ruff"\nversion = "9.8.7"\nsource = {}\n' > python/uv.lock
git add python/uv.lock && git commit -q -m lock
KRISHIV_ALLOW_MAIN_PUSH=1 git push -q origin main >/dev/null 2>&1
cat > "$tmp/fakebin/uvx" <<'FAKE'
#!/bin/sh
echo "$*" >> "$FAKE_UVX_LOG"
exit "${FAKE_UVX_RC:-0}"
FAKE
chmod +x "$tmp/fakebin/uvx"
export FAKE_UVX_LOG="$tmp/uvx.log"
git switch -q -c feature/py
echo 'x = 1' > python/a.py && git add python/a.py && git commit -q -m py
: > "$FAKE_UVX_LOG"
KRISHIV_UVX="$tmp/fakebin/uvx" expect_ok "python push with passing ruff" git push origin feature/py
grep -q 'ruff@9.8.7 format --check python/a.py' "$FAKE_UVX_LOG" || fail "format --check not run with the pinned version"
grep -q 'ruff@9.8.7 check python/a.py' "$FAKE_UVX_LOG" || fail "check not run with the pinned version"
echo 'x=2' >> python/a.py && git commit -q -am py2
if out=$(FAKE_UVX_RC=1 KRISHIV_UVX="$tmp/fakebin/uvx" git push origin feature/py 2>&1); then fail "push with ruff problems was allowed"; fi
case "$out" in *"pre-push: ruff 9.8.7 found problems"*) echo "ok: push with ruff problems refused" ;; *) fail "ruff failure not reported: $out" ;; esac
out=$(KRISHIV_UVX="$tmp/nonexistent-uvx" git push origin feature/py 2>&1) || fail "push without uv was refused"
case "$out" in *"uv is not installed, skipping the ruff check"*) echo "ok: missing uv skips with a message" ;; *) fail "no skip message: $out" ;; esac
git switch -q main && git switch -q -c feature/nopy
echo 1 > g && git add g && git commit -q -m nopy
: > "$FAKE_UVX_LOG"
KRISHIV_UVX="$tmp/fakebin/uvx" FAKE_UVX_RC=1 expect_ok "non-Python push does not run ruff" git push origin feature/nopy
[ ! -s "$FAKE_UVX_LOG" ] || fail "ruff ran for a push without Python changes"

# Scoped checks, with a fake cargo (and its subcommands) that records its calls.
cat > "$tmp/fakebin/cargo" <<'FAKE'
#!/bin/sh
echo "$*" >> "$FAKE_CARGO_LOG"
exit "${FAKE_CARGO_RC:-0}"
FAKE
cp "$tmp/fakebin/cargo" "$tmp/fakebin/cargo-nextest"
cp "$tmp/fakebin/cargo" "$tmp/fakebin/cargo-deny"
chmod +x "$tmp/fakebin"/cargo*
export FAKE_CARGO_LOG="$tmp/cargo.log"
PATH="$tmp/fakebin:$PATH"
unset KRISHIV_HOOKS_FULL KRISHIV_SKIP_TESTS || true
push_logged() { : > "$FAKE_CARGO_LOG"; git push -q origin "$1" >/dev/null 2>&1; }

git switch -q main && git switch -q -c feature/lock
echo l > Cargo.lock && echo n > notes.md && git add Cargo.lock notes.md && git commit -q -m lockonly
push_logged feature/lock || fail "lock-only push was refused"
grep -q '^build --workspace --locked' "$FAKE_CARGO_LOG" || fail "lock-only push did not build"
grep -q '^deny check' "$FAKE_CARGO_LOG" || fail "lock-only push did not run cargo deny"
if grep -q '^nextest' "$FAKE_CARGO_LOG"; then fail "lock-only push ran tests"; fi
echo "ok: lock-only push builds and runs deny, no tests"
echo l2 >> Cargo.lock && git commit -q -am lock2
if FAKE_CARGO_RC=1 push_logged feature/lock; then fail "push with a failing lock build was allowed"; fi
echo "ok: failing lock build refuses the push"

git switch -q main && git switch -q -c feature/manifest
echo l > Cargo.lock && echo m > Cargo.toml && git add Cargo.lock Cargo.toml && git commit -q -m manifest
push_logged feature/manifest || fail "manifest push was refused"
grep -q '^nextest run --workspace' "$FAKE_CARGO_LOG" || fail "a root manifest change did not run the workspace tests"
echo "ok: manifest change still runs the workspace tests"

# A branch cut from a release branch is scoped from that branch, not from main.
git switch -q main && git switch -q -c release/9.9
echo r > Cargo.toml && git add Cargo.toml && git commit -q -m release-only
KRISHIV_SKIP_TESTS=1 git push -q origin release/9.9 >/dev/null 2>&1 || fail "release branch push was refused"
git fetch -q origin
git switch -q -c ci/on-release
mkdir -p scripts && echo s > scripts/s.sh && git add scripts/s.sh && git commit -q -m script
push_logged ci/on-release || fail "push from a release base was refused"
[ ! -s "$FAKE_CARGO_LOG" ] || fail "a script-only change on a release base ran cargo: $(cat "$FAKE_CARGO_LOG")"
echo "ok: a release base is scoped by the branch's own files"
echo "pre-push tests passed"
