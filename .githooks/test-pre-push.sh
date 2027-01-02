#!/usr/bin/env sh
# SPDX-License-Identifier: Apache-2.0
# Shell test for .githooks/pre-push (P2-T134): pushes to a local bare remote.
# Run: sh .githooks/test-pre-push.sh   (also run by `cargo nextest` via xtask).
set -eu

# Run from a hook, or under `git -c`, this script inherits git settings (remote.origin.pushurl, GIT_DIR) that would
# send its pushes to a real repository. Drop them, skip the machine's git config, allow local transport only.
# shellcheck disable=SC2046
unset $(git rev-parse --local-env-vars)
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_ALLOW_PROTOCOL=file

hooks=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export GIT_AUTHOR_NAME=T GIT_AUTHOR_EMAIL=t@example.com GIT_COMMITTER_NAME=T GIT_COMMITTER_EMAIL=t@example.com
unset KRISHIV_ALLOW_MAIN_PUSH KRISHIV_HOOK_TARGET_MAX_GB || true
export KRISHIV_HOOK_TARGET_DIR="$tmp/hook-target"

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
if [ "$2" = hook-scope ]; then echo "$FAKE_SCOPE"; exit 0; fi
if [ -n "${FAKE_FAIL_SUB:-}" ] && [ "$1" = "$FAKE_FAIL_SUB" ]; then exit 1; fi
echo "${CARGO_TARGET_DIR:-} ${CARGO_PROFILE_TEST_DEBUG:-}" >> "$FAKE_CARGO_LOG.env"
if [ "$1" = nextest ] && [ -n "${FAKE_LOCK_PROBE:-}" ]; then
  if flock -n "$CARGO_TARGET_DIR.lock" true; then echo free; else echo held; fi > "$FAKE_LOCK_PROBE"
fi
exit "${FAKE_CARGO_RC:-0}"
FAKE
cp "$tmp/fakebin/cargo" "$tmp/fakebin/cargo-nextest"
cp "$tmp/fakebin/cargo" "$tmp/fakebin/cargo-deny"
chmod +x "$tmp/fakebin"/cargo*
export FAKE_CARGO_LOG="$tmp/cargo.log"
PATH="$tmp/fakebin:$PATH"
unset KRISHIV_HOOKS_FULL KRISHIV_SKIP_TESTS || true
export FAKE_SCOPE=lock
push_logged() { : > "$FAKE_CARGO_LOG"; git push -q origin "$1" >/dev/null 2>&1; }

git switch -q main && git switch -q -c feature/lock
echo l > Cargo.lock && echo n > notes.md && git add Cargo.lock notes.md && git commit -q -m lockonly
push_logged feature/lock || fail "lock-only push was refused"
grep -q '^deny check' "$FAKE_CARGO_LOG" || fail "lock-only push did not run cargo deny"
if grep -q '^nextest\|^clippy\|^build' "$FAKE_CARGO_LOG"; then fail "lock-only push built or tested"; fi
echo "ok: lock-only push runs cargo deny, no build and no tests"
echo l2 >> Cargo.lock && git commit -q -am lock2
if FAKE_CARGO_RC=1 push_logged feature/lock; then fail "push with a failing cargo deny was allowed"; fi
echo "ok: failing cargo deny refuses the push"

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
# The same for a branch cut from a development branch (dev/*).
git switch -q main && git switch -q -c dev/9.9
echo d > Cargo.toml && git add Cargo.toml && git commit -q -m dev-only
KRISHIV_SKIP_TESTS=1 git push -q origin dev/9.9 >/dev/null 2>&1 || fail "dev branch push was refused"
git fetch -q origin
git switch -q -c ci/on-dev
mkdir -p scripts && echo t > scripts/t.sh && git add scripts/t.sh && git commit -q -m dev-script
push_logged ci/on-dev || fail "push from a dev base was refused"
[ ! -s "$FAKE_CARGO_LOG" ] || fail "a script-only change on a dev base ran cargo: $(cat "$FAKE_CARGO_LOG")"
echo "ok: a dev base is scoped by the branch's own files"
# The tests a push runs are the packages hook-scope names, built in the shared folder without debug info.
git switch -q main && git switch -q -c feature/crate
mkdir -p crates/a && echo x > crates/a/x.rs && git add crates && git commit -q -m crate
: > "$FAKE_CARGO_LOG.env"
FAKE_SCOPE="packages -p a -p b" push_logged feature/crate || fail "crate push was refused"
grep -q '^nextest run -p a -p b --locked' "$FAKE_CARGO_LOG" || fail "tests not scoped as hook-scope said: $(cat "$FAKE_CARGO_LOG")"
grep -qx "$tmp/hook-target 0" "$FAKE_CARGO_LOG.env" || fail "not built in the shared folder: $(cat "$FAKE_CARGO_LOG.env")"
grep -q '^fmt -p a -p b -- --check' "$FAKE_CARGO_LOG" || fail "fmt not scoped as hook-scope said: $(cat "$FAKE_CARGO_LOG")"
grep -q '^clippy -p a -p b --all-targets --locked --quiet -- -D warnings' "$FAKE_CARGO_LOG" || fail "clippy not scoped as hook-scope said: $(cat "$FAKE_CARGO_LOG")"
if grep -q '^build\|^deny' "$FAKE_CARGO_LOG"; then fail "a crate-only push ran the lock checks"; fi
echo "ok: fmt, clippy and tests run for the named packages in the shared folder"
# Changed crates only: hook-scope's packages are passed through, no dependents are added by the hook.
echo v >> crates/a/x.rs && git commit -q -am crate-only
FAKE_SCOPE="packages -p a" push_logged feature/crate || fail "crate push was refused"
grep -qx 'nextest run -p a --locked --no-tests=pass --status-level fail --final-status-level fail' "$FAKE_CARGO_LOG" || fail "tests not limited to the changed crate: $(cat "$FAKE_CARGO_LOG")"
echo "ok: only the changed crate is tested"
# A crate change with a lock change runs the lock checks too.
echo l3 > Cargo.lock && echo u >> crates/a/x.rs && git add Cargo.lock && git commit -q -am crate-lock
FAKE_SCOPE="lock packages -p a" push_logged feature/crate || fail "crate+lock push was refused"
if grep -q '^build' "$FAKE_CARGO_LOG"; then fail "crate+lock push built the workspace"; fi
grep -q '^deny check' "$FAKE_CARGO_LOG" || fail "crate+lock push did not run cargo deny"
grep -q '^nextest run -p a --locked' "$FAKE_CARGO_LOG" || fail "crate+lock push did not test the crate"
echo "ok: crate+lock push runs the lock checks and the crate's tests"
# Failures and switches.
echo t >> crates/a/x.rs && git commit -q -am crate-fmt
if FAKE_FAIL_SUB=fmt FAKE_SCOPE="packages -p a" push_logged feature/crate; then fail "push with unformatted code was allowed"; fi
if grep -q '^nextest' "$FAKE_CARGO_LOG"; then fail "tests ran after fmt failed"; fi
echo "ok: a fmt failure refuses the push"
if FAKE_FAIL_SUB=clippy FAKE_SCOPE="packages -p a" push_logged feature/crate; then fail "push with clippy warnings was allowed"; fi
echo "ok: a clippy failure refuses the push"
SKIP_CLIPPY=1 FAKE_FAIL_SUB=clippy FAKE_SCOPE="packages -p a" push_logged feature/crate || fail "SKIP_CLIPPY=1 did not skip clippy"
if grep -q '^clippy' "$FAKE_CARGO_LOG"; then fail "SKIP_CLIPPY=1 ran clippy"; fi
echo "ok: SKIP_CLIPPY=1 skips clippy"
echo s >> crates/a/x.rs && git commit -q -am crate-skip
KRISHIV_SKIP_TESTS=1 FAKE_SCOPE="packages -p a" push_logged feature/crate || fail "KRISHIV_SKIP_TESTS=1 push was refused"
grep -q '^fmt -p a' "$FAKE_CARGO_LOG" || fail "KRISHIV_SKIP_TESTS=1 skipped fmt"
grep -q '^clippy -p a' "$FAKE_CARGO_LOG" || fail "KRISHIV_SKIP_TESTS=1 skipped clippy"
if grep -q '^nextest' "$FAKE_CARGO_LOG"; then fail "KRISHIV_SKIP_TESTS=1 ran tests"; fi
echo "ok: KRISHIV_SKIP_TESTS=1 skips the tests, keeps fmt and clippy"
# Over the limit, the folder's build goes before the next run; a folder the hook did not create is left alone.
mkdir -p "$tmp/hook-target/debug" && echo big > "$tmp/hook-target/debug/f"
echo y >> crates/a/x.rs && git commit -q -am crate2
FAKE_SCOPE="packages -p a" KRISHIV_HOOK_TARGET_MAX_GB=0 push_logged feature/crate || fail "push over the limit was refused"
[ ! -e "$tmp/hook-target/debug" ] || fail "an oversized hook folder kept its build"
mkdir -p "$tmp/mine/debug" && echo z >> crates/a/x.rs && git commit -q -am crate3
FAKE_SCOPE="packages -p a" KRISHIV_HOOK_TARGET_DIR="$tmp/mine" KRISHIV_HOOK_TARGET_MAX_GB=0 push_logged feature/crate || fail "push was refused"
[ -d "$tmp/mine/debug" ] || fail "a build the hook did not create was deleted"
echo "ok: only the hook's own oversized folder is emptied"
# Beside per-worker build folders, all workers share <root>/target/pre-push/main.
: > "$FAKE_CARGO_LOG.env" && echo w >> crates/a/x.rs && git commit -q -am crate4
(unset KRISHIV_HOOK_TARGET_DIR; FAKE_SCOPE="packages -p a" CARGO_TARGET_DIR="$tmp/root/target/w1/main" push_logged feature/crate) || fail "push was refused"
grep -qx "$tmp/root/target/pre-push/main 0" "$FAKE_CARGO_LOG.env" || fail "not the shared worker folder: $(cat "$FAKE_CARGO_LOG.env")"
echo "ok: worker folders share one hook folder"
# The folder stays locked while its command runs, so two pushes never build in it at once.
if command -v flock >/dev/null 2>&1; then
  echo q >> crates/a/x.rs && git commit -q -am crate5
  FAKE_LOCK_PROBE="$tmp/probe" FAKE_SCOPE="packages -p a" push_logged feature/crate || fail "push was refused"
  [ "$(cat "$tmp/probe")" = held ] || fail "the hook folder was not locked while the tests ran"
  echo "ok: the hook folder is locked while the tests run"
fi
echo "pre-push tests passed"
