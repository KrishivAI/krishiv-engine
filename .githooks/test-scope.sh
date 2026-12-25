#!/usr/bin/env sh
# SPDX-License-Identifier: Apache-2.0
# Shell test for .githooks/scope.sh (which crates a commit or push checks) and the pre-push scoped checks.
# Run: sh .githooks/test-scope.sh   (also run by `cargo nextest` via xtask).
set -eu

# Run from a hook, or under `git -c`, this script inherits git settings (remote.origin.pushurl, GIT_DIR) that would
# send its pushes to a real repository. Drop them, skip the machine's git config, allow local transport only.
# shellcheck disable=SC2046
unset $(git rev-parse --local-env-vars)
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_ALLOW_PROTOCOL=file

hooks=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

# shellcheck disable=SC1091
. "$hooks/scope.sh"
mkdir -p "$tmp/w/crates/a" "$tmp/w/crates/b" "$tmp/w/xtask"
touch "$tmp/w/crates/a/Cargo.toml" "$tmp/w/crates/b/Cargo.toml"
cd "$tmp/w"
unset KRISHIV_HOOKS_FULL || true

expect() {
  desc=$1 want=$2 files=$3
  got=$(printf '%s\n' "$files" | scope_packages)
  [ "$got" = "$want" ] || fail "$desc: wanted '$want', got '$got'"
  echo "ok: $desc"
}
expect "two crates and xtask" "-p a -p b -p xtask" "crates/a/src/x.rs
crates/b/Cargo.toml
xtask/src/main.rs"
for f in Cargo.toml Cargo.lock rust-toolchain.toml deny.toml clippy.toml rustfmt.toml .cargo/config.toml; do
  expect "$f is workspace-wide even beside crate paths" "WORKSPACE" "crates/a/src/x.rs
$f"
done
expect "docs only" "" "docs/a.md
README.md"
expect "a deleted crate is dropped" "-p a" "crates/a/src/x.rs
crates/gone/src/y.rs"
expect "tests/ alone runs nothing" "" "tests/spark-golden/x.json"
[ "$(printf 'crates/a/x.rs\n' | KRISHIV_HOOKS_FULL=1 scope_packages)" = "WORKSPACE" ] || fail "KRISHIV_HOOKS_FULL=1 did not force WORKSPACE"
echo "ok: KRISHIV_HOOKS_FULL=1 forces the workspace"

# pre-push: a failing fake cargo stands for failing tests; the push touches a crate.
export GIT_AUTHOR_NAME=T GIT_AUTHOR_EMAIL=t@example.com GIT_COMMITTER_NAME=T GIT_COMMITTER_EMAIL=t@example.com
unset KRISHIV_ALLOW_MAIN_PUSH KRISHIV_SKIP_TESTS || true
export KRISHIV_HOOK_TARGET_DIR="$tmp/hook-target"
git init -q --bare "$tmp/remote.git"
git init -q -b main "$tmp/repo"
cd "$tmp/repo"
mkdir "$tmp/hooks" "$tmp/fakebin" && cp "$hooks/pre-push" "$hooks/scope.sh" "$tmp/hooks/"
git config commit.gpgsign false
git remote add origin "$tmp/remote.git"
echo 1 > f && git add f && git commit -q -m one
# origin/main is what the hook diffs against; seed it without pushing to main
git push -q origin main:refs/heads/seed >/dev/null 2>&1
git update-ref refs/remotes/origin/main HEAD
git config core.hooksPath "$tmp/hooks"
git switch -q -c feature/c
mkdir -p crates/a && echo '[package]' > crates/a/Cargo.toml && echo 'fn main() {}' > crates/a/lib.rs && git add crates && git commit -q -m crate
printf '#!/bin/sh\necho "$*" >> "%s/cargo.log"\n[ "$2" = hook-scope ] && echo "packages -p a" && exit 0\n[ "$1" = nextest ] && exit 1\nexit 0\n' "$tmp" > "$tmp/fakebin/cargo"
printf '#!/bin/sh\nexit 0\n' > "$tmp/fakebin/cargo-nextest"
chmod +x "$tmp/fakebin/cargo" "$tmp/fakebin/cargo-nextest"

if out=$(PATH="$tmp/fakebin:$PATH" git push origin feature/c 2>&1); then fail "push with failing tests was allowed: $out; log: $(cat "$tmp/cargo.log" 2>&1)"; fi
case "$out" in *"scoped checks failed"*) echo "ok: failing tests refuse the push" ;; *) fail "no refusal message: $out" ;; esac
grep -qxF -- 'nextest run -p a --locked --no-tests=pass --status-level fail --final-status-level fail' "$tmp/cargo.log" || fail "nextest was not scoped to crate a: $(cat "$tmp/cargo.log")"
PATH="$tmp/fakebin:$PATH" KRISHIV_SKIP_TESTS=1 git push -q origin feature/c >/dev/null 2>&1 || fail "KRISHIV_SKIP_TESTS=1 did not let the push through"
echo "ok: KRISHIV_SKIP_TESTS=1 lets the push through"

# no cargo-nextest on PATH: a PATH of the basic tools only
mkdir "$tmp/basic"
for t in git sh awk sort sed grep dirname cat rm mkdir mktemp tr head printf env uname cut basename du flock; do
  p=$(command -v "$t" 2>/dev/null || true)
  case "$p" in /*) ln -s "$p" "$tmp/basic/$t" ;; esac
done
echo 2 >> crates/a/lib.rs && git commit -q -am two
cp "$tmp/fakebin/cargo" "$tmp/basic/cargo"
out=$(PATH="$tmp/basic" git push origin feature/c 2>&1) || fail "push without cargo-nextest was refused: $out"
case "$out" in *"cargo-nextest not installed"*) echo "ok: a missing cargo-nextest skips the tests with a message" ;; *) fail "no skip message: $out" ;; esac
echo "scope tests passed"
