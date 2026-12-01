#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Behaviour test for require-green-nightly.sh with a fake `gh` that serves JSON fixtures (the script's own --jq
# filters are applied by jq). Run: bash .github/scripts/test-require-green-nightly.sh (also by `cargo nextest` via xtask).
set -euo pipefail

command -v jq >/dev/null 2>&1 || { echo "jq not installed: skipping the require-green-nightly tests"; exit 0; }
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fx="$tmp/fx"; mkdir -p "$fx" "$tmp/bin"

# The fake gh: `gh api URL [--paginate] [--jq FILTER]` -> the fixture for the URL, filtered like the real one.
cat > "$tmp/bin/gh" <<'FAKE'
#!/usr/bin/env bash
url=$2; filter=.
while [ $# -gt 0 ]; do [ "$1" = --jq ] && filter=$2; shift; done
case "$url" in
  *nightly.yml/runs*head_sha=*) sha=${url#*head_sha=}; sha=${sha%%&*}; f="$FX/exact-$sha.json"; [ -f "$f" ] || f="$FX/none.json" ;;
  *nightly.yml/runs*) f="$FX/runs.json" ;;
  */actions/runs/*/jobs*) id=${url#*/actions/runs/}; id=${id%%/*}; f="$FX/jobs-$id.json" ;;
  */commits/*) sha=${url##*/commits/}; f="$FX/commit-$sha.json" ;;
  */compare/*) r=${url##*/compare/}; f="$FX/compare-${r%%...*}-${r##*...}.json" ;;
  *) echo "fake gh: unexpected $url" >&2; exit 2 ;;
esac
[ -f "$f" ] || { echo "fake gh: no fixture $f for $url" >&2; exit 2; }
jq -r "$filter" "$f"
FAKE
chmod +x "$tmp/bin/gh"
echo '{"workflow_runs":[]}' > "$fx/none.json"

fail() { echo "FAIL: $*" >&2; exit 1; }
reset() { rm -f "$fx"/*; echo '{"workflow_runs":[]}' > "$fx/none.json"; echo '{"workflow_runs":[]}' > "$fx/runs.json"; }
# run_json <id> <sha> <event> <branch> <created>
run_json() { printf '{"id":%s,"head_sha":"%s","html_url":"u%s","event":"%s","head_branch":"%s","created_at":"%s"}' "$1" "$2" "$1" "$3" "$4" "$5"; }
jobs_json() { printf '{"jobs":[{"name":"ci / test","conclusion":"%s"},{"name":"fuzz","conclusion":"failure"}]}' "$2" > "$fx/jobs-$1.json"; }
commit_json() { # <sha> <parent> <file>...
  sha=$1 parent=$2; shift 2
  files=$(printf '{"filename":"%s"},' "$@"); files="[${files%,}]"
  printf '{"parents":[{"sha":"%s"}],"files":%s}' "$parent" "$files" > "$fx/commit-$sha.json"
}
compare() { printf '{"status":"%s"}' "$3" > "$fx/compare-$1-$2.json"; }
gate() { PATH="$tmp/bin:$PATH" FX="$fx" GITHUB_REPOSITORY=o/r GITHUB_SHA=$1 bash "$here/require-green-nightly.sh" 2>&1; }
expect_pass() { desc=$1; shift; out=$(gate "$@") || fail "$desc was refused: $out"; echo "ok: $desc accepted"; }
expect_refuse() { desc=$1; shift; if out=$(gate "$@"); then fail "$desc was accepted: $out"; fi; echo "ok: $desc refused"; }
runs() { printf '{"workflow_runs":[%s]}' "$(IFS=,; echo "$*")" > "$fx/runs.json"; }
exact() { sha=$1; shift; printf '{"workflow_runs":[%s]}' "$(IFS=,; echo "$*")" > "$fx/exact-$sha.json"; }

# 1. a green dispatched run on exactly the commit passes
reset; exact S "$(run_json 1 S workflow_dispatch release/x 2026-12-01T10:00:00Z)"; jobs_json 1 success
expect_pass "a green dispatched run on the commit" S

# 2. the newest run on the commit decides: red newest after a green one, and a green scheduled run ahead on main
reset; exact S "$(run_json 1 S workflow_dispatch release/x 2026-12-01T10:00:00Z)" "$(run_json 2 S workflow_dispatch release/x 2026-12-01T11:00:00Z)"
jobs_json 1 success; jobs_json 2 failure
runs "$(run_json 3 M schedule main 2026-12-02T01:00:00Z)"; jobs_json 3 success; compare S M ahead; commit_json S P src/lib.rs
out=$(gate S) && fail "a red newest run on the commit was accepted: $out"
case "$out" in *"newest nightly run on S has failing CI jobs"*) echo "ok: a red newest run on the commit (a green scheduled run is ahead) refused" ;; *) fail "refused for another reason: $out" ;; esac

# 3. a dispatched run that is merely ahead of the commit does not count; a green scheduled run ahead on main does
reset; runs "$(run_json 4 B workflow_dispatch fix/x 2026-12-01T10:00:00Z)"; jobs_json 4 success; compare S B ahead
commit_json S P src/lib.rs
expect_refuse "a dispatched run that is ahead" S
reset; runs "$(run_json 5 M schedule main 2026-12-02T01:00:00Z)"; jobs_json 5 success; compare S M ahead; commit_json S P src/lib.rs
expect_pass "a green scheduled run ahead on main" S

# 4. a scheduled run that is red is refused, and one that does not include the commit is refused
reset; runs "$(run_json 6 M schedule main 2026-12-02T01:00:00Z)"; jobs_json 6 failure; compare S M ahead; commit_json S P src/lib.rs
expect_refuse "a red scheduled run" S
reset; runs "$(run_json 7 M schedule main 2026-12-02T01:00:00Z)"; jobs_json 7 success; compare S M behind; commit_json S P src/lib.rs
expect_refuse "a scheduled run that predates the commit" S

# 5. publish tag T: one .github-only commit on parent P; a completed run on P decides, red or green
reset; commit_json T P .github/workflows/x.yml
exact P "$(run_json 8 P workflow_dispatch release/x 2026-12-01T10:00:00Z)"; jobs_json 8 success
expect_pass "a publish tag whose parent has a green run" T
reset; commit_json T P .github/workflows/x.yml
exact P "$(run_json 8 P workflow_dispatch release/x 2026-12-01T10:00:00Z)" "$(run_json 9 P workflow_dispatch release/x 2026-12-01T11:00:00Z)"
jobs_json 8 success; jobs_json 9 failure
expect_refuse "a publish tag whose parent has a red newest run" T
reset; commit_json T P .github/workflows/x.yml
exact P "$(run_json 10 P schedule main 2026-12-01T10:00:00Z)"; jobs_json 10 failure
runs "$(run_json 11 M schedule main 2026-12-02T01:00:00Z)"; jobs_json 11 success; compare T M ahead; compare P M ahead
expect_refuse "a publish tag whose parent is red while a later scheduled run is green" T

# 6. a publish tag whose parent has no run of its own, covered by a green scheduled run on main
reset; commit_json T P .github/workflows/x.yml
runs "$(run_json 12 M schedule main 2026-12-02T01:00:00Z)"; jobs_json 12 success; compare T M diverged; compare P M ahead
expect_pass "a publish tag covered by a green scheduled run" T
# ... and a commit that touches other paths is not a publish tag
reset; commit_json T P .github/workflows/x.yml src/lib.rs
runs "$(run_json 12 M schedule main 2026-12-02T01:00:00Z)"; jobs_json 12 success; compare T M diverged; compare P M ahead
expect_refuse "a tag commit that also touches code" T

echo "require-green-nightly tests passed"
