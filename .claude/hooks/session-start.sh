#!/usr/bin/env sh
# SessionStart hook: print where to read the state from, in a few lines. Every line printed here is paid for by
# every session, also after a compaction, so name files instead of copying them. Advisory; always exits 0.
. "$(dirname "$0")/lib.sh" 2>/dev/null || exit 0

engine=$(krishiv_engine_dir) || exit 0
internal=$(krishiv_internal_dir "$engine") || {
  echo "[krishiv] krishiv-internal not found (set KRISHIV_INTERNAL or clone it next to krishiv-engine)."
  exit 0
}

echo "=== Krishiv session start: read $engine/CLAUDE.md, then the files below (skill: krishiv-handoff) ==="
status="$internal/STATUS.md"
if [ -f "$status" ]; then
  echo "--- $status ($(wc -l < "$status") lines; its date line) ---"
  grep -m 1 'Last updated' "$status" | cut -c 1-400
else
  echo "[krishiv] $status missing."
fi

# A lane is named by $KRISHIV_LANE or its tmux session. Only a plain name is used in the paths below.
lane=${KRISHIV_LANE:-}
[ -z "$lane" ] && [ -n "${TMUX:-}" ] && lane=$(tmux display-message -p '#S' 2>/dev/null)
case "$lane" in *[!A-Za-z0-9._-]*) lane= ;; esac

# Handoff files are named YYYY-MM-DD-<topic>.md, so a name sort is chronological.
latest=
if [ -n "$lane" ]; then
  for f in "$internal/ops/status/$lane.md" "$internal/ops/status/lanes/$lane.md"; do
    [ -f "$f" ] && echo "lane $lane, status: $f"
  done
  latest=$(ls -1 "$internal"/handoffs/[0-9]*-"$lane"[-.]*md 2>/dev/null | LC_ALL=C sort | tail -n 1)
  [ -n "$latest" ] && echo "lane $lane, newest handoff: $latest"
fi
if [ -z "$latest" ]; then
  latest=$(ls -1 "$internal"/handoffs/[0-9]*.md 2>/dev/null | LC_ALL=C sort | tail -n 1)
  if [ -n "$latest" ]; then
    echo "newest handoff (any lane): $latest"
  else
    echo "[krishiv] no handoffs in $internal/handoffs/."
  fi
fi
exit 0
