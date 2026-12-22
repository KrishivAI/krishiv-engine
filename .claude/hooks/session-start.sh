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

# Reads handoff paths (YYYY-MM-DD-<topic>.md), one per line, and prints the newest: the latest date in the names, then
# the latest modification time, as one day has many handoffs. The date goes first because a fresh clone gives every
# file about the same modification time.
newest_handoff() {
  paths=$(cat)
  [ -n "$paths" ] || return 0
  day=$(printf '%s\n' "$paths" | sed 's|.*/||' | cut -c 1-10 | LC_ALL=C sort | tail -n 1)
  printf '%s\n' "$paths" | grep -F "/handoffs/$day" | tr '\n' '\0' | xargs -0 ls -1t 2>/dev/null | head -n 1
}

# This lane's handoffs, without those of a lane whose name starts with this one (st and st-runtime).
lane_handoffs() {
  others=$(for f in "$internal/ops/status/$lane"-*.md "$internal/ops/status/lanes/$lane"-*.md; do
    [ -f "$f" ] && f=${f##*/} && printf '%s\n' "${f%.md}"
  done)
  for f in "$internal"/handoffs/[0-9]*-"$lane"[-.]*md; do
    [ -f "$f" ] || continue
    topic=${f##*/????-??-??-}
    topic=${topic%.md}
    case "$topic" in "$lane" | "$lane"-*) ;; *) continue ;; esac
    for o in $others; do
      case "$topic" in "$o" | "$o"-*) continue 2 ;; esac
    done
    printf '%s\n' "$f"
  done
}

latest=
if [ -n "$lane" ]; then
  for f in "$internal/ops/status/$lane.md" "$internal/ops/status/lanes/$lane.md"; do
    [ -f "$f" ] && echo "lane $lane, status: $f"
  done
  latest=$(lane_handoffs | newest_handoff)
  [ -n "$latest" ] && echo "lane $lane, newest handoff: $latest"
fi
if [ -z "$latest" ]; then
  latest=$(ls -1 "$internal"/handoffs/[0-9]*.md 2>/dev/null | newest_handoff)
  if [ -n "$latest" ]; then
    echo "newest handoff (any lane): $latest"
  else
    echo "[krishiv] no handoffs in $internal/handoffs/."
  fi
fi
exit 0
