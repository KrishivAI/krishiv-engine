#!/usr/bin/env sh
# SPDX-License-Identifier: Apache-2.0
# Refuses a commit whose author email, or any email in a Signed-off-by / Co-authored-by trailer, is not in
# .githooks/allowed-emails.txt (override the file with KRISHIV_ALLOWED_EMAILS_FILE, used by the tests).
#   check-identity.sh author            pre-commit: the author of the commit being made
#   check-identity.sh message FILE      commit-msg: the author and the trailers of the message
set -eu

root=$(git rev-parse --show-toplevel)
allow=${KRISHIV_ALLOWED_EMAILS_FILE:-$root/.githooks/allowed-emails.txt}
[ -r "$allow" ] || { echo "identity check: allowlist $allow is missing" >&2; exit 1; }

allowed() {
  want=$(printf '%s' "$1" | tr 'A-Z' 'a-z' | tr -d '[:space:]')
  [ -n "$want" ] || return 1 # an empty address would match the allowlist's blank lines
  sed -e 's/#.*//' -e 's/[[:space:]]//g' "$allow" | grep -qxF -- "$want"
}

bad=""
check() { # check <what> <email>
  allowed "$2" || bad="$bad
  $1: $2"
}

author=$(git var GIT_AUTHOR_IDENT | sed -n 's/^.*<\(.*\)> [0-9]* [-+][0-9]*$/\1/p')
check "author" "$author"

if [ "${1:-}" = message ]; then
  # emails inside < > of the trailer lines (comment lines of the message template are ignored)
  trailers=$(grep -v '^#' "$2" | grep -iE '^(signed-off-by|co-authored-by):' || true)
  if [ -n "$trailers" ]; then
    # one "kind<TAB>email" line per trailer, held in a variable (no temporary file)
    pairs=$(printf '%s\n' "$trailers" | while IFS= read -r line; do
      email=$(printf '%s' "$line" | sed -n 's/^[^<]*<\([^>]*\)>.*$/\1/p')
      printf '%s\t%s\n' "${line%%:*}" "$email"
    done)
    while IFS='	' read -r kind email; do check "$kind trailer" "$email"; done <<EOF
$pairs
EOF
  fi
fi

if [ -n "$bad" ]; then
  echo "identity check: refused, an email is not in .githooks/allowed-emails.txt:$bad" >&2
  echo "Fix the git author (git config user.email) or the trailer; the allowlist changes only by owner approval." >&2
  exit 1
fi
