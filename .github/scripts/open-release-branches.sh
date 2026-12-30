#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Lists the release branches that are cut but not yet released, so the daily gates
# (coverage-main.yml: coverage floors; release-branch-daily.yml: cargo-deny) run on them
# from the cut to the release, as on publish day (0.3.1 retro RR-1, RR-7).
#
# A branch `release/X.Y.Z` is open while the tag `vX.Y.Z` does not exist; RC tags
# (`vX.Y.Z-rc3`) do not close it. Reads `git ls-remote --heads --tags <remote>` output on
# stdin (refs only; the hashes are ignored) and prints a JSON array of branch names, newest
# version first, on one line: `["release/0.4.0"]`, or `[]` when none is open. With
# `--with-main` the array starts with "main". Branches whose name is not `release/` plus a
# version are ignored.
set -euo pipefail

with_main=false
case "${1:-}" in
  --with-main) with_main=true ;;
  "") ;;
  *)
    echo "usage: git ls-remote --heads --tags origin | $0 [--with-main]" >&2
    exit 2
    ;;
esac

refs=$(awk '{ print $2 }')
tags=$(printf '%s\n' "$refs" | sed -e 's#\^{}$##' | sed -n 's#^refs/tags/\(v.*\)$#\1#p')
open=$(printf '%s\n' "$refs" |
  sed -n 's#^refs/heads/release/\([0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\)$#\1#p' |
  while read -r version; do
    # A here-string, not `printf | grep -q`: under pipefail the writer's SIGPIPE would list a released version as open.
    grep -qxF "v$version" <<<"$tags" || echo "$version"
  done | sort -t. -k1,1nr -k2,2nr -k3,3nr)

json=""
if $with_main; then json='"main"'; fi
for version in $open; do
  json="${json:+$json,}\"release/$version\""
done
echo "[$json]"
