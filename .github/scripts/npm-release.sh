#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Sends the packed npm tarballs of one release to the registry, as they were packed (no repack): the four
# `@krishivai/engine-<platform>` packages first, `@krishivai/krishiv` last, because `@krishivai/krishiv` names the platform packages as
# optionalDependencies at its own version. Used by the `release` job of publish-js.yml.
#
#   npm-release.sh DIR MODE
#     MODE list   print the order and the version, send nothing (also checks the set and the version)
#     MODE dry    list, and ask the registry which of them are already there, send nothing
#     MODE send   send each tarball that is not on the registry yet, with provenance (trusted publishing: the job's
#                 OIDC token, no NPM_TOKEN); a version with a prerelease part (`0.4.0-rc.1`) goes to the dist-tag `next`
#
# A version that is on the registry already is skipped, so a run can be repeated after a partial failure.
set -euo pipefail
dir=${1:?usage: npm-release.sh DIR list|dry|send}
mode=${2:?usage: npm-release.sh DIR list|dry|send}
case "$mode" in list | dry | send) ;; *)
  echo "unknown mode $mode" >&2
  exit 2
  ;;
esac

field() { # TARBALL FIELD
  tar -xzOf "$1" package/package.json | jq -r ".$2"
}

shopt -s nullglob
engines=("$dir"/krishivai-engine-*.tgz)
mains=("$dir"/krishivai-krishiv-[0-9]*.tgz)
if [ "${#mains[@]}" -ne 1 ]; then
  echo "want exactly one @krishivai/krishiv tarball in $dir, found ${#mains[@]}" >&2
  exit 1
fi
if [ "${#engines[@]}" -eq 0 ]; then
  echo "no @krishivai/engine-* tarball in $dir" >&2
  exit 1
fi
# What @krishivai/krishiv names is what must be sent: a missing platform package would leave the install broken.
want=$(tar -xzOf "${mains[0]}" package/package.json | jq -r '[(.optionalDependencies // {}) | keys[] | select(startswith("@krishivai/engine-"))] | sort | join(" ")')
have=$(for t in "${engines[@]}"; do field "$t" name; done | sort | tr '\n' ' ' | sed 's/ $//')
if [ "$want" != "$have" ]; then
  echo "the platform packages differ: @krishivai/krishiv names [$want], the directory holds [$have]" >&2
  exit 1
fi

ordered=("${engines[@]}" "${mains[0]}")
version=$(field "${mains[0]}" version)
for t in "${ordered[@]}"; do
  if [ "$(field "$t" version)" != "$version" ]; then
    echo "$t is not at $version" >&2
    exit 1
  fi
done
tag=()
case "$version" in
  *-*) tag=(--tag next) ;;
esac
echo "version $version, dist-tag ${tag[1]:-latest}"

for t in "${ordered[@]}"; do
  name=$(field "$t" name)
  if [ "$mode" = list ]; then
    echo "  $name@$version  ($(basename "$t"))"
    continue
  fi
  # `npm view` fails with E404 for a version that is not there; any other failure is the registry's, not "absent".
  if out=$(npm view "$name@$version" version 2>&1); then
    if [ "$out" = "$version" ]; then
      echo "  $name@$version  already on the registry, skipped"
      continue
    fi
  elif ! grep -q E404 <<< "$out"; then
    echo "npm view $name@$version failed: $out" >&2
    exit 1
  fi
  if [ "$mode" = dry ]; then
    echo "  $name@$version  would be sent ($(basename "$t"))"
    continue
  fi
  echo "  $name@$version  sending"
  npm publish "$t" --provenance --access public "${tag[@]}"
done
