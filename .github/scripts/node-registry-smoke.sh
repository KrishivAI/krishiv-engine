#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Installs `@krishivai/krishiv@VERSION` from the npm registry into a scratch project outside the repository, so npm picks the
# platform package that matches the runner (os/cpu/libc checked, which node-smoke.sh does not do), and runs the embedded
# query of js/smoke/smoke.mjs against it (publish-js.yml, after the packages were sent).
#
#   node-registry-smoke.sh VERSION
#
# A package is readable from the registry a little after it was sent, so the install is retried for about five minutes.
set -euo pipefail
version=${1:?usage: node-registry-smoke.sh VERSION}
repo=$(cd "$(dirname "$0")/../.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
app="$scratch/app"
mkdir "$app"
cp "$repo/js/smoke/smoke.mjs" "$repo/js/smoke/smoke.cjs" "$repo/js/smoke/package.json" \
  "$repo/js/smoke/package-lock.json" "$app/"
cd "$app"
node --version
npm --version
# The pinned peer dependency, as node-smoke.sh installs it.
npm ci --ignore-scripts --no-audit --no-fund
unset KRISHIV_NATIVE_ENGINE
for attempt in 1 2 3 4 5 6 7 8 9 10; do
  if npm install --no-save --no-audit --no-fund "@krishivai/krishiv@$version"; then
    break
  fi
  if [ "$attempt" = 10 ]; then
    echo "@krishivai/krishiv@$version could not be installed from the registry" >&2
    exit 1
  fi
  echo "not readable yet (attempt $attempt); waiting"
  sleep 30
done
installed=$(node -p "JSON.parse(require('fs').readFileSync('node_modules/@krishivai/krishiv/package.json', 'utf8')).version")
if [ "$installed" != "$version" ]; then
  echo "installed $installed, wanted $version" >&2
  exit 1
fi
node smoke.mjs
node smoke.cjs
echo "registry smoke: ok ($version)"
