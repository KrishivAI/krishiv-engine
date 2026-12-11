#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Installs the packed `@krishivai/krishiv` tarball and one `@krishivai/engine-<platform>` tarball from IN into a scratch project
# outside the repository and runs js/smoke/smoke.mjs under each RUNTIME (publish-js.yml); under Node also
# js/smoke/smoke.cjs, the CommonJS build.
#
#   node-smoke.sh IN RUNTIME...   (RUNTIME: node | bun | deno; bun and deno come from PATH: publish-js.yml installs
#                                  pinned releases with setup-bun / setup-deno)
#
# `@krishivai/krishiv` imports its peer dependency `apache-arrow`, which comes from the registry: js/smoke/package.json names it
# and js/smoke/package-lock.json pins it and its dependencies by version and integrity hash, so `npm ci` installs
# exactly those (Scorecard PinnedDependencies, release retro RR-11). The two tarballs are built in the same workflow
# and are unpacked over that into node_modules, as npm unpacks them, without `npm install`: `@krishivai/krishiv`'s other
# dependencies are optional (the gRPC client and the platform packages, which are not on the registry before the
# first release) and the platform package has none. npm's os/cpu/libc check of the platform package is therefore
# not exercised here.
set -euo pipefail
in=$(cd "$1" && pwd)
shift
repo=$(cd "$(dirname "$0")/../.." && pwd)
# One scratch directory for the app, removed on every exit (success, failure or early exit).
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
app="$scratch/app"
mkdir "$app"
cp "$repo/js/smoke/smoke.mjs" "$repo/js/smoke/smoke.cjs" "$repo/js/smoke/package.json" \
  "$repo/js/smoke/package-lock.json" "$app/"
cd "$app"
node --version
# The pinned peer dependency (no install scripts run).
npm ci --ignore-scripts --no-audit --no-fund
# Each tarball's package.json names the directory it goes in (`@krishivai/krishiv`, `@krishivai/engine-<platform>`).
for tgz in "$in"/*.tgz; do
  name=$(tar -xzOf "$tgz" package/package.json | node -p 'JSON.parse(require("fs").readFileSync(0, "utf8")).name')
  mkdir -p "node_modules/$name"
  tar -xzf "$tgz" -C "node_modules/$name" --strip-components=1
done
unset KRISHIV_NATIVE_ENGINE
for rt in "$@"; do
  case "$rt" in
    node)
      # Two commands, not `a && b`: `set -e` does not stop on a failing non-final command of an && list.
      node smoke.mjs
      node smoke.cjs
      ;;
    bun | deno)
      # The pinned release publish-js.yml installed (Renovate moves the version).
      command -v "$rt" > /dev/null || {
        echo "$rt is not on PATH (publish-js.yml installs it with setup-$rt)" >&2
        exit 2
      }
      "$rt" --version
      if [ "$rt" = bun ]; then
        bun smoke.mjs
      else
        deno run --allow-all smoke.mjs
      fi
      ;;
    *)
      echo "unknown runtime $rt" >&2
      exit 2
      ;;
  esac
  echo "smoke ($rt): ok"
done
