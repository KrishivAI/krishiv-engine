#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Prints how a profiled build treats crate ids that are not the PGO profile's (`cargo xtask pgo check-ids`):
# "strict" (fail) in every run but a pull request, and in a pull request that changes the profile or its tooling
# (pgo/, xtask/src/pgo.rs); "warn" in other pull requests, where a stale profile costs speed only and the smoke
# steps after it must still run. A pull request's checkout is the merge commit, its first parent the base, so the
# checkout needs fetch-depth 2; without that parent it says "strict".
set -euo pipefail
if [ "${GITHUB_EVENT_NAME:-}" != pull_request ] || ! git rev-parse -q --verify 'HEAD^1' >/dev/null; then
  echo strict
elif git diff --quiet 'HEAD^1' HEAD -- pgo xtask/src/pgo.rs; then
  echo warn
else
  echo strict
fi
