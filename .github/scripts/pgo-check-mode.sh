#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Prints how a profiled build treats crate ids that are not the PGO profile's (`cargo xtask pgo check-ids`):
# "strict" (fail) in every run but a pull request or a merge-queue entry, and in one of those that changes the
# profile or its tooling (pgo/, xtask/src/pgo.rs); "warn" in the others, where a stale profile costs speed only, the
# smoke steps after it must still run and one dependency change must not block the queue. The checkout's first
# parent is the base (a pull request's merge commit, a queue entry's squash commit), so the checkout needs
# fetch-depth 2; without that parent it says "strict".
set -euo pipefail
event=${GITHUB_EVENT_NAME:-}
if { [ "$event" != pull_request ] && [ "$event" != merge_group ]; } || ! git rev-parse -q --verify 'HEAD^1' >/dev/null; then
  echo strict
elif git diff --quiet 'HEAD^1' HEAD -- pgo xtask/src/pgo.rs; then
  echo warn
else
  echo strict
fi
