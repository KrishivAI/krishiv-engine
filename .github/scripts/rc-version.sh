#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Gives the wheels of a release-candidate tag their own version. A tag `vX.Y.Z-rcN` (or `-rc.N`) builds
# `X.Y.ZrcN` (PEP 440), so each candidate can be uploaded to TestPyPI, which never accepts a file name twice, and
# the final `X.Y.Z` is left for the real publish. Any other ref builds the Cargo version, unchanged.
#
#   rc-version.sh              rewrite python/pyproject.toml when GITHUB_REF is a release-candidate tag
#   rc-version.sh --require    change nothing; fail unless GITHUB_REF is a release-candidate tag of this version
#
# Only the distribution metadata changes: the crates, and so `krishiv.__version__`, stay at X.Y.Z.
# Run from the repository root (wheels.yml, publish-testpypi.yml).
set -euo pipefail

require=0
if [ "${1:-}" = --require ]; then require=1; fi

if ! [[ "${GITHUB_REF:-}" =~ ^refs/tags/v([0-9]+\.[0-9]+\.[0-9]+)-rc\.?([0-9]+)$ ]]; then
  if [ "$require" = 1 ]; then
    echo "::error::'${GITHUB_REF:-}' is not a release-candidate tag (vX.Y.Z-rcN): only candidates go to TestPyPI" >&2
    exit 1
  fi
  echo "not a release-candidate tag: the Cargo version is kept"
  exit 0
fi
base=${BASH_REMATCH[1]}
version=${base}rc${BASH_REMATCH[2]}

cargo=$(sed -n '/^\[workspace\.package\]/,/^\[workspace\.dependencies\]/s/^version = "\([^"]*\)".*/\1/p' Cargo.toml)
if [ "$cargo" != "$base" ]; then
  echo "::error::tag ${GITHUB_REF#refs/tags/} names $base but the workspace version is '$cargo'" >&2
  exit 1
fi

if [ "$require" = 1 ]; then
  echo "release candidate $version"
  exit 0
fi

# A temporary file, not `sed -i`: BSD sed (macOS runners) and GNU sed disagree on its argument.
sed "s/^dynamic = \[\"version\"\]/version = \"$version\"/" python/pyproject.toml > python/pyproject.toml.rc
mv python/pyproject.toml.rc python/pyproject.toml
if ! grep -q "^version = \"$version\"" python/pyproject.toml; then
  echo "::error::python/pyproject.toml has no 'dynamic = [\"version\"]' line to replace" >&2
  exit 1
fi
echo "wheel version $version"
