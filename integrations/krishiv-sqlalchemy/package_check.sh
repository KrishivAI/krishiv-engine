#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Build the wheel and the sdist and check that each carries the licence, the modules and the dialect's entry points.
# The tests of the installed dialect run in CI's wheel job. Publishes nothing.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

uv build --quiet --out-dir "$work/dist" "$here"

python3 - "$work"/dist/*.whl "$work"/dist/*.tar.gz <<'PY'
import sys, tarfile, zipfile

wheel = zipfile.ZipFile(sys.argv[1])
names = wheel.namelist()
if not any(name.endswith("licenses/LICENSE") for name in names):
    sys.exit("the wheel has no LICENSE")
for module in ("__init__", "base", "compiler", "types"):
    if f"krishiv_sqlalchemy/{module}.py" not in names:
        sys.exit(f"the wheel lacks krishiv_sqlalchemy/{module}.py")
points = wheel.read(next(name for name in names if name.endswith("entry_points.txt"))).decode()
for point in ("krishiv", "krishivs", "krishiv.dbapi", "krishivs.dbapi"):
    if f"\n{point} = krishiv_sqlalchemy.base:" not in points:
        sys.exit(f"the wheel lacks the entry point {point}")
with tarfile.open(sys.argv[2]) as sdist:
    if not any(name.count("/") == 1 and name.endswith("/LICENSE") for name in sdist.getnames()):
        sys.exit("the sdist has no LICENSE")
PY
echo ok
