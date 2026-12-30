#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Build the wheel and the sdist, install each into a clean environment and let dbt parse a project with it.
# Parsing loads the adapter and every macro of the installed package without a server. Publishes nothing.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

uv build --quiet --out-dir "$work/dist" "$here"

mkdir -p "$work/project/models"
printf 'name: check\nprofile: check\n' >"$work/project/dbt_project.yml"
printf 'select 1 as id\n' >"$work/project/models/one.sql"
cat >"$work/project/profiles.yml" <<'PROFILE'
check:
  target: dev
  outputs:
    dev:
      type: krishiv
      host: localhost
      port: 15002
      schema: check
      tls: false
PROFILE

for archive in "$work"/dist/*.whl "$work"/dist/*.tar.gz; do
    venv="$work/venv-${archive##*.}"
    uv venv --quiet --python 3.11 "$venv"
    uv pip install --quiet --python "$venv/bin/python" "$archive"
    (cd "$work/project" && "$venv/bin/dbt" parse --no-partial-parse --profiles-dir .)
    # Parsing does not notice a missing macro: dbt's dispatch takes dbt-spark's or its own instead.
    "$venv/bin/python" - "$here/src/dbt/include/krishiv" <<'PY'
import pathlib, sys, sysconfig

source = pathlib.Path(sys.argv[1])
installed = pathlib.Path(sysconfig.get_path("purelib"), "dbt", "include", "krishiv")
missing = [
    str(path.relative_to(source))
    for path in source.rglob("*")
    if path.is_file()
    and not any(part == "__pycache__" or part.endswith(".egg-info") for part in path.parts)
    and not (installed / path.relative_to(source)).is_file()
]
if missing:
    sys.exit(f"the installed package lacks: {', '.join(sorted(missing))}")
PY
    echo "ok: ${archive##*/}"
done

python3 - "$work"/dist/*.whl "$work"/dist/*.tar.gz <<'PY'
import sys, tarfile, zipfile

if not any(name.endswith("licenses/LICENSE") for name in zipfile.ZipFile(sys.argv[1]).namelist()):
    sys.exit("the wheel has no LICENSE")
with tarfile.open(sys.argv[2]) as sdist:
    if not any(name.count("/") == 1 and name.endswith("/LICENSE") for name in sdist.getnames()):
        sys.exit("the sdist has no LICENSE")
PY
