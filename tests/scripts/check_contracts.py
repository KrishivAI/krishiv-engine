# SPDX-License-Identifier: Apache-2.0
"""IE-12: the error contract is the same on every surface (static, nothing is built or imported).

    python3 -I tests/scripts/check_contracts.py

Fails when
- an ``errorClass`` named in ``js/src`` or ``python/krishiv`` is in no registry (Spark's vendored
  conditions, ``krishiv-error-classes.json``, or the Python client templates), so a user would see a
  class no other surface can produce;
- a SQLSTATE the Python package pins for a class differs from the registry's.
"""

from __future__ import annotations

import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
COMMON = ROOT / "crates/krishiv-common"
SPARK = COMMON / "vendored/spark-error-conditions.json"
KRISHIV = COMMON / "krishiv-error-classes.json"
PY_ERRORS = ROOT / "python/krishiv/errors.py"

USE = re.compile(r"""\berrorClass\s*[:=]\s*["']([A-Za-z0-9_.]+)["']""")


def load(path: pathlib.Path) -> dict[str, dict]:
    return json.loads(path.read_text(encoding="utf-8"))


def python_templates(text: str) -> set[str]:
    block = re.search(r"^_TEMPLATES\s*=\s*\{(.*?)^\}", text, re.S | re.M)
    return set(re.findall(r'^\s*"([A-Z0-9_]+)"\s*:', block.group(1), re.M)) if block else set()


def pinned_states(text: str) -> dict[str, str]:
    block = re.search(r"^_SQL_STATE_OF_CLASS[^=]*=\s*\{(.*?)^\}", text, re.S | re.M)
    return dict(re.findall(r'"([A-Z0-9_]+)"\s*:\s*"([0-9A-Z]{5})"', block.group(1))) if block else {}


def uses() -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for base, suffixes in ((ROOT / "js/src", {".ts"}), (ROOT / "python/krishiv", {".py"})):
        for path in sorted(base.rglob("*")):
            if path.suffix in suffixes and path.is_file():
                for name in USE.findall(path.read_text(encoding="utf-8")):
                    found.setdefault(name, []).append(str(path.relative_to(ROOT)))
    return found


def problems() -> list[str]:
    spark, krishiv = load(SPARK), load(KRISHIV)
    py_text = PY_ERRORS.read_text(encoding="utf-8")
    templates = python_templates(py_text)
    out: list[str] = []
    if not spark or not krishiv or not templates:
        return ["a registry parsed empty: its format changed"]
    known = set(spark) | set(krishiv) | templates
    found = uses()
    if not found:
        out.append("no errorClass use found in js/src or python/krishiv: the pattern is stale")
    for name, files in sorted(found.items()):
        if name.split(".")[0] not in known:
            out.append(f"errorClass {name} is in no registry ({files[0]}, {len(files)} use(s))")
    for name, state in sorted(pinned_states(py_text).items()):
        entry = spark.get(name) or krishiv.get(name)
        if entry is not None and entry.get("sqlState") != state:
            out.append(f"python pins SQLSTATE {state} for {name}; the registry has {entry.get('sqlState')}")
    return out


def main() -> int:
    bad = problems()
    for line in bad:
        print(f"contracts: {line}", file=sys.stderr)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
