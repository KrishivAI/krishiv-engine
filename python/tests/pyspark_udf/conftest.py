# SPDX-License-Identifier: Apache-2.0
"""Applies `manifest.toml` to the adapted PySpark 4.2.0 UDF tests: ``xfail`` must fail, ``excluded`` is skipped.

A test is identified by ``(class that defines it, method)`` (class names are unique across the three files); an
entry with a ``runner`` also names the test class that runs it, for a test that differs in one runner only.
The manifest is checked for completeness by `test_manifest.py`.
"""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

_HERE = Path(__file__).parent


def load_manifest() -> list[dict[str, str]]:
    with (_HERE / "manifest.toml").open("rb") as f:
        return tomllib.load(f)["test"]


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    marks: dict[tuple[str, str, str], pytest.MarkDecorator] = {}
    included: set[tuple[str, str]] = set()
    for e in load_manifest():
        if e["status"] == "included":
            if "runner" not in e:
                included.add((e["cls"], e["name"]))
            continue
        reason = f"{e['status']} ({e['category']}): {e['reason']}"
        if e["status"] == "xfail":
            mark = pytest.mark.xfail(strict=e.get("strict", True), reason=reason)
        else:
            mark = pytest.mark.skip(reason=reason)
        marks[(e["cls"], e["name"], e.get("runner", ""))] = mark
    for item in items:
        cls = getattr(item, "cls", None)
        if cls is None or not str(item.path).startswith(str(_HERE)):
            continue
        for klass in cls.__mro__:
            mark = marks.get((klass.__name__, item.name, cls.__name__)) or marks.get((klass.__name__, item.name, ""))
            if mark:
                item.add_marker(mark)
                break
            # A class's own entry (it overrides the method) decides over its bases' entries.
            if (klass.__name__, item.name) in included and item.name in vars(klass):
                break
