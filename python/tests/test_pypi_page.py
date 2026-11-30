# SPDX-License-Identifier: Apache-2.0
"""The PyPI page (``python/PYPI.md``) must not name a release other than the one being built."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _minor() -> str:
    cargo = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    major, minor, _ = cargo["workspace"]["package"]["version"].split(".", 2)
    return f"{major}.{minor}"


def test_pypi_page_names_no_other_release() -> None:
    page = (ROOT / "python" / "PYPI.md").read_text(encoding="utf-8")
    stale = sorted(
        v for v in set(re.findall(r"\b0\.\d+\b(?!\.\d)", page)) if v != _minor()
    )
    assert not stale, f"python/PYPI.md names release(s) {stale}; the build is {_minor()}"


def test_pypi_page_has_the_sections_a_visitor_needs() -> None:
    page = (ROOT / "python" / "PYPI.md").read_text(encoding="utf-8")
    for heading in ("## Install", "## What works", "## Links"):
        assert heading in page
