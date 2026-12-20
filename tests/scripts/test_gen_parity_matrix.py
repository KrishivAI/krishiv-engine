# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the exception list and capability list of gen_parity_matrix.py.

Run: (cd bench && uv run --group dev pytest ../tests/scripts/test_gen_parity_matrix.py)
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

import gen_parity_matrix as g


def data() -> dict:
    return {
        "pyspark_version": "x",
        "functions": [
            {"name": "reflect", "pyspark": True, "sql": "missing", "python": "stub", "rust": "no", "js": "no"},
            {"name": "abs", "pyspark": True, "sql": "supported", "python": "yes", "rust": "yes", "js": "no"},
        ],
        "methods": [
            {"class": "DataFrame", "name": "pandas_api", "pyspark": True, "python": "no", "rust": "no", "js": "no"}
        ],
    }


def entry(name: str, surfaces: list[str]) -> dict:
    return {"name": name, "surfaces": surfaces, "reason": "r", "decided": "d"}


def test_an_exception_is_not_a_gap():
    d = data()
    assert g.apply_exceptions(d, [entry("reflect", ["python", "rust"]), entry("DataFrame.pandas_api", ["js"])]) == []
    assert [d["functions"][0][s] for s in g.SURFACES] == ["exception", "exception", "no"]
    assert g.gaps(d["functions"], "python")["P1"] == []
    assert g.gaps(d["functions"], "js")["P1"] == ["reflect", "abs"]
    assert g.gaps(d["methods"], "js")["P1"] == []


def test_a_bad_exception_list_is_reported():
    problems = g.apply_exceptions(
        data(),
        [
            entry("abs", ["rust"]),
            entry("nope", ["rust"]),
            entry("reflect", ["cobol"]),
            {"name": "reflect", "surfaces": ["js"], "reason": "", "decided": "d"},
            entry("reflect", ["js"]),
            entry("reflect", ["js"]),
        ],
    )
    assert any("abs: rust has it" in p for p in problems)
    assert any("nope: not a function" in p for p in problems)
    assert any("unknown surface cobol" in p for p in problems)
    assert any("no reason" in p for p in problems)
    assert any("listed twice" in p for p in problems)


def test_capabilities_are_one_line_each_and_carry_the_exception_state():
    d = data()
    ex = [entry("reflect", ["python"])]
    g.apply_exceptions(d, ex)
    text = g.capabilities_text(g.capabilities(d, ex))
    lines = [line for line in text.splitlines() if line.startswith(' {"name"')]
    assert len(lines) == 3
    assert '"python":"exception"' in lines[0]
    assert '"kind":"method"' in lines[2]
