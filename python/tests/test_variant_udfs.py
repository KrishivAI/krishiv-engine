# SPDX-License-Identifier: Apache-2.0
"""``VARIANT`` arguments and results of Python UDFs, against a PySpark 4.2.0 run of the same cases
(``tests/scripts/variant_udf_cases.py``, goldens in ``tests/spark-golden/udf-variant``)."""

from __future__ import annotations

import json
import re
import sys
import types
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyarrow")
pytest.importorskip("pandas")

from krishiv.sql.session import SparkSession
from krishiv.sql.types import VariantVal

ROOT = Path(__file__).resolve().parents[2]
GOLDEN: dict[str, dict[str, Any]] = json.loads((ROOT / "tests/spark-golden/udf-variant/spark-4.2.0.json").read_text())


def _spark_field_order(text: str) -> str:
    """``text``, a type or a value of the engine's VARIANT struct, with Spark's field order (``value`` first). Arrow
    UDFs see the engine's order (docs/concepts/known-differences.md)."""
    text = text.replace(
        "metadata: binary not null, value: binary not null", "value: binary not null, metadata: binary not null"
    )
    literal = r"""(b'(?:[^'\\]|\\.)*'|b"(?:[^"\\]|\\.)*")"""
    return re.sub(f"'metadata': {literal}, 'value': {literal}", r"'value': \2, 'metadata': \1", text)


def _load_cases(spark: SparkSession) -> dict[str, Callable[[], list[Any]]]:
    """The shared cases over ``krishiv.sql``. The module stays out of ``sys.modules``, so cloudpickle sends its
    functions to the UDF worker by value."""
    path = ROOT / "tests/scripts/variant_udf_cases.py"
    source, count = re.subn(r"\bpyspark\.sql\b", "krishiv.sql", path.read_text())
    assert count
    assert "pyspark" not in re.sub(r'""".*?"""', "", source, flags=re.DOTALL)
    module = types.ModuleType("variant_udf_cases_krishiv")
    assert module.__name__ not in sys.modules
    exec(compile(source, str(path), "exec"), module.__dict__)
    return module.cases(spark)


@pytest.fixture(scope="module")
def cases() -> dict[str, Callable[[], list[Any]]]:
    return _load_cases(SparkSession.builder.create())


@pytest.mark.parametrize("name", sorted(GOLDEN))
def test_matches_spark(cases: dict[str, Callable[[], list[Any]]], name: str) -> None:
    if name.startswith("udtf/"):
        pytest.skip("Python table functions have no public API yet")
    # Krishiv runs a plain UDF Arrow-batched, so where Spark's two paths differ (the dict order of a map, the
    # exception for a result that is not a `VariantVal`) it answers as Spark's Arrow-optimized path does.
    expected = GOLDEN[name.replace("in/pickled/map", "in/arrow_opt/map")]
    if "error" in expected:
        with pytest.raises(Exception, match="MALFORMED_VARIANT"):
            cases[name]()
    else:
        rows = json.loads(json.dumps(cases[name]()))
        if name.startswith("in/arrow/"):
            rows = [[_spark_field_order(cell) if isinstance(cell, str) else cell for cell in row] for row in rows]
        assert rows == expected["rows"]


@pytest.mark.parametrize(
    ("text", "value", "metadata"),
    [
        ('{"a":1}', b"\x02\x01\x00\x00\x02\x0c\x01", b"\x01\x01\x00\x01a"),
        ('{"a":1,"a":2}', b"\x02\x01\x00\x00\x02\x0c\x02", b"\x01\x01\x00\x01a"),
        ("1e400", b"\x1c\x00\x00\x00\x00\x00\x00\xf0\x7f", b"\x01\x00\x00"),
        ("NaN", b"\x1c\x00\x00\x00\x00\x00\x00\xf8\x7f", b"\x01\x00\x00"),
    ],
)
def test_parse_json_gives_spark_bytes(text: str, value: bytes, metadata: bytes) -> None:
    """The bytes PySpark 4.2.0's `VariantVal.parseJson` gives."""
    assert VariantVal.parseJson(text) == VariantVal(value, metadata)


def test_parse_json_refuses_text_that_is_not_json() -> None:
    with pytest.raises(json.JSONDecodeError):
        VariantVal.parseJson("{bad")


@pytest.mark.parametrize("wrap", [lambda s: s, lambda s: [s], lambda s: {"a": s}, lambda s: {s: 1}])
def test_parse_json_refuses_a_variant_over_16_mib(wrap: Callable[[str], Any]) -> None:
    with pytest.raises(ValueError, match=r"VARIANT_SIZE_LIMIT_EXCEEDED.*larger than 16 MiB"):
        VariantVal.parseJson(json.dumps(wrap("x" * (17 << 20))))
