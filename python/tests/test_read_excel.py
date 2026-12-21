# SPDX-License-Identifier: Apache-2.0
"""``spark.read.excel`` (IO-XL, a Krishiv extension): the shortcut is ``format("excel")`` and passes its
options through. The workbook is the reader's own fixture (openpyxl wrote it; see
``crates/krishiv-io/tests/fixtures/excel/gen_excel_fixtures.py``)."""

from __future__ import annotations

from pathlib import Path

import pytest

from krishiv.sql import SparkSession

PEOPLE = Path(__file__).resolve().parents[2] / "crates/krishiv-io/tests/fixtures/excel/people.xlsx"


@pytest.fixture
def spark() -> SparkSession:
    return SparkSession.builder.create()


def test_excel_reads_a_sheet_with_its_header(spark: SparkSession) -> None:
    df = spark.read.excel(str(PEOPLE), headerRows=1)
    assert df.columns == ["id", "name", "amount", "day", "at", "ok", "code"]
    rows = df.select("id", "name", "code").orderBy("id").collect()
    assert [tuple(r) for r in rows] == [(1, "ada", "007"), (2, None, "042"), (3, "grace", None), (4, "lin", "x1")]


def test_excel_is_the_excel_format(spark: SparkSession) -> None:
    via_shortcut = spark.read.option("dataAddress", "Totals!B3:D4").excel(str(PEOPLE)).collect()
    via_format = spark.read.format("excel").option("dataAddress", "Totals!B3:D4").load(str(PEOPLE)).collect()
    # The two header rows of the fixture's Totals sheet (TOTALS_HEADER in gen_excel_fixtures.py), B3:D4.
    expected = [("Q1", "Q1", "Q2"), ("sales", "cost", "sales")]
    assert [tuple(r) for r in via_shortcut] == expected
    assert [tuple(r) for r in via_format] == expected
