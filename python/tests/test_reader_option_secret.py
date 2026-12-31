# SPDX-License-Identifier: Apache-2.0
"""``spark.read.option_secret``: what follows no secret reference refuses it and names the option."""

from __future__ import annotations

from pathlib import Path

import pytest

from krishiv.errors import PySparkTypeError, UnsupportedOperationException
from krishiv.sql import SparkSession
from krishiv.sql.datasource import DataSource


@pytest.fixture
def spark(tmp_path: Path) -> SparkSession:
    session = SparkSession.builder.config("spark.sql.warehouse.dir", str(tmp_path / "wh")).create()
    (tmp_path / "t.csv").write_text("a\n1\n")
    return session


def test_a_file_format_refuses_the_reference(spark: SparkSession, tmp_path: Path) -> None:
    with pytest.raises(UnsupportedOperationException, match="option `sep` of the format `csv`"):
        spark.read.option("SEP", ";").option_secret("sep", "prod", "sep").csv(str(tmp_path / "t.csv")).collect()


def test_a_table_refuses_the_reference(spark: SparkSession) -> None:
    spark.sql("CREATE TEMP VIEW secret_v AS SELECT 1 AS a")
    with pytest.raises(UnsupportedOperationException, match="option `password` of a table"):
        spark.read.option_secret("password", "prod", "pw").table("secret_v").collect()


def test_a_later_option_replaces_the_reference(spark: SparkSession, tmp_path: Path) -> None:
    reader = spark.read.option_secret("Header", "prod", "header").option("header", True)
    assert reader.csv(str(tmp_path / "t.csv")).columns == ["a"]


def test_a_python_source_refuses_the_reference(spark: SparkSession) -> None:
    class Source(DataSource):
        @classmethod
        def name(cls) -> str:
            return "secretless"

    spark.dataSource.register(Source)
    with pytest.raises(UnsupportedOperationException, match="option `password` of a Python data source"):
        spark.read.format("secretless").option_secret("password", "prod", "pw").load()


def test_the_names_are_strings(spark: SparkSession) -> None:
    with pytest.raises(PySparkTypeError):
        spark.read.option_secret("password", "prod", 1)  # ty: ignore[invalid-argument-type]
