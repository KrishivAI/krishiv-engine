# SPDX-License-Identifier: Apache-2.0
"""``DataFrame.metadataColumn``: the hidden ``_metadata`` column of a DataFrame read from files."""

from __future__ import annotations

from pathlib import Path

import pytest

from krishiv.errors import AnalysisException, PySparkTypeError
from krishiv.sql import DataFrame, SparkSession


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


@pytest.fixture
def files(spark: SparkSession, tmp_path: Path) -> DataFrame:
    path = str(tmp_path / "t")
    spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"]).coalesce(1).write.parquet(path)
    return spark.read.parquet(path)


def test_it_reads_the_file_of_a_row(files: DataFrame) -> None:
    rows = files.select("id", files.metadataColumn("_metadata").file_name).orderBy("id").collect()
    assert [r[0] for r in rows] == [1, 2]
    assert all(r[1].endswith(".parquet") for r in rows)


def test_it_is_found_after_a_select_that_left_it_out(files: DataFrame) -> None:
    rows = files.select("id").select(files.metadataColumn("_metadata").file_name).collect()
    assert len(rows) == 2
    assert all(r[0].endswith(".parquet") for r in rows)


@pytest.mark.parametrize("name", ["id", "nope"])
def test_a_name_that_is_not_a_metadata_column(files: DataFrame, name: str) -> None:
    with pytest.raises(AnalysisException):
        files.select(files.metadataColumn(name)).collect()


def test_the_name_is_a_string(files: DataFrame) -> None:
    with pytest.raises(PySparkTypeError, match="colName"):
        files.metadataColumn(1)  # ty: ignore[invalid-argument-type]
