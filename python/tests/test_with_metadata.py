# SPDX-License-Identifier: Apache-2.0
"""``DataFrame.withMetadata`` and ``Column.alias(name, metadata=...)``."""

from __future__ import annotations

import pytest

from krishiv.errors import AnalysisException, PySparkTypeError, PySparkValueError
from krishiv.sql import DataFrame, SparkSession
from krishiv.sql import functions as F


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


@pytest.fixture
def df(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"])


def test_metadata_shows_in_the_schema(df: DataFrame) -> None:
    out = df.withMetadata("id", {"unit": "m", "tags": ["x", "y"]})
    assert out.schema["id"].metadata == {"unit": "m", "tags": ["x", "y"]}
    assert out.schema["name"].metadata == {}
    assert out.collect() == df.collect()


def test_a_column_reference_keeps_it(df: DataFrame) -> None:
    out = df.withMetadata("id", {"unit": "m"}).select("id", (F.col("id") + 1).alias("next"))
    assert out.schema["id"].metadata == {"unit": "m"}
    assert out.schema["next"].metadata == {}


def test_new_metadata_replaces_the_old(df: DataFrame) -> None:
    out = df.withMetadata("id", {"a": 1}).withMetadata("id", {"b": 2})
    assert out.schema["id"].metadata == {"b": 2}


def test_an_alias_with_empty_metadata_drops_what_the_column_had(df: DataFrame) -> None:
    named = df.select(F.col("id").alias("x", metadata={"max": 99}))
    assert named.select(F.col("x").alias("y")).schema["y"].metadata == {"max": 99}
    assert named.select(F.col("x").alias("y", metadata={})).schema["y"].metadata == {}


def test_alias_with_metadata(df: DataFrame) -> None:
    out = df.select(F.col("id").alias("x", metadata={"max": 99}))
    assert out.columns == ["x"]
    assert out.schema["x"].metadata == {"max": 99}


def test_errors(df: DataFrame) -> None:
    with pytest.raises(PySparkTypeError) as not_dict:
        df.withMetadata("id", "m")  # ty: ignore[invalid-argument-type]
    assert not_dict.value.getCondition() == "NOT_EXPECTED_TYPE"
    with pytest.raises(PySparkValueError) as several:
        F.explode(F.array(F.lit(1))).alias("a", "b", metadata={"k": 1})
    assert several.value.getCondition() == "ONLY_ALLOWED_FOR_SINGLE_COLUMN"
    with pytest.raises(AnalysisException):
        _ = df.withMetadata("nope", {"k": 1}).schema
