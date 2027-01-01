# SPDX-License-Identifier: Apache-2.0
"""``DataFrame.mergeInto`` over a Delta table, with PySpark's builder and its refusals."""

from __future__ import annotations

from pathlib import Path

import pytest

from krishiv.errors import PySparkException, PySparkTypeError
from krishiv.sql import DataFrame, SparkSession
from krishiv.sql.functions import col, lit


@pytest.fixture
def spark(tmp_path: Path) -> SparkSession:
    session = SparkSession.builder.create()
    path = (tmp_path / "t").as_posix()
    session.createDataFrame([(1, "a"), (2, "b"), (3, "c")], "id INT, s STRING").write.format("delta").save(path)
    session.sql(f"CREATE TABLE t USING delta LOCATION '{path}'")
    return session


@pytest.fixture
def source(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([(2, "B"), (4, "D")], "id INT, s STRING")


def rows(spark: SparkSession) -> list[tuple[int, str]]:
    return [(r["id"], r["s"]) for r in spark.table("t").orderBy("id").collect()]


def test_update_all_and_insert_all(spark: SparkSession, source: DataFrame) -> None:
    writer = source.alias("src").mergeInto("t", col("t.id") == col("src.id"))
    writer.whenMatched().updateAll().whenNotMatched().insertAll().merge()
    assert rows(spark) == [(1, "a"), (2, "B"), (3, "c"), (4, "D")]


def test_conditions_and_assignments(spark: SparkSession, source: DataFrame) -> None:
    (
        source.mergeInto("t", col("t.id") == source["id"])
        .whenMatched(source["s"] == "B")
        .update({"s": lit("matched")})
        .whenNotMatched(source["id"] > 3)
        .insert({"id": source["id"], "s": lit("new")})
        .whenNotMatchedBySource(col("t.id") == 1)
        .delete()
        .whenNotMatchedBySource()
        .update({"s": lit("left")})
        .merge()
    )
    assert rows(spark) == [(2, "matched"), (3, "left"), (4, "new")]


def test_a_merge_without_a_clause_is_refused(spark: SparkSession, source: DataFrame) -> None:
    with pytest.raises(PySparkException) as e:
        source.mergeInto("t", col("t.id") == source["id"]).merge()
    assert e.value.getCondition() == "NO_MERGE_ACTION_SPECIFIED"
    assert rows(spark) == [(1, "a"), (2, "b"), (3, "c")]


def test_schema_evolution_is_refused_by_name(spark: SparkSession, source: DataFrame) -> None:
    writer = source.mergeInto("t", col("t.id") == source["id"]).withSchemaEvolution()
    with pytest.raises(PySparkException) as e:
        writer.whenMatched().delete().merge()
    assert e.value.getCondition() == "KRISHIV_UNSUPPORTED_FEATURE"
    assert rows(spark) == [(1, "a"), (2, "b"), (3, "c")]


def test_a_condition_that_is_not_a_column_is_a_type_error(source: DataFrame) -> None:
    with pytest.raises(PySparkTypeError):
        source.mergeInto("t", "t.id = 1")  # ty: ignore[invalid-argument-type]
