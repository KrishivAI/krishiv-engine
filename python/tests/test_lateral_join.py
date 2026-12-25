# SPDX-License-Identifier: Apache-2.0
"""``DataFrame.lateralJoin`` and ``Column.outer``: the DataFrame forms of ``JOIN LATERAL``."""

from __future__ import annotations

import pytest

from krishiv.errors import AnalysisException, PySparkTypeError
from krishiv.sql import DataFrame, SparkSession
from krishiv.sql import functions as F


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


@pytest.fixture
def customers(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([(1, "Ada"), (2, "Bo"), (3, "Cy")], ["id", "name"]).alias("c")


@pytest.fixture
def orders(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([(1, 10), (1, 30), (2, 20)], ["customer", "amount"])


def _rows(df: DataFrame) -> list[tuple[object, ...]]:
    return [tuple(r) for r in df.select("name", "amount").orderBy("name", "amount").collect()]


@pytest.mark.parametrize("how", [None, "inner", "INNER", "cross"])
def test_inner_forms_drop_rows_without_a_match(customers: DataFrame, orders: DataFrame, how: str | None) -> None:
    mine = orders.where(F.col("customer") == F.col("c.id").outer())
    assert _rows(customers.lateralJoin(mine, how=how)) == [("Ada", 10), ("Ada", 30), ("Bo", 20)]


@pytest.mark.parametrize("how", ["left", "leftouter", "left_outer", "LEFT_OUTER"])
def test_left_forms_keep_rows_without_a_match(customers: DataFrame, orders: DataFrame, how: str) -> None:
    mine = orders.where(F.col("customer") == F.col("c.id").outer())
    assert _rows(customers.lateralJoin(mine, how=how)) == [("Ada", 10), ("Ada", 30), ("Bo", 20), ("Cy", None)]


def test_a_condition_filters_the_pairs(customers: DataFrame, orders: DataFrame) -> None:
    mine = orders.where(F.col("customer") == F.col("c.id").outer())
    assert _rows(customers.lateralJoin(mine, F.col("amount") > 15)) == [("Ada", 30), ("Bo", 20)]


def test_the_right_side_runs_once_for_each_row(customers: DataFrame, orders: DataFrame) -> None:
    largest = orders.where(F.col("customer") == F.col("c.id").outer()).orderBy(F.desc("amount")).limit(1)
    assert _rows(customers.lateralJoin(largest)) == [("Ada", 30), ("Bo", 20)]


def test_an_unknown_type_names_the_supported_ones(customers: DataFrame, orders: DataFrame) -> None:
    with pytest.raises(AnalysisException) as info:
        customers.lateralJoin(orders, how="right")
    assert info.value.getCondition() == "UNSUPPORTED_JOIN_TYPE"
    assert info.value.getMessageParameters() == {
        "typ": "right",
        "supported": "'inner', 'leftouter', 'left', 'left_outer', 'cross'",
    }


def test_other_must_be_a_dataframe(customers: DataFrame) -> None:
    with pytest.raises(PySparkTypeError) as info:
        customers.lateralJoin("orders")  # ty: ignore[invalid-argument-type]
    assert info.value.getCondition() == "NOT_EXPECTED_TYPE"
