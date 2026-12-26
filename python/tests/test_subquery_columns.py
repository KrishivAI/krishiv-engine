# SPDX-License-Identifier: Apache-2.0
"""``DataFrame.scalar``, ``DataFrame.exists`` and ``Column.isin(df)``: subqueries built from DataFrames."""

from __future__ import annotations

import gc

import pytest

from krishiv.errors import AnalysisException, SparkRuntimeException
from krishiv.sql import Column, DataFrame, SparkSession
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


def _names(df: DataFrame) -> list[str]:
    return [r[0] for r in df.select("name").orderBy("name").collect()]


def test_scalar_in_a_filter(orders: DataFrame) -> None:
    top = orders.select(F.max("amount")).scalar()
    assert [tuple(r) for r in orders.where(F.col("amount") == top).collect()] == [(1, 30)]


def test_correlated_scalar_in_a_projection(customers: DataFrame, orders: DataFrame) -> None:
    mine = orders.where(F.col("customer") == F.col("c.id").outer())
    total = mine.select(F.sum("amount")).scalar().alias("total")
    rows = customers.select("name", total).orderBy("name").collect()
    assert [tuple(r) for r in rows] == [("Ada", 40), ("Bo", 20), ("Cy", None)]


def test_scalar_without_a_row_is_null(spark: SparkSession, orders: DataFrame) -> None:
    none = orders.where("amount > 1000").select("amount").scalar()
    assert spark.range(1).select(none.alias("v")).collect()[0]["v"] is None


def test_scalar_with_two_rows_fails(spark: SparkSession, orders: DataFrame) -> None:
    df = spark.range(1).select(orders.select("amount").scalar())
    with pytest.raises(SparkRuntimeException) as e:
        df.collect()
    assert e.value.getErrorClass() == "SCALAR_SUBQUERY_TOO_MANY_ROWS"


def test_scalar_of_two_columns_fails(spark: SparkSession, orders: DataFrame) -> None:
    with pytest.raises(AnalysisException) as e:
        spark.range(1).select(orders.scalar()).collect()
    assert "SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN" in str(e.value)


def test_exists_and_its_negation(customers: DataFrame, orders: DataFrame) -> None:
    mine = orders.where(F.col("customer") == F.col("c.id").outer())
    assert _names(customers.where(mine.exists())) == ["Ada", "Bo"]
    assert _names(customers.where(~mine.exists())) == ["Cy"]


def test_isin_a_dataframe(customers: DataFrame, orders: DataFrame) -> None:
    buyers = orders.where("amount >= 20").select("customer")
    assert _names(customers.where(F.col("id").isin(buyers))) == ["Ada", "Bo"]
    assert _names(customers.where(~F.col("id").isin(buyers))) == ["Cy"]


def test_struct_isin_compares_each_field(customers: DataFrame, spark: SparkSession) -> None:
    pairs = spark.createDataFrame([(1, "Ada"), (2, "Cy")], ["a", "b"])
    assert _names(customers.where(F.struct("id", "name").isin(pairs))) == ["Ada"]


def test_isin_values_still_works(customers: DataFrame) -> None:
    assert _names(customers.where(F.col("id").isin(1, 3))) == ["Ada", "Cy"]
    assert _names(customers.where(F.col("id").isin([2]))) == ["Bo"]


def test_the_column_keeps_its_dataframes_rows(customers: DataFrame, spark: SparkSession) -> None:
    """The rows of a ``createDataFrame`` frame live while only a column made of it does."""

    def condition() -> tuple[Column, Column]:
        local = spark.createDataFrame([(2,)], ["v"])
        return F.col("id").isin(local), local.scalar()

    isin, scalar = condition()
    gc.collect()
    assert _names(customers.where(isin)) == ["Bo"]
    assert _names(customers.where(F.col("id") == scalar)) == ["Bo"]
