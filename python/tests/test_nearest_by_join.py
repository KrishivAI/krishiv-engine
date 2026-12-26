# SPDX-License-Identifier: Apache-2.0
"""``DataFrame.nearestByJoin`` (PySpark 4.2) and ``DataFrame.zip`` (PySpark 4.3)."""

from __future__ import annotations

import pytest

from krishiv.errors import AnalysisException, PySparkTypeError
from krishiv.sql import DataFrame, SparkSession
from krishiv.sql import functions as F


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


@pytest.fixture
def users(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([(1, 10.0), (2, 20.0), (3, 30.0)], ["id", "score"])


@pytest.fixture
def products(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame([("A", 11.0), ("B", 22.0), ("C", 5.0)], ["product", "pscore"])


def _pairs(df: DataFrame) -> list[tuple[object, ...]]:
    return [tuple(r) for r in df.select("id", "product").orderBy("id", "product").collect()]


@pytest.mark.parametrize("mode", ["exact", "approx", "EXACT"])
def test_the_nearest_row_by_similarity(users: DataFrame, products: DataFrame, mode: str) -> None:
    near = users.nearestByJoin(products, -F.abs(users.score - products.pscore), 1, mode, "similarity")
    assert near.columns == ["id", "score", "product", "pscore"]
    assert _pairs(near) == [(1, "A"), (2, "B"), (3, "B")]


def test_two_rows_by_distance(users: DataFrame, products: DataFrame) -> None:
    near = users.nearestByJoin(products, F.abs(F.col("score") - F.col("pscore")), 2, "exact", "distance")
    assert _pairs(near) == [(1, "A"), (1, "C"), (2, "A"), (2, "B"), (3, "A"), (3, "B")]


def test_a_left_outer_join_keeps_rows_without_a_match(users: DataFrame, products: DataFrame) -> None:
    none = products.where("product = 'Z'")
    args = (none, F.col("pscore"), 1, "exact", "distance")
    assert _pairs(users.nearestByJoin(*args)) == []
    assert _pairs(users.nearestByJoin(*args, joinType="leftouter")) == [(1, None), (2, None), (3, None)]


@pytest.mark.parametrize(
    ("k", "mode", "direction", "how", "sub"),
    [
        (1, "exact", "distance", "full", "UNSUPPORTED_JOIN_TYPE"),
        (1, "fast", "distance", "inner", "UNSUPPORTED_MODE"),
        (1, "exact", "near", "inner", "UNSUPPORTED_DIRECTION"),
        (0, "exact", "distance", "inner", "NUM_RESULTS_OUT_OF_RANGE"),
    ],
)
def test_bad_arguments(
    users: DataFrame, products: DataFrame, k: int, mode: str, direction: str, how: str, sub: str
) -> None:
    with pytest.raises(AnalysisException) as info:
        users.nearestByJoin(products, F.col("pscore"), k, mode, direction, joinType=how)
    assert info.value.getCondition() == f"NEAREST_BY_JOIN.{sub}"


def test_arguments_of_the_wrong_type(users: DataFrame, products: DataFrame) -> None:
    with pytest.raises(PySparkTypeError):
        users.nearestByJoin("products", F.col("score"), 1, "exact", "distance")  # ty: ignore[invalid-argument-type]
    with pytest.raises(PySparkTypeError):
        users.nearestByJoin(products, "score", 1, "exact", "distance")  # ty: ignore[invalid-argument-type]


def test_zip_puts_selections_of_one_frame_side_by_side(users: DataFrame, products: DataFrame) -> None:
    both = users.select("score").zip(users.select((F.col("id") * 2).alias("twice")))
    assert both.columns == ["score", "twice"]
    assert sorted(tuple(r) for r in both.collect()) == [(10.0, 2), (20.0, 4), (30.0, 6)]
    with pytest.raises(AnalysisException) as info:
        users.zip(products).collect()
    assert info.value.getCondition() == "ZIP_PLANS_NOT_MERGEABLE"
