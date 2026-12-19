# SPDX-License-Identifier: Apache-2.0
"""DataFrame.zipWithIndex, transpose, isLocal and repartitionById (I4b, IE-3b)."""

import pytest

from krishiv.errors import PySparkValueError
from krishiv.sql import SparkSession


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.getOrCreate()


def test_zip_with_index(spark):
    df = spark.createDataFrame([("a",), ("b",), ("c",)], ["v"])
    rows = df.zipWithIndex().collect()
    assert sorted((r["v"], r["index"]) for r in rows) == [("a", 0), ("b", 1), ("c", 2)]
    assert df.zipWithIndex("i").columns == ["v", "i"]


def test_transpose(spark):
    df = spark.createDataFrame([("x", 1, 2), ("y", 3, 4)], ["k", "a", "b"])
    out = df.transpose()
    assert out.columns == ["key", "x", "y"]
    assert [tuple(r) for r in out.collect()] == [("a", 1, 3), ("b", 2, 4)]
    assert df.transpose("k").columns == ["key", "x", "y"]


def test_is_local_and_repartition_by_id(spark):
    df = spark.createDataFrame([(1,)], ["id"])
    assert df.isLocal() is True
    assert df.repartitionById(2, "id").collect() == df.collect()
    with pytest.raises(PySparkValueError):
        df.repartitionById(0, "id")
