# SPDX-License-Identifier: Apache-2.0
"""``TimeType`` in the Python package, as PySpark 4.2 has it."""

from __future__ import annotations

import datetime

import pytest

from krishiv import errors
from krishiv.sql import SparkSession
from krishiv.sql import types as T
from krishiv.sql._infer import infer_type

pytest.importorskip("pyarrow")


@pytest.fixture
def spark() -> SparkSession:
    session = SparkSession.builder.create()
    session.conf.set("spark.sql.timeType.enabled", "true")
    return session


def test_time_type_prints_as_pyspark_prints_it() -> None:
    assert repr(T.TimeType()) == "TimeType(6)"
    assert T.TimeType().typeName() == "time"
    assert T.TimeType(3).simpleString() == "time(3)"
    assert T.TimeType(3).jsonValue() == "time(3)"
    assert T.TimeType(3) != T.TimeType()


@pytest.mark.parametrize(
    ("ddl", "expected"),
    [
        ("time", T.TimeType()),
        ("TIME(0)", T.TimeType(0)),
        ("time(3)", T.TimeType(3)),
        ("time without time zone", T.TimeType()),
        ("array<time>", T.ArrayType(T.TimeType())),
    ],
)
def test_time_in_ddl(ddl: str, expected: T.DataType) -> None:
    assert T.DataType.fromDDL(ddl) == expected


@pytest.mark.parametrize("ddl", ["time(7)", "time()", "time without zone"])
def test_time_ddl_that_spark_refuses(ddl: str) -> None:
    with pytest.raises(errors.ParseException):
        T.DataType.fromDDL(ddl)


def test_a_time_value_is_inferred_as_time_6() -> None:
    assert infer_type(datetime.time(1, 2)) == T.TimeType()


def test_create_dataframe_with_times(spark: SparkSession) -> None:
    value = datetime.time(1, 2, 3, 456789)
    for df in (spark.createDataFrame([(value,)], ["t"]), spark.createDataFrame([(value,)], "t time")):
        assert df.dtypes == [("t", "time(6)")]
        assert df.collect()[0].t == value


def test_create_dataframe_drops_digits_past_the_precision(spark: SparkSession) -> None:
    df = spark.createDataFrame([(datetime.time(1, 2, 3, 456789),)], "t time(3)")
    assert df.dtypes == [("t", "time(3)")]
    assert df.collect()[0].t == datetime.time(1, 2, 3, 456000)


def test_time_is_refused_while_the_type_is_off(spark: SparkSession) -> None:
    spark.conf.set("spark.sql.timeType.enabled", "false")
    with pytest.raises(errors.AnalysisException) as refused:
        spark.createDataFrame([(datetime.time(1, 2),)], "t time").collect()
    assert refused.value.getCondition() == "UNSUPPORTED_TIME_TYPE"


def test_time32_from_arrow_is_refused(spark: SparkSession) -> None:
    import pyarrow as pa

    with pytest.raises(errors.PySparkTypeError) as refused:
        spark.createDataFrame(pa.table({"t": pa.array([1], pa.time32("s"))}))
    assert refused.value.getCondition() == "UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION"


def test_create_dataframe_from_arrow_drops_digits_past_the_precision(spark: SparkSession) -> None:
    import pyarrow as pa

    value = datetime.time(1, 2, 3, 456789)
    cut = datetime.time(1, 2, 3, 456000)
    time = pa.time64("us")
    table = pa.table(
        {
            "t": pa.array([value, None], time),
            "s": pa.array([{"t": value}, None], pa.struct([("t", time)])),
            "a": pa.array([[value], None], pa.list_(time)),
            "m": pa.array([[("k", value)], None], pa.map_(pa.string(), time)),
        }
    )
    ddl = "t time(3), s struct<t: time(3)>, a array<time(3)>, m map<string, time(3)>"
    for data in (table, table.slice(0, 1)):
        row = spark.createDataFrame(data, ddl).collect()[0]
        assert row.t == cut
        assert row.s.t == cut
        assert row.a == [cut]
        assert row.m == {"k": cut}
