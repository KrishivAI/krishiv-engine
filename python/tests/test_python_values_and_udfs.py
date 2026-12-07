# SPDX-License-Identifier: Apache-2.0
"""Python values as literals and Python UDFs in the catalog (acceptance issues R1-E-1 to R1-E-7).

Every expectation comes from a PySpark 4.2.0 run (``local[1]``, the probe scripts of the R1-E notes): column
names, types and values of ``F.lit`` over ``date``, ``datetime``, ``timedelta``, ``Decimal``, ``bytes`` and lists;
``Column.getItem``; a UDF failure as ``PythonException``; and ``SHOW FUNCTIONS``, ``spark.catalog``,
``DESCRIBE FUNCTION`` and ``DROP TEMPORARY FUNCTION`` over ``spark.udf.register`` / ``spark.udtf.register``.
The tests run with ``TZ=UTC`` (``conftest.py``), so a naive ``datetime`` is a UTC wall-clock time.
"""

from __future__ import annotations

import datetime
from collections.abc import Iterator
from decimal import Decimal
from typing import Any

import pytest

from krishiv.errors import (
    AnalysisException,
    ArithmeticException,
    ParseException,
    PySparkException,
    PySparkValueError,
    PythonException,
    SparkRuntimeException,
)
from krishiv.sql import SparkSession
from krishiv.sql import functions as F


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    from krishiv import _native
    from krishiv.sql import session as _session

    config = [("krishiv.python.udf.threads", "4"), ("spark.sql.session.timeZone", "America/New_York")]
    created = SparkSession(_native.Session(config), config)
    previous = _session._active
    _session._active = created
    yield created
    _session._active = previous


def _lit(spark: SparkSession, value: Any) -> tuple[str, str, Any]:
    df = spark.range(1).select(F.lit(value))
    field = df.schema.fields[0]
    return df.columns[0], field.dataType.simpleString(), df.collect()[0][0]


# R1-E-2: (value, Spark 4.2.0's column name, type, collected value).
LITERALS = [
    (datetime.date(2024, 1, 2), "DATE '2024-01-02'", "date", datetime.date(2024, 1, 2)),
    (
        datetime.datetime(2024, 1, 2, 3, 4, 5, 6),
        "TIMESTAMP '2024-01-01 22:04:05.000006'",
        "timestamp",
        datetime.datetime(2024, 1, 2, 3, 4, 5, 6),
    ),
    (
        datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30))),
        "TIMESTAMP '2024-01-01 16:34:05'",
        "timestamp",
        datetime.datetime(2024, 1, 1, 21, 34, 5),
    ),
    (Decimal("1.5"), "1.5", "decimal(2,1)", Decimal("1.5")),
    (Decimal("-0.00"), "0.00", "decimal(2,2)", Decimal("0.00")),
    (
        Decimal("12345678901234567890.123"),
        "12345678901234567890.123",
        "decimal(23,3)",
        Decimal("12345678901234567890.123"),
    ),
    (Decimal("1E+3"), "1000", "decimal(4,0)", Decimal("1000")),
    (b"x\x01", "X'7801'", "binary", bytearray(b"x\x01")),
    (bytearray(b"ab"), "X'6162'", "binary", bytearray(b"ab")),
    ([1, 2], "array(1, 2)", "array<int>", [1, 2]),
    ([1, None], "array(1, NULL)", "array<int>", [1, None]),
    (["a"], "array(a)", "array<string>", ["a"]),
    (
        datetime.timedelta(days=1, seconds=3, microseconds=7),
        "INTERVAL '1 00:00:03.000007' DAY TO SECOND",
        "interval day to second",
        datetime.timedelta(days=1, seconds=3, microseconds=7),
    ),
]


@pytest.mark.parametrize(("value", "name", "type_", "collected"), LITERALS, ids=[repr(v[0]) for v in LITERALS])
def test_lit_types_python_values_as_spark_does(spark: SparkSession, value: Any, name: str, type_: str, collected: Any):
    got_name, got_type, got = _lit(spark, value)
    assert (got_name, got_type) == (name, type_)
    assert got == collected


@pytest.mark.parametrize("text", ["1E+45", "1E+100000000", "9" * 5000, "0." + "9" * 5000, "0E-100"])
def test_an_oversized_decimal_literal_is_refused_without_being_expanded(text: str) -> None:
    with pytest.raises(PySparkException) as e:
        F.lit(Decimal(text))
    assert e.value.getCondition() == "DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION"


def test_a_naive_datetime_literal_goes_through_the_guarded_local_time_conversion(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Windows' `astimezone` raises before 1970; `_naive_to_utc` handles it.
    from krishiv.sql import column

    monkeypatch.setattr(column, "_naive_to_utc", lambda _: datetime.datetime(1970, 1, 1, 0, 0, 7, tzinfo=datetime.UTC))
    got = spark.range(1).select(F.lit(datetime.datetime(1960, 1, 2)).cast("long")).collect()
    assert got[0][0] == 7


def test_a_date_column_compares_with_a_python_date(spark: SparkSession) -> None:
    df = spark.sql("SELECT * FROM VALUES (DATE '2024-01-01'), (DATE '2023-01-01') AS t(d)")
    got = df.where(F.col("d") >= datetime.date(2024, 1, 1)).collect()
    assert [r.d for r in got] == [datetime.date(2024, 1, 1)]


def test_lit_refuses_a_non_finite_decimal_a_column_in_a_list_and_a_too_precise_decimal(spark: SparkSession) -> None:
    with pytest.raises(PySparkValueError):
        F.lit(Decimal("NaN"))
    with pytest.raises(PySparkValueError) as in_list:
        F.lit([F.col("id")])
    assert in_list.value.getCondition() == "COLUMN_IN_LIST"
    with pytest.raises(ArithmeticException) as wide:
        F.lit(Decimal("1" * 40))
    assert wide.value.getCondition() == "DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION"


# R1-E-5
def test_get_item_and_subscript_read_arrays_maps_and_structs(spark: SparkSession) -> None:
    df = spark.sql("SELECT array(10, 20) AS a, map('k', 1) AS m, named_struct('f', 'x') AS s")
    picked = df.select(F.col("a")[0], F.col("a").getItem(1), F.col("m")["k"], F.col("m").getItem("z"), F.col("s")["f"])
    assert picked.columns == ["a[0]", "a[1]", "m[k]", "m[z]", "s.f"]
    assert tuple(picked.collect()[0]) == (10, 20, 1, None, "x")


# R1-E-3
def test_a_failing_udf_raises_python_exception(spark: SparkSession) -> None:
    boom = F.udf(lambda x: 1 // 0, "long")
    with pytest.raises(PythonException) as caught:
        spark.range(1).select(boom("id")).collect()
    assert caught.value.getCondition() == "PYTHON_EXCEPTION"
    assert caught.value.getSqlState() == "38000"
    assert "ZeroDivisionError" in str(caught.value)
    assert isinstance(caught.value, PySparkException)
    assert not isinstance(caught.value, SparkRuntimeException)


# R1-E-1: the arguments a UDF receives, as `repr` of the tuple Spark 4.2.0 passes.
@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("date'2024-01-02'", "(datetime.date(2024, 1, 2),)"),
        ("cast('2024-01-02' as date)", "(datetime.date(2024, 1, 2),)"),
        ("timestamp_ntz'2024-01-02 03:04:05'", "(datetime.datetime(2024, 1, 2, 3, 4, 5),)"),
        ("X'0102'", "(b'\\x01\\x02',)"),
        # 03:04:05 in the session's New York is 08:04:05 in the process's UTC.
        ("timestamp'2024-01-02 03:04:05'", "(datetime.datetime(2024, 1, 2, 8, 4, 5),)"),
        ("interval '1' day", "(datetime.timedelta(days=1),)"),
    ],
)
def test_a_literal_of_any_type_is_a_udf_argument(spark: SparkSession, sql: str, expected: str) -> None:
    spark.udf.register("r1e_rep", lambda *a: repr(a), "string")
    assert spark.sql(f"SELECT r1e_rep({sql})").collect()[0][0] == expected


# R1-E-6
def test_order_by_a_udf(spark: SparkSession) -> None:
    neg = F.udf(lambda i: -i, "long")
    assert [r[0] for r in spark.range(5).orderBy(neg("id")).collect()] == [4, 3, 2, 1, 0]


# R1-E-4
def test_a_registered_udf_is_in_the_catalog_and_drops(spark: SparkSession) -> None:
    spark.udf.register("R1E_len", len, "int")
    # Spark's registry stores the name lower-cased.
    assert [r[0] for r in spark.sql("SHOW USER FUNCTIONS LIKE 'r1e_l*'").collect()] == ["r1e_len"]
    assert [r[0] for r in spark.sql("SHOW SYSTEM FUNCTIONS LIKE 'r1e_*'").collect()] == []
    listed = {f.name: f.isTemporary for f in spark.catalog.listFunctions() if f.name.startswith("r1e_l")}
    assert listed == {"r1e_len": True}
    assert spark.catalog.functionExists("r1e_len")
    assert spark.catalog.functionExists("R1E_LEN")
    assert [r[0] for r in spark.sql("DESCRIBE FUNCTION EXTENDED r1e_len").collect()] == [
        "Function: spark_catalog.session.r1e_len",
        "Class: org.apache.spark.sql.classic.UDFRegistration",
        "Usage: N/A.",
        "Extended Usage:\n    No example/argument for r1e_len.\n",
    ]

    spark.sql("DROP TEMPORARY FUNCTION r1e_len")
    with pytest.raises(AnalysisException) as gone:
        spark.sql("SELECT r1e_len('abc')").collect()
    assert gone.value.getCondition() == "UNRESOLVED_ROUTINE"
    spark.sql("DROP TEMPORARY FUNCTION IF EXISTS r1e_len")
    with pytest.raises(AnalysisException) as missing:
        spark.sql("DROP TEMPORARY FUNCTION r1e_len")
    assert missing.value.getCondition() == "ROUTINE_NOT_FOUND"
    assert not spark.catalog.functionExists("r1e_len")


# --- R1-E-7 (PySpark 4.2.1 run, ~/krishiv-data/tmp/s4-r1e/e7.py) ---


def test_grouped_data_apply_runs_a_grouped_map_pandas_udf_and_warns(spark: SparkSession) -> None:
    pytest.importorskip("pandas")
    from krishiv.sql.functions import PandasUDFType, pandas_udf

    @pandas_udf("id long, v double", PandasUDFType.GROUPED_MAP)
    def centred(pdf: Any) -> Any:
        return pdf.assign(v=pdf.v - pdf.v.mean())

    df = spark.createDataFrame([(1, 2.0), (1, 3.0), (2, 5.0)], "id long, v double")
    with pytest.warns(UserWarning, match="It is preferred to use 'applyInPandas' over this API"):
        out = df.groupby("id").apply(centred)
    assert [tuple(r) for r in out.orderBy("id", "v").collect()] == [(1, -0.5), (1, 0.5), (2, 0.0)]


def test_grouped_data_apply_refuses_other_udfs_columns_and_functions(spark: SparkSession) -> None:
    from krishiv.errors import PySparkTypeError

    @F.udf("long")
    def plain(a: int) -> int:
        return a

    grouped = spark.range(1).groupby("id")
    for bad in (plain, F.col("id"), lambda pdf: pdf):
        with pytest.raises(PySparkTypeError) as e:
            grouped.apply(bad)
        assert e.value.getCondition() == "INVALID_UDF_EVAL_TYPE"
        assert str(e.value) == "[INVALID_UDF_EVAL_TYPE] Eval type for UDF must be SQL_GROUPED_MAP_PANDAS_UDF."


def test_java_function_registration_fails_to_load_the_class(spark: SparkSession) -> None:
    calls = [
        lambda: spark.udf.registerJavaFunction("jf", "com.example.Missing", "int"),
        lambda: spark.udf.registerJavaFunction("jf", "com.example.Missing"),
        lambda: spark.udf.registerJavaUDAF("ja", "com.example.Missing"),
    ]
    for call in calls:
        with pytest.raises(AnalysisException) as e:
            call()
        assert e.value.getCondition() == "_LEGACY_ERROR_TEMP_1329"
        assert str(e.value) == "Can not load class com.example.Missing, please make sure it is on the classpath."


def test_java_function_registration_checks_the_return_type_first(spark: SparkSession) -> None:
    with pytest.raises(ParseException):
        spark.udf.registerJavaFunction("jf", "com.example.Missing", "not a type")


@pytest.mark.parametrize(
    ("make", "rt", "expected"),
    [
        (lambda a: [x + 1 for x in a.to_pylist()], "long", [2, 2, 3]),
        (lambda a: tuple(x + 1 for x in a.to_pylist()), "long", [2, 2, 3]),
        (lambda a: [str(x) for x in a.to_pylist()], "string", ["1", "1", "2"]),
        (lambda a: __import__("numpy").array([7, 8, 9]), "long", [7, 8, 9]),
        (lambda a: __import__("pandas").Series([1, 2, 3]), "long", [1, 2, 3]),
    ],
)
def test_an_arrow_udf_may_return_what_pyarrow_builds_an_array_from(
    spark: SparkSession, make: Any, rt: str, expected: list[Any]
) -> None:
    pytest.importorskip("pandas")
    from krishiv.sql.functions import arrow_udf

    f = arrow_udf(make, rt)
    df = spark.createDataFrame([(1,), (1,), (2,)], "id long")
    assert [r[0] for r in df.select(f(df.id)).collect()] == expected


def test_an_arrow_udf_result_of_the_wrong_length_or_kind_fails(spark: SparkSession) -> None:
    from krishiv.sql.functions import arrow_udf

    df = spark.createDataFrame([(1,), (2,)], "id long")
    short = arrow_udf(lambda a: [1], "long")
    with pytest.raises(PythonException, match="SCHEMA_MISMATCH_FOR_PANDAS_UDF"):
        df.select(short(df.id)).collect()

    class Exporter(list):  # a list subclass may bring its own Arrow export: never imported
        pass

    foreign = arrow_udf(lambda a: Exporter([1, 2]), "long")
    with pytest.raises(PythonException, match="UDF_RETURN_TYPE"):
        df.select(foreign(df.id)).collect()
    scalar = arrow_udf(lambda a: 5, "long")
    with pytest.raises(PythonException, match="UDF_RETURN_TYPE"):
        df.select(scalar(df.id)).collect()
