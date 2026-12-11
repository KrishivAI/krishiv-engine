# SPDX-License-Identifier: Apache-2.0
"""``spark.sql(text, args=.., **kwargs)`` on the embedded engine. Expected rows and error classes are what Spark
4.2.0 (classic, ``spark:4.2.0-python3``) answered for the same calls."""

from __future__ import annotations

import datetime
import decimal

import pytest

import krishiv
from krishiv.errors import AnalysisException, PySparkTypeError, PySparkValueError
from krishiv.sql import functions as F


@pytest.fixture(scope="module")
def spark():
    return krishiv.session()


@pytest.fixture(scope="module")
def df(spark):
    return spark.sql("select * from values (1, 'a'), (2, 'b') t(id, s)")


def rows(frame):
    return [tuple(r) for r in frame.collect()]


def test_named_and_positional(spark):
    assert rows(spark.sql("select :a x, :b y", args={"a": 1, "b": "z"})) == [(1, "z")]
    assert rows(spark.sql("select ? x, ? y", args=[1, "z"])) == [(1, "z")]
    assert rows(spark.sql("select 1 x", args={"a": 1})) == [(1,)]
    assert rows(spark.sql("select 1 x", args=[])) == [(1,)]


def test_value_types(spark):
    got = rows(
        spark.sql(
            "select :n n, :d d, :dec dec, :neg neg, :b b, :bo bo, :s s",
            args={
                "n": None,
                "d": datetime.date(2020, 1, 2),
                "dec": decimal.Decimal("1.50"),
                "neg": decimal.Decimal("-0.05"),
                "b": bytearray(b"ab"),
                "bo": True,
                "s": "b'c\\d ${spark.sql.ansi.enabled}",
            },
        )
    )
    assert got == [
        (
            None,
            datetime.date(2020, 1, 2),
            decimal.Decimal("1.50"),
            decimal.Decimal("-0.05"),
            bytearray(b"ab"),
            True,
            "b'c\\d ${spark.sql.ansi.enabled}",
        )
    ]
    types = spark.sql(
        "select typeof(:n), typeof(:t), typeof(:dec), typeof(:i), typeof(:l)",
        args={"n": None, "t": datetime.datetime(2020, 1, 2), "dec": decimal.Decimal("1.50"), "i": 1, "l": 2**40},
    )
    assert rows(types) == [("void", "timestamp", "decimal(3,2)", "int", "bigint")]
    t = datetime.datetime(2020, 1, 2, 3, 4, 5, 6)
    assert rows(spark.sql("select :t t", args={"t": t})) == [(t,)]


def test_collections_and_columns(spark):
    assert rows(spark.sql("select :a a", args={"a": [1, 2]})) == [([1, 2],)]
    got = spark.sql("select :a a, :m m", args={"a": F.array(F.lit(1)), "m": F.create_map(F.lit("k"), F.lit(2))})
    assert rows(got) == [([1], {"k": 2})]
    with pytest.raises(AnalysisException) as e:
        spark.sql("select :a a", args={"a": F.lit(1) + 1})
    assert e.value.getCondition() == "INVALID_SQL_ARG"


@pytest.mark.parametrize(
    ("text", "args", "condition"),
    [
        ("select ?", [], "UNBOUND_SQL_PARAMETER"),
        ("select :a", {}, "UNBOUND_SQL_PARAMETER"),
        ("select ?", None, "UNBOUND_SQL_PARAMETER"),
        ("select :a, :b", {"a": 1}, "UNBOUND_SQL_PARAMETER"),
        ("select ?", {"a": 1}, "UNBOUND_SQL_PARAMETER"),
        ("select :a", [1], "UNBOUND_SQL_PARAMETER"),
        ("select ?, :a", {"a": 1}, "INVALID_QUERY_MIXED_QUERY_PARAMETERS"),
    ],
)
def test_binding_errors(spark, text, args, condition):
    with pytest.raises(AnalysisException) as e:
        spark.sql(text, args=args)
    assert e.value.getCondition() == condition


@pytest.mark.parametrize("args", [(1,), "1"])
def test_args_of_another_type(spark, args):
    with pytest.raises(PySparkTypeError) as e:
        spark.sql("select ?", args=args)
    assert e.value.getCondition() == "INVALID_TYPE"


def test_non_str_name(spark):
    with pytest.raises(PySparkTypeError):
        spark.sql("select :a", args={1: 1})


def test_dataframe_and_column_fields(spark, df):
    assert rows(spark.sql("select * from {t} where id > 1", t=df)) == [(2, "b")]
    assert rows(spark.sql("select a.id from {t} a join {t} b on a.id = b.id order by 1", t=df)) == [(1,), (2,)]
    assert rows(spark.sql("select {c} from {t} order by 1", c=df.id, t=df)) == [(1,), (2,)]
    spaced = spark.sql("select {c} from (select 1 `a b`)", c=F.col("a b"))
    assert (spaced.columns, rows(spaced)) == (["a b"], [(1,)])
    assert rows(spark.sql("select {c} from (select 1 a) x", c=F.col("x.a"))) == [(1,)]
    assert rows(spark.sql("select {t.id} from {t} order by 1", t=df)) == [(1,), (2,)]
    assert rows(spark.sql("select :a a, count(*) c from {t}", args={"a": 5}, t=df)) == [(5, 2)]


@pytest.mark.parametrize("column", [lambda d: d.id + 1, lambda d: d.id.alias("z"), lambda d: F.col("*")])
def test_column_field_that_is_no_reference(spark, df, column):
    with pytest.raises(PySparkValueError) as e:
        spark.sql("select {c} from {t}", c=column(df), t=df)
    assert e.value.getCondition() == "VALUE_NOT_PLAIN_COLUMN_REFERENCE"


def test_value_fields(spark):
    assert rows(spark.sql("select {v} v", v="b'c\\d")) == [("b'c\\d",)]
    assert rows(spark.sql("select {v} v, {w} w", v=3, w=2.5)) == [(3, decimal.Decimal("2.5"))]
    assert rows(spark.sql("select '{v:03d}' v", v=3)) == [("003",)]
    assert rows(spark.sql("select '{{x}}' v, {y} y", y=1)) == [("{x}", 1)]
    assert rows(spark.sql("select '{x}' v")) == [("{x}",)]
    # The text of a field is not scanned for markers.
    assert rows(spark.sql("select {v} v, :a a", args={"a": 1}, v=":a ?")) == [(":a ?", 1)]
    with pytest.raises(KeyError):
        spark.sql("select {z}", y=1)
    with pytest.raises(IndexError):
        spark.sql("select {}", y=1)


def test_views_last_only_for_the_call(spark, df):
    before = [t.name for t in spark.catalog.listTables()]
    frame = spark.sql("select * from {t}", t=df)
    with pytest.raises(KeyError):
        spark.sql("select {t}, {z}", t=df)
    assert [t.name for t in spark.catalog.listTables()] == before
    assert rows(frame.orderBy("id")) == [(1, "a"), (2, "b")]
    spark.sql("create or replace temp view kept as select * from {t}", t=df)
    try:
        with pytest.raises(AnalysisException) as e:
            spark.sql("select * from kept").collect()
        assert e.value.getCondition() == "TABLE_OR_VIEW_NOT_FOUND"
    finally:
        spark.catalog.dropTempView("kept")


def test_text_is_substituted_before_binding(spark):
    spark.conf.set("my.marker", ":a")
    try:
        assert rows(spark.sql("select ${my.marker} a", args={"a": 7})) == [(7,)]
        # A bound value is never substituted, nested or not.
        got = spark.sql("select :a a, :b b", args={"a": "${my.marker}", "b": ["${my.marker}"]})
        assert rows(got) == [("${my.marker}", ["${my.marker}"])]
    finally:
        spark.conf.unset("my.marker")


def test_literals_of_python_values(spark):
    day = datetime.date(2020, 1, 2)
    got = spark.range(1).select(F.lit(day).alias("d"), F.lit(decimal.Decimal("1.50")).alias("n"), F.lit([1, 2]))
    assert rows(got) == [(day, decimal.Decimal("1.50"), [1, 2])]
    assert [t for _, t in got.dtypes] == ["date", "decimal(3,2)", "array<int>"]
    # only a list is an array: Spark refuses a tuple too (UNSUPPORTED_FEATURE.LITERAL_TYPE)
    with pytest.raises(TypeError, match=r"NOT_EXPECTED_TYPE|should be"):
        F.lit((1, 2))


def test_frame_read_inside_subqueries(spark, df):
    assert rows(spark.sql("select 1 x where exists (select 1 from {t} where id = 2)", t=df)) == [(1,)]
    assert rows(spark.sql("select (select max(id) from {t}) m", t=df)) == [(2,)]
    assert rows(spark.sql("with u as (select id from {t}) select count(*) from u", t=df)) == [(2,)]
    local = spark.createDataFrame([(3,)], "id int")
    assert rows(spark.sql("select id from {a} union all select id from {b} order by 1", a=df, b=local)) == [
        (1,),
        (2,),
        (3,),
    ]


def test_a_frame_passed_only_as_a_field_is_kept(spark):
    frame = spark.sql("select id from {t} order by id", t=spark.createDataFrame([(1,), (2,)], "id int"))
    assert rows(frame) == [(1,), (2,)]
    assert rows(frame.filter(frame.id > 1)) == [(2,)]


def test_session_features_apply_to_a_query_over_a_frame(spark, df):
    spark.conf.set("my.column", "id")
    spark.sql("declare or replace variable offset_by int default 5")
    try:
        got = spark.sql("select ${{my.column}} + offset_by x from {t} order by x", t=df)
        assert rows(got) == [(6,), (7,)]
        assert rows(spark.sql("select identifier('i' || 'd') from {t} order by 1", t=df)) == [(1,), (2,)]
    finally:
        spark.conf.unset("my.column")
        spark.sql("drop temporary variable offset_by")


def test_f_expr_substitutes_from_the_active_session(spark):
    spark.conf.set("my.fexpr", "one")
    try:
        assert rows(spark.range(1).select(F.expr("'${my.fexpr}'"))) == [("one",)]
        assert spark.range(1).select(F.expr("'${my.fexpr}'")).columns == ["one"]
        spark.conf.set("spark.sql.variable.substitute", "false")
        assert rows(spark.range(1).select(F.expr("'${my.fexpr}'"))) == [("${my.fexpr}",)]
    finally:
        spark.conf.unset("spark.sql.variable.substitute")
        spark.conf.unset("my.fexpr")


def test_f_expr_reads_under_the_sessions_parser_settings(spark):
    spark.conf.set("spark.sql.ansi.enabled", "true")
    spark.conf.set("spark.sql.ansi.doubleQuotedIdentifiers", "true")
    try:
        assert rows(spark.range(1).select(F.expr('"id"'))) == [(0,)]
    finally:
        spark.conf.unset("spark.sql.ansi.doubleQuotedIdentifiers")
        spark.conf.unset("spark.sql.ansi.enabled")
    assert rows(spark.range(1).select(F.expr('"id"'))) == [("id",)]


def test_args_text_is_substituted_once(spark):
    spark.conf.set("my.a", "$")
    spark.conf.set("my.b", "expanded")
    try:
        assert rows(spark.sql("select '${my.a}{my.b}' x")) == [("${my.b}",)]
        assert rows(spark.sql("select '${my.a}{my.b}' x", args={"unused": 1})) == [("${my.b}",)]
        t = spark.range(1)
        assert rows(spark.sql("select '${{my.a}}{{my.b}}' x from {t}", t=t, args={"unused": 1})) == [("${my.b}",)]
    finally:
        spark.conf.unset("my.a")
        spark.conf.unset("my.b")


def test_a_view_made_for_a_failed_format_is_dropped_from_its_own_session(spark):
    other = spark.newSession()
    frame = spark.range(1)
    before = {t.name for t in spark.catalog.listTables()}
    with pytest.raises(KeyError):
        other.sql("select {t}, {missing}", t=frame)
    assert {t.name for t in spark.catalog.listTables()} == before


def test_a_decimal_percentile_does_not_depend_on_the_callers_decimal_context(spark):
    import decimal as d

    frame = spark.sql("select cast(id as decimal(12, 0)) v from (select explode(array(123456789)) id)")
    expected = [("50%", "123456789")]
    assert rows(frame.summary("50%")) == expected
    with d.localcontext() as ctx:
        ctx.prec = 3
        ctx.traps[d.Inexact] = True
        assert rows(frame.summary("50%")) == expected
