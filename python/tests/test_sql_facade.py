# SPDX-License-Identifier: Apache-2.0
"""The PySpark-shaped facade (``krishiv.sql``): plan building and analysis (no execution)."""

from __future__ import annotations

from typing import Any

import pytest

import krishiv
from krishiv import errors
from krishiv.sql import DataFrame, Row, SparkSession
from krishiv.sql import functions as F
from krishiv.sql import types as T

pa = pytest.importorskip("pyarrow")


@pytest.fixture
def spark() -> SparkSession:
    return SparkSession.builder.create()


@pytest.fixture
def df(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        pa.table({"id": pa.array([1, 2, 3], pa.int64()), "name": ["a", None, "c"], "v": [1.5, 2.5, None]})
    )


def test_session_is_shared_and_stoppable() -> None:
    first = krishiv.session()
    assert krishiv.session() is first
    assert SparkSession.builder.config("spark.sql.ansi.enabled", False).getOrCreate() is first
    assert first.conf.get("spark.sql.ansi.enabled") == "false"
    first.stop()
    assert krishiv.session() is not first
    krishiv.session().stop()


def test_builder_options(spark: SparkSession) -> None:
    assert SparkSession.builder is not SparkSession.builder
    configured = SparkSession.builder.appName("x").config(map={"spark.sql.ansi.enabled": "false"}).create()
    assert configured.conf.get("spark.sql.ansi.enabled") == "false"
    assert configured.version == "4.3.0"
    assert spark.conf.get("no.such.key", None) is None
    assert spark.conf.get("no.such.key", 5) == "5"
    with pytest.raises(errors.SparkNoSuchElementException) as missing:
        spark.conf.get("no.such.key")
    assert missing.value.getCondition() == "SQL_CONF_NOT_FOUND"
    assert missing.value.getSqlState() == "42K0I"
    assert missing.value.getMessageParameters() == {"sqlConf": '"no.such.key"'}
    assert str(missing.value).startswith('[SQL_CONF_NOT_FOUND] The SQL config "no.such.key" cannot be found.')
    spark.conf.set("spark.sql.ansi.enabled", True)
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"
    spark.conf.unset("spark.sql.ansi.enabled")
    # SV-3: a key Spark 4.3.0 registers and Krishiv does not answers Spark's default; an optional one None.
    assert spark.conf.get("spark.sql.execution.arrow.pyspark.enabled") == "true"
    assert spark.conf.get("spark.sql.execution.arrow.maxRecordsPerBatch") == "10000"
    assert spark.conf.get("spark.sql.adaptive.customCostEvaluatorClass") is None
    assert spark.conf.isModifiable("spark.sql.execution.arrow.maxRecordsPerBatch")
    assert not spark.conf.isModifiable("spark.sql.catalogImplementation")
    assert not spark.conf.isModifiable("no.such.key")
    with pytest.raises(errors.PySparkTypeError):
        spark.conf.set("k", 1.5)  # ty: ignore[invalid-argument-type]
    with pytest.raises(errors.PySparkNotImplementedError):
        SparkSession.builder.remote("sc://x")


def test_schema_and_columns_by_analysis(spark: SparkSession) -> None:
    df = spark.sql("SELECT 1 AS a, 'x' AS b, CAST(1 AS DECIMAL(10,2)) AS c, DATE'2020-01-01' AS d")
    assert df.columns == ["a", "b", "c", "d"]
    assert df.dtypes == [("a", "int"), ("b", "string"), ("c", "decimal(10,2)"), ("d", "date")]
    assert df.schema == T.StructType(
        [
            T.StructField("a", T.IntegerType(), False),
            T.StructField("b", T.StringType(), False),
            T.StructField("c", T.DecimalType(10, 2), True),
            T.StructField("d", T.DateType(), False),
        ]
    )
    assert df.schema.simpleString() == "struct<a:int,b:string,c:decimal(10,2),d:date>"
    assert df.schema["b"].dataType == T.StringType()
    assert df.schema[0].name == "a"
    assert df.schema.fieldNames() == ["a", "b", "c", "d"]
    assert len(df.schema) == 4
    assert [f.name for f in df.schema] == df.columns


def test_print_schema(df: DataFrame, capsys: pytest.CaptureFixture[str]) -> None:
    df.printSchema()
    assert capsys.readouterr().out.splitlines() == [
        "root",
        " |-- id: long (nullable = true)",
        " |-- name: string (nullable = true)",
        " |-- v: double (nullable = true)",
        "",
    ]


def test_column_access(df: DataFrame) -> None:
    assert df.select("id", df["name"], df.v).columns == ["id", "name", "v"]
    assert df.select(["id", "v"]).columns == ["id", "v"]
    assert df[["id", "v"]].columns == ["id", "v"]
    assert df[df.id > 1].columns == df.columns
    assert df[1].alias("n").__class__.__name__ == "Column"
    assert df.select("*").columns == df.columns
    with pytest.raises(AttributeError):
        _ = df.nope
    with pytest.raises(errors.PySparkTypeError):
        df[1.5]
    with pytest.raises(errors.PySparkTypeError):
        df.select(1)  # ty: ignore[invalid-argument-type]


def test_with_column_filter_alias(df: DataFrame) -> None:
    out = (
        df.withColumn("w", F.abs(F.col("id") - 5) * 2 + 1)
        .withColumn("s", F.upper("name"))
        .filter((F.col("w") > 1) & ~F.col("v").isNull() | F.col("id").isin(1, 2))
        .where(F.col("id").between(1, 3) & F.col("name").like("a%") & F.col("id").eqNullSafe(1))
        .alias("t")
    )
    assert out.columns == ["id", "name", "v", "w", "s"]
    assert out.schema["s"].dataType == T.StringType()
    assert (
        df.select((F.col("id") / 2).alias("half"), (-F.col("id")) % 2, 2 * F.col("id"), 1 - F.col("id")).columns[0]
        == "half"
    )
    assert df.select(F.col("id").cast("string").alias("s"), F.col("id").astype(T.DoubleType()).alias("d")).dtypes == [
        ("s", "string"),
        ("d", "double"),
    ]
    assert df.select(F.col("id").isin([1, 2]), (F.col("id") != 1), (F.col("id") <= 1), (F.col("id") >= 1)).columns


def test_withcolumn_argument_errors(df: DataFrame) -> None:
    with pytest.raises(errors.PySparkTypeError, match="NOT_EXPECTED_TYPE"):
        df.withColumn("c", 1)  # ty: ignore[invalid-argument-type]
    with pytest.raises(errors.PySparkTypeError):
        df.filter(1)  # ty: ignore[invalid-argument-type]
    with pytest.raises(errors.PySparkValueError, match="CANNOT_CONVERT_COLUMN_INTO_BOOL"):
        bool(F.col("a"))
    with pytest.raises(errors.PySparkTypeError):
        iter(F.col("a"))
    with pytest.raises(errors.PySparkTypeError):
        df.limit("3")  # ty: ignore[invalid-argument-type]
    with pytest.raises(errors.PySparkValueError):
        F.col("a").alias()
    with pytest.raises(errors.PySparkValueError):
        F.col("a").alias("a", metadata={})
    with pytest.raises(errors.PySparkTypeError):
        F.col("a").alias(1)  # ty: ignore[invalid-argument-type]
    with pytest.raises(errors.PySparkTypeError):
        F.col("a").like(1)  # ty: ignore[invalid-argument-type]
    with pytest.raises(errors.PySparkTypeError):
        F.col("a").cast(1)  # ty: ignore[invalid-argument-type]


def test_analysis_errors_surface_at_first_action(df: DataFrame) -> None:
    bad = df.select("missing")  # building does not analyze
    with pytest.raises(errors.AnalysisException) as e:
        _ = bad.columns
    assert e.value.getCondition() == "UNRESOLVED_COLUMN.WITH_SUGGESTION"
    assert e.value.getSqlState() == "42703"
    assert isinstance(e.value, errors.PySparkException)
    with pytest.raises(errors.ParseException, match="UNSUPPORTED_DATATYPE"):
        _ = df.withColumn("x", F.col("id").cast("not_a_type")).columns


def test_group_by_and_agg(df: DataFrame) -> None:
    out = df.groupBy("name").agg(F.sum("v").alias("s"), F.avg(F.col("v")), F.max("id"), F.min("id"), F.count("*"))
    assert out.columns[:2] == ["name", "s"]
    assert df.groupBy().count().columns == ["count"]
    assert df.agg(F.count_distinct("id", "name").alias("d"), F.countDistinct("id")).columns == [
        "d",
        "count(DISTINCT id)",
    ]
    assert df.agg(F.mean("v"), F.count("id")).columns[0].startswith("avg")
    assert df.groupby(["id"]).agg(F.sum(F.coalesce("v", F.lit(0.0))).alias("c")).columns == ["id", "c"]
    assert df.groupBy("id").agg({"v": "sum"}).columns == ["id", "sum(v)"]
    with pytest.raises(errors.PySparkTypeError):
        df.groupBy("id").agg("v")  # ty: ignore[invalid-argument-type]


def test_joins(df: DataFrame) -> None:
    other = df.select("id", F.col("v").alias("v2"))
    assert df.join(other, "id").columns == ["id", "name", "v", "v2"]
    assert df.join(other, ["id"], "left").columns == ["id", "name", "v", "v2"]
    left, right = df.alias("l"), other.alias("r")
    assert left.join(right, F.col("l.id") == F.col("r.id")).columns == ["id", "name", "v", "id", "v2"]
    with pytest.raises(errors.AnalysisException, match="AMBIGUOUS_COLUMN_REFERENCE"):
        _ = df.join(other, df.id == other.id).columns
    both = [F.col("l.id") == F.col("r.id"), F.col("l.v") == F.col("r.v2")]
    assert left.join(right, both, "left_outer").columns == ["id", "name", "v", "id", "v2"]
    assert left.join(right, F.col("l.id") == F.col("r.id"), "left_semi").columns == df.columns
    assert left.join(right, F.col("l.id") == F.col("r.id"), "anti").columns == df.columns
    for how in ("right", "outer", "full_outer", "rightouter", "fullouter"):
        assert df.join(other, "id", how).columns
    for how in ("leftsemi", "leftanti"):
        assert left.join(right, F.col("l.id") == F.col("r.id"), how).columns
    assert df.crossJoin(other).columns == ["id", "name", "v", "id", "v2"]
    assert df.join(other).columns == df.crossJoin(other).columns
    assert df.alias("l").join(df.alias("r"), F.col("l.id") == F.col("r.id")).columns == df.columns * 2
    with pytest.raises(errors.PySparkValueError, match="VALUE_NOT_ALLOWED"):
        df.join(other, "id", "sideways")
    with pytest.raises(errors.PySparkValueError):
        df.join(other, how="left")
    with pytest.raises(errors.PySparkTypeError):
        df.join(other, ["id", df.id])  # ty: ignore[invalid-argument-type]
    with pytest.raises(errors.PySparkTypeError):
        df.join(1)  # ty: ignore[invalid-argument-type]


def test_order_by_and_limit(df: DataFrame) -> None:
    out = df.orderBy("id", F.col("v").desc_nulls_first()).limit(2)
    assert out.columns == df.columns
    assert df.sort(
        F.col("id").asc_nulls_last(), F.col("v").desc(), F.col("name").asc_nulls_first(), F.col("v").desc_nulls_last()
    ).columns
    assert df.orderBy(["id", "v"], ascending=[True, False]).columns == df.columns
    assert df.orderBy("id", ascending=False).columns == df.columns
    assert df.orderBy(F.desc("id"), F.asc("v")).columns == df.columns
    with pytest.raises(errors.PySparkValueError):
        df.orderBy("id", "v", ascending=[True])


def test_functions_and_literals(df: DataFrame) -> None:
    out = df.select(
        F.lit(1),
        F.lit(2**40),
        F.lit(1.5),
        F.lit("s"),
        F.lit(True),
        F.lit(F.col("id")),
        F.sqrt("v"),
        F.floor("v"),
        F.ceil("v"),
        F.lower("name"),
        F.length("name"),
        F.trim("name"),
        F.ltrim("name"),
        F.rtrim("name"),
        F.concat("name", F.lit("!")),
        F.greatest("id", "v"),
        F.least("id", "v"),
        F.call_function("upper", F.col("name")),
        F.column("id"),
    )
    assert [t for _, t in out.dtypes[:5]] == ["int", "bigint", "double", "string", "boolean"]
    with pytest.raises(errors.PySparkTypeError):
        F.lit({1: 2})
    assert dict(df.select(F.lit(None).alias("n"), "id").dtypes) == {"n": "void", "id": "bigint"}
    with pytest.raises(errors.PySparkValueError):
        F.lit(2**70)
    assert df.select(F.expr("id + 1").alias("plus"), F.expr("upper(name)")).columns == ["plus", "upper(name)"]
    with pytest.raises(errors.PySparkTypeError):
        F.expr(1)  # ty: ignore[invalid-argument-type]


def test_session_tables_and_reader(spark: SparkSession, df: DataFrame, tmp_path: Any) -> None:
    with pytest.raises(errors.AnalysisException) as e:
        _ = spark.table("missing").columns
    assert e.value.getCondition() == "TABLE_OR_VIEW_NOT_FOUND"
    with pytest.raises(errors.ParseException):
        spark.sql("SELECT 1 +")
    with pytest.raises(errors.PySparkTypeError):
        spark.sql(1)  # ty: ignore[invalid-argument-type]
    with pytest.raises(errors.PySparkNotImplementedError):
        spark.sql("SELECT :a", args={"a": 1})
    assert spark.createDataFrame(pa.table({"a": [1]}), schema="a int").dtypes == [("a", "int")]
    assert spark.createDataFrame([(1, "a")], ["x", "y"]).orderBy("x").collect() == [Row(x=1, y="a")]
    with pytest.raises(errors.PySparkTypeError):
        spark.read.load()
    reader = spark.read.format("parquet").option("mergeSchema", True).options(x="y")
    for call in (
        lambda: reader.load(str(tmp_path / "none.parquet")),
        lambda: spark.read.csv(str(tmp_path / "none.csv"), header=True),
        lambda: spark.read.json([str(tmp_path / "none.json")]),
        lambda: spark.read.parquet(str(tmp_path / "a.parquet"), str(tmp_path / "b.parquet")),
    ):
        with pytest.raises(errors.AnalysisException, match="PATH_NOT_FOUND"):
            call()
    assert df.sparkSession is not None


def test_create_dataframe_from_other_producers(spark: SparkSession) -> None:
    polars = pytest.importorskip("polars")
    duckdb = pytest.importorskip("duckdb")
    assert spark.createDataFrame(polars.DataFrame({"a": [1, 2]})).columns == ["a"]
    assert spark.createDataFrame(duckdb.sql("SELECT 1 AS x, 'q' AS y")).dtypes == [("x", "int"), ("y", "string")]
    batch = pa.record_batch({"b": [1.0]})
    assert spark.createDataFrame(batch).columns == ["b"]


def test_row() -> None:
    r = Row(a=1, b="x")
    assert (r.a, r["b"], r[0], r.asDict()) == (1, "x", 1, {"a": 1, "b": "x"})
    assert repr(r) == "Row(a=1, b='x')"
    assert r == (1, "x")
    positional = Row(1, 2)
    assert positional[1] == 2
    assert repr(positional) == "<Row(1, 2)>"
    assert "a" in r
    assert 1 not in r
    assert 1 in positional
    assert "a" not in positional
    with pytest.raises(errors.PySparkValueError):
        Row(1, a=2)
    with pytest.raises(errors.PySparkTypeError, match="CANNOT_CONVERT_TYPE"):
        positional.asDict()
    with pytest.raises(KeyError):
        r["zz"]
    with pytest.raises(errors.PySparkAttributeError):
        _ = r.zz
    with pytest.raises(AttributeError):
        _ = r.__nope__


@pytest.mark.parametrize("row", [Row(a=1, b="x"), Row(1, 2), Row()])
def test_row_pickle_and_copy_round_trip(row: Row) -> None:
    import copy
    import pickle

    for clone in (
        pickle.loads(pickle.dumps(row)),
        pickle.loads(pickle.dumps(row, protocol=2)),
        copy.copy(row),
        copy.deepcopy(row),
    ):
        assert clone == row
        assert repr(clone) == repr(row)
        assert getattr(clone, "__fields__", None) == getattr(row, "__fields__", None)
    named = copy.deepcopy(Row(a=1, b="x"))
    assert (named.a, named.b, named.asDict()) == (1, "x", {"a": 1, "b": "x"})


def test_types() -> None:
    assert T.NullType.typeName() == T.NullType().typeName() == "void"
    assert T.IntegerType() == T.IntegerType()
    assert T.IntegerType() != T.LongType()
    assert hash(T.DecimalType(5, 2)) == hash(T.DecimalType(5, 2))
    assert repr(T.StringType()) == "StringType()"
    assert repr(T.DecimalType(5, 2)) == "DecimalType(5,2)"
    assert T.IntegerType.typeName() == "integer"
    assert T.TimestampNTZType.typeName() == "timestamp_ntz"
    assert T.StructType().simpleString() == "struct<>"
    field = T.StructField("a", T.LongType())
    assert repr(field) == "StructField('a', LongType(), True)"
    assert field.simpleString() == "a:bigint"
    assert hash(T.StructType([field])) == hash(T.StructType([field]))
    with pytest.raises(KeyError):
        T.StructType([field])["b"]
    with pytest.raises(errors.PySparkTypeError):
        T.StructField("a", "int")  # ty: ignore[invalid-argument-type]
    with pytest.raises(errors.PySparkValueError):
        T._from_simple_string("array<int>")
    for t in (T.NullType, T.BooleanType, T.ByteType, T.ShortType, T.FloatType, T.BinaryType, T.TimestampType):
        assert T._from_simple_string(t().simpleString()) == t()


def test_builder_on_active_session_skips_static_settings() -> None:
    first = krishiv.session()
    try:
        with pytest.warns(UserWarning, match="spark.network.timeout"):
            again = (
                SparkSession.builder.config("spark.network.timeout", "5s")
                .config("spark.sql.ansi.enabled", False)
                .getOrCreate()
            )
        assert again is first
        assert first.conf.get("spark.sql.ansi.enabled") == "false"
    finally:
        first.stop()


def test_cross_join_with_condition_is_inner(df: DataFrame) -> None:
    left, right = df.alias("l"), df.alias("r")
    assert left.join(right, F.col("l.id") == F.col("r.id"), "cross").columns == df.columns * 2
    assert df.join(df.select("id", "v").alias("o"), ["id"], "cross").columns == ["id", "name", "v", "v"]


def test_asc_desc_accept_columns_and_names(df: DataFrame) -> None:
    assert df.orderBy(F.asc(F.col("id")), F.desc(df["v"]), F.asc("name")).columns == df.columns
    with pytest.raises(errors.PySparkTypeError):
        F.asc(1)  # ty: ignore[invalid-argument-type]


def test_created_dataframes_own_their_tables(spark: SparkSession) -> None:
    import gc

    names = spark._native.temp_table_names
    assert names() == []
    first = spark.createDataFrame(pa.table({"a": [1, 2]}))
    second = spark.createDataFrame(pa.table({"a": [3], "b": [4]}))
    assert len(names()) == 2
    derived = first.withColumn("c", F.col("a") + 1).groupBy("a").agg(F.count("*")).limit(1)
    joined = first.alias("x").join(second.alias("y"), F.col("x.a") == F.col("y.a"))
    del first, second
    gc.collect()
    assert len(names()) == 2  # still read by `derived` and `joined`
    assert derived.columns == ["a", "count(1)"]
    assert joined.columns == ["a", "a", "b"]
    del derived
    gc.collect()
    assert len(names()) == 2  # `joined` reads both
    del joined
    gc.collect()
    assert names() == []
    for _ in range(50):
        spark.createDataFrame(pa.table({"a": [1]}))
    gc.collect()
    assert names() == []


def test_print_schema_nested_and_level(spark: SparkSession, capsys: pytest.CaptureFixture[str]) -> None:
    df = spark.sql("select array(1) c, map('a', 1) m, named_struct('x', 1) s")
    df.printSchema()
    assert capsys.readouterr().out.splitlines() == [
        "root",
        " |-- c: array (nullable = false)",
        " |    |-- element: integer (containsNull = false)",
        " |-- m: map (nullable = false)",
        " |    |-- key: string",
        " |    |-- value: integer (valueContainsNull = false)",
        " |-- s: struct (nullable = false)",
        " |    |-- x: integer (nullable = false)",
        "",
    ]
    df.printSchema(1)
    assert capsys.readouterr().out.splitlines() == [
        "root",
        " |-- c: array (nullable = false)",
        " |-- m: map (nullable = false)",
        " |-- s: struct (nullable = false)",
        "",
    ]


def test_print_schema_level_zero_or_negative_prints_everything(
    df: DataFrame, capsys: pytest.CaptureFixture[str]
) -> None:
    df.printSchema()
    full = capsys.readouterr().out
    for level in (0, -1):
        df.printSchema(level)
        assert capsys.readouterr().out == full


def test_print_schema_falls_back_to_the_flat_form_for_a_type_the_parser_lacks(
    df: DataFrame, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(self: DataFrame) -> object:
        raise ValueError("unsupported type time(6)")

    monkeypatch.setattr(DataFrame, "schema", property(refuse))
    df.printSchema()
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "root"
    assert lines[1].startswith(" |-- ")
    assert "(nullable = " in lines[1]
    assert lines[-1] == ""
