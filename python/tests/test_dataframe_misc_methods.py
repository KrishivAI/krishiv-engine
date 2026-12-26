# SPDX-License-Identifier: Apache-2.0
"""DataFrame.zipWithIndex, transpose, isLocal and repartitionById, as recorded from a Spark 4.2.1 run."""

import pytest

from krishiv.errors import AnalysisException, PySparkTypeError, PySparkValueError
from krishiv.sql import SparkSession
from krishiv.sql import functions as F


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.getOrCreate()


def _rows(df):
    return [tuple(r) for r in df.collect()]


def test_zip_with_index(spark):
    df = spark.createDataFrame([("a",), ("b",), ("c",)], ["v"])
    rows = df.zipWithIndex().collect()
    assert sorted((r["v"], r["index"]) for r in rows) == [("a", 0), ("b", 1), ("c", 2)]
    assert df.zipWithIndex("i").columns == ["v", "i"]


def test_zip_with_index_appends_a_bigint_next_to_a_column_of_that_name(spark):
    out = spark.sql("select 7 as index").zipWithIndex()
    assert out.columns == ["index", "index"]
    assert _rows(out) == [(7, 0)]
    field = out.schema.fields[1]
    assert (field.dataType.simpleString(), field.nullable) == ("bigint", False)


def test_transpose(spark):
    df = spark.createDataFrame([("x", 1, 2), ("y", 3, 4)], ["k", "a", "b"])
    out = df.transpose()
    assert out.columns == ["key", "x", "y"]
    assert _rows(out) == [("a", 1, 3), ("b", 2, 4)]
    for index in ("k", "K", F.col("k"), df["k"]):
        assert df.transpose(index).columns == ["key", "x", "y"]
    assert [f.nullable for f in out.schema.fields] == [False, True, True]


def test_transpose_sorts_by_the_index_type_and_drops_null_index_rows(spark):
    out = spark.sql("select * from values (10, 'a'), (null, 'b'), (9, 'c') t(k, v)").transpose()
    assert out.columns == ["key", "9", "10"]
    assert _rows(out) == [("v", "c", "a")]


def test_transpose_keeps_duplicate_index_values(spark):
    out = spark.sql("select * from values ('d', 1), ('d', 1) t(k, v)").transpose()
    assert out.columns == ["key", "d", "d"]


@pytest.mark.parametrize(
    ("index", "name"),
    [
        ("date'2024-01-02'", "2024-01-02"),
        ("timestamp'2024-01-02 03:04:05'", "2024-01-02 03:04:05"),
        ("1.50", "1.50"),
        ("true", "true"),
        ("1.0d", "1.0"),
        ("X'4142'", "AB"),
        ("'key'", "key"),
    ],
)
def test_transpose_names_columns_by_the_index_as_a_string(spark, index, name):
    assert spark.sql(f"select {index} as k, 1 as v").transpose().columns == ["key", name]


def test_transpose_without_rows_or_value_columns(spark):
    empty = spark.sql("select * from values (1, 2, 3) t(k, a, b) where false").transpose()
    assert empty.columns == ["key"]
    assert _rows(empty) == [("a",), ("b",)]
    only_index = spark.sql("select 'x' as k").transpose()
    assert only_index.columns == ["key", "x"]
    assert _rows(only_index) == []


def test_transpose_widens_the_values(spark):
    out = spark.sql("select 1 as k, 1 as a, 2L as b, 1.5d as c").transpose()
    assert out.schema.fields[1].dataType.simpleString() == "double"
    assert _rows(out) == [("a", 1.0), ("b", 2.0), ("c", 1.5)]


def test_transpose_without_a_common_type(spark):
    # The types are checked before the rows are read, so an empty frame fails too.
    df = spark.sql("select 1 as k, 1 as a, 2L as b, 1.5f as c, 'x' as d where false")
    with pytest.raises(AnalysisException) as error:
        df.transpose()
    assert error.value.getCondition() == "TRANSPOSE_NO_LEAST_COMMON_TYPE"
    assert '"DOUBLE" and "STRING"' in str(error.value)


@pytest.mark.parametrize(
    ("index", "reason"),
    [
        (F.col("k") + 1, "Index column must be an atomic attribute"),
        (F.col("k").alias("z"), "Index column must be an atomic attribute"),
        ("s.f", "Index column must be an atomic attribute"),
        ("arr", "Index column must be of atomic type, but found: ArrayType(IntegerType,false)"),
        ("n", "Index column must be of atomic type, but found: NullType"),
    ],
)
def test_transpose_refuses_an_index(spark, index, reason):
    df = spark.sql("select 1 as k, named_struct('f', 'x') as s, array(1) as arr, null as n")
    with pytest.raises(AnalysisException) as error:
        df.transpose(index)
    assert error.value.getCondition() == "TRANSPOSE_INVALID_INDEX_COLUMN"
    assert error.value.getSqlState() == "42804"
    assert reason in str(error.value)


def test_transpose_index_that_does_not_resolve(spark):
    df = spark.sql("select 1 as a, 2 as a")
    with pytest.raises(AnalysisException) as error:
        df.transpose("a")
    assert error.value.getCondition() == "AMBIGUOUS_REFERENCE"
    with pytest.raises(AnalysisException) as error:
        df.transpose("zz")
    assert error.value.getCondition() == "UNRESOLVED_COLUMN.WITH_SUGGESTION"
    with pytest.raises(PySparkTypeError, match="Argument `col` should be Column or str, got int"):
        df.transpose(3)


def test_transpose_row_limit_counts_rows_with_an_index(spark):
    key = "spark.sql.transposeMaxValues"
    before = spark.conf.get(key)
    spark.conf.set(key, "2")
    try:
        two = spark.sql("select * from values (1, 1), (2, 2), (null, 3) t(k, v)")
        assert two.transpose().columns == ["key", "1", "2"]
        with pytest.raises(AnalysisException) as error:
            spark.range(3).transpose()
        assert error.value.getCondition() == "TRANSPOSE_EXCEED_ROW_LIMIT"
        assert error.value.getSqlState() == "54006"
    finally:
        spark.conf.set(key, before)


@pytest.mark.parametrize(
    ("statement", "local"),
    [
        ("values (1)", True),
        ("values (1), (2)", True),
        ("(values (1))", True),
        ("show tables", True),
        ("describe function abs", True),
        ("explain select 1", True),
        ("values (1) t(a)", False),
        ("values (1) limit 1", False),
        ("select 1", False),
        ("select 1 where false", False),
        ("select * from values (1) t(a)", False),
    ],
)
def test_is_local(spark, statement, local):
    assert spark.sql(statement).isLocal() is local


def test_is_local_of_other_frames(spark):
    assert spark.createDataFrame([(1,)], ["id"]).isLocal() is False
    assert spark.range(3).isLocal() is False
    assert spark.sql("values (1)").select("col1").isLocal() is False


def test_repartition_by_id(spark):
    df = spark.sql("select * from values (1), (-1), (null) t(id)")
    out = df.repartitionById(2, "id")
    assert sorted(_rows(out), key=str) == sorted(_rows(df), key=str)
    assert _rows(spark.sql("select null as id").repartitionById(2, "id")) == [(None,)]


def test_repartition_by_id_refusals(spark):
    df = spark.sql("select 1 as id, 2L as b, 'x' as s")
    with pytest.raises(PySparkValueError, match="must be positive, got '0'"):
        df.repartitionById(0, "id")
    with pytest.raises(PySparkTypeError, match="numPartitions"):
        df.repartitionById("3", "id")
    with pytest.raises(PySparkTypeError, match="Argument `col` should be Column or str"):
        df.repartitionById(2, 1)
    for name, found in (("b", "BIGINT"), ("s", "STRING")):
        with pytest.raises(AnalysisException) as error:
            df.repartitionById(2, name)
        assert error.value.getCondition() == "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"
        assert f'"{found}"' in str(error.value)
