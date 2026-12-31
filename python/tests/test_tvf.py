# SPDX-License-Identifier: Apache-2.0
"""``spark.tvf``: each method against the SQL call of the same function (cases of PySpark 4.2's test_tvf.py)."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from krishiv.errors import AnalysisException, PySparkValueError
from krishiv.sql import DataFrame, SparkSession
from krishiv.sql import functions as F


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


@pytest.fixture
def views(spark: SparkSession) -> Iterator[None]:
    texts = {
        "tvf_t1": "VALUES (0, 1), (1, 2) AS t(c1, c2)",
        "tvf_t3": "VALUES (0, ARRAY(0, 1)), (1, ARRAY(2)), (2, ARRAY()), (null, ARRAY(4)) AS t(c1, c2)",
        "tvf_structs": "VALUES (0, ARRAY(STRUCT(1, 'a'), STRUCT(2, 'b'))), (1, ARRAY()) AS t(c1, c2)",
        "tvf_json": """VALUES ('1', '{"f1": "1", "f2": "2"}'), ('2', NULL), ('3', '{"f1": 3}') AS t(k, j)""",
        "tvf_variants": """SELECT id, parse_json(v) AS v FROM VALUES (0, '["hello", "world"]'),
            (1, '{"a": true, "b": 3.14}'), (2, '[]'), (3, '{}'), (4, NULL), (5, '1') AS t(id, v)""",
    }
    for name, text in texts.items():
        spark.sql(text).createOrReplaceTempView(name)
    yield
    for name in texts:
        spark.catalog.dropTempView(name)


def _same(actual: DataFrame, expected: DataFrame) -> None:
    assert actual.schema == expected.schema
    assert sorted(map(repr, actual.collect())) == sorted(map(repr, expected.collect()))


COLLECTIONS = [
    "array(1, 2)",
    "map('a', 1, 'b', 2)",
    "cast(array() as array<int>)",
    "cast(map() as map<string, int>)",
    "cast(null as array<int>)",
    "cast(null as map<string, int>)",
]
STRUCTS = [
    "array(struct(1, 'a'), struct(2, 'b'))",
    "cast(array() as array<struct<a: int, b: int>>)",
    "cast(null as array<struct<a: int, b: int>>)",
    "array(named_struct('a', 1, 'b', 2), null, named_struct('a', 3, 'b', 4))",
]
VARIANTS = [
    """parse_json('["hello", "world"]')""",
    """parse_json('{"a": true, "b": 3.14}')""",
    "parse_json('[]')",
    "parse_json('{}')",
    "cast(null as variant)",
    "parse_json('1')",
]


@pytest.mark.parametrize(
    ("name", "arg"),
    [(n, a) for n in ("explode", "explode_outer", "posexplode", "posexplode_outer") for a in COLLECTIONS]
    + [(n, a) for n in ("inline", "inline_outer") for a in STRUCTS]
    + [(n, a) for n in ("variant_explode", "variant_explode_outer") for a in VARIANTS],
)
def test_one_argument(spark: SparkSession, name: str, arg: str) -> None:
    _same(getattr(spark.tvf, name)(F.expr(arg)), spark.sql(f"SELECT * FROM {name}({arg})"))


def test_built_columns(spark: SparkSession) -> None:
    rows = spark.tvf.explode(F.array(F.lit(1), F.lit(2))).collect()
    assert [tuple(r) for r in rows] == [(1,), (2,)]
    assert spark.tvf.explode(F.lit(None).astype("array<int>")).collect() == []


def test_range(spark: SparkSession) -> None:
    _same(spark.tvf.range(3), spark.range(3))
    _same(spark.tvf.range(1, 10, 3), spark.sql("SELECT * FROM range(1, 10, 3)"))


def test_json_tuple(spark: SparkSession) -> None:
    text = '{"a": 1, "b": 2}'
    _same(
        spark.tvf.json_tuple(F.lit(text), F.lit("a"), F.lit("b")),
        spark.sql(f"SELECT * FROM json_tuple('{text}', 'a', 'b')"),
    )
    with pytest.raises(PySparkValueError) as e:
        spark.tvf.json_tuple(F.lit(text))
    assert e.value.getCondition() == "CANNOT_BE_EMPTY"
    assert e.value.getMessageParameters() == {"item": "field"}


def test_stack(spark: SparkSession) -> None:
    expected = spark.sql("SELECT * FROM stack(2, 1, 2, 3)")
    _same(spark.tvf.stack(F.lit(2), F.lit(1), F.lit(2), F.lit(3)), expected)
    one = spark.range(1)
    _same(one.select(F.stack(F.lit(2), F.lit(1), F.lit(2), F.lit(3))), expected)
    _same(one.selectExpr("stack(2, 1, 2, 3)"), expected)


def test_sql_keywords(spark: SparkSession) -> None:
    _same(spark.tvf.sql_keywords(), spark.sql("SELECT * FROM sql_keywords()"))


@pytest.mark.parametrize("name", ["collations", "python_worker_logs"])
def test_functions_the_engine_lacks_fail_at_the_action(spark: SparkSession, name: str) -> None:
    with pytest.raises(AnalysisException):
        getattr(spark.tvf, name)().collect()


@pytest.mark.usefixtures("views")
@pytest.mark.parametrize("name", ["explode", "explode_outer", "posexplode", "posexplode_outer"])
def test_lateral_join_of_arrays(spark: SparkSession, name: str) -> None:
    function = getattr(spark.tvf, name)
    pair = F.array(F.col("c1").outer(), F.col("c2").outer())
    _same(
        spark.table("tvf_t1").lateralJoin(function(pair)),
        spark.sql(f"SELECT * FROM tvf_t1, LATERAL {name}(ARRAY(c1, c2))"),
    )
    _same(
        spark.table("tvf_t3").lateralJoin(function(F.col("c2").outer())),
        spark.sql(f"SELECT * FROM tvf_t3, LATERAL {name}(c2)"),
    )


@pytest.mark.usefixtures("views")
def test_lateral_join_with_names_and_a_condition(spark: SparkSession) -> None:
    pair = F.array(F.col("c1").outer(), F.col("c2").outer())
    right = spark.tvf.explode(pair).toDF("c3").alias("t2")
    _same(
        spark.table("tvf_t1").lateralJoin(right, F.col("c2") == F.col("c3"), "left"),
        spark.sql("SELECT * FROM tvf_t1 LEFT JOIN LATERAL explode(ARRAY(c1, c2)) t2(c3) ON c2 = c3"),
    )


@pytest.mark.usefixtures("views")
@pytest.mark.parametrize("name", ["inline", "inline_outer"])
@pytest.mark.parametrize(("how", "join"), [("inner", "JOIN"), ("left", "LEFT JOIN")])
def test_lateral_join_of_structs(spark: SparkSession, name: str, how: str, join: str) -> None:
    right = getattr(spark.tvf, name)(F.col("c2").outer()).toDF("x", "y").alias("t")
    _same(
        spark.table("tvf_structs").lateralJoin(right, F.col("x") == F.col("c1") + 1, how),
        spark.sql(f"SELECT * FROM tvf_structs {join} LATERAL {name}(c2) t(x, y) ON x = c1 + 1"),
    )


@pytest.mark.usefixtures("views")
def test_lateral_join_of_json_tuple_and_stack(spark: SparkSession) -> None:
    _same(
        spark.table("tvf_json").lateralJoin(spark.tvf.json_tuple(F.col("j").outer(), F.lit("f1"), F.lit("f2"))),
        spark.sql("SELECT * FROM tvf_json, LATERAL json_tuple(j, 'f1', 'f2')"),
    )
    stacked = spark.tvf.stack(F.lit(2), F.lit("Key"), F.col("c1").outer(), F.lit("Value"), F.col("c2").outer())
    _same(
        spark.table("tvf_t1").lateralJoin(stacked.alias("t")).select("t.*"),
        spark.sql("SELECT t.* FROM tvf_t1, LATERAL stack(2, 'Key', c1, 'Value', c2) t"),
    )


@pytest.mark.usefixtures("views")
@pytest.mark.parametrize("name", ["variant_explode", "variant_explode_outer"])
def test_lateral_join_of_variants(spark: SparkSession, name: str) -> None:
    right = getattr(spark.tvf, name)(F.col("v").outer()).alias("t")
    _same(
        spark.table("tvf_variants").alias("t1").lateralJoin(right).select("t1.id", "t.*"),
        spark.sql(f"SELECT t1.id, t.* FROM tvf_variants AS t1, LATERAL {name}(v) AS t"),
    )
