# SPDX-License-Identifier: Apache-2.0
"""``krishiv.start_local()`` with a stock ``pyspark-client`` (P3-T016); skipped without it."""

from __future__ import annotations

import os
import statistics
import sys
import time
from typing import Any

import pytest

import krishiv
import krishiv.sql.functions

pytest.importorskip("pyspark.sql.connect.session", reason="pyspark-client is not installed")
pytest.importorskip("pyarrow")
pytest.importorskip("grpc")


def _remote(url: str) -> Any:
    from pyspark.sql import SparkSession as PySparkSession

    return PySparkSession.builder.remote(url).create()


@pytest.fixture
def server() -> Any:
    with krishiv.start_local() as s:
        yield s


def _rows(df: Any) -> list[tuple[Any, ...]]:
    return sorted((tuple(r) for r in df.collect()), key=repr)


def test_pyspark_client_runs_range_join_and_agg(server: Any) -> None:
    from pyspark.sql import functions as PF

    spark = _remote(server.url)
    try:
        embedded = krishiv.SparkSession.builder.create()
        assert _rows(spark.range(5)) == _rows(embedded.range(5))
        assert _rows(spark.range(2, 20, 3)) == _rows(embedded.range(2, 20, 3))

        def build(session: Any, f: Any) -> Any:
            left = session.range(40).select((f.col("id") % 4).alias("k"))
            right = session.range(20).select((f.col("id") % 4).alias("k"), f.col("id").alias("v"))
            return (
                left.join(right, "k").groupBy("k").agg(f.count(f.lit(1)).alias("n"), f.sum("v").alias("s")).orderBy("k")
            )

        remote_rows = [tuple(r) for r in build(spark, PF).collect()]
        assert remote_rows == [tuple(r) for r in build(embedded, krishiv.sql.functions).collect()]
        assert [r[1] for r in remote_rows] == [50, 50, 50, 50]
    finally:
        spark.stop()


def test_pyspark_client_runs_sql(server: Any) -> None:
    spark = _remote(server.url)
    try:
        embedded = krishiv.SparkSession.builder.create()
        sql = "SELECT id, id * 2 AS d FROM range(10) WHERE id % 3 = 0"
        assert _rows(spark.sql(sql)) == _rows(embedded.sql(sql))
        query = (
            "SELECT l.k, count(*) AS n, sum(r.v) AS s FROM "
            "(SELECT id % 4 AS k FROM range(40)) l JOIN "
            "(SELECT id % 4 AS k, id AS v FROM range(20)) r ON l.k = r.k GROUP BY l.k"
        )
        assert _rows(spark.sql(query)) == _rows(embedded.sql(query))
    finally:
        spark.stop()


def test_a_client_without_the_token_is_refused(server: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    from pyspark.errors import PySparkException
    from pyspark.sql.connect.session import SparkSession as ConnectSession

    # ``use_ssl`` is off and the host is ``localhost``: the token is the only thing missing.
    monkeypatch.delenv("SPARK_CONNECT_AUTHENTICATE_TOKEN", raising=False)
    bare = f"sc://localhost:{server.port}"
    spark = ConnectSession.builder.remote(bare).create()
    try:
        with pytest.raises(PySparkException) as info:
            spark.range(1).collect()
        assert any(w in str(info.value).lower() for w in ("unauthenticated", "authentication"))
    finally:
        spark.stop()


def test_a_wrong_token_is_refused(server: Any) -> None:
    from pyspark.errors import PySparkException
    from pyspark.sql.connect.session import SparkSession as ConnectSession

    spark = ConnectSession.builder.remote(f"sc://localhost:{server.port}/;token={'0' * 64}").create()
    try:
        with pytest.raises(PySparkException) as info:
            spark.range(1).collect()
        assert any(w in str(info.value).lower() for w in ("unauthenticated", "authentication"))
    finally:
        spark.stop()


# --- startup (measured, not gated) --------------------------------------------------------------


def test_startup_to_first_row_is_measured() -> None:
    """Time from ``start_local()`` to the first row at a stock client, over 20 starts.

    Measured, not gated: the median is printed (run with ``-s``) and only asserted when
    ``KRISHIV_ENFORCE_START_LOCAL=1`` (the benchmark box). The cold interpreter is excluded: one
    start and query run first.
    """
    from pyspark.sql.connect.session import SparkSession as ConnectSession

    def once() -> float:
        t0 = time.perf_counter()
        with krishiv.start_local() as s:
            spark = ConnectSession.builder.remote(s.url).create()
            try:
                assert spark.range(1).collect()[0][0] == 0
                return time.perf_counter() - t0
            finally:
                spark.stop()

    once()
    times = [once() for _ in range(20)]
    median = statistics.median(times)
    summary = f"median {median * 1000:.0f} ms, max {max(times) * 1000:.0f} ms"
    print(f"start_local to first row: {summary}, load {os.getloadavg()}")
    if os.environ.get("KRISHIV_ENFORCE_START_LOCAL") == "1":
        assert median < 1.0


def test_dataframe_window_functions_run_through_start_local() -> None:
    """QA2-2 / QA2-18: ``row_number().over(Window...)`` was refused as ``Expression.WINDOW(11)``."""
    from pyspark.sql import Window
    from pyspark.sql import functions as PF

    with krishiv.start_local() as server:
        spark = _remote(server.url)
        df = spark.createDataFrame([("a", 3), ("a", 5), ("b", 1), ("b", 9), ("b", 4)], "k string, v int")
        w = Window.partitionBy("k").orderBy(PF.desc("v"))
        top = df.withColumn("rk", PF.row_number().over(w)).filter("rk <= 1").orderBy("k").collect()
        assert [(r.k, r.v) for r in top] == [("a", 5), ("b", 9)]
        running = (
            df.withColumn(
                "s", PF.sum("v").over(Window.partitionBy("k").orderBy("v").rowsBetween(Window.unboundedPreceding, 0))
            )
            .orderBy("k", "v")
            .collect()
        )
        assert [r.s for r in running] == [3, 8, 1, 5, 14]
        spark.stop()


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="UDF workers are Linux only")
def test_python_udfs_run_through_start_local() -> None:
    """QA2-4: ``F.udf`` and ``F.pandas_udf`` ran into 'no UDF worker pool' before."""
    from pyspark.sql import functions as PF

    with krishiv.start_local({"krishiv.python.worker.memoryLimit": "8g"}) as server:
        spark = _remote(server.url)
        df = spark.range(4).withColumnRenamed("id", "x")
        doubled = df.select(PF.udf(lambda x: (x or 0) * 2, "long")("x")).collect()
        assert [r[0] for r in doubled] == [0, 2, 4, 6]
        tripled = df.select(PF.pandas_udf(lambda x: x * 3, "long")("x")).collect()
        assert [r[0] for r in tripled] == [0, 3, 6, 9]
        spark.stop()


def test_guide_example_with_a_failing_query_exits_promptly(tmp_path: Any) -> None:
    """The guide's example (client stopped in `finally`) ends after a failed statement (CDX-2)."""
    import subprocess

    script = (
        "import krishiv\n"
        "from pyspark.sql import SparkSession\n"
        "with krishiv.start_local() as server:\n"
        "    spark = SparkSession.builder.remote(server.url).create()\n"
        "    try:\n"
        "        spark.range(3).show()\n"
        "        spark.sql(\"select cast('x' as double)\").collect()\n"
        "    finally:\n"
        "        spark.stop()\n"
    )
    path = tmp_path / "guide_example.py"
    path.write_text(script)
    done = subprocess.run([sys.executable, "-I", str(path)], capture_output=True, text=True, timeout=60, check=False)
    assert done.returncode == 1
    assert "CAST_INVALID_INPUT" in done.stderr
    assert "| id|" in done.stdout


@pytest.mark.parametrize("second", [False, True])
def test_leaving_the_with_block_without_spark_stop_exits_promptly(tmp_path: Any, second: bool) -> None:
    """QA2-5: no `spark.stop()`; the server stops its clients first, so the exit hook has nothing to retry."""
    import subprocess

    script = (
        "import krishiv\n"
        "from pyspark.sql import SparkSession\n"
        "with krishiv.start_local() as srv:\n"
        "    s = SparkSession.builder.remote(srv.url).create()\n"
        + ("    t = SparkSession.builder.remote(srv.url).create()\n    print(t.range(2).count())\n" if second else "")
        + "    print(s.range(3).collect())\n"
        "print('left', s.client.is_closed" + (", t.client.is_closed" if second else "") + ")\n"
    )
    path = tmp_path / "nostop.py"
    path.write_text(script)
    # The timeout is the hang guard: without the fix the exit hook retries for minutes.
    done = subprocess.run([sys.executable, "-I", str(path)], capture_output=True, text=True, timeout=60, check=False)
    assert done.returncode == 0, done.stderr
    assert ("left True True" if second else "left True") in done.stdout.splitlines(), done.stdout


def test_python_table_functions_are_refused_as_unsupported(server: Any) -> None:
    from pyspark.errors import PySparkException
    from pyspark.sql.functions import lit, udtf

    class Pair:
        def eval(self, x: int) -> Any:
            yield x, x + 1

    spark = _remote(server.url)
    try:
        pair: Any = udtf(Pair, returnType="a int, b int")
        for run in (lambda: spark.udtf.register("pair", pair), lambda: pair(lit(1)).collect()):
            with pytest.raises(PySparkException, match=r"KRISHIV_UNSUPPORTED_FEATURE.*UDTF"):
                run()
    finally:
        spark.stop()


# The expected rows below are Spark 4.3.0's over Connect (apache/spark:4.3.0, 2026-11-30).
def test_describe_summary_and_crosstab_match_spark(server: Any) -> None:
    from pyspark.errors import AnalysisException, IllegalArgumentException, SparkRuntimeException

    spark = _remote(server.url)
    try:
        df = spark.createDataFrame(
            [(1, "a", 1.5, True, "10"), (2, "b", None, False, "x"), (3, None, 4.0, True, "30"),
             (None, "a", 2.0, None, None)],
            "i int, s string, d double, b boolean, n string",
        )  # fmt: skip
        described = df.describe()
        assert described.columns == ["summary", "i", "s", "d", "n"]
        assert [tuple(r) for r in described.collect()] == [
            ("count", "3", "3", "3", "3"),
            ("mean", "2.0", None, "2.5", "20.0"),
            ("stddev", "1.0", None, "1.3228756555322954", "14.142135623730951"),
            ("min", "1", "a", "1.5", "10"),
            ("max", "3", "b", "4.0", "x"),
        ]
        assert [tuple(r) for r in df.describe("d", "i").collect()][:2] == [("count", "3", "3"), ("mean", "2.5", "2.0")]
        assert [tuple(r) for r in df.select("b").summary("count", "max").collect()] == [("count",), ("max",)]
        assert [tuple(r) for r in df.summary().collect()][4:7] == [
            ("25%", "1", None, "1.5", "10.0"),
            ("50%", "2", None, "2.0", "10.0"),
            ("75%", "3", None, "4.0", "30.0"),
        ]
        some = df.summary("count", "count_distinct", "approx_count_distinct", "33%", "MIN", "Max")
        assert [tuple(r) for r in some.collect()] == [
            ("count", "3", "3", "3", "3"),
            ("count_distinct", "3", "2", "3", "3"),
            ("approx_count_distinct", "3", "2", "3", "3"),
            ("33%", "1", None, "1.5", "10.0"),
            ("MIN", "1", "a", "1.5", "10"),
            ("Max", "3", "b", "4.0", "x"),
        ]
        assert [tuple(r) for r in df.limit(0).summary("count", "mean").collect()] == [
            ("count", "0", "0", "0", "0"),
            ("mean", None, None, None, None),
        ]
        for statistics, error, condition in (
            (("foo",), IllegalArgumentException, "UNRECOGNIZED_STATISTIC"),
            (("x%",), IllegalArgumentException, "UNRECOGNIZED_STATISTIC"),
            (("101%",), IllegalArgumentException, "Percentiles must be in the range"),
            (("count", "count"), SparkRuntimeException, "DUPLICATED_MAP_KEY"),
        ):
            with pytest.raises(error, match=condition):
                df.summary(*statistics).collect()
        with pytest.raises(AnalysisException, match="AMBIGUOUS_REFERENCE"):
            df.describe("i", "i").collect()
        with pytest.raises(AnalysisException, match="UNRESOLVED_COLUMN"):
            df.describe("zz").collect()

        pairs = spark.createDataFrame(
            [(1, 11), (1, 11), (3, 10), (4, 8), (4, 8), (None, None), (None, 11)], "c1 int, c2 int"
        )
        table = pairs.crosstab("c1", "c2").sort("c1_c2")
        assert table.schema.simpleString() == "struct<c1_c2:string,10:bigint,11:bigint,8:bigint,null:bigint>"
        assert [tuple(r) for r in table.collect()] == [
            ("1", 0, 2, 0, 0),
            ("3", 1, 0, 0, 0),
            ("4", 0, 0, 2, 0),
            ("null", 0, 1, 0, 1),
        ]
        names = spark.createDataFrame([("a`b", "x`y"), ("c", "X"), ("c", "x")], "k string, v string")
        named = names.stat.crosstab("k", "v").sort("k_v")
        assert named.columns == ["k_v", "X", "x", "xy"]
        assert [tuple(r) for r in named.collect()] == [("a`b", 0, 0, 1), ("c", 1, 1, 0)]
        empty = pairs.limit(0).crosstab("c1", "c2")
        assert (empty.columns, empty.collect()) == (["c1_c2"], [])
    finally:
        spark.stop()


def test_sql_over_data_frames_and_arguments_matches_spark(server: Any) -> None:
    from pyspark.errors import AnalysisException, NumberFormatException
    from pyspark.sql import functions as PF

    spark = _remote(server.url)
    try:
        t = spark.range(5)
        values = lambda df: [tuple(r) for r in df.collect()]  # noqa: E731
        assert values(spark.sql("select id + 1 as x from {t} where id > 2 order by x", t=t)) == [(4,), (5,)]
        both = spark.sql("select * from {a} join {b} using (id) order by id", a=t, b=spark.range(2))
        assert values(both) == [(0,), (1,)]
        assert values(spark.sql("select count(*) c from {a} x, {a} y", a=t)) == [(25,)]
        assert values(spark.sql("with q as (select * from {t}) select count(*) from q", t=t)) == [(5,)]
        assert values(spark.sql("select {c} from {t} where {c} < 2", c=PF.col("id"), t=t)) == [(0,), (1,)]
        reused = spark.sql("select * from {t}", t=t)
        assert values(reused.filter(reused["id"] > 3)) == [(4,)]
        for query, kind, fragment in (
            ("select nope from {t}", AnalysisException, "nope"),
            ("select cast('x' as int) + id from {t}", NumberFormatException, "cast('x' as int)"),
        ):
            with pytest.raises(kind) as error:
                spark.sql(query, t=t).collect()
            assert [c.fragment() for c in error.value.getQueryContext()] == [fragment]
        # A bound argument longer than its marker moves the spans: the fragment is still the cast.
        text = "select :a as a, cast(s as int) as i from values ('x') t(s)"
        with pytest.raises(NumberFormatException) as bound:
            spark.sql(text, args={"a": "0123456789"}).collect()
        assert [c.fragment() for c in bound.value.getQueryContext()] == ["cast(s as int)"]
        local = spark.createDataFrame([(7,)], "v int")
        assert values(spark.sql("select v from {t}", t=local)) == [(7,)]
        assert values(spark.sql("select * from {t} where id >= :m order by id", args={"m": 3}, t=t)) == [(3,), (4,)]

        named = spark.sql("select :a, :a + 1 as b, :s", args={"a": 1, "s": "x'y\\z"})
        assert named.columns == ["1", "b", "x'y\\z"]
        assert values(named) == [(1, 2, "x'y\\z")]
        assert values(spark.sql("select ?, ? as q", args=[1, 2.5])) == [(1, 2.5)]
        assert values(spark.sql("select :a as a", args={"a": PF.array(PF.lit(1), PF.lit(2))})) == [([1, 2],)]
        assert values(spark.sql("select ':a' as lit, :a as v", args={"a": 1})) == [(":a", 1)]
        assert values(spark.sql("select 1", args={"a": 1})) == [(1,)]
        spark.sql("create or replace temp view bound as select :a as a", args={"a": 5})
        assert values(spark.table("bound")) == [(5,)]
        for query, args, condition in (
            ("select :a, :b", {"a": 1}, "UNBOUND_SQL_PARAMETER"),
            ("select :a, ?", {"a": 1}, "INVALID_QUERY_MIXED_QUERY_PARAMETERS"),
            ("select :a as a", {"a": PF.rand(1)}, "INVALID_SQL_ARG"),
        ):
            with pytest.raises(AnalysisException, match=condition):
                spark.sql(query, args=args).collect()
    finally:
        spark.stop()


def test_one_partition_writes_one_file_over_connect(server: Any, tmp_path: Any) -> None:
    spark = _remote(server.url)
    try:
        union = "select 1 a union all select 2 union all select 3"
        frames = {
            "coalesce": spark.sql(union).coalesce(1),
            "repartition": spark.sql(union).repartition(1),
            "hint": spark.sql(f"select /*+ COALESCE(1) */ * from ({union})"),
        }
        for name, frame in frames.items():
            out = tmp_path / name
            frame.write.csv(str(out))
            assert len(list(out.glob("part-*"))) == 1, name
    finally:
        spark.stop()
