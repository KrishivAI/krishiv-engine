# SPDX-License-Identifier: Apache-2.0
"""Capture what Spark refuses in a streaming query, and how (0.4 row DS-2a), from a real Spark run.

Every query case is SQL over a streaming view `s` and batch views `b`, with an output mode, so that the reading test
can run the same text. Output: tests/spark-golden/streaming/refusals/spark-<ver>.json. Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_refusals_goldens.py --version 4.2.0
"""

from __future__ import annotations

import contextlib

from streaming_golden_lib import error_of, main

CORRECTNESS = "spark.sql.streaming.statefulOperator.checkCorrectness.enabled"
CHECK = "spark.sql.streaming.unsupportedOperationCheck"
AVRO = {"spark.sql.streaming.stateStore.encodingFormat": "avro"}

AGG = "SELECT value, count(*) AS n FROM s GROUP BY value"
TWICE = f"SELECT n, count(*) AS m FROM ({AGG}) GROUP BY n"
ROW_NUMBER = "row_number() OVER (ORDER BY value) AS x"
SESSION = "SELECT count(*) AS n FROM s GROUP BY session_window(timestamp, '5 seconds')"

# (id, output mode, SQL[, session settings])
QUERIES: list[tuple] = [
    ("project-append", "append", "SELECT value + 1 AS v FROM s"),
    ("project-update", "update", "SELECT value FROM s"),
    ("project-complete", "complete", "SELECT value FROM s"),
    ("mode-any-case", "APPEND", "SELECT value FROM s"),
    ("mode-unknown", "foo", "SELECT value FROM s"),
    ("filter-false", "append", "SELECT value FROM s WHERE false"),
    ("batch-only", "append", "SELECT value FROM b"),
    ("batch-only-unchecked", "append", "SELECT value FROM b", {CHECK: "false"}),
    ("cte", "append", "WITH c AS (SELECT value FROM s) SELECT * FROM c"),
    ("cte-sort", "append", "WITH c AS (SELECT value FROM s ORDER BY value) SELECT * FROM c"),
    ("sort", "append", "SELECT value FROM s ORDER BY value"),
    ("sort-by", "append", "SELECT value FROM s SORT BY value"),
    ("sort-aggregate-complete", "complete", f"{AGG} ORDER BY value"),
    ("sort-aggregate-update", "update", f"{AGG} ORDER BY value"),
    ("sort-distinct-complete", "complete", "SELECT * FROM (SELECT DISTINCT value FROM s) ORDER BY value"),
    ("sort-batch-side", "append", "SELECT s.value FROM s JOIN (SELECT value FROM b ORDER BY value) x USING (value)"),
    ("limit-append", "append", "SELECT value FROM s LIMIT 3"),
    ("limit-update", "update", "SELECT value FROM s LIMIT 3"),
    ("limit-aggregate-complete", "complete", f"{AGG} LIMIT 3"),
    ("limit-batch-side-update", "update", "SELECT s.value FROM s JOIN (SELECT value FROM b LIMIT 1) x USING (value)"),
    ("offset", "append", "SELECT value FROM s OFFSET 3"),
    ("offset-batch-side", "append", "SELECT s.value FROM s JOIN (SELECT value FROM b OFFSET 1) x USING (value)"),
    ("distinct-append", "append", "SELECT DISTINCT value FROM s"),
    ("distinct-update", "update", "SELECT DISTINCT value FROM s"),
    ("distinct-complete", "complete", "SELECT DISTINCT value FROM s"),
    ("aggregate-append", "append", AGG),
    ("aggregate-update", "update", AGG),
    ("aggregate-complete", "complete", AGG),
    (
        "aggregate-batch-side-complete",
        "complete",
        "SELECT s.value FROM s JOIN (SELECT max(value) AS value FROM b) x USING (value)",
    ),
    ("aggregate-distinct-call", "update", "SELECT value, count(DISTINCT timestamp) AS n FROM s GROUP BY value"),
    ("aggregate-rollup", "update", "SELECT value, count(*) AS n FROM s GROUP BY ROLLUP (value)"),
    ("aggregate-grouping-sets", "update", "SELECT value, count(*) AS n FROM s GROUP BY GROUPING SETS ((value), ())"),
    ("aggregate-session-window-update", "update", SESSION),
    ("aggregate-session-window-complete", "complete", SESSION),
    ("aggregate-session-window-append", "append", SESSION),
    ("aggregate-twice-update", "update", TWICE),
    ("aggregate-twice-complete", "complete", TWICE),
    ("aggregate-twice-unchecked", "update", TWICE, {CORRECTNESS: "false"}),
    ("aggregate-of-distinct", "update", "SELECT count(*) AS n FROM (SELECT DISTINCT value FROM s)"),
    ("union-streams", "append", "SELECT value FROM s UNION ALL SELECT value FROM s2"),
    ("union-stream-batch", "append", "SELECT value FROM s UNION ALL SELECT value FROM b"),
    ("union-distinct-append", "append", "SELECT value FROM s UNION SELECT value FROM s2"),
    ("union-distinct-update", "update", "SELECT value FROM s UNION SELECT value FROM s2"),
    ("intersect-batch", "append", "SELECT value FROM s INTERSECT ALL SELECT value FROM b"),
    ("intersect-streams", "append", "SELECT value FROM s INTERSECT ALL SELECT value FROM s2"),
    ("except-batch", "append", "SELECT value FROM s EXCEPT ALL SELECT value FROM b"),
    ("except-stream-on-right", "append", "SELECT value FROM b EXCEPT ALL SELECT value FROM s"),
    ("sample", "append", "SELECT value FROM s TABLESAMPLE (50 PERCENT)"),
    ("repartition", "append", "SELECT /*+ REPARTITION(2) */ value FROM s"),
    ("explode", "append", "SELECT explode(array(value, value)) AS x FROM s"),
    ("lateral-view", "append", "SELECT x FROM s LATERAL VIEW explode(array(value)) t AS x"),
    ("rand", "append", "SELECT rand() AS x FROM s"),
    ("current-timestamp", "append", "SELECT current_timestamp() AS x FROM s"),
    ("row-id", "append", "SELECT monotonically_increasing_id() AS x FROM s"),
    (
        "row-id-batch-side",
        "append",
        "SELECT s.value FROM s JOIN (SELECT value, monotonically_increasing_id() AS i FROM b) x USING (value)",
    ),
    ("window-row-number", "append", f"SELECT {ROW_NUMBER} FROM s"),
    ("window-two", "append", f"SELECT {ROW_NUMBER}, rank() OVER (ORDER BY value) AS y FROM s"),
    ("window-two-specs", "append", f"SELECT {ROW_NUMBER}, count(1) OVER (PARTITION BY value) AS y FROM s"),
    ("window-unnamed", "append", "SELECT row_number() OVER (ORDER BY value) FROM s"),
    ("window-column-argument", "append", "SELECT sum(value) OVER (PARTITION BY value) AS x FROM s"),
    ("window-batch-side", "append", f"SELECT s.value FROM s JOIN (SELECT value, {ROW_NUMBER} FROM b) x USING (value)"),
    ("subquery-exists-stream", "append", "SELECT value FROM b WHERE EXISTS (SELECT 1 FROM s)"),
    ("subquery-exists-batch", "append", "SELECT value FROM s WHERE EXISTS (SELECT 1 FROM b)"),
    ("subquery-in-stream", "append", "SELECT value FROM s WHERE value IN (SELECT value FROM s2)"),
    ("subquery-scalar-stream", "append", "SELECT value, (SELECT max(value) FROM s2) AS m FROM s"),
    ("lateral-join-batch", "append", "SELECT value, y FROM s, LATERAL (SELECT value + 1 AS y)"),
    ("avro-project", "append", "SELECT value FROM s", AVRO),
    ("avro-aggregate", "update", AGG, AVRO),
    ("avro-distinct", "update", "SELECT DISTINCT value FROM s", AVRO),
    ("avro-join", "append", "SELECT s.value FROM s JOIN s2 USING (value)", AVRO),
    ("unchecked-sort", "append", "SELECT value FROM s ORDER BY value", {CHECK: "false"}),
]
SIDES = {"streams": ("s", "s2"), "stream-batch": ("s", "b"), "batch-stream": ("b", "s")}
KINDS = ["INNER", "LEFT OUTER", "RIGHT OUTER", "FULL OUTER", "LEFT SEMI", "LEFT ANTI"]
for sides, (left, right) in SIDES.items():
    for kind in KINDS:
        for mode in ["append", "update", "complete"] if sides == "streams" else ["append"]:
            name = f"join-{sides}-{kind.lower().replace(' ', '-')}-{mode}"
            # Complete mode needs an aggregate to get as far as the join.
            select = "count(*) AS n" if mode == "complete" else "1 AS x"
            QUERIES.append((name, mode, f"SELECT {select} FROM {left} {kind} JOIN {right} USING (value)"))
    QUERIES.append((f"join-{sides}-cross-append", "append", f"SELECT 1 AS x FROM {left} CROSS JOIN {right}"))


def views(env) -> None:
    for name in ("s", "s2"):
        env.spark.readStream.format("rate").load().createOrReplaceTempView(name)
    env.spark.range(3).selectExpr("current_timestamp() AS timestamp", "id AS value").createOrReplaceTempView("b")


def query(mode: str, sql: str, conf: dict | None = None):
    def run(env) -> dict:
        out: dict = {"mode": mode, "sql": sql}
        if conf:
            out["conf"] = conf
        for key, value in (conf or {}).items():
            env.spark.conf.set(key, value)
        try:
            views(env)
            df = env.spark.sql(sql)
            out["isStreaming"] = df.isStreaming
            q = df.writeStream.format("noop").outputMode(mode).option("checkpointLocation", env.ckpt).start()
            q.stop()
            out["result"] = "started"
        except Exception as exc:
            out["result"] = error_of(exc, str(env.work))
        finally:
            for key in conf or {}:
                env.spark.conf.unset(key)
        return out

    return run


CASES: dict = {}
for name, *rest in QUERIES:
    CASES[f"query-{name}"] = query(*rest)


def create_table_as_leaves(env, s, b) -> None:
    """Reads the table a refused CREATE TABLE AS would have made."""
    with contextlib.suppress(Exception):
        env.spark.sql("CREATE TABLE left_over USING parquet AS SELECT value FROM s")
    env.spark.table("left_over").collect()


# What a call on a streaming DataFrame (`s`) or on a batch one (`b`) says.
CALLS = {
    "collect": lambda env, s, b: s.collect(),
    "count": lambda env, s, b: s.count(),
    "take": lambda env, s, b: s.take(1),
    "write-save": lambda env, s, b: s.write.format("parquet").save(str(env.work / "w")),
    "write-save-as-table": lambda env, s, b: s.write.saveAsTable("t"),
    "write-to": lambda env, s, b: s.writeTo("t").create(),
    "explain": lambda env, s, b: s.explain(),
    "explain-extended": lambda env, s, b: s.explain(True),
    "explain-formatted": lambda env, s, b: s.explain("formatted"),
    "explain-cost": lambda env, s, b: s.explain("cost"),
    "show": lambda env, s, b: s.show(),
    "cache": lambda env, s, b: s.cache(),
    "persist": lambda env, s, b: s.persist(),
    "checkpoint": lambda env, s, b: s.localCheckpoint(),
    "checkpoint-lazy": lambda env, s, b: s.localCheckpoint(eager=False),
    "collect-limit-0": lambda env, s, b: s.limit(0).collect(),
    "collect-filter-false": lambda env, s, b: s.where("false").collect(),
    "write-insert-into": lambda env, s, b: s.write.insertInto("target"),
    "sql-insert": lambda env, s, b: env.spark.sql("INSERT INTO target SELECT value FROM s"),
    "sql-create-table-as": lambda env, s, b: env.spark.sql("CREATE TABLE made USING parquet AS SELECT value FROM s"),
    "sql-create-table-as-leaves": create_table_as_leaves,
    "sql-create-temp-view": lambda env, s, b: env.spark.sql("CREATE OR REPLACE TEMP VIEW v AS SELECT value FROM s"),
    "sql-cache-table": lambda env, s, b: env.spark.sql("CACHE TABLE s"),
    "batch-write-stream": lambda env, s, b: b.writeStream,
    "read-stream-no-path": lambda env, s, b: env.spark.readStream.load(),
    "read-stream-unknown-format": lambda env, s, b: env.spark.readStream.format("nope").load(),
    "read-stream-no-schema": lambda env, s, b: env.spark.readStream.format("parquet").load(str(env.input)),
    "read-stream-absent-table": lambda env, s, b: env.spark.readStream.table("nope"),
    "write-stream-memory-no-name": lambda env, s, b: s.writeStream.format("memory").start(),
    "write-stream-bad-mode": lambda env, s, b: s.writeStream.outputMode("foo"),
    "read-stream-rate-schema": lambda env, s, b: env.spark.readStream.format("rate").schema("a INT").load(),
    "read-stream-rate-micro-batch-schema": lambda env, s, b: (
        env.spark.readStream.format("rate-micro-batch").schema("a INT").load()
    ),
    "read-stream-rate-path": lambda env, s, b: env.spark.readStream.format("rate").load(str(env.input)),
    "read-stream-path-twice": lambda env, s, b: (
        env.spark.readStream.format("text").option("path", str(env.input)).load(str(env.input))
    ),
    "read-stream-text": lambda env, s, b: env.spark.readStream.format("text").load(str(env.input)),
    "read-stream-text-schema": lambda env, s, b: (
        env.spark.readStream.format("text").schema("a INT").load(str(env.input))
    ),
    "read-stream-schema-no-path": lambda env, s, b: env.spark.readStream.format("parquet").schema("a INT").load(),
    "read-stream-format-any-case": lambda env, s, b: env.spark.readStream.format("RATE").load(),
    "write-stream-no-checkpoint": lambda env, s, b: s.writeStream.format("parquet").start(str(env.work / "o1")),
    "write-stream-file-no-path": lambda env, s, b: s.writeStream.format("parquet").start(),
    "write-stream-path-twice": lambda env, s, b: (
        s.writeStream.format("parquet").option("path", str(env.work / "o2")).start(str(env.work / "o2"))
    ),
    "write-stream-unknown-format": lambda env, s, b: (
        s.writeStream.format("nope").option("checkpointLocation", str(env.work / "c1")).start()
    ),
    "write-stream-file-complete": lambda env, s, b: (
        s.writeStream.format("parquet")
        .outputMode("complete")
        .option("checkpointLocation", str(env.work / "c2"))
        .start(str(env.work / "o3"))
    ),
    "write-stream-file-update": lambda env, s, b: (
        s.writeStream.format("parquet")
        .outputMode("update")
        .option("checkpointLocation", str(env.work / "c3"))
        .start(str(env.work / "o4"))
    ),
    "write-stream-foreach-batch-partitioned": lambda env, s, b: (
        s.writeStream.partitionBy("value").foreachBatch(lambda df, i: None).start()
    ),
    "write-stream-foreach-partitioned": lambda env, s, b: (
        s.writeStream.partitionBy("value").foreach(lambda row: None).start()
    ),
    "write-stream-foreach-batch-continuous": lambda env, s, b: (
        s.writeStream.trigger(continuous="1 second").foreachBatch(lambda df, i: None).start()
    ),
    "write-stream-foreach-batch-complete": lambda env, s, b: (
        s.writeStream.outputMode("complete").foreachBatch(lambda df, i: None).start()
    ),
    "write-stream-memory-partitioned": lambda env, s, b: (
        s.writeStream.partitionBy("value").format("memory").queryName("parts").start()
    ),
    "write-stream-memory-partitioned-no-name": lambda env, s, b: (
        s.writeStream.partitionBy("value").format("memory").start()
    ),
    "write-stream-foreach-batch-partitioned-continuous": lambda env, s, b: (
        s.writeStream.partitionBy("value").trigger(continuous="1 second").foreachBatch(lambda df, i: None).start()
    ),
    "write-stream-to-table-complete-no-checkpoint": lambda env, s, b: s.writeStream.outputMode("complete").toTable(
        "target"
    ),
    "write-stream-to-table-no-checkpoint": lambda env, s, b: s.writeStream.toTable("target"),
    "write-stream-to-table-complete": lambda env, s, b: (
        s.writeStream.outputMode("complete").option("checkpointLocation", str(env.work / "c4")).toTable("target")
    ),
}


def call(fn):
    def run(env) -> dict:
        views(env)
        env.spark.sql("CREATE TABLE IF NOT EXISTS target (value BIGINT) USING parquet")
        try:
            fn(env, env.spark.table("s"), env.spark.table("b"))
            return {"result": "ok"}
        except Exception as exc:
            return {"result": error_of(exc, str(env.work))}

    return run


for name, fn in CALLS.items():
    CASES[f"call-{name}"] = call(fn)

if __name__ == "__main__":
    main("refusals", CASES)
