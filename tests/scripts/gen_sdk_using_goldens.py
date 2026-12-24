#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Goldens for SQL `USING <third-party provider>`, from Spark 4.2.0 with a PySpark data source (SDK-USING).

On the host the script starts one throw-away `docker run --rm` of apache/spark:4.2.0, installs pyarrow in it (the
image has none, and Python data sources need it) and runs itself inside with `spark-submit`. Usage (repo root):

    python3 tests/scripts/gen_sdk_using_goldens.py

Output: tests/fixtures/spark-4.2.0/sdk-using.json. The provider `krange` has the schema `id bigint, opts string`: `n`
rows (default 2), `opts` the options the reader was given, as sorted JSON. Its writer records each commit. Each case is
a list of steps run over an empty catalog (one session for all cases, cleaned between them); a step holds
`rows`/`schema`, or `error` (class, condition, SQLSTATE, message), and `writes` when it committed any. `<tmp>` stands
for the case's temporary directory.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

IMAGE = "apache/spark:4.2.0"
OUT = Path("tests/fixtures/spark-4.2.0/sdk-using.json")

V = "CREATE TEMPORARY VIEW v"
T = "CREATE TABLE t"
CASES: dict[str, list[str]] = {
    "view_infer": [f"{V} USING krange OPTIONS (n '2', Extra 'x')", "SELECT * FROM v", "INSERT INTO v VALUES (1, 'a')"],
    "view_columns_match": [f"{V} (id BIGINT, opts STRING) USING krange", "SELECT * FROM v"],
    "view_columns_other_case": [f"{V} (ID BIGINT, Opts STRING) USING krange", "SELECT * FROM v"],
    "view_columns_other_type": [f"{V} (id INT, opts STRING) USING krange", "SELECT * FROM v"],
    "view_columns_other_name": [f"{V} (a BIGINT, b STRING) USING krange", "SELECT * FROM v"],
    "view_columns_fewer": [f"{V} (id BIGINT) USING krange", "SELECT * FROM v"],
    "view_provider_upper_case": [f"{V} USING KRANGE", "SELECT id FROM v"],
    "table_infer": [
        f"{T} USING krange OPTIONS (n '2', Extra 'x')",
        "SELECT * FROM t",
        "DESCRIBE TABLE t",
        "DESCRIBE TABLE EXTENDED t",
        "SHOW CREATE TABLE t",
        "SHOW TABLES",
        f"{T} USING krange",
        "CREATE TABLE IF NOT EXISTS t USING krange",
        "REFRESH TABLE t",
        "DROP TABLE t",
        "SELECT * FROM t",
    ],
    "table_columns_match": [f"{T} (id BIGINT, opts STRING) USING krange", "SELECT * FROM t"],
    "table_columns_other_type": [f"{T} (id INT, opts STRING) USING krange", "SELECT * FROM t"],
    "table_columns_other_name": [f"{T} (a BIGINT, b STRING) USING krange", "SELECT * FROM t"],
    "table_columns_fewer": [f"{T} (id BIGINT) USING krange", "SELECT * FROM t"],
    "table_password_option": [
        f"{T} USING krange OPTIONS (password 'hunter2', url 'http://u:pw@h/x')",
        "DESCRIBE TABLE EXTENDED t",
        "SHOW CREATE TABLE t",
        "SELECT * FROM t",
    ],
    "table_path_option": [f"{T} USING krange OPTIONS (path '<tmp>/p')", "SELECT * FROM t", "DESCRIBE TABLE EXTENDED t"],
    "table_location": [f"{T} USING krange LOCATION '<tmp>/loc'", "SELECT * FROM t", "DESCRIBE TABLE EXTENDED t"],
    "insert": [
        f"{T} USING krange",
        "INSERT INTO t VALUES (1, 'a')",
        "INSERT INTO t (opts, id) VALUES ('b', 2)",
        "INSERT INTO t BY NAME SELECT 'c' AS opts, 3 AS id",
        "INSERT INTO t VALUES (CAST(4 AS INT), 5)",
        "INSERT INTO t (id) VALUES (6)",
        "INSERT INTO t VALUES (7)",
        "INSERT INTO t VALUES ('x', 'a')",
        "INSERT OVERWRITE t VALUES (8, 'o')",
        "INSERT INTO t PARTITION (id = 1) VALUES ('p')",
        "INSERT INTO t REPLACE WHERE id = 1 VALUES (1, 'r')",
    ],
    "unknown_provider_view": [f"{V} USING nosuchsource"],
    "unknown_provider_table": [f"{T} USING nosuchsource"],
    "unknown_dotted_provider": [f"{T} USING no.such.Source"],
    "unsupported": [
        f"{T} USING krange",
        "CREATE TABLE c USING krange AS SELECT 1L AS id, 'a' AS opts",
        "REPLACE TABLE t USING krange",
        "CREATE OR REPLACE TABLE t USING krange",
        "REPLACE TABLE t USING krange AS SELECT 1L AS id, 'a' AS opts",
        "CREATE TABLE l LIKE t",
        "ALTER TABLE t ADD COLUMNS (z INT)",
        "ALTER TABLE t SET TBLPROPERTIES (k = 'v')",
        "COMMENT ON TABLE t IS 'c'",
        "MSCK REPAIR TABLE t",
        "ANALYZE TABLE t COMPUTE STATISTICS",
        "TRUNCATE TABLE t",
        "SHOW PARTITIONS t",
        "UPDATE t SET id = 1",
        "DELETE FROM t WHERE id = 1",
        "SELECT * FROM t VERSION AS OF 1",
    ],
    "partitioned_by": [f"{T} (id BIGINT, opts STRING) USING krange PARTITIONED BY (opts)", "SELECT * FROM t"],
    "clustered_by": [f"{T} (id BIGINT, opts STRING) USING krange CLUSTERED BY (id) INTO 2 BUCKETS"],
    "default_source_conf": ["SET spark.sql.sources.default=krange", f"{T} (id BIGINT, opts STRING)", "SELECT * FROM t"],
    "builtin_name_clash": [f"{T} (id BIGINT) USING parquet", "SELECT * FROM t"],
}


def error_of(e: BaseException) -> dict[str, object]:
    out: dict[str, object] = {"class": type(e).__name__}
    for key, name in (("condition", "getCondition"), ("sqlstate", "getSqlState")):
        get = getattr(e, name, None)
        if get is not None and (value := get()) is not None:
            out[key] = value
    out["message"] = str(e).split("\n")[0]
    if (java := getattr(e, "java_exception", None)) is not None:
        out["class"] = java.getClass().getName()
        out["message"] = "\n".join(str(java.getMessage()).split("\n")[:30])
    return out


def inside() -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql.datasource import DataSource, DataSourceReader, DataSourceWriter, WriterCommitMessage

    class Msg(WriterCommitMessage):
        def __init__(self, rows):
            self.rows = rows

    class Reader(DataSourceReader):
        def __init__(self, options):
            self.options = dict(options)

        def read(self, partition):
            seen = json.dumps(self.options, sort_keys=True)
            for i in range(int(self.options.get("n", "2"))):
                yield (i, seen)

    class Writer(DataSourceWriter):
        def __init__(self, options, schema, overwrite):
            self.options, self.schema, self.overwrite = dict(options), schema, overwrite

        def write(self, iterator):
            return Msg([list(row) for row in iterator])

        def commit(self, messages):
            record = {
                "overwrite": self.overwrite,
                "schema": self.schema.simpleString(),
                "options": self.options,
                "rows": [row for m in messages if m for row in m.rows],
            }
            with open(os.environ["SINK"], "a") as f:
                f.write(json.dumps(record) + "\n")

    class KRange(DataSource):
        @classmethod
        def name(cls):
            return "krange"

        def schema(self):
            return "id bigint, opts string"

        def reader(self, schema):
            return Reader(self.options)

        def writer(self, schema, overwrite):
            return Writer(self.options, schema, overwrite)

    root = tempfile.mkdtemp()
    sink = f"{root}/sink.jsonl"
    os.environ["SINK"] = sink
    base = (
        SparkSession.builder.config("spark.sql.warehouse.dir", f"{root}/wh")
        .config("spark.executorEnv.SINK", sink)
        .getOrCreate()
    )
    base.sparkContext.setLogLevel("OFF")

    base.dataSource.register(KRange)

    def session(case: str):
        s = base
        s.conf.unset("spark.sql.sources.default")
        for table in s.sql("SHOW TABLES").collect():
            s.sql(f"DROP {'VIEW' if table.isTemporary else 'TABLE'} {table.tableName}")
        shutil.rmtree(f"{root}/wh", ignore_errors=True)
        tmp = f"{root}/{case}"
        os.makedirs(tmp, exist_ok=True)
        return s, tmp

    def clean(value: str, tmp: str) -> str:
        return value.replace(tmp, "<tmp>").replace(root, "<root>")

    def step(tmp: str, label: str, run) -> dict[str, object]:
        open(sink, "w").close()
        out: dict[str, object] = {"step": label}
        try:
            df = run()
            rows = [list(r) for r in df.collect()]
            if df.schema.fields:
                out["schema"] = df.schema.simpleString()
                out["rows"] = sorted(rows, key=repr)
        except Exception as e:  # the error is the golden
            out["error"] = error_of(e)
        with open(sink) as f:
            if writes := [json.loads(line) for line in f]:
                out["writes"] = writes
        return json.loads(clean(json.dumps(out, default=str), tmp))

    cases = {}
    for name, statements in CASES.items():
        s, tmp = session(name)
        cases[name] = [
            step(tmp, sql, lambda sql=sql, s=s, tmp=tmp: s.sql(sql.replace("<tmp>", tmp))) for sql in statements
        ]

    # DataFrame calls on the same provider.
    s, tmp = session("dataframe")
    source = s.createDataFrame([(1, "a")], "id bigint, opts string")

    def done(action):
        def run():
            action()
            return s.createDataFrame([], "struct<>")

        return run

    cases["dataframe"] = [
        step(tmp, label, run)
        for label, run in [
            ("load(b)", lambda: s.read.format("krange").load(f"{tmp}/b")),
            ("option(path,a).load()", lambda: s.read.format("krange").option("path", f"{tmp}/a").load()),
            ("option(path,a).load(b)", lambda: s.read.format("krange").option("path", f"{tmp}/a").load(f"{tmp}/b")),
            ("save(p) append", done(lambda: source.write.format("krange").mode("append").save(f"{tmp}/p"))),
            ("saveAsTable(s)", done(lambda: source.write.format("krange").saveAsTable("s"))),
            ("writeTo(w).create()", done(lambda: source.writeTo("w").using("krange").create())),
            ("catalog.createTable(k)", lambda: s.catalog.createTable("k", source="krange")),
            ("sql CREATE TABLE t", lambda: s.sql(f"{T} USING krange")),
            ("insertInto(t)", done(lambda: source.write.insertInto("t"))),
            ("writeTo(t).append()", done(lambda: source.writeTo("t").append())),
        ]
    ]

    for builtin in ("parquet", "delta"):

        class Clash(KRange):
            @classmethod
            def name(cls, _n=builtin):
                return _n

        s, tmp = session(f"register_{builtin}")
        cases[f"register_{builtin}"] = [
            step(tmp, f"register {builtin}", done(lambda s=s, c=Clash: s.dataSource.register(c))),
            step(tmp, f"format({builtin}).load()", lambda s=s, b=builtin: s.read.format(b).load()),
        ]

    print("GOLDEN:" + json.dumps({"format_version": 1, "spark_version": base.version, "cases": cases}))
    base.stop()
    shutil.rmtree(root, ignore_errors=True)


def host() -> None:
    script = Path(__file__).resolve()
    command = (
        "pip install -q --target /tmp/deps pyarrow >&2 && "
        "PYTHONPATH=/tmp/deps:$PYTHONPATH SPARK_HOME=/opt/spark "
        "/opt/spark/bin/spark-submit --conf spark.executorEnv.PYTHONPATH=/tmp/deps /gen.py --inside"
    )
    done = subprocess.run(
        ["docker", "run", "--rm", "-v", f"{script}:/gen.py:ro", IMAGE, "bash", "-c", command],
        capture_output=True,
        text=True,
        check=False,
    )
    lines = [line for line in done.stdout.splitlines() if line.startswith("GOLDEN:")]
    if done.returncode != 0 or not lines:
        sys.exit(f"spark-submit failed ({done.returncode}):\n{done.stdout[-3000:]}{done.stderr}")
    OUT.write_text(json.dumps(json.loads(lines[0][len("GOLDEN:") :]), indent=1) + "\n")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    inside() if "--inside" in sys.argv else host()
