# SPDX-License-Identifier: Apache-2.0
"""Oracle for Delta ``VACUUM ... USING INVENTORY`` (D3).

Writes ``VACUUM-INVENTORY.json`` with Spark 4.2.0 + delta-spark 4.4.1. Every case runs on its own
path table: one live data file, one file a DELETE removed, and stray files. It records the
statement, the error or the result rows, the files the run removed, and the START/END metrics.
``{base}`` is the table root as Hadoop qualifies it (``file:/...``), ``{path}`` the same without
the scheme.

Run it inside the Spark image, from the repo root:

    OUT=$(mktemp -d)
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:/out" \
        -v /etc/passwd:/etc/passwd:ro -v /etc/group:/etc/group:ro \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 \
        --packages io.delta:delta-spark_2.13:4.4.1 --conf spark.jars.ivy=/tmp/ivy \
        --conf spark.sql.warehouse.dir=/tmp/wh /scripts/gen_delta_vacuum_inventory_goldens.py /out

then copy ``$OUT/VACUUM-INVENTORY.json`` to ``tests/fixtures/delta-4.4.1/``. Each finished case is saved in
``$OUT/done``, so a stopped run continues where it was.
"""

import json
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession

from gen_delta_fixtures import FORMAT_VERSION, log_actions, oracle_error, session

STRAYS = [
    "stray.parquet",
    "a b.parquet",
    "p%20q.parquet",
    "sub/f.parquet",
    "sub/_hidden/f.parquet",
    "sub/.dot",
    "_top/f.parquet",
    ".top",
    "_delta_index/f",
    "_change_data/f",
    "metadata/f",
    "part=1/f",
    "_part=1/f",
]


def row(path: str, length: str = "7L", is_dir: str = "false", time: str = "0L") -> str:
    # A literal is not nullable, which the schema check refuses; `nullif(x, null)` is x, nullable.
    values = {"path": f"'{path}'", "length": length, "isDir": is_dir, "modificationTime": time}
    return "SELECT " + ", ".join(f"nullif({v}, null) {name}" for name, v in values.items())


def rows(*paths: str) -> str:
    return " UNION ALL ".join(row(p) for p in paths)


B = "{base}/"
S = B + "stray.parquet"
ONE = row(S)
ALL = "SELECT path, length, isDir, modificationTime FROM {all}"

# name -> (inventory query, tail of the statement, table properties, session configuration)
CASES: dict[str, tuple] = {
    "all": (ALL,),
    "all_dry_run": (ALL, "DRY RUN"),
    "all_iceberg_like_names": (rows(B + "metadata", B + "metadata/f"),),
    "one": (ONE,),
    "empty": (ONE + " WHERE false",),
    "extra_column": (f"SELECT 1 x, *, 2 y FROM ({ONE})",),
    "column_order": (f"SELECT length, path, isDir, modificationTime FROM ({ONE})",),
    "column_case": (f"SELECT path AS PATH, length, isDir, modificationTime FROM ({ONE})",),
    "column_missing": (f"SELECT path, length, isDir FROM ({ONE})",),
    "column_twice": (f"SELECT *, path FROM ({ONE})",),
    "length_int": (row(S, length="7"),),
    "time_timestamp": (row(S, time="timestamp'1970-01-01'"),),
    "not_null": (f"SELECT '{S}' path, 7L length, false isDir, 0L modificationTime",),
    "one_not_null": (f"SELECT path, length, false isDir, modificationTime FROM ({ONE})",),
    "null_path": (ONE + " UNION ALL SELECT cast(null AS string), 7L, false, 0L",),
    "null_length": (row(S, length="cast(null AS bigint)"),),
    "null_is_dir": (row(S, is_dir="cast(null AS boolean)"),),
    "null_time": (row(S, time="cast(null AS bigint)"),),
    "null_outside_root": (row("s3://x/y", "cast(null AS bigint)", "cast(null AS boolean)", "cast(null AS bigint)"),),
    "null_hidden": (row(B + "_top/f.parquet", length="cast(null AS bigint)"),),
    "live_double_slash": (
        "SELECT replace(path, '/part=', '//part=') path, length, isDir, modificationTime FROM {live}",
    ),
    "negative_length": (row(S, length="-5L"),),
    "negative_and_positive_length": (row(S, length="-5L") + " UNION ALL " + row(B + "a b.parquet"),),
    "length_overflow": (row(S, length="9223372036854775807L") + " UNION ALL " + row(B + "a b.parquet"),),
    "negative_time": (row(S, time="-1L"),),
    "future_time": (row(S, time="9223372036854775807L"),),
    "duplicate_newest_wins": (row(S) + " UNION ALL " + row(S, time="9223372036854775807L"),),
    "duplicate_same_time": (row(S) + " UNION ALL " + row(S),),
    "no_scheme": (rows("{path}/stray.parquet"),),
    "triple_slash_scheme": (rows("file://{path}/stray.parquet"),),
    "relative": (rows("stray.parquet"),),
    "root_itself": (rows("{base}", B) + " UNION ALL " + ONE,),
    "double_slash": (rows(B + "/stray.parquet"),),
    "inner_double_slash": (rows(B + "sub//f.parquet"),),
    "dot_segment": (rows(B + "./stray.parquet", B + "sub/./f.parquet"),),
    "parent_segment": (rows(B + "sub/../stray.parquet"),),
    "outside_by_parent": (rows(B + "sub/../../outside.txt"),),
    "encoded_space": (rows(B + "a%20b.parquet"),),
    "plain_space": (rows(B + "a b.parquet"),),
    "percent_name": (rows(B + "p%20q.parquet"),),
    "percent_name_encoded": (rows(B + "p%2520q.parquet"),),
    "missing_file": (rows(B + "nothing.parquet"),),
    "directory_flag": (row(B + "sub", is_dir="true") + " UNION ALL " + rows(B + "sub/f.parquet"),),
    "directory_not_empty": (row(B + "sub", is_dir="true"),),
    "directory_trailing_slash": (row(B + "sub/", is_dir="true"),),
    "directory_as_file": (row(B + "sub"),),
    "file_as_directory": (row(S, is_dir="true"),),
    "live_file": ("SELECT path, length, isDir, modificationTime FROM {live}",),
    "bad_schema_short_retention": (
        "SELECT 1 x",
        "RETAIN 0 HOURS",
        {},
        {"spark.databricks.delta.retentionDurationCheck.enabled": "true"},
    ),
    "lite_conf": (ALL, "", {}, {"spark.databricks.delta.vacuum.lite.enabled": "true"}),
    "lite_keyword": (ONE, "LITE"),
    "logging": (ALL, "", {}, {"spark.databricks.delta.vacuum.logging.enabled": "true"}),
}


def tree(path: str) -> set[str]:
    found = set()
    for d, dirs, files in os.walk(path):
        for f in dirs + files:
            rel = os.path.relpath(os.path.join(d, f), path)
            if not rel.startswith("_delta_log") and not rel.endswith(".crc"):
                found.add(rel + "/" if f in dirs else rel)
    return found


def run(spark: SparkSession, root: str, name: str, case: tuple) -> dict:
    query: str = case[0]
    tail: str = case[1] if len(case) > 1 else ""
    conf: dict[str, str] = case[3] if len(case) > 3 else {}
    path = os.path.join(root, name, "t")
    shutil.rmtree(os.path.dirname(path), ignore_errors=True)
    spark.sql(
        f"CREATE TABLE delta.`{path}` (id INT, part INT) USING delta PARTITIONED BY (part) "
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')"
    )
    spark.sql(f"INSERT INTO delta.`{path}` VALUES (1, 5)")
    spark.sql(f"INSERT INTO delta.`{path}` VALUES (2, 6)")
    spark.sql(f"DELETE FROM delta.`{path}` WHERE id = 2")
    with open(os.path.join(root, name, "outside.txt"), "w") as f:
        f.write("outside")
    data = {f for f in tree(path) if not f.endswith("/")}
    for s in STRAYS:
        os.makedirs(os.path.dirname(os.path.join(path, s)), exist_ok=True)
        with open(os.path.join(path, s), "w") as f:
            f.write("strays!")
    base = f"file:{path}"
    spark.createDataFrame(
        [(f"{base}/{p.rstrip('/')}", 0 if p.endswith("/") else 7, p.endswith("/"), 0) for p in sorted(tree(path))],
        "path string, length bigint, isDir boolean, modificationTime bigint",
    ).createOrReplaceTempView("inv_all")
    spark.createDataFrame(
        [(f"{base}/{p}", 7, False, 0) for p in sorted(data)],
        "path string, length bigint, isDir boolean, modificationTime bigint",
    ).createOrReplaceTempView("inv_live")
    tail = "RETAIN 0 HOURS" if not tail else f"RETAIN 0 HOURS {tail}" if "RETAIN" not in tail else tail
    text = query.replace("{base}", base).replace("{path}", path).replace("{all}", "inv_all")
    text = text.replace("{live}", "inv_live")
    settings = {"spark.databricks.delta.retentionDurationCheck.enabled": "false", **conf}
    for k, v in settings.items():
        spark.conf.set(k, v)
    before, versions = tree(path), len(log_actions(path))
    record: dict = {"inventory": query, "statement": f"VACUUM <table> USING INVENTORY (<inventory>) {tail}"}
    if conf:
        record["conf"] = conf

    def elide(v: str) -> str:
        for f in data:
            v = v.replace(f, f.split("/")[0] + ("/<live>" if f.startswith("part=5") else "/<deleted>"))
        return v.replace(path, "{path}")

    try:
        df = spark.sql(f"VACUUM delta.`{path}` USING INVENTORY ({text}) {tail}")
        record["schema"] = [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]
        record["rows"] = sorted(elide(str(r[0])) for r in df.collect())
    except Exception as e:
        record["error"] = oracle_error(e, path)
    for k in settings:
        spark.conf.unset(k)
    record["removed"] = sorted(elide(f) for f in before - tree(path))
    record["outside_left"] = os.path.exists(os.path.join(root, name, "outside.txt"))
    commits = log_actions(path)[versions:]
    infos = [a["commitInfo"] for c in commits for a in c["actions"] if "commitInfo" in a]
    record["commits"] = [{k: i.get(k) for k in ("operation", "operationParameters", "operationMetrics")} for i in infos]
    info = os.path.join(path, "_delta_log", "_last_vacuum_info")
    if os.path.exists(info):
        with open(info) as f:
            record["last_vacuum_info"] = json.load(f)
    return record


def main(out: str) -> None:
    spark = session()
    spark.sparkContext.setLogLevel("ERROR")
    done = os.path.join(out, "done")
    os.makedirs(done, exist_ok=True)
    cases = {}
    # A fresh root: `run` removes each case's directory, so no two runs may share one.
    root = tempfile.mkdtemp(prefix="inv-")
    for name, case in CASES.items():
        saved = os.path.join(done, f"{name}.json")
        if not os.path.exists(saved):
            record = run(spark, root, name, case)
            # Renamed into place: a stopped run must not leave a part of a saved case.
            with open(f"{saved}.tmp", "w") as f:
                json.dump(record, f)
            os.replace(f"{saved}.tmp", saved)
        with open(saved) as f:
            cases[name] = json.load(f)
    golden = os.path.join(out, "VACUUM-INVENTORY.json")
    with open(f"{golden}.tmp", "w") as f:
        json.dump({"format_version": FORMAT_VERSION, "cases": cases}, f, indent=1, sort_keys=True)
        f.write("\n")
    os.replace(f"{golden}.tmp", golden)


if __name__ == "__main__":
    main(sys.argv[1])
