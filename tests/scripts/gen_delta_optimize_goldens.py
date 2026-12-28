# SPDX-License-Identifier: Apache-2.0
"""Oracle for Delta ``OPTIMIZE``, ``ZORDER BY``, ``REORG ... PURGE`` and liquid clustering (D3).

Writes ``OPTIMIZE.json`` with Spark 4.2.0 + delta-spark 4.4.1. Each case runs its statements in
order on a catalog table of its own and records per statement the oracle's error or its result
rows, the commits it wrote (``log_actions``), the size and the rows in file order of every data
file those commits added, and the table's rows as read back.

A ``race`` case pins what OPTIMIZE does when another writer commits first. The winner's statement
runs on a copy of the table; its data files are put in place, OPTIMIZE starts in a thread, and as
soon as OPTIMIZE opens an output file (so its snapshot is fixed) the winner's commit file is linked
into the log. ``raced`` is true when OPTIMIZE had not committed by then; the generator fails
otherwise.

Run it inside the Spark image, from the repo root:

    OUT=$(mktemp -d)
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:/out" \
        -v /etc/passwd:/etc/passwd:ro -v /etc/group:/etc/group:ro \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 \
        --packages io.delta:delta-spark_2.13:4.4.1 --conf spark.jars.ivy=/tmp/ivy \
        --conf spark.sql.warehouse.dir=/tmp/wh /scripts/gen_delta_optimize_goldens.py /out

then copy ``$OUT/OPTIMIZE.json`` to ``tests/fixtures/delta-4.4.1/``. Each finished case is saved in
``$OUT/done``, so a stopped run continues where it was. A second argument, ``cases`` or ``races``,
runs that half only (two containers can share ``$OUT``); a last run without it writes the file.
"""

import json
import os
import shutil
import sys
import threading
import time
from collections.abc import Callable
from urllib.parse import unquote

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession

from gen_delta_fixtures import FORMAT_VERSION, log_actions, oracle_error, session, typed

DV = "'delta.enableDeletionVectors' = 'true'"
NO_DV = "'delta.enableDeletionVectors' = 'false'"
SMALL = "SET spark.databricks.delta.optimize.maxFileSize = "
RESET = "RESET spark.databricks.delta.optimize.maxFileSize"


def log_of(path: str) -> list[dict]:
    return log_actions(path) if os.path.isdir(os.path.join(path, "_delta_log")) else []


def added_files(spark: SparkSession, path: str, commits: list[dict]) -> dict:
    """Size and rows, in file order, of each data file the commits added."""
    files = {}
    for commit in commits:
        for action in commit["actions"]:
            if "add" in action:
                name = action["add"]["path"]
                full = os.path.join(path, unquote(name))
                rows = spark.read.parquet(full).collect()
                files[name] = {"size": os.path.getsize(full), "rows": [[typed(v) for v in r] for r in rows]}
    return files


def rows_of(spark: SparkSession, path: str) -> list:
    rows = spark.read.format("delta").load(path).collect()
    return sorted(([typed(v) for v in r] for r in rows), key=lambda r: json.dumps(r, default=str))


def result(rows: list, path: str) -> list:
    return json.loads(json.dumps([typed(r) for r in rows], default=str).replace(path, "<path>"))


def run_step(spark: SparkSession, path: str, sql: str) -> dict:
    before = len(log_of(path))
    entry: dict = {"sql": sql.replace(path, "<path>"), "error": None}
    try:
        rows = spark.sql(sql).collect()
        if sql.split()[0] in ("OPTIMIZE", "REORG", "DESCRIBE"):
            entry["result"] = result(rows, path)
    except Exception as e:  # the oracle's error is the record
        entry["error"] = oracle_error(e, path)
    commits = log_of(path)[before:]
    if commits:
        entry["commits"] = commits
        entry["files"] = added_files(spark, path, commits)
        entry["rows"] = rows_of(spark, path)
    return entry


def data_files(path: str) -> set[str]:
    return {
        os.path.relpath(os.path.join(d, f), path)
        for d, _, names in os.walk(path)
        if "_delta_log" not in d
        for f in names
        if not f.startswith(".")
    }


def race(spark: SparkSession, root: str, name: str, setup: list[str], winner: str, optimize: str) -> dict:
    path, copy = os.path.join(root, name), os.path.join(root, name + "_winner")
    for old in (path, copy):
        shutil.rmtree(old, ignore_errors=True)
    for sql in setup:
        spark.sql(sql.format(P=f"delta.`{path}`")).collect()
    shutil.copytree(path, copy)
    base = len(log_of(path)) - 1
    spark.sql(winner.format(P=f"delta.`{copy}`")).collect()
    won = log_of(copy)[base + 1 :]
    if len(won) != 1:
        raise RuntimeError(f"{name}: the winner wrote {len(won)} commits")
    for f in data_files(copy) - data_files(path):
        os.makedirs(os.path.dirname(os.path.join(path, f)), exist_ok=True)
        shutil.copy(os.path.join(copy, f), os.path.join(path, f))
    commit = f"_delta_log/{base + 1:020d}.json"
    seen, box = data_files(path), {}

    def loser() -> None:
        try:
            box["result"] = result(spark.sql(optimize.format(P=f"delta.`{path}`")).collect(), path)
        except Exception as e:
            box["error"] = oracle_error(e, path)

    t = threading.Thread(target=loser)
    t.start()
    while t.is_alive() and not data_files(path) - seen:
        time.sleep(0.0005)
    # A hard link fails when OPTIMIZE has already written this version, so a lost race is loud.
    os.link(os.path.join(copy, commit), os.path.join(path, commit))
    t.join()
    commits = log_of(path)[base + 1 :]
    return {
        "case": name,
        "setup": [s.format(P="delta.`<path>`") for s in setup],
        "winner": winner.format(P="delta.`<path>`"),
        "optimize": optimize.format(P="delta.`<path>`"),
        "raced": True,
        "base_version": base,
        "result": box.get("result"),
        "error": box.get("error"),
        "commits": commits,
        "rows": rows_of(spark, path),
    }


def grid(n: int) -> str:
    return f"SELECT CAST(a.id AS INT) AS x, CAST(b.id AS INT) AS y FROM range({n}) a CROSS JOIN range({n}) b"


def saved(out: str, kind: str, name: str, make: Callable[[], dict]) -> dict:
    """The case's record from ``<out>/done``, made and saved there when it is missing."""
    file = os.path.join(out, "done", f"{kind}-{name}.json")
    if not os.path.exists(file):
        record = make()
        with open(file + ".tmp", "w") as f:
            json.dump(record, f, default=str)
        os.rename(file + ".tmp", file)
        print("done", kind, name, flush=True)
    with open(file) as f:
        return json.load(f)


def optimize_cases(spark: SparkSession, root: str) -> list[dict]:
    cases: list[dict] = []

    def case(name: str, *steps: str) -> None:
        t, path = f"o{len(cases) + 1}", os.path.join(root, f"o{len(cases) + 1}")

        def make() -> dict:
            shutil.rmtree(path, ignore_errors=True)
            done = [run_step(spark, path, s.replace("{T}", t).replace("{PATH}", path)) for s in steps]
            spark.sql(RESET)
            return {"case": name, "table": t, "steps": done}

        cases.append(saved(os.path.dirname(root), "case", name, make))

    def mk(cols: str = "id BIGINT, v STRING", extra: str = "", props: str = NO_DV) -> str:
        return f"CREATE TABLE {{T}} ({cols}) USING delta {extra} TBLPROPERTIES ({props}) LOCATION '{{PATH}}'"

    three = [f"INSERT INTO {{T}} VALUES ({i}, 'v{i}')" for i in (1, 2, 3)]
    parts = [f"INSERT INTO {{T}} VALUES ({i}, '{p}')" for i, p in ((1, "a"), (2, "a"), (3, "b"), (4, "b"), (5, "c"))]
    by_v = "PARTITIONED BY (v)"

    # Bin packing.
    case("empty_table", mk(), "OPTIMIZE {T}")
    case("one_file", mk(), three[0], "OPTIMIZE {T}")
    case("three_files_then_again", mk(), *three, "OPTIMIZE {T}", "OPTIMIZE {T}", "DESCRIBE DETAIL {T}")
    case("max_file_size_splits_bins", mk(), *three, SMALL + "1500", "OPTIMIZE {T}")
    case("max_file_size_tiny", mk(), *three, SMALL + "1", "OPTIMIZE {T}")
    case("max_file_size_zero", mk(), *three, SMALL + "0", "OPTIMIZE {T}")
    case(
        "min_file_size_excludes_all",
        mk(),
        *three,
        "SET spark.databricks.delta.optimize.minFileSize = 1",
        "OPTIMIZE {T}",
        "RESET spark.databricks.delta.optimize.minFileSize",
    )
    case(
        "batch_size_commits_in_batches",
        mk(extra=by_v),
        *parts,
        "SET spark.databricks.delta.optimize.batchSize = 1",
        "OPTIMIZE {T}",
        "RESET spark.databricks.delta.optimize.batchSize",
    )
    case(
        "target_file_size_property",
        mk(props=NO_DV + ", 'delta.targetFileSize' = '1500'"),
        *three,
        "OPTIMIZE {T}",
    )
    case("partitioned", mk(extra=by_v), *parts, "OPTIMIZE {T}")
    case(
        "partition_null_and_special",
        mk(extra=by_v),
        "INSERT INTO {T} VALUES (1, NULL)",
        "INSERT INTO {T} VALUES (2, NULL)",
        "INSERT INTO {T} VALUES (3, 'a b/c')",
        "INSERT INTO {T} VALUES (4, 'a b/c')",
        "OPTIMIZE {T}",
    )
    case(
        "where_partition",
        mk(extra=by_v),
        *parts,
        "OPTIMIZE {T} WHERE v = 'a'",
        "OPTIMIZE {T} WHERE v = 'zzz'",
        "OPTIMIZE {T} WHERE id = 3",
        "OPTIMIZE {T} WHERE v = 'b' AND id = 3",
        "OPTIMIZE {T} WHERE nosuch = 3",
        "OPTIMIZE {T} WHERE v IN ('b', 'c') OR v IS NULL",
    )
    case("where_unpartitioned", mk(), *three, "OPTIMIZE {T} WHERE id = 1", "OPTIMIZE {T} WHERE true")
    case(
        "deletion_vectors",
        mk(props=DV),
        "INSERT INTO {T} SELECT id, 'a' FROM range(0, 40)",
        "INSERT INTO {T} SELECT id, 'b' FROM range(40, 80)",
        "DELETE FROM {T} WHERE id = 1",
        "DELETE FROM {T} WHERE id BETWEEN 40 AND 50",
        "OPTIMIZE {T}",
    )
    case(
        "deletion_vector_single_file",
        mk(props=DV),
        "INSERT INTO {T} SELECT id, 'a' FROM range(0, 40)",
        "DELETE FROM {T} WHERE id = 1",
        "OPTIMIZE {T}",
        "DELETE FROM {T} WHERE id < 10",
        "OPTIMIZE {T}",
    )
    case(
        "reorg_purge",
        mk(props=DV),
        "INSERT INTO {T} SELECT id, 'a' FROM range(0, 40)",
        "INSERT INTO {T} SELECT id, 'b' FROM range(40, 80)",
        "DELETE FROM {T} WHERE id = 1",
        "REORG TABLE {T} APPLY (PURGE)",
        "REORG TABLE {T} APPLY (PURGE)",
        "REORG TABLE {T} WHERE id = 1 APPLY (PURGE)",
        "REORG TABLE {T}",
    )
    case(
        "column_mapping",
        mk(props=NO_DV + ", 'delta.columnMapping.mode' = 'name'"),
        *three,
        "ALTER TABLE {T} RENAME COLUMN v TO w",
        "OPTIMIZE {T}",
        "ALTER TABLE {T} DROP COLUMN w",
        "REORG TABLE {T} APPLY (PURGE)",
    )
    case(
        "schema_evolved",
        mk(),
        *three[:2],
        "ALTER TABLE {T} ADD COLUMN z INT",
        "INSERT INTO {T} VALUES (3, 'v3', 9)",
        "OPTIMIZE {T}",
    )
    case(
        "change_data_feed",
        mk(props=NO_DV + ", 'delta.enableChangeDataFeed' = 'true'"),
        *three,
        "OPTIMIZE {T}",
    )
    case("append_only", mk(props=NO_DV + ", 'delta.appendOnly' = 'true'"), *three, "OPTIMIZE {T}")
    case("row_tracking", mk(props=NO_DV + ", 'delta.enableRowTracking' = 'true'"), *three, "OPTIMIZE {T}")
    case("auto_compact", mk(props=NO_DV + ", 'delta.autoOptimize.autoCompact' = 'true'"), *three)
    case(
        "syntax_forms",
        mk(),
        *three,
        "OPTIMIZE delta.`{PATH}`",
        "OPTIMIZE '{PATH}'",
        "OPTIMIZE TABLE {T}",
        "OPTIMIZE {T} FULL",
        "OPTIMIZE {T} FULL ZORDER BY (id)",
        "OPTIMIZE",
        "OPTIMIZE nosuch_table",
        "OPTIMIZE delta.`/tmp/nosuch`",
        "OPTIMIZE {T} VERSION AS OF 1",
    )
    case(
        "not_delta",
        "CREATE OR REPLACE TEMP VIEW opt_view AS SELECT 1 AS id",
        "OPTIMIZE opt_view",
        "CREATE TABLE opt_parquet (id INT) USING parquet",
        "OPTIMIZE opt_parquet",
    )

    # Z-order. Noise is on by default, so the row order is only pinned with it off.
    noise = "SET spark.databricks.io.skipping.mdc.addNoise = false"
    xy = mk("x INT, y INT")
    case("zorder_one_file", xy, "INSERT INTO {T} " + grid(8), noise, "OPTIMIZE {T} ZORDER BY (x, y)")
    case(
        "zorder_split",
        xy,
        "INSERT INTO {T} " + grid(16),
        "INSERT INTO {T} " + grid(16),
        SMALL + "600",
        "OPTIMIZE {T} ZORDER BY (x, y)",
        "OPTIMIZE {T} ZORDER BY (x, y)",
    )
    case("zorder_single_column", xy, "INSERT INTO {T} " + grid(8), SMALL + "400", "OPTIMIZE {T} ZORDER BY y")
    case(
        "zorder_nulls_and_strings",
        mk(),
        "INSERT INTO {T} VALUES (1, 'b'), (NULL, 'a'), (3, NULL), (NULL, NULL), (-5, 'zz')",
        "OPTIMIZE {T} ZORDER BY (id, v)",
    )
    case(
        "zorder_partitioned",
        mk("id BIGINT, w INT, v STRING", extra=by_v),
        "INSERT INTO {T} VALUES (1, 9, 'a'), (2, 8, 'a'), (3, 7, 'b')",
        "INSERT INTO {T} VALUES (4, 6, 'a'), (5, 5, 'b')",
        "OPTIMIZE {T} WHERE v = 'a' ZORDER BY (w)",
        "OPTIMIZE {T} ZORDER BY (v)",
        "OPTIMIZE {T} ZORDER BY (w, v)",
        "OPTIMIZE {T} ZORDER BY (nosuch)",
        "OPTIMIZE {T} ZORDER BY (w, w)",
        "OPTIMIZE {T} ZORDER BY ()",
    )
    case(
        "zorder_nested_and_unsupported_types",
        mk("s STRUCT<a: INT, b: INT>, arr ARRAY<INT>, m MAP<STRING, INT>, bin BINARY, b BOOLEAN"),
        "INSERT INTO {T} SELECT named_struct('a', 1, 'b', 2), array(1), map('k', 1), X'01', true",
        "INSERT INTO {T} SELECT named_struct('a', 0, 'b', 3), array(2), map('k', 2), X'00', false",
        "OPTIMIZE {T} ZORDER BY (s.a)",
        "OPTIMIZE {T} ZORDER BY (s)",
        "OPTIMIZE {T} ZORDER BY (arr)",
        "OPTIMIZE {T} ZORDER BY (m)",
        "OPTIMIZE {T} ZORDER BY (bin, b)",
    )
    case(
        "zorder_column_without_stats",
        mk(props=NO_DV + ", 'delta.dataSkippingNumIndexedCols' = '1'"),
        *three,
        "OPTIMIZE {T} ZORDER BY (v)",
        "SET spark.databricks.delta.optimize.zorder.checkStatsCollection.enabled = false",
        "OPTIMIZE {T} ZORDER BY (v)",
        "RESET spark.databricks.delta.optimize.zorder.checkStatsCollection.enabled",
    )

    # Liquid clustering.
    cx = mk("x INT, y INT", extra="CLUSTER BY (x, y)")
    case(
        "cluster_create_insert_optimize",
        cx,
        "INSERT INTO {T} " + grid(8),
        "INSERT INTO {T} " + grid(8),
        "OPTIMIZE {T}",
        "OPTIMIZE {T}",
        "INSERT INTO {T} " + grid(4),
        "OPTIMIZE {T}",
        "OPTIMIZE {T} FULL",
        "DESCRIBE DETAIL {T}",
    )
    case(
        "cluster_min_cube_size",
        cx,
        "INSERT INTO {T} " + grid(8),
        "SET spark.databricks.delta.optimize.clustering.mergeStrategy.minCubeSize.threshold = 1",
        "OPTIMIZE {T}",
        "INSERT INTO {T} " + grid(4),
        "OPTIMIZE {T}",
        "OPTIMIZE {T}",
        "OPTIMIZE {T} FULL",
        "RESET spark.databricks.delta.optimize.clustering.mergeStrategy.minCubeSize.threshold",
    )
    case("cluster_split", cx, "INSERT INTO {T} " + grid(16), SMALL + "600", "OPTIMIZE {T}")
    case(
        "cluster_refusals",
        cx,
        "INSERT INTO {T} " + grid(2),
        "OPTIMIZE {T} ZORDER BY (x)",
        "OPTIMIZE {T} WHERE x = 1",
        "ALTER TABLE {T} DROP COLUMN x",
        "ALTER TABLE {T} CLUSTER BY (nosuch)",
        "ALTER TABLE {T} CLUSTER BY (x, x)",
        "ALTER TABLE {T} CLUSTER BY AUTO",
    )
    case(
        "cluster_alter",
        cx,
        "INSERT INTO {T} " + grid(4),
        "OPTIMIZE {T}",
        "ALTER TABLE {T} CLUSTER BY (y)",
        "OPTIMIZE {T}",
        "OPTIMIZE {T} FULL",
        "ALTER TABLE {T} CLUSTER BY NONE",
        "INSERT INTO {T} " + grid(2),
        "OPTIMIZE {T}",
        "OPTIMIZE {T} FULL",
        "DESCRIBE DETAIL {T}",
    )
    case(
        "cluster_alter_unclustered",
        xy,
        "INSERT INTO {T} " + grid(4),
        "ALTER TABLE {T} CLUSTER BY (x)",
        "OPTIMIZE {T}",
        "OPTIMIZE {T} FULL",
    )
    case(
        "cluster_alter_partitioned",
        mk(extra=by_v),
        "ALTER TABLE {T} CLUSTER BY (id)",
    )
    five = "a INT, b INT, c INT, d INT, e INT"
    case("cluster_five_columns", mk(five, extra="CLUSTER BY (a, b, c, d, e)"))
    case("cluster_and_partition", mk("x INT, y INT", extra="PARTITIONED BY (x) CLUSTER BY (y)"))
    case("cluster_missing_column", mk("x INT, y INT", extra="CLUSTER BY (z)"))
    case("cluster_unsupported_type", mk("x INT, a ARRAY<INT>", extra="CLUSTER BY (a)"))
    case("cluster_nested", mk("s STRUCT<a: INT, b: INT>", extra="CLUSTER BY (s.a)"))
    case(
        "cluster_no_stats_column",
        mk("x INT, y INT", extra="CLUSTER BY (y)", props=NO_DV + ", 'delta.dataSkippingNumIndexedCols' = '1'"),
    )
    case(
        "cluster_ctas_and_replace",
        "CREATE TABLE {T} USING delta CLUSTER BY (x) LOCATION '{PATH}' AS " + grid(4),
        "CREATE OR REPLACE TABLE {T} (x INT, y INT) USING delta CLUSTER BY (y) LOCATION '{PATH}'",
        "CREATE OR REPLACE TABLE {T} (x INT, y INT) USING delta LOCATION '{PATH}'",
    )
    case(
        "cluster_column_mapping",
        mk("x INT, y INT", extra="CLUSTER BY (x)", props=NO_DV + ", 'delta.columnMapping.mode' = 'name'"),
        "INSERT INTO {T} " + grid(4),
        "ALTER TABLE {T} RENAME COLUMN x TO z",
        "OPTIMIZE {T}",
        "ALTER TABLE {T} DROP COLUMN z",
        "DESCRIBE DETAIL {T}",
    )
    return cases


def race_cases(spark: SparkSession, root: str) -> list[dict]:
    def setup(props: str = DV, extra: str = "PARTITIONED BY (p)") -> list[str]:
        return [
            f"CREATE TABLE {{P}} (id BIGINT, p STRING) USING delta {extra} TBLPROPERTIES ({props})",
            "INSERT INTO {P} SELECT id, 'a' FROM range(0, 40)",
            "INSERT INTO {P} SELECT id, 'a' FROM range(40, 80)",
            "INSERT INTO {P} SELECT id, 'b' FROM range(80, 120)",
        ]

    flat = setup(extra="")
    opt = "OPTIMIZE {P}"
    runs = [
        ("append", setup(), "INSERT INTO {P} VALUES (200, 'a')", opt),
        ("append_unpartitioned", flat, "INSERT INTO {P} VALUES (200, 'a')", opt),
        ("dv_delete_on_input", setup(), "DELETE FROM {P} WHERE id = 1", opt),
        ("dv_delete_on_input_unpartitioned", flat, "DELETE FROM {P} WHERE id = 1", opt),
        ("dv_update_on_input", setup(), "UPDATE {P} SET id = 500 WHERE id = 1", opt),
        ("rewrite_delete_on_input", setup(NO_DV), "DELETE FROM {P} WHERE id = 1", opt),
        ("whole_file_delete_of_input", setup(), "DELETE FROM {P} WHERE id < 40 AND p = 'a'", opt),
        ("dv_delete_on_other_partition", setup(), "DELETE FROM {P} WHERE id = 90", opt),
        ("whole_delete_of_other_partition", setup(), "DELETE FROM {P} WHERE p = 'b'", opt),
        ("delete_other_partition_with_where", setup(), "DELETE FROM {P} WHERE p = 'b'", opt + " WHERE p = 'a'"),
        ("overwrite", setup(), "INSERT OVERWRITE {P} VALUES (300, 'a')", opt),
        ("optimize", setup(), opt, opt),
        ("set_property", setup(), "ALTER TABLE {P} SET TBLPROPERTIES ('k' = 'v')", opt),
        ("add_column", setup(), "ALTER TABLE {P} ADD COLUMN z INT", opt),
        (
            "protocol_upgrade",
            setup(NO_DV),
            "ALTER TABLE {P} SET TBLPROPERTIES ('delta.feature.v2Checkpoint' = 'supported')",
            opt,
        ),
        ("append_during_zorder", setup(), "INSERT INTO {P} VALUES (200, 'a')", opt + " ZORDER BY (id)"),
        ("dv_delete_during_zorder", setup(), "DELETE FROM {P} WHERE id = 1", opt + " ZORDER BY (id)"),
        ("append_during_clustering", setup(extra="CLUSTER BY (id)"), "INSERT INTO {P} VALUES (200, 'a')", opt),
        ("dv_delete_during_clustering", setup(extra="CLUSTER BY (id)"), "DELETE FROM {P} WHERE id = 1", opt),
        ("alter_clustering", setup(extra="CLUSTER BY (id)"), "ALTER TABLE {P} CLUSTER BY (p)", opt),
        (
            "dv_delete_during_reorg",
            [*setup(), "DELETE FROM {P} WHERE id = 2"],
            "DELETE FROM {P} WHERE id = 1",
            "REORG TABLE {P} APPLY (PURGE)",
        ),
    ]
    return [saved(os.path.dirname(root), "race", r[0], lambda r=r: race(spark, root, *r)) for r in runs]


def run(spark: SparkSession, out: str, half: str = "") -> None:
    root = os.path.join(out, "tables")
    for d in (root, os.path.join(out, "done")):
        os.makedirs(d, exist_ok=True)
    # Only speed: the log state is a few rows, and the default is 50 tasks for each read of it.
    spark.conf.set("spark.databricks.delta.snapshotPartitions", "1")
    if half:
        {"cases": optimize_cases, "races": race_cases}[half](spark, root)
        return
    record = {
        "format_version": FORMAT_VERSION,
        "generator": "tests/scripts/gen_delta_optimize_goldens.py",
        "spark": spark.version,
        "delta_spark": "4.4.1",
        "cases": optimize_cases(spark, root),
        "races": race_cases(spark, root),
    }
    with open(os.path.join(out, "OPTIMIZE.json"), "w") as f:
        json.dump(record, f, indent=1, sort_keys=True, default=str)
        f.write("\n")


if __name__ == "__main__":
    s = session()
    run(s, *sys.argv[1:3])
    s.stop()
