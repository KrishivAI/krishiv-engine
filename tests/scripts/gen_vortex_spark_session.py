# SPDX-License-Identifier: Apache-2.0
"""How Spark treats ``vortex`` as a data source: save modes, partitions, tables and errors.

Writes ``OUT/session.json`` (``OUT/session-no-jar.json`` when vortex-spark is not on the class path): for each step the
rows it returned, or the error's class, condition and message, and the names of the files a write left. Folders are
shown as ``ROOT``, and the random part of a file name as ``UUID``. Run it as ``gen_vortex_spark.py`` says, with this
script's name, once per Spark version.
"""

import glob
import json
import os
import re
import shutil
import sys

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession

ROOT = "/tmp/vortex_session"
PY4J = re.compile(r"^An error occurred while calling o\d+\.\w+\.\n: ")
UUID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def shown(text: str) -> str:
    return UUID.sub("UUID", text.replace(ROOT, "ROOT"))


def files(folder: str) -> list[str]:
    found = glob.glob(os.path.join(ROOT, folder, "**"), recursive=True)
    return sorted(shown(os.path.relpath(p, ROOT)) for p in found if os.path.isfile(p))


def steps(spark: SparkSession) -> list[tuple]:
    """(name, what to run, the folder whose files are listed after it)."""
    two = spark.sql("SELECT id, concat('n', id) AS name FROM range(0, 4, 1, 1)")
    three = spark.sql("SELECT id, concat('n', id) AS name, id % 2 AS p FROM range(0, 4, 1, 1)")

    def write(df, folder, mode=None, by=(), **options):
        w = df.write.format("vortex").options(**options)
        w = w.mode(mode) if mode else w
        return (w.partitionBy(*by) if by else w).save(f"{ROOT}/{folder}")

    def read(folder, schema=None, **options):
        r = spark.read.format("vortex").options(**options)
        return (r.schema(schema) if schema else r).load(f"{ROOT}/{folder}")

    def sql(text):
        return lambda: spark.sql(text.replace("ROOT", ROOT))

    one = {
        "left": "SELECT 1 AS id, 'l' AS l",
        "right": "SELECT 2 AS id, 'r' AS r",
        "wide": "SELECT 3000000000 AS id",
        "other": "SELECT 'x' AS id",
        "upper": "SELECT 4 AS ID",
        "dec5": "SELECT 1.25BD AS d",
        "dec7": "SELECT 12345.25BD AS d",
        "sa": "SELECT named_struct('a', 1) AS s",
        "sb": "SELECT named_struct('b', 2) AS s",
        "ai": "SELECT array(1) AS a",
        "al": "SELECT array(1L) AS a",
    }

    def merged(*names):
        """A folder of the one-row files `names`, called 0.vortex, 1.vortex and so on."""
        folder = "merge_" + "_".join(names)
        os.makedirs(f"{ROOT}/{folder}", exist_ok=True)
        for at, name in enumerate(names):
            write(spark.sql(one[name]).coalesce(1), f"one_{name}", "overwrite")
            (written,) = glob.glob(f"{ROOT}/one_{name}/*.vortex")
            shutil.copyfile(written, f"{ROOT}/{folder}/{at}.vortex")
        return folder

    def merge(*names, **options):
        return read(merged(*names), **options)

    def declared(*names):
        return read(merged(*names), "id BIGINT")

    def case_sensitive(run):
        spark.conf.set("spark.sql.caseSensitive", "true")
        try:
            df = run()
            df.collect()
            return df
        finally:
            spark.conf.unset("spark.sql.caseSensitive")

    def merge_sql(*names):
        path = f"{ROOT}/{merged(*names)}"
        spark.sql(f"CREATE TABLE m USING vortex OPTIONS ('vortex.mergeSchema' = 'false') LOCATION '{path}'")
        return spark.sql("SELECT * FROM m")

    return [
        ("write", lambda: write(two, "a"), "a"),
        ("write_again", lambda: write(two, "a"), "a"),
        ("write_ignore", lambda: write(two, "a", "ignore"), "a"),
        ("write_append", lambda: write(two, "a", "append"), "a"),
        ("read_appended", lambda: read("a"), None),
        ("write_overwrite", lambda: write(two.limit(1), "a", "overwrite"), "a"),
        ("read_overwritten", lambda: read("a"), None),
        ("read_upper_case_name", lambda: spark.read.format("VORTEX").load(f"{ROOT}/a"), None),
        ("write_append_new", lambda: write(two, "new_append", "append"), "new_append"),
        ("write_ignore_new", lambda: write(two, "new_ignore", "ignore"), "new_ignore"),
        ("write_append_other_schema", lambda: write(three, "a", "append"), "a"),
        ("read_other_schema", lambda: read("a"), None),
        ("read_merged", lambda: merge("left", "right"), None),
        ("read_merged_reversed", lambda: merge("right", "left"), None),
        ("read_merged_int_bigint", lambda: merge("left", "wide"), None),
        ("read_merged_bigint_int", lambda: merge("wide", "left"), None),
        ("read_merged_int_string", lambda: merge("left", "other"), None),
        ("read_merged_case", lambda: merge("left", "upper"), None),
        ("read_merged_case_sensitive", lambda: case_sensitive(lambda: merge("left", "upper")), None),
        ("read_merged_decimals", lambda: merge("dec5", "dec7"), None),
        ("read_merged_structs", lambda: merge("sa", "sb"), None),
        ("read_merged_arrays", lambda: merge("ai", "al"), None),
        ("read_not_merged_other_type", lambda: merge("left", "wide", **{"vortex.mergeSchema": "false"}), None),
        ("read_declared_schema_merge", lambda: declared("left", "wide"), None),
        ("sql_create_interval", sql("CREATE TABLE ti (i INTERVAL) USING vortex"), None),
        ("sql_create_day_interval", sql("CREATE TABLE td (i INTERVAL DAY) USING vortex"), None),
        ("sql_create_variant", sql("CREATE TABLE tv (v VARIANT) USING vortex"), None),
        ("sql_create_upper_case", sql("CREATE TABLE tu (id INT) USING VORTEX"), None),
        ("read_not_merged", lambda: merge("left", "right", **{"vortex.mergeSchema": "false"}), None),
        ("read_not_merged_reversed", lambda: merge("right", "left", **{"vortex.mergeSchema": "false"}), None),
        ("read_merge_schema_option", lambda: merge("left", "right", mergeSchema="false"), None),
        ("read_merge_option_case", lambda: merge("left", "right", **{"VORTEX.MERGESCHEMA": "FALSE"}), None),
        ("read_merge_option_bad", lambda: merge("left", "right", **{"vortex.mergeSchema": "maybe"}), None),
        ("sql_merge_option", lambda: merge_sql("left", "right"), None),
        ("write_partitioned", lambda: write(three, "part", by=["p"]), "part"),
        ("read_partitioned", lambda: read("part"), None),
        ("read_partition_filter", lambda: read("part").where("p = 1"), None),
        ("write_empty", lambda: write(two.where("id < 0"), "empty"), "empty"),
        ("read_empty", lambda: read("empty"), None),
        ("read_missing", lambda: read("missing"), None),
        ("read_glob", lambda: read("part/p=*"), None),
        ("read_schema_subset", lambda: read("new_append", "name STRING"), None),
        ("read_schema_extra", lambda: read("new_append", "id BIGINT, more INT"), None),
        ("read_schema_other_type", lambda: read("new_append", "id STRING"), None),
        ("read_unknown_option", lambda: read("new_append", nope="1"), None),
        ("write_unknown_option", lambda: write(two, "opt", nope="1"), "opt"),
        ("read_metadata_column", lambda: read("new_append").selectExpr("_metadata.file_name"), None),
        ("sql_path", sql("SELECT * FROM vortex.`ROOT/new_append`"), None),
        ("sql_view", sql("CREATE TEMPORARY VIEW v USING vortex OPTIONS (path 'ROOT/new_append')"), None),
        ("sql_view_read", sql("SELECT * FROM v"), None),
        ("sql_create", sql("CREATE TABLE t (id BIGINT, name STRING) USING vortex"), "wh/t"),
        ("sql_insert", sql("INSERT INTO t VALUES (1, 'x'), (2, NULL)"), "wh/t"),
        ("sql_select", sql("SELECT * FROM t"), None),
        ("sql_insert_overwrite", sql("INSERT OVERWRITE t VALUES (3, 'y')"), "wh/t"),
        ("sql_select_overwritten", sql("SELECT * FROM t"), None),
        ("sql_ctas", sql("CREATE TABLE c USING vortex AS SELECT id, id * 2 AS d FROM range(0, 3, 1, 1)"), "wh/c"),
        ("sql_ctas_select", sql("SELECT * FROM c"), None),
        (
            "sql_ctas_part",
            sql("CREATE TABLE cp USING vortex PARTITIONED BY (p) AS SELECT id, id % 2 AS p FROM range(0, 3, 1, 1)"),
            "wh/cp",
        ),
        ("sql_ctas_part_select", sql("SELECT * FROM cp"), None),
        ("sql_location", sql("CREATE TABLE l USING vortex LOCATION 'ROOT/new_append'"), None),
        ("sql_location_select", sql("SELECT * FROM l"), None),
        ("save_as_table", lambda: two.write.format("vortex").saveAsTable("s"), "wh/s"),
        ("save_as_table_select", sql("SELECT * FROM s"), None),
        ("write_interval", lambda: write(spark.sql("SELECT INTERVAL '1' DAY AS i"), "bad_i"), "bad_i"),
        ("write_variant", lambda: write(spark.sql("SELECT parse_json('1') AS v"), "bad_v"), "bad_v"),
        ("write_void", lambda: write(spark.sql("SELECT NULL AS n"), "bad_n"), "bad_n"),
        ("write_duplicate_columns", lambda: write(spark.sql("SELECT 1 AS a, 2 AS a"), "bad_d"), "bad_d"),
        ("write_no_columns", lambda: write(two.select(), "bad_e"), "bad_e"),
    ]


def main() -> None:
    out = sys.argv[1]
    shutil.rmtree(ROOT, ignore_errors=True)
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.warehouse.dir", f"{ROOT}/wh")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    results = {}
    for name, run, folder in steps(spark):
        got = results[name] = {}
        try:
            df = run()
            if df is not None:
                got["schema"] = df.schema.simpleString()
                got["rows"] = sorted(shown(json.dumps(r.asDict(), default=str)) for r in df.collect())
        except Exception as e:  # each failure is part of the golden
            condition = e.getCondition() if isinstance(e, PySparkException) else None
            text = str(e).split("\n\tat ")[0].split("\nJVM stacktrace")[0]
            got.update(exception=type(e).__name__, condition=condition, message=PY4J.sub("", shown(text))[:500])
        if folder:
            got["files"] = files(folder)
    target = "session.json" if "vortex" in spark.conf.get("spark.jars", "") else "session-no-jar.json"
    with open(os.path.join(out, target), "w", encoding="utf-8") as f:
        json.dump({"spark": spark.version, "steps": results}, f, indent=1, ensure_ascii=False)
        f.write("\n")


if __name__ == "__main__":
    main()
