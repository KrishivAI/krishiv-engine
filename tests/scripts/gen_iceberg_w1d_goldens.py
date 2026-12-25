# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: E501  (embedded SQL and long docstring lines)
"""Iceberg W1 golden (d) from a real Spark + Iceberg run (0.4 W1/W3): table and namespace DDL.

Writes ``<out>/w1d-ddl.json``: a list of cases ``{name, steps: [{sql, ok, error?, rows?, snapshots?}]}``. Covers CREATE (exists,
IF NOT EXISTS, properties/partition transforms/location/comment), CTAS, RTAS, CREATE OR REPLACE (history kept), REPLACE of a
missing table, DROP (missing, IF EXISTS, PURGE), ALTER TABLE ... RENAME TO and namespace DDL, on a Hadoop catalog. Hadoop
refuses RENAME, namespace properties and custom locations, so every case also runs on Iceberg's InMemoryCatalog (``m``; a JDBC catalog needs a driver the oracle image lacks). Nothing is
hand-written.

    GEN=gen_iceberg_w1d_goldens.py tests/scripts/iceberg_oracle_goldens.sh <out>
"""

import json
import os
import re
import sys

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record, new_snapshots, snapshot_ids

CAT = "o"
ORDERED = re.compile(r"\s*(DESCRIBE|SHOW CREATE TABLE|SHOW TBLPROPERTIES)\b", re.I)
GONE = re.compile(r"\s*(DROP|ALTER TABLE \S+ RENAME)\b", re.I)


def q(sql: str) -> str:
    """Statements are written against catalog ``o``; rewrite them for the catalog being recorded."""
    return re.sub(r"(?<![/\w])o\b(?=\.|$)", CAT, sql)


def mask_owner(d: dict) -> dict:
    """The recording host's OS user is in DESCRIBE's Owner row: mask it."""
    if d.get("info_name") == "Owner":
        return {**d, "info_value": "<user>"}
    if d.get("col_name") == "Owner":
        return {**d, "data_type": "<user>"}
    return d


def run(spark, sql: str, table: str | None = None) -> dict:
    """Run one statement; with ``table`` record the snapshots it added and the table's rows afterwards."""
    sql, table = q(sql), q(table) if table else None
    same = CAT == "m"  # InMemoryCatalog is empty in a new session
    # A RENAME commits no snapshot: take `before` from the source table, read `snapshots` and `rows` from the target
    rn = re.match(r"\s*ALTER TABLE (\S+) RENAME\b", sql, re.I)
    before = snapshot_ids(spark, rn.group(1) if rn else table, same) if table else set()
    out: dict = {"sql": sql}
    try:
        res = spark.sql(sql).collect()
        out["ok"] = True
        if not table and res:
            rows = [json.dumps(mask_owner(r.asDict(recursive=True)), sort_keys=True, default=str) for r in res]
            # Spark fixes the row order of DESCRIBE and SHOW CREATE TABLE / TBLPROPERTIES; the others are sorted
            out["result"] = rows if ORDERED.match(sql) else sorted(rows)
    except Exception as e:
        return {**out, "ok": False, "error": error_record(e)}
    if table:
        try:
            out["snapshots"] = new_snapshots(spark, table, before, same)
            fresh = spark if same else spark.newSession()
            out["rows"] = sorted(
                json.dumps(r.asDict(recursive=True), sort_keys=True, default=str) for r in fresh.table(table).collect()
            )
        except Exception as e:
            if not GONE.match(sql):  # only a DROP or RENAME may leave the table unreadable
                raise RuntimeError(f"read after {sql!r} failed: {e}") from e
            out["after"] = error_record(e)
    return out


def ddl_cases(spark, wh: str) -> list:
    cases: list = []

    def case(name: str, stmts: list) -> None:
        cases.append(
            {"name": f"{CAT}:{name}", "steps": [run(spark, *(s if isinstance(s, tuple) else (s,))) for s in stmts]}
        )

    case(
        "namespace",
        [
            "CREATE NAMESPACE o.db",
            "CREATE NAMESPACE o.db",
            "CREATE NAMESPACE IF NOT EXISTS o.db",
            "CREATE NAMESPACE o.n1 COMMENT 'c' WITH DBPROPERTIES ('k'='v')",
            "DESCRIBE NAMESPACE EXTENDED o.n1",
            "ALTER NAMESPACE o.n1 SET PROPERTIES ('k2'='v2')",
            "DESCRIBE NAMESPACE EXTENDED o.n1",
            "CREATE NAMESPACE o.m1.m2",
            "CREATE NAMESPACE o.a.b",
            "SHOW NAMESPACES IN o",
            "SHOW NAMESPACES IN o.a",
            "DROP NAMESPACE o.nope",
            "DROP NAMESPACE IF EXISTS o.nope",
        ],
    )
    spark.sql(q("CREATE NAMESPACE IF NOT EXISTS o.db"))
    spark.sql(q("CREATE TABLE o.db.inns (id INT) USING iceberg"))
    case(
        "namespace_drop_nonempty",
        [
            "DROP NAMESPACE o.db",
            "DROP NAMESPACE o.db CASCADE",
            "DROP NAMESPACE o.n1",
            "SHOW NAMESPACES IN o",
        ],
    )
    spark.sql(q("CREATE NAMESPACE IF NOT EXISTS o.db"))

    t = "o.db.c1"
    case(
        "create",
        [
            f"CREATE TABLE {t} (id INT, v STRING) USING iceberg",
            f"CREATE TABLE {t} (id INT, v STRING) USING iceberg",
            f"CREATE TABLE IF NOT EXISTS {t} (id INT, v STRING, extra INT) USING iceberg",
            (f"CREATE TABLE IF NOT EXISTS {t} USING iceberg AS SELECT 1 AS id, 'x' AS v", t),
            ("CREATE TABLE o.db.c2 USING iceberg AS SELECT 1 AS id, 'x' AS v", "o.db.c2"),
            "CREATE TABLE o.db.c2 USING iceberg AS SELECT 2 AS id, 'y' AS v",
            "CREATE TABLE o.db.c3 (id INT) USING parquet",
            "CREATE TABLE o.db.c4 (id INT)",
            "CREATE TABLE o.db.c5 (id INT, id INT) USING iceberg",
            "CREATE TABLE o.nocat.t (id INT) USING iceberg",
        ],
    )

    case(
        "create_properties",
        [
            "CREATE TABLE o.db.cp (id INT, ts TIMESTAMP, p STRING, v STRING COMMENT 'col comment') USING iceberg "
            "PARTITIONED BY (bucket(4, id), days(ts), truncate(2, p)) COMMENT 'tbl comment' "
            f"LOCATION 'file:{wh}/custom/cp' TBLPROPERTIES ('write.format.default'='orc', 'format-version'='2', 'k'='v')",
            "DESCRIBE EXTENDED o.db.cp",
            "SHOW TBLPROPERTIES o.db.cp",
            "SHOW CREATE TABLE o.db.cp",
            "CREATE TABLE o.db.cp2 (id INT) USING iceberg PARTITIONED BY (nope(id))",
            "CREATE TABLE o.db.cp3 (id INT) USING iceberg PARTITIONED BY (zzz)",
            "CREATE TABLE o.db.cp4 (id INT) USING iceberg TBLPROPERTIES ('format-version'='9')",
        ],
    )

    t = "o.db.r1"
    case(
        "replace",
        [
            f"REPLACE TABLE {t} (id INT) USING iceberg",
            f"REPLACE TABLE {t} USING iceberg AS SELECT 1 AS id",
            (f"CREATE OR REPLACE TABLE {t} (id INT, v STRING) USING iceberg", t),
            (f"INSERT INTO {t} VALUES (1, 'a')", t),
            (f"CREATE OR REPLACE TABLE {t} USING iceberg AS SELECT 2 AS id, 'b' AS v", t),
            (f"REPLACE TABLE {t} (id INT, v STRING, w INT) USING iceberg PARTITIONED BY (id)", t),
            (f"REPLACE TABLE {t} USING iceberg AS SELECT 3 AS id, 'c' AS v, 4 AS w", t),
            f"SELECT snapshot_id IS NOT NULL AS has_snapshot, operation FROM {t}.snapshots ORDER BY committed_at",
            f"SELECT count(*) AS history_entries FROM {t}.history",
            f"SELECT count(*) AS schemas FROM {t}.metadata_log_entries",
            f"REPLACE TABLE {t} USING parquet AS SELECT 1 AS id",
        ],
    )

    spark.sql(q("CREATE TABLE o.db.d1 (id INT) USING iceberg"))
    spark.sql(q("INSERT INTO o.db.d1 VALUES (1)"))
    spark.sql(q("CREATE TABLE o.db.d2 (id INT) USING iceberg"))
    spark.sql(q("CREATE TABLE o.db.d3 (id INT) USING iceberg"))
    case(
        "drop",
        [
            "DROP TABLE o.db.d1",
            "DROP TABLE o.db.d1",
            "DROP TABLE IF EXISTS o.db.d1",
            "DROP TABLE o.db.d2 PURGE",
            "DROP TABLE o.db.nons.t",
            "DROP VIEW o.db.d3",
            "SHOW TABLES IN o.db",
        ],
    )
    case(
        "drop_files_on_disk",
        [
            "CREATE TABLE o.db.df1 (id INT) USING iceberg",
            "INSERT INTO o.db.df1 VALUES (1)",
            "CREATE TABLE o.db.df2 (id INT) USING iceberg",
            "INSERT INTO o.db.df2 VALUES (1)",
        ],
    )
    # whether the data directory survives DROP vs DROP PURGE (Hadoop catalog)
    spark.sql(q("DROP TABLE o.db.df1"))
    spark.sql(q("DROP TABLE o.db.df2 PURGE"))
    # InMemoryCatalog keeps its files off disk (and never deletes on a non-purge drop): only the Hadoop catalog is recorded
    if CAT == "o":
        cases.append(
            {
                "name": f"{CAT}:drop_files_survive",
                "table_dir_after_drop": os.path.isdir(os.path.join(wh, "db", "df1")),
                "table_dir_after_drop_purge": os.path.isdir(os.path.join(wh, "db", "df2")),
                "data_files_after_drop": sum(
                    f.endswith(".parquet") for _, _, fs in os.walk(os.path.join(wh, "db", "df1", "data")) for f in fs
                ),
            }
        )

    spark.sql(q("CREATE TABLE o.db.rn1 (id INT) USING iceberg"))
    spark.sql(q("INSERT INTO o.db.rn1 VALUES (1)"))
    spark.sql(q("CREATE TABLE o.db.rn2 (id INT) USING iceberg"))
    spark.sql(q("CREATE NAMESPACE IF NOT EXISTS o.n2"))
    # Spark resolves the RENAME target relative to the source's catalog: `db.x` is namespace db, `o.db.x` namespace o.db
    case(
        "rename",
        [
            "ALTER TABLE o.db.rn1 RENAME TO o.db.rn1b",
            "ALTER TABLE o.db.rn1 RENAME TO db.rn2",
            "ALTER TABLE o.db.nope RENAME TO db.x",
            "ALTER TABLE o.db.rn1 RENAME TO db.rn1",
            "ALTER TABLE o.db.rn1 RENAME TO nonexistent.rn1",
            ("ALTER TABLE o.db.rn1 RENAME TO db.rn1c", "o.db.rn1c"),
            "ALTER TABLE o.db.rn1c RENAME TO n2.rn1",
            "SELECT * FROM o.n2.rn1",
            "SELECT * FROM o.db.rn1",
            "SHOW TABLES IN o.db",
            "SHOW TABLES IN o.n2",
        ],
    )
    return cases


def main() -> None:
    out = sys.argv[1]
    wh = os.path.join(out, "wh")
    spark = (
        SparkSession.builder.appName("iceberg-w1d-goldens")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.o.type", "hadoop")
        .config("spark.sql.catalog.o.warehouse", "file:" + wh)
        .config("spark.sql.catalog.m", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.m.catalog-impl", "org.apache.iceberg.inmemory.InMemoryCatalog")
        .config("spark.sql.catalog.m.warehouse", "file:" + wh + "-m")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    global CAT
    cases = []
    for CAT in (
        "o",
        "m",
    ):  # o: Hadoop catalog; m: Iceberg's InMemoryCatalog (namespace properties, rename, custom locations)
        cases += ddl_cases(spark, wh if CAT == "o" else wh + "-m")
    with open(os.path.join(out, "w1d-ddl.json"), "w") as f:
        f.write(json.dumps(cases, indent=2, sort_keys=True).replace(wh, "<warehouse>").replace(out, "<out>") + "\n")
    spark.stop()


if __name__ == "__main__":
    main()
