# SPDX-License-Identifier: Apache-2.0
"""Goldens for Iceberg views, from a real Spark + iceberg-spark-runtime 1.12.0 run (P4 ice-views).

The catalog ``cat`` is a JDBC catalog on SQLite with the version 1 schema: the Hadoop catalog stores no views. Every
case starts from the same tables ``cat.db.t`` and ``cat.db2.t`` (different rows), no view, no temporary view, the
default configuration and the current namespace ``spark_catalog.default``. Per statement the file holds the result
(schema and rows) or the error (Java class, error condition, SQLSTATE, message). ``views`` is the state of every view
in the catalog after a statement that changed one: its metadata JSON with uuid, times and application id masked.
A statement that is an object, not a text, is a view written through the Iceberg API, as another engine would.

Run it from the repository root, once per Spark version (``out`` must be writable by uid 185):

    d=$(mktemp -d); mkdir -m 777 "$d/out"
    docker run --rm -e TZ=UTC -v "$PWD/tests/scripts:/scripts:ro" -v "$d/out:/out" \
        --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.xerial:sqlite-jdbc:3.46.1.3 \
        --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_view_goldens.py /out
    # 4.0.0: iceberg-spark-runtime-4.0_2.13
    # 3.5.9: iceberg-spark-runtime-3.5_2.12 on the image apache/spark:3.5.9-scala2.12-java17-python3-ubuntu
    # then: copy $d/out/view-spark-<version>.json to tests/fixtures/iceberg-1.12.0/
"""

import json
import re
import sys
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

OUT = sys.argv[1]
WH = "/tmp/view-wh"

spark = (
    SparkSession.builder.master("local[1]")
    .appName("goldens")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.cat", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.cat.type", "jdbc")
    .config("spark.sql.catalog.cat.uri", "jdbc:sqlite:/tmp/view-cat.db")
    .config("spark.sql.catalog.cat.jdbc.schema-version", "V1")
    .config("spark.sql.catalog.cat.warehouse", WH)
    .config("spark.sql.catalog.cat.cache-enabled", "false")
    .config("spark.sql.warehouse.dir", "/tmp/spark-wh")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
jvm = spark._jvm
NAMESPACES = ("db", "db2")
for ns in NAMESPACES:
    spark.sql(f"CREATE NAMESPACE cat.{ns}")
CATALOG = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergCatalog(spark._jsparkSession, "cat")
spark.udf.register("temp_fn", lambda x: x, "int")

V = "CREATE VIEW cat.db.v AS SELECT a, b FROM cat.db.t"
READ = "SELECT * FROM cat.db.v"
MODE = "SET `spark.sql.iceberg.view.schema-binding-mode`="


def api(name: str, queries: list[tuple[str, str]], schema: str = "a INT, b STRING", **more: Any) -> dict:
    """A view another engine wrote: ``queries`` is (dialect, text) in order."""
    return {"view": name, "queries": [list(q) for q in queries], "schema": schema, **more}


Q = "SELECT a, b FROM cat.db.t"
CASES: list[tuple[str, list[Any]]] = [
    # Create and describe
    ("create", [V, READ]),
    (
        "create_columns_comment_properties",
        [
            "CREATE VIEW cat.db.v (c COMMENT 'the c', d) COMMENT 'the view' TBLPROPERTIES ('k'='v') AS " + Q,
            READ,
            "DESCRIBE cat.db.v",
            "DESCRIBE EXTENDED cat.db.v",
            "SHOW CREATE TABLE cat.db.v",
            "SHOW TBLPROPERTIES cat.db.v",
            "SHOW TBLPROPERTIES cat.db.v ('k')",
            "SHOW TBLPROPERTIES cat.db.v ('nope')",
            "SHOW COLUMNS IN cat.db.v",
        ],
    ),
    ("describe_plain", [V, "DESCRIBE EXTENDED cat.db.v", "SHOW CREATE TABLE cat.db.v", "DESCRIBE cat.db.v a"]),
    ("create_in_current_catalog", ["USE cat.db", "CREATE VIEW v AS SELECT a, b FROM t", "USE cat.db2", READ]),
    ("create_other_namespace_same_catalog", ["USE cat.db2", "CREATE VIEW cat.db.v AS SELECT a, b FROM t", READ]),
    ("create_twice", [V, V, "CREATE VIEW IF NOT EXISTS cat.db.v AS SELECT 1 AS x", READ]),
    (
        "create_over_table",
        ["CREATE VIEW cat.db.t AS SELECT 1 AS x", "CREATE OR REPLACE VIEW cat.db.t AS SELECT 1 AS x"],
    ),
    ("create_table_over_view", [V, "CREATE TABLE cat.db.v (a INT) USING iceberg"]),
    ("create_missing_namespace", ["CREATE VIEW cat.nope.v AS SELECT 1 AS x"]),
    ("create_missing_table", ["CREATE VIEW cat.db.v AS SELECT * FROM cat.db.nope"]),
    ("create_too_many_columns", ["CREATE VIEW cat.db.v (a, b, c) AS " + Q]),
    ("create_too_few_columns", ["CREATE VIEW cat.db.v (a) AS " + Q]),
    (
        "create_duplicate_columns",
        ["CREATE VIEW cat.db.v AS SELECT a, a FROM cat.db.t", "CREATE VIEW cat.db.v (x, X) AS " + Q],
    ),
    ("create_reserved_columns_only", ["CREATE VIEW cat.db.v TBLPROPERTIES ('provider'='x') AS " + Q]),
    ("create_location_property", ["CREATE VIEW cat.db.v TBLPROPERTIES ('location'='/tmp/view-wh/else') AS " + Q]),
    ("create_star", ["CREATE VIEW cat.db.v AS SELECT * FROM cat.db.t", "ALTER TABLE cat.db.t ADD COLUMN z INT", READ]),
    ("create_schema_binding", ["CREATE VIEW cat.db.v WITH SCHEMA EVOLUTION AS " + Q]),
    (
        "create_schema_binding_widened",
        [
            "CREATE VIEW cat.db.v WITH SCHEMA EVOLUTION AS SELECT * FROM cat.db.t",
            "ALTER TABLE cat.db.t ALTER COLUMN a TYPE BIGINT",
            "ALTER TABLE cat.db.t ADD COLUMN c INT",
            READ,
        ],
    ),
    (
        "create_temp_view_reference",
        ["CREATE TEMPORARY VIEW tv AS SELECT 1 AS x", "CREATE VIEW cat.db.v AS SELECT * FROM tv"],
    ),
    (
        "create_global_temp_reference",
        ["CREATE GLOBAL TEMPORARY VIEW gv AS SELECT 1 AS x", "CREATE VIEW cat.db.v AS SELECT * FROM global_temp.gv"],
    ),
    ("create_temp_function_reference", ["CREATE VIEW cat.db.v AS SELECT temp_fn(a) AS x FROM cat.db.t"]),
    (
        "create_nested_types",
        ["CREATE VIEW cat.db.v AS SELECT named_struct('x', 1, 'y', array(1.5)) AS s, map('k', 1) AS m", READ],
    ),
    # Name resolution
    (
        "names_reader_namespace_ignored",
        [
            "USE cat.db",
            "CREATE VIEW v AS SELECT a, b FROM t",
            "USE cat.db2",
            "SELECT * FROM db.v",
            "USE spark_catalog.default",
            READ,
        ],
    ),
    ("names_two_parts", ["USE cat.db", "CREATE VIEW v AS SELECT a FROM db2.t", "USE spark_catalog.default", READ]),
    (
        "names_temp_view_in_text_ignored",
        [
            "USE cat.db",
            "CREATE VIEW v AS SELECT a, b FROM t",
            "CREATE TEMPORARY VIEW t AS SELECT 99 AS a, 'temp' AS b",
            "SELECT * FROM v",
        ],
    ),
    ("names_temp_view_wins", ["USE cat.db", V, "CREATE TEMPORARY VIEW v AS SELECT 99 AS a", "SELECT * FROM v", READ]),
    ("names_cte", ["USE cat.db", "CREATE VIEW v AS WITH t AS (SELECT 7 AS a) SELECT a FROM t", "SELECT * FROM v"]),
    (
        "names_cte_nested",
        [
            "USE cat.db",
            "CREATE VIEW v AS WITH x AS (SELECT a FROM t), y AS (SELECT a + 1 AS a FROM x) SELECT * FROM y",
            "USE cat.db2",
            READ,
        ],
    ),
    (
        "names_outer_cte_ignored",
        ["USE cat.db", "CREATE VIEW v AS SELECT a FROM t", "WITH t AS (SELECT 99 AS a) SELECT * FROM v"],
    ),
    (
        "names_subqueries",
        [
            "USE cat.db",
            "CREATE VIEW v AS SELECT a, (SELECT max(a) FROM t) AS m FROM t WHERE a IN (SELECT a FROM t) "
            "AND EXISTS (SELECT 1 FROM db2.t)",
            "USE cat.db2",
            READ,
        ],
    ),
    (
        "names_view_in_view",
        [V, "USE cat.db", "CREATE VIEW w AS SELECT b, a FROM v", "USE spark_catalog.default", "SELECT * FROM cat.db.w"],
    ),
    (
        "names_join_and_alias",
        [
            V,
            "SELECT v.a, w.b FROM cat.db.v JOIN cat.db.v w ON v.a = w.a",
            "SELECT db.v.a FROM cat.db.v",
            "SELECT cat.db.v.a FROM cat.db.v",
        ],
    ),
    ("names_iceberg_function", ["CREATE VIEW cat.db.v AS SELECT cat.system.bucket(4, a) AS x FROM cat.db.t", READ]),
    (
        "names_iceberg_function_unqualified",
        ["USE cat.db", "CREATE VIEW v AS SELECT system.bucket(4, a) AS x FROM t", READ],
    ),
    ("names_metadata_table", ["CREATE VIEW cat.db.v AS SELECT count(*) AS n FROM cat.db.t.snapshots", READ]),
    (
        "names_session_catalog_table",
        [
            "CREATE TABLE spark_catalog.default.p (a INT) USING parquet",
            "CREATE VIEW cat.db.v AS SELECT a FROM p",
            "USE cat.db2",
            READ,
            "DROP TABLE spark_catalog.default.p",
        ],
    ),
    # Schema of the stored view against the query's
    ("schema_dropped_column", [V, "ALTER TABLE cat.db.t DROP COLUMN b", READ]),
    ("schema_dropped_table", [V, "DROP TABLE cat.db.t", READ]),
    (
        "schema_widened_column",
        [V, "ALTER TABLE cat.db.t ALTER COLUMN a TYPE bigint", READ, MODE + "COMPENSATION", READ],
    ),
    ("schema_renamed_column", [V, "ALTER TABLE cat.db.t RENAME COLUMN b TO bb", READ]),
    (
        "schema_renamed_star",
        ["CREATE VIEW cat.db.v AS SELECT * FROM cat.db.t", "ALTER TABLE cat.db.t RENAME COLUMN b TO bb", READ],
    ),
    ("schema_mode_values", [V, MODE + "binding", READ, MODE + "nope", READ]),
    ("schema_case", ["CREATE VIEW cat.db.v (`Mixed Case`, B) AS " + Q, READ, "SELECT `mixed case` FROM cat.db.v"]),
    # Views of other engines
    (
        "dialect_trino_only",
        [api("db.v", [("trino", Q)]), READ, "SHOW CREATE TABLE cat.db.v", "DESCRIBE EXTENDED cat.db.v"],
    ),
    (
        "dialect_first_wins",
        [api("db.v", [("trino", "SELECT 1 AS a, 'trino' AS b"), ("hive", "SELECT 2 AS a, 'hive' AS b")]), READ],
    ),
    (
        "dialect_spark_wins",
        [api("db.v", [("trino", "SELECT 1 AS a, 'trino' AS b"), ("SPARK", "SELECT 2 AS a, 'spark' AS b")]), READ],
    ),
    ("dialect_unparsable", [api("db.v", [("trino", "SELECT FROM WHERE (")]), READ]),
    ("dialect_statement", [api("db.v", [("trino", "DROP TABLE cat.db.t")]), READ, "SELECT count(*) FROM cat.db.t"]),
    ("dialect_replace_loses", [api("db.v", [("trino", Q)]), "CREATE OR REPLACE VIEW cat.db.v AS SELECT 1 AS x"]),
    (
        "dialect_replace_allowed",
        [
            api("db.v", [("trino", Q)]),
            "ALTER VIEW cat.db.v SET TBLPROPERTIES ('replace.drop-dialect.allowed'='true')",
            "CREATE OR REPLACE VIEW cat.db.v AS SELECT 1 AS x",
        ],
    ),
    ("dialect_alter_properties", [api("db.v", [("trino", Q)]), "ALTER VIEW cat.db.v SET TBLPROPERTIES ('k'='v')"]),
    ("foreign_default_namespace", [api("db.v", [("spark", "SELECT a, b FROM t")]), "USE cat.db2", READ]),
    ("foreign_default_catalog", [api("db.v", [("spark", "SELECT a, b FROM t")], catalog="cat", namespace="db2"), READ]),
    ("foreign_unknown_catalog", [api("db.v", [("spark", "SELECT a, b FROM t")], catalog="nope"), READ]),
    ("foreign_too_few_columns", [api("db.v", [("spark", "SELECT a FROM t")]), READ]),
    ("foreign_too_many_columns", [api("db.v", [("spark", "SELECT a, b, a AS c FROM t")]), READ]),
    ("foreign_order_by_position", [api("db.v", [("spark", "SELECT b, a FROM t")], "a STRING, b INT"), READ]),
    (
        "foreign_not_up_castable",
        [api("db.v", [("spark", "SELECT a, b FROM t")], "a INT, b INT"), READ, MODE + "COMPENSATION", READ],
    ),
    (
        "foreign_cast_ok",
        [api("db.v", [("spark", "SELECT a, '5' AS b FROM t")], "a INT, b INT"), READ, MODE + "COMPENSATION", READ],
    ),
    ("foreign_up_cast", [api("db.v", [("spark", "SELECT a, b FROM t")], "a BIGINT, b STRING"), READ]),
    (
        "foreign_required_field",
        [
            api("db.v", [("spark", "SELECT a, b FROM t")], "a INT NOT NULL, b STRING COMMENT 'cb'"),
            READ,
            "DESCRIBE cat.db.v",
        ],
    ),
    ("foreign_self_reference", [api("db.v", [("spark", "SELECT a, b FROM v")]), READ]),
    (
        "foreign_cycle",
        [api("db.v", [("spark", "SELECT a, b FROM w")]), api("db.w", [("spark", "SELECT a, b FROM v")]), READ],
    ),
    # Replace
    (
        "replace",
        [V, "CREATE OR REPLACE VIEW cat.db.v COMMENT 'new' TBLPROPERTIES ('k'='v') AS SELECT a FROM cat.db.t", READ],
    ),
    ("replace_missing", ["CREATE OR REPLACE VIEW cat.db.v AS " + Q]),
    ("replace_identical", [V, V.replace("CREATE", "CREATE OR REPLACE")]),
    (
        "replace_back_to_old_version",
        [V, "CREATE OR REPLACE VIEW cat.db.v AS SELECT 1 AS x", V.replace("CREATE", "CREATE OR REPLACE")],
    ),
    (
        "replace_keeps_properties",
        [
            V + " ",
            "ALTER VIEW cat.db.v SET TBLPROPERTIES ('old'='1', 'both'='1')",
            "CREATE OR REPLACE VIEW cat.db.v TBLPROPERTIES ('both'='2') AS SELECT 1 AS x",
        ],
    ),
    (
        "replace_history",
        [
            "CREATE VIEW cat.db.v TBLPROPERTIES ('version.history.num-entries'='2') AS SELECT 1 AS x",
            "CREATE OR REPLACE VIEW cat.db.v AS SELECT 2 AS x",
            "CREATE OR REPLACE VIEW cat.db.v AS SELECT 3 AS x",
            "ALTER VIEW cat.db.v SET TBLPROPERTIES ('version.history.num-entries'='0')",
            "CREATE OR REPLACE VIEW cat.db.v AS SELECT 4 AS x",
        ],
    ),
    ("replace_self", [V, "CREATE OR REPLACE VIEW cat.db.v AS SELECT a, b FROM cat.db.v"]),
    (
        "replace_cycle",
        [
            V,
            "CREATE VIEW cat.db.w AS SELECT * FROM cat.db.v",
            "CREATE OR REPLACE VIEW cat.db.v AS SELECT * FROM cat.db.w",
        ],
    ),
    # Alter, rename, drop
    (
        "alter_properties",
        [
            V,
            "ALTER VIEW cat.db.v SET TBLPROPERTIES ('k'='v', 'comment'='c2')",
            "ALTER VIEW cat.db.v SET TBLPROPERTIES ('k'='v')",
            "ALTER VIEW cat.db.v UNSET TBLPROPERTIES ('k')",
            "ALTER VIEW cat.db.v UNSET TBLPROPERTIES ('k')",
            "ALTER VIEW cat.db.v UNSET TBLPROPERTIES IF EXISTS ('k')",
            "SHOW TBLPROPERTIES cat.db.v",
        ],
    ),
    (
        "alter_reserved",
        [V]
        + [
            f"ALTER VIEW cat.db.v {how} TBLPROPERTIES ('{key}'{value})"
            for key in ("provider", "location", "format-version", "spark.query-column-names")
            for how, value in (("SET", "='x'"), ("UNSET", ""))
        ],
    ),
    ("alter_as", [V, "ALTER VIEW cat.db.v AS SELECT 1 AS x"]),
    ("alter_as_missing", ["ALTER VIEW cat.db.v AS SELECT 1 AS x"]),
    (
        "alter_schema_binding",
        [
            V,
            *(
                f"ALTER VIEW cat.db.v WITH SCHEMA {m}"
                for m in ("BINDING", "COMPENSATION", "TYPE EVOLUTION", "EVOLUTION")
            ),
        ],
    ),
    ("alter_schema_binding_missing", ["ALTER VIEW cat.db.v WITH SCHEMA EVOLUTION"]),
    ("alter_missing", ["ALTER VIEW cat.db.v SET TBLPROPERTIES ('k'='v')", "ALTER VIEW cat.db.v RENAME TO cat.db.w"]),
    (
        "alter_table_on_view",
        [V, "ALTER TABLE cat.db.v ADD COLUMN c INT", "ALTER TABLE cat.db.v SET TBLPROPERTIES ('k'='v')"],
    ),
    ("rename", [V, "ALTER VIEW cat.db.v RENAME TO cat.db2.w", "SELECT * FROM cat.db2.w", READ]),
    (
        "rename_unqualified",
        [V, "USE cat.db2", "ALTER VIEW cat.db.v RENAME TO w", "SHOW VIEWS IN cat.db", "SHOW VIEWS IN cat.db2"],
    ),
    (
        "rename_taken",
        [
            V,
            V.replace("db.v", "db.w"),
            "ALTER VIEW cat.db.v RENAME TO cat.db.w",
            "ALTER VIEW cat.db.v RENAME TO cat.db.t",
        ],
    ),
    ("rename_other_catalog", [V, "ALTER VIEW cat.db.v RENAME TO spark_catalog.default.w"]),
    ("rename_missing_namespace", [V, "ALTER VIEW cat.db.v RENAME TO cat.nope.w"]),
    ("drop", [V, "DROP VIEW cat.db.v", READ, "DROP VIEW cat.db.v", "DROP VIEW IF EXISTS cat.db.v"]),
    ("drop_wrong_kind", [V, "DROP TABLE cat.db.v", "DROP VIEW cat.db.t", "DROP VIEW IF EXISTS cat.db.t", READ]),
    # Lists and the other statements that meet a view
    (
        "show_views",
        [
            V,
            V.replace("db.v", "db.other"),
            V.replace("db.v", "db2.v"),
            "SHOW VIEWS IN cat.db",
            "SHOW VIEWS IN cat.db LIKE 'v*'",
            "SHOW VIEWS IN cat.db LIKE 'V|oth*'",
            "SHOW VIEWS IN cat",
            "SHOW TABLES IN cat.db",
            "SHOW VIEWS IN cat.nope",
            "CREATE TEMPORARY VIEW tv AS SELECT 1 AS x",
            "SHOW VIEWS IN cat.db",
            "USE cat.db2",
            "SHOW VIEWS",
        ],
    ),
    (
        "view_as_table",
        [
            V,
            "INSERT INTO cat.db.v VALUES (3, 'z')",
            "DELETE FROM cat.db.v WHERE a = 1",
            "UPDATE cat.db.v SET a = 1",
            "TRUNCATE TABLE cat.db.v",
            "SELECT * FROM cat.db.v VERSION AS OF 1",
            "SELECT * FROM cat.db.v.snapshots",
            "REFRESH TABLE cat.db.v",
            "ANALYZE TABLE cat.db.v COMPUTE STATISTICS",
        ],
    ),
    (
        "drop_namespace",
        [
            V.replace("db.v", "db3.v"),
            "CREATE NAMESPACE cat.db3",
            V.replace("db.v", "db3.v"),
            "DROP NAMESPACE cat.db3",
            "DROP VIEW cat.db3.v",
            "DROP NAMESPACE cat.db3",
        ],
    ),
]


def clean(text: str) -> str:
    """Expression ids, object hashes, uuids and stack positions differ between runs."""
    text = re.sub(r"#\d+L?", "#N", text)
    text = re.sub(r"(\$\w+|[A-Za-z]{3,})@[0-9a-f]{6,8}\b", r"\1@H", text)
    return re.sub(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "UUID", text)


def error_of(e: Any) -> dict:
    """The error's Java class, condition, SQLSTATE and message."""
    j = getattr(e, "_origin", None) or getattr(e, "java_exception", None)
    out: dict[str, Any] = {"class": type(e).__name__}
    if j is not None:
        out["class"] = j.getClass().getSimpleName()
        out["message"] = clean(str(j.getMessage()))
        cause = j.getCause()
        if cause is not None:
            out["cause"] = {"class": cause.getClass().getSimpleName(), "message": clean(str(cause.getMessage()))}
    else:
        out["message"] = clean(str(e))
    for key, get in (("condition", "getErrorClass"), ("sqlstate", "getSqlState")):
        try:
            value = getattr(e, get)()
        except Exception:
            value = None
        if value:
            out[key] = value
    return out


def namespace(name: str) -> Any:
    levels = spark.sparkContext._gateway.new_array(jvm.java.lang.String, 1)
    levels[0] = name
    return jvm.org.apache.iceberg.catalog.Namespace.of(levels)


def identifier(name: str) -> Any:
    return jvm.org.apache.iceberg.catalog.TableIdentifier.parse(name)


def views() -> dict[str, tuple[str, dict]]:
    """Every view's metadata location (to see a commit) and its masked metadata."""
    found = {}
    for ns in NAMESPACES:
        for ident in CATALOG.listViews(namespace(ns)):
            current = CATALOG.loadView(ident).operations().current()
            m = json.loads(jvm.org.apache.iceberg.view.ViewMetadataParser.toJson(current))
            m["view-uuid"] = "UUID"
            for entry in m["versions"] + m["version-log"]:
                entry["timestamp-ms"] = 0
            for version in m["versions"]:
                if "app-id" in version["summary"]:
                    version["summary"]["app-id"] = "APP"
            m["properties"] = dict(sorted(m.get("properties", {}).items()))
            found[ident.toString()] = (current.metadataFileLocation(), m)
    return dict(sorted(found.items()))


def create_foreign(v: dict) -> None:
    struct = spark.createDataFrame([], v["schema"]).schema
    java_type = spark._jsparkSession.parseDataType(StructType(struct.fields).json())
    builder = (
        CATALOG.buildView(identifier(v["view"]))
        .withSchema(jvm.org.apache.iceberg.spark.SparkSchemaUtil.convert(java_type))
        .withDefaultNamespace(namespace(v.get("namespace", "db")))
    )
    if "catalog" in v:
        builder = builder.withDefaultCatalog(v["catalog"])
    for dialect, text in v["queries"]:
        builder = builder.withQuery(dialect, text)
    builder.create()


def reset() -> None:
    spark.sql("USE spark_catalog.default")
    for ns in NAMESPACES:
        for ident in list(CATALOG.listViews(namespace(ns))):
            CATALOG.dropView(ident)
    for name in ("tv", "t", "v"):
        spark.catalog.dropTempView(name)
    spark.catalog.dropGlobalTempView("gv")
    spark.conf.unset("spark.sql.iceberg.view.schema-binding-mode")
    for ns, rows in (("db", "(1, 'x'), (2, 'y')"), ("db2", "(10, 'other')")):
        spark.sql(f"DROP TABLE IF EXISTS cat.{ns}.t")
        spark.sql(f"CREATE TABLE cat.{ns}.t (a INT, b STRING) USING iceberg")
        spark.sql(f"INSERT INTO cat.{ns}.t VALUES {rows}")


def run(case: str, statements: list[Any]) -> dict:
    reset()
    before: dict[str, str] = {}
    steps = []
    for s in statements:
        step: dict[str, Any] = {"api" if isinstance(s, dict) else "sql": s}
        try:
            if isinstance(s, dict):
                create_foreign(s)
            else:
                df = spark.sql(s)
                step["result"] = {
                    "schema": [
                        [f.name, f.dataType.simpleString(), f.nullable, f.metadata.get("comment")]
                        for f in df.schema.fields
                    ],
                    "rows": [[None if v is None else str(v) for v in r] for r in df.collect()],
                }
        except Exception as e:
            step["error"] = error_of(e)
        now = views()
        locations = {name: location for name, (location, _) in now.items()}
        if locations != before:
            step["views"] = {name: state for name, (_, state) in now.items()}
        before = locations
        steps.append(step)
    return {"id": case, "steps": steps}


assert len({c[0] for c in CASES}) == len(CASES), "case ids must be unique"
doc = {
    "format_version": 1,
    "generator": "tests/scripts/gen_iceberg_view_goldens.py",
    "spark": spark.version,
    "iceberg": "1.12.0",
    "catalog": "jdbc",
    "cases": [run(*c) for c in CASES],
}
with open(f"{OUT}/view-spark-{spark.version}.json", "w") as f:
    json.dump(doc, f, indent=1, ensure_ascii=False)
    f.write("\n")
print("cases", len(CASES), "steps", sum(len(c["steps"]) for c in doc["cases"]))
spark.stop()
