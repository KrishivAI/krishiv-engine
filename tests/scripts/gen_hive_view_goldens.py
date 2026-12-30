# SPDX-License-Identifier: Apache-2.0
"""What Spark stores in a Hive metastore for a view, and what it reads from views it did not write.

Each case keeps the raw Thrift table of the view (both texts, columns, every property but times and sizes) and Spark's
schema and rows for each query, or its error. Three kinds: views made by Spark's `CREATE VIEW` under different
settings; the same views with a property changed or taken out through the metastore client, as an older or a damaged
writer leaves them; and views as Hive writes them (`viewOriginalText` as typed, `viewExpandedText` with every name
qualified and quoted, no Spark property). Values are Spark's own `CAST(... AS STRING)`.

Run in a one-off container, with an embedded Derby metastore that is gone afterwards:

    docker run --rm --network none --hostname localhost --cpus 2 -v $PWD/tests/scripts:/gen:ro -v OUT:/out \
        apache/spark:4.2.0 /opt/spark/bin/spark-submit --driver-java-options -Duser.timezone=UTC \
        /gen/gen_hive_view_goldens.py /out/hive-views.json

The output is `tests/fixtures/spark-4.2.0/hive-views.json`, and the same name under `spark-3.5.9`.
`tables` holds the statements that make the tables the views read. `ansi` holds views that store an ANSI mode, or none
with the version that made them, each read by a session in either mode.
"""

import atexit
import contextlib
import json
import pathlib
import sys

from pyspark.sql import SparkSession

TABLES = []
OUT = pathlib.Path(sys.argv[1])
spark = (
    SparkSession.builder.appName("hive-view-goldens")
    .master("local[2]")
    .config("spark.sql.warehouse.dir", "/tmp/wh")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.ui.enabled", "false")
    .config("spark.hadoop.javax.jdo.option.ConnectionURL", "jdbc:derby:;databaseName=/tmp/metastore;create=true")
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
sql = spark.sql
VERSION = spark.version
sql("SHOW DATABASES").collect()
jvm = spark._jvm
api = jvm.org.apache.hadoop.hive.metastore.api
conf = jvm.org.apache.hadoop.hive.conf.HiveConf(
    spark._jsc.hadoopConfiguration(), jvm.java.lang.Class.forName("org.apache.hadoop.hive.conf.HiveConf")
)
hms = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(conf)
VOLATILE = ("transient_lastDdlTime", "numFiles", "totalSize", "numRows", "rawDataSize")
cases = {}
ansi_reads = []


@atexit.register
def write():
    """Also after a failure (the run then ends with an error), to show the cases before it."""
    OUT.write_text(
        json.dumps({"spark": VERSION, "tables": TABLES, "cases": cases, "ansi": ansi_reads}, indent=1) + "\n"
    )


def result(query):
    try:
        frame = sql(query)
        shown = frame.selectExpr(*[f"CAST(`{c}` AS STRING) AS `{c}`" for c in frame.columns])
        rows = sorted(([*r] for r in shown.collect()), key=lambda r: [(v is None, v or "") for v in r])
        return {"schema": [[f.name, f.dataType.simpleString(), f.nullable] for f in frame.schema], "rows": rows}
    except Exception as e:
        condition = getattr(e, "getCondition", None) or getattr(e, "getErrorClass", None)
        name = condition and condition()
        return {"error": name or type(e).__name__, "message": str(e).splitlines()[0][:300]}


def metastore(name, db):
    t = hms.getTable(db, name)
    return {
        "database": db,
        "table_type": t.getTableType(),
        "original_text": t.getViewOriginalText(),
        "expanded_text": t.getViewExpandedText(),
        "columns": [[c.getName(), c.getType(), c.getComment()] for c in t.getSd().getCols()],
        "parameters": {k: v for k, v in sorted(dict(t.getParameters()).items()) if k not in VOLATILE},
    }


def record(name, *queries, db="d1"):
    """The view read from the database `default`, then each query with `{v}` for its name."""
    sql("USE default")
    with contextlib.suppress(Exception):  # it resolves the view, and some do not resolve
        sql(f"REFRESH TABLE {db}.{name}")
    asked = ["SELECT * FROM {v}", *queries]
    asked = [q.replace("{v}", f"{db}.{name}") for q in asked]
    cases[name] = {"metastore": metastore(name, db), "queries": [{"sql": q, **result(q)} for q in asked]}


def view(name, body, columns="", clause="", settings=(), db="d1", queries=()):
    """`CREATE VIEW` run in the database `db` with `settings`, then read without them."""
    sql(f"USE {db}")
    for k, v in settings:
        spark.conf.set(k, v)
    try:
        sql(f"CREATE VIEW {name} {columns} {clause} AS {body}")
    except Exception as e:
        cases[name] = {"create_error": str(e).splitlines()[0][:300]}
        return
    finally:
        for k, _ in settings:
            spark.conf.unset(k)
    record(name, *queries, db=db)


def edited(name, body, change, columns=""):
    """A view of Spark's with its properties changed by `change(dict)`, which also gets the Thrift table."""
    sql("USE d1")
    sql(f"CREATE VIEW {name} {columns} AS {body}")
    t = hms.getTable("d1", name)
    parameters = dict(t.getParameters())
    change(parameters, t)
    fresh = jvm.java.util.HashMap()
    for k, v in parameters.items():
        fresh.put(k, v)
    t.setParameters(fresh)
    hms.alter_table("d1", name, t)
    record(name)


def hive_view(name, original, expanded, columns, parameters=(), kind="VIRTUAL_VIEW"):
    """A view as Hive's `CREATE VIEW` leaves it."""
    t = api.Table()
    t.setDbName("d1")
    t.setTableName(name)
    t.setOwner("hive")
    t.setTableType(kind)
    t.setViewOriginalText(original)
    t.setViewExpandedText(expanded)
    t.setPartitionKeys(jvm.java.util.ArrayList())
    p = jvm.java.util.HashMap()
    for k, v in parameters:
        p.put(k, v)
    t.setParameters(p)
    sd = api.StorageDescriptor()
    cols = jvm.java.util.ArrayList()
    for c, ty in columns:
        cols.add(api.FieldSchema(c, ty, None))
    sd.setCols(cols)
    sd.setInputFormat("org.apache.hadoop.mapred.TextInputFormat")
    sd.setOutputFormat("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat")
    serde = api.SerDeInfo()
    serde.setParameters(jvm.java.util.HashMap())
    sd.setSerdeInfo(serde)
    sd.setBucketCols(jvm.java.util.ArrayList())
    sd.setSortCols(jvm.java.util.ArrayList())
    sd.setParameters(jvm.java.util.HashMap())
    t.setSd(sd)
    hms.createTable(t)
    record(name)


TABLES += [
    "CREATE DATABASE d1",
    "CREATE DATABASE d2",
    "CREATE TABLE d1.t (id INT, Name STRING, amt DECIMAL(10,2)) USING PARQUET",
    "INSERT INTO d1.t VALUES (1, 'a', 1.50), (2, 'b', 2.50), (3, NULL, NULL)",
    "CREATE TABLE d2.t (id INT, Name STRING, amt DECIMAL(10,2)) USING PARQUET",
    "INSERT INTO d2.t VALUES (20, 'two', 9.00)",
    "CREATE TABLE d1.wide (id INT) USING PARQUET",
    "INSERT INTO d1.wide VALUES (7)",
]
for statement in TABLES:
    sql(statement)

ANSI = "spark.sql.ansi.enabled"

# What Spark stores, and the names inside a text.
view("plain", "SELECT id, Name FROM t", queries=("SELECT ID FROM {v} WHERE name = 'a'", "SELECT v.id FROM {v} v"))
view("other_database", "SELECT id FROM t", db="d2")
view("renamed", "SELECT id, amt FROM t", columns="(Key COMMENT 'the key', `sum of` COMMENT 'x')")
view("commented", "SELECT id FROM t", clause="COMMENT 'a view' TBLPROPERTIES ('team' = 'x')")
view("star", "SELECT * FROM t")
view("over_view", "SELECT id + 1 AS n FROM plain")
view("qualified", "SELECT a.id, b.id AS id2 FROM d1.t a CROSS JOIN d2.t b")
view("spark_catalog_name", "SELECT id FROM spark_catalog.d1.t")
view("with_cte", "WITH t AS (SELECT 5 AS id) SELECT id FROM t")
view("subquery", "SELECT id FROM t WHERE id IN (SELECT max(id) FROM t)")
view("constants", "SELECT 1 AS a, 'x' AS b, NULL AS c, DATE'2024-01-02' AS d, map('k', 1) AS m")
view("current_names", "SELECT current_database() AS db, current_catalog() AS cat")

# Settings captured with the view, which the reader does not have.
view("ansi_off", "SELECT CAST(Name AS INT) AS n FROM t", settings=((ANSI, "false"),))
view("ansi_on", "SELECT CAST(Name AS INT) AS n FROM t", settings=((ANSI, "true"),))
view("zone", "SELECT CAST(TIMESTAMP'2024-01-02 00:00:00' AS STRING) AS s",
     settings=(("spark.sql.session.timeZone", "Asia/Tokyo"),))  # fmt: skip
view("quoted_identifiers", 'SELECT "id" AS q FROM t',
     settings=((ANSI, "true"), ("spark.sql.ansi.doubleQuotedIdentifiers", "true")))  # fmt: skip
view("case_sensitive", "SELECT id AS a, amt AS A FROM t", settings=(("spark.sql.caseSensitive", "true"),))

# A reader's temporary view never enters a text; a temporary view cannot be stored.
sql("CREATE TEMPORARY VIEW t AS SELECT 99 AS id, 'temp' AS Name, 0.0 AS amt")
view("hides_temporary", "SELECT id FROM d1.t")
view("needs_temporary", "SELECT id FROM t")
sql("DROP VIEW t")

# The table changed after the view was made.
for name, body, change in (
    ("column_added", "SELECT * FROM t2", "ALTER TABLE d1.t2 ADD COLUMNS (extra INT)"),
    ("table_dropped", "SELECT * FROM t2", "DROP TABLE d1.t2"),
    ("table_widened", "SELECT * FROM t2", "REPLACE"),
):
    sql("DROP TABLE IF EXISTS d1.t2")
    sql("CREATE TABLE d1.t2 (id INT) USING PARQUET")
    sql("USE d1")
    sql(f"CREATE VIEW {name} AS {body}")
    if change == "REPLACE":
        sql("DROP TABLE d1.t2")
        sql("CREATE TABLE d1.t2 (id BIGINT) USING PARQUET")
    else:
        sql(change)
    record(name)
    sql("DROP TABLE IF EXISTS d1.t2")

if spark.version.startswith("4"):
    for mode in ("BINDING", "COMPENSATION", "TYPE EVOLUTION", "EVOLUTION"):
        name = "schema_" + mode.lower().replace(" ", "_")
        view(name, "SELECT id, Name FROM t", clause=f"WITH SCHEMA {mode}")


# Properties taken out or changed.
def without(*prefixes):
    def change(p, _):
        for k in [k for k in p if k.startswith(prefixes)]:
            del p[k]

    return change


edited("no_properties", "SELECT id, Name FROM t", without("view.", "spark."))
edited("no_namespace", "SELECT id FROM t", without("view.catalogAndNamespace"))
edited("no_output_names", "SELECT id, amt FROM t", without("view.query.out"), columns="(a, b)")
edited("no_settings", "SELECT id FROM t", without("view.sqlConfig"))
edited("no_schema_mode", "SELECT id FROM t", without("view.schemaMode"))
edited("no_spark_schema", "SELECT id, Name FROM t", without("spark.sql."))
edited("version_1", "SELECT id, amt FROM t",
       lambda p, _: (without("view.catalogAndNamespace")(p, _), p.update({"view.default.database": "d2"})))  # fmt: skip
edited("too_few_names", "SELECT id, amt FROM t", lambda p, _: p.update({"view.query.out.numCols": "3"}))
edited("bad_name_count", "SELECT id, amt FROM t", lambda p, _: p.update({"view.query.out.numCols": "x"}))
edited("temporary_names", "SELECT id FROM t", lambda p, _: p.update({"view.referredTempViewNames": '[["t"]]'}))
edited("unknown_catalog", "SELECT id FROM t", lambda p, _: p.update({"view.catalogAndNamespace.part.0": "nowhere"}))
edited("texts_differ", "SELECT id FROM t", lambda _, t: t.setViewOriginalText("SELECT 5 AS id"))
edited("no_expanded_text", "SELECT id FROM t", lambda _, t: t.setViewExpandedText(None))
edited("not_a_query", "SELECT id FROM t", lambda _, t: t.setViewExpandedText("DROP TABLE t"))
edited("cannot_parse", "SELECT id FROM t", lambda _, t: t.setViewExpandedText("SELEC id"))
edited("unknown_setting", "SELECT id FROM t", lambda p, _: p.update({"view.sqlConfig.krishiv.none": "1"}))

# A cycle, which only an outside writer can make.
edited("cycle_a", "SELECT id FROM t", lambda _, t: t.setViewExpandedText("SELECT id FROM d1.cycle_a"))

# As Hive writes them.
ID, NAME = ("id", "int"), ("name", "string")
hive_view("hive_plain", "SELECT id, name FROM t", "SELECT `t`.`id`, `t`.`name` FROM `d1`.`t`", [ID, NAME])
hive_view("hive_aliased", "SELECT id, name FROM t",
          "SELECT `id` AS `k`, `name` AS `n` FROM (SELECT `t`.`id`, `t`.`name` "
          "FROM `d1`.`t`) `hive_aliased`", [("k", "int"), ("n", "string")])  # fmt: skip
hive_view("hive_unqualified", "SELECT id FROM t", "SELECT id FROM t", [ID])
hive_view("hive_other_names", "SELECT id FROM t", "SELECT `t`.`id` FROM `d1`.`t`", [("other", "int")])
hive_view("hive_other_type", "SELECT id FROM t", "SELECT `t`.`id` FROM `d1`.`t`", [("id", "string")])
hive_view("hive_narrower", "SELECT id FROM t", "SELECT CAST(`t`.`id` AS BIGINT) AS `id` FROM `d1`.`t`", [ID])
hive_view("hive_lateral", "", "SELECT `t`.`id`, `x`.`e` FROM `d1`.`t` LATERAL VIEW explode(array(1,2)) `x` AS `e`",
          [ID, ("e", "int")])  # fmt: skip
hive_view("hive_double_quotes", "", 'SELECT `t`.`id`, "s" AS `s` FROM `d1`.`t`', [ID, ("s", "string")])
hive_view("hive_escape", "", r"SELECT 'a\tb' AS `s`", [("s", "string")])
hive_view("hive_grouping", "", "SELECT `t`.`id`, count(1) AS `n` FROM `d1`.`t` GROUP BY `t`.`id` WITH ROLLUP",
          [ID, ("n", "bigint")])  # fmt: skip
hive_view("hive_only_function", "", "SELECT nosuchfunction(`t`.`id`) AS `id` FROM `d1`.`t`", [ID])
hive_view("hive_materialized", "SELECT id FROM t", "SELECT `t`.`id` FROM `d1`.`t`", [ID], kind="MATERIALIZED_VIEW")
hive_view("presto", "/* Presto View: eyJvcmlnaW5hbFNxbCI6IlNFTEVDVCAxIn0= */", "/* Presto View */", [ID],
          parameters=(("presto_view", "true"), ("comment", "Presto View")))  # fmt: skip


# The ANSI mode a text runs in: the stored one, else by the version that made the view, or the reader's.
ANSI_TEXTS = {
    "cast": ("SELECT CAST(`t`.`name` AS INT) AS `x` FROM `d1`.`t`", "int"),
    "overflow": ("SELECT `t`.`id` + 2147483647 AS `x` FROM `d1`.`t`", "int"),
    "divide": ("SELECT `t`.`id` / 0 AS `x` FROM `d1`.`t`", "double"),
    "filter": ("SELECT `t`.`id` AS `x` FROM `d1`.`t` WHERE CAST(`t`.`name` AS INT) IS NULL", "int"),
    "join": ("SELECT `t`.`id` AS `x` FROM `d1`.`t` JOIN `d1`.`wide` ON CAST(`t`.`name` AS INT) IS NULL", "int"),
    "sort": ("SELECT `t`.`id` AS `x` FROM `d1`.`t` ORDER BY CAST(`t`.`name` AS INT), `t`.`id` LIMIT 1", "int"),
    "group": ("SELECT count(1) AS `x` FROM `d1`.`t` GROUP BY CAST(`t`.`name` AS INT)", "bigint"),
    "sum_argument": ("SELECT sum(CAST(`t`.`name` AS INT)) AS `x` FROM `d1`.`t`", "bigint"),
    "sum_overflow": ("SELECT sum(9223372036854775807) AS `x` FROM `d1`.`t`", "bigint"),
    "sum_decimal": ("SELECT sum(CAST(9e37 AS DECIMAL(38,0))) AS `x` FROM `d1`.`t`", "decimal(38,0)"),
    "window_sum": ("SELECT sum(9223372036854775807) OVER () AS `x` FROM `d1`.`t`", "bigint"),
    "subquery": ("SELECT (SELECT max(CAST(`t`.`name` AS INT)) FROM `d1`.`t`) AS `x`", "int"),
    "element": ("SELECT element_at(array(1), 5) AS `x`", "int"),
    "size_null": ("SELECT size(CAST(NULL AS ARRAY<INT>)) AS `x`", "int"),
    "coercion": ("SELECT `t`.`name` = 1 AS `x` FROM `d1`.`t`", "boolean"),
}
STORED = {
    "off": {f"view.sqlConfig.{ANSI}": "false", "spark.sql.create.version": "4.2.0"},
    "on": {f"view.sqlConfig.{ANSI}": "true", "spark.sql.create.version": "4.2.0"},
    "none_v4": {"spark.sql.create.version": "4.0.0"},
    "none_v3": {"spark.sql.create.version": "3.5.9"},
    "none": {},
}


def read_both(name, stored):
    """The view read in either mode: each mode is set for the reader and taken back."""
    reads = {}
    for reader in ("true", "false"):
        spark.conf.set(ANSI, reader)
        reads[reader] = result(f"SELECT * FROM d1.{name}")
        # The reader's own expression over the view keeps the reader's mode.
        reads[f"{reader}_cast"] = result(f"SELECT CAST(concat('q', CAST(x AS STRING)) AS INT) AS y FROM d1.{name}")
    spark.conf.unset(ANSI)
    ansi_reads.append({"name": name, "stored": stored, "metastore": metastore(name, "d1"), "reads": reads})


sql("USE default")
for op, (text, kind) in ANSI_TEXTS.items():
    # Every way to store the mode for one operator; the modes themselves for the rest.
    for stored in STORED if op in ("cast", "sum_overflow") else ("off", "on"):
        name = f"ansi_{op}_{stored}"
        hive_view(name, text, text, [("x", kind)], parameters=tuple(STORED[stored].items()))
        del cases[name]
        read_both(name, stored)
for name, inner, stored in (("ansi_off_over_on", "on", "off"), ("ansi_on_over_off", "off", "on")):
    text = f"SELECT `x`, CAST(concat('q', `x`) AS INT) AS `y` FROM `d1`.`ansi_cast_{inner}`"
    hive_view(name, text, text, [("x", "int"), ("y", "int")], parameters=tuple(STORED[stored].items()))
    del cases[name]
    read_both(name, stored)

print(f"{len(cases)} cases, {len(ansi_reads)} ANSI views")
