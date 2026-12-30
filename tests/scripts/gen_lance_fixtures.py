# SPDX-License-Identifier: Apache-2.0
"""Oracle-written Lance tables and statement results for the Lance connector's tests.

Runs lance-spark 0.9.0 (lance 14.0.3) on Spark 4.2.0. Run it inside the Spark image; it fetches the
bundle from Maven Central:

    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:/out" \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.2.0 --master 'local[2]' \
        --packages org.lance:lance-spark-bundle-4.2_2.13:0.9.0 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_lance_fixtures.py /out <mode>

``<mode>`` is one of ``types``, ``write``, ``saves``, ``refs``, ``alter``, ``dml``, ``maintain``, ``stream``,
``search``, ``vector``. Each writes ``<MODE>.json`` and leaves its tables under ``/out/wh``. The JSON maps a case to its
steps; a step has the statement, and either ``schema`` and ``rows`` or ``error``, and for steps that
name a table its ``state`` afterwards: the version and the number of files of each kind on disk. An
error is recorded as the oracle gave it, never replaced by a hand-written value.

Not a case: a write with ``max_row_per_file = 0`` panics in Lance's ``chunker.rs`` and aborts the whole
JVM, so nothing after it could be recorded.
"""

import base64
import datetime
import decimal
import json
import math
import os
import re
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

OUT, MODE = sys.argv[1], sys.argv[2]
WH = os.path.join(OUT, "wh")
CLOCK = {"created_at", "updated_at", "manifest_size", "bytes_removed"}

spark = (
    SparkSession.builder.config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
    .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
    .config("spark.sql.catalog.lance.impl", "dir")
    .config("spark.sql.catalog.lance.root", WH)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
cases = {}
steps = []


def case(name):
    """Starts a case; later steps belong to it."""
    global steps
    steps = cases.setdefault(name, [])


def value(v):
    """A JSON form that keeps the type's meaning (NaN, -0.0, bytes, times)."""
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v) or (v == 0 and math.copysign(1, v) < 0):
            return {"float": str(v)}
        return v
    if isinstance(v, (bytes, bytearray)):
        # A blob reference holds the table's folder name, which has a random prefix of eight hex digits.
        fixed = re.sub(rb"[0-9a-f]{8}_db\$", b"00000000_db$", bytes(v))
        return {"base64": base64.b64encode(fixed).decode()}
    if isinstance(v, str):
        # DESCRIBE EXTENDED prints the same folder name.
        return re.sub(r"\b[0-9a-f]{8}_db\$", "<id>_db$", v)
    if isinstance(v, decimal.Decimal):
        return {"decimal": str(v)}
    if isinstance(v, (datetime.datetime, datetime.date, datetime.timedelta)):
        return {type(v).__name__: str(v)}
    if hasattr(v, "asDict"):
        return {k: value(x) for k, x in zip(v.__fields__, v, strict=True)}
    if isinstance(v, dict):
        return {"map": [[value(k), value(x)] for k, x in v.items()]}
    if isinstance(v, (list, tuple)):
        return [value(x) for x in v]
    return v if v is None or isinstance(v, (bool, int)) else {type(v).__name__: str(v)}


def folder(table):
    """The table's folder: the directory catalog names it ``<hash>_db$<table>``."""
    hits = [d for d in os.listdir(WH) if d.endswith("$" + table) or d == table + ".lance"] if os.path.isdir(WH) else []
    return os.path.join(WH, hits[0]) if len(hits) == 1 else None


def state(table):
    root = folder(table)
    if root is None:
        return None
    if not os.path.isdir(os.path.join(root, "_versions")):
        return {"folder without versions": sorted(os.listdir(root))}

    def count(d):
        return len(os.listdir(os.path.join(root, d))) if os.path.isdir(os.path.join(root, d)) else 0

    names = [n[:-9] for n in os.listdir(os.path.join(root, "_versions")) if n.endswith(".manifest")]
    versions = sorted((2**64 - 1 - int(n)) if len(n) == 20 else int(n) for n in names)
    return {"versions": versions, "data": count("data"), "deletions": count("_deletions"), "indices": count("_indices")}


def stable(text):
    """Drops what changes from run to run: table folder hashes, object addresses and expression ids."""
    text = re.sub(r"\b[0-9a-f]{8}_db\$", "<id>_db$", text)
    text = re.sub(r"@[0-9a-f]{5,8}\b", "@<address>", text)
    return re.sub(r"#\d+L?\b", "#<n>", text)


def failure(e):
    def get(n):
        return getattr(e, n)() if hasattr(e, n) else None

    text = re.sub(r"/[^\s'\"]*wh/[^\s'\"]*", "<path>", str(e).split("\n\nJVM stacktrace")[0])
    # Also drop Py4J call numbers, task ids and the plan printed below the first line.
    text = re.sub(r"An error occurred while calling o\d+\.(\w+)\.\n: ", r"calling \1: ", text)
    text = stable(text.split("\n")[0])
    text = re.sub(r"(Job aborted due to stage failure): Task .*", r"\1", text)
    # Only the first line of the innermost cause: the stack below it names paths and line numbers.
    causes = [c for c in re.findall(r"Caused by: ([^\n]+)", str(e)) if "wh/" not in c]
    return {
        "cause": stable(causes[-1])[:300] if causes else None,
        "type": type(e).__name__,
        "class": get("getCondition"),
        "sqlstate": get("getSqlState"),
        "message": text[:600],
    }


def step(what, run, table=None):
    """Runs one step. ``run`` returns a DataFrame or None."""
    rec = {"step": what}
    try:
        df = run()
        if df is not None:
            rows = df.collect()
            if df.columns:
                rec["schema"] = df.schema.jsonValue()["fields"]
                rec["rows"] = [
                    {c: ("<volatile>" if c in CLOCK else value(x)) for c, x in zip(df.columns, r, strict=True)}
                    for r in rows
                ]
    except Exception as e:
        rec["error"] = failure(e)
    if table:
        rec["state"] = state(table)
    steps.append(rec)
    return "error" not in rec


def sql(text, table=None):
    return step(text, lambda: spark.sql(text), table)


def make(name, cols, props="", rows=None):
    sql(f"CREATE TABLE lance.db.{name} ({cols}) USING lance{' TBLPROPERTIES (' + props + ')' if props else ''}", name)
    if rows:
        sql(f"INSERT INTO lance.db.{name} SELECT * FROM VALUES {rows}", name)


META = "_rowid, _rowaddr, _fragid, _row_created_at_version, _row_last_updated_at_version"


def types():
    scalars = {
        "boolean": "true",
        "tinyint": "-128Y",
        "smallint": "32767S",
        "int": "-2147483648",
        "bigint": "9223372036854775807L",
        "float": "cast('NaN' as float)",
        "double": "-0.0D",
        "decimal(10,2)": "12345678.90BD",
        "decimal(38,18)": "1.000000000000000001BD",
        "string": "'h\u00e9llo'",
        "binary": "X'00FF'",
        "date": "DATE'1582-10-04'",
        "timestamp": "TIMESTAMP'1900-01-01 00:00:00.123456'",
        "timestamp_ntz": "TIMESTAMP_NTZ'9999-12-31 23:59:59.999999'",
        "char(5)": "'ab'",
        "varchar(5)": "'ab'",
        "interval day to second": "INTERVAL '1 02:03:04.5' DAY TO SECOND",
        "interval year to month": "INTERVAL '1-2' YEAR TO MONTH",
        "variant": "parse_json('{\"a\":1}')",
        "void": "null",
        "time(6)": "TIME'12:34:56.123456'",
        "array<int>": "array(1,null,3)",
        "array<float>": "array(1f,2f)",
        "map<string,int>": "map('a',1,'b',null)",
        "struct<a:int,b:struct<c:string>>": "named_struct('a',1,'b',named_struct('c','x'))",
        "array<struct<a:int>>": "array(named_struct('a',1),null)",
        "string collate utf8_lcase": "'Ab'",
        "geometry(4326)": "null",
        "geography(4326)": "null",
    }
    for i, (t, lit) in enumerate(scalars.items()):
        case(t)
        n = f"t{i}"
        if sql(f"CREATE TABLE lance.db.{n} (id INT NOT NULL, v {t}) USING lance", n):
            sql(f"INSERT INTO lance.db.{n} SELECT 1, {lit}", n)
            sql(f"INSERT INTO lance.db.{n} SELECT 2, null", n)
            sql(f"SELECT * FROM lance.db.{n} ORDER BY id")
    for ty, prop in (("float", ""), ("double", ""), ("float", "'v.arrow.float16'='true',"), ("int", "")):
        case(f"vector {ty} {prop}")
        n = f"vec_{ty}{'16' if prop else ''}"
        make(n, f"id INT, v ARRAY<{ty.upper()}>", f"{prop}'v.arrow.fixed-size-list.size'='2'")
        sql(f"INSERT INTO lance.db.{n} SELECT 1, array(cast(1.5 as {ty}), cast(2 as {ty}))", n)
        sql(f"INSERT INTO lance.db.{n} SELECT 2, null", n)
        sql(f"INSERT INTO lance.db.{n} SELECT 3, array(cast(1 as {ty}))", n)
        sql(f"INSERT INTO lance.db.{n} SELECT 4, array(cast(1 as {ty}), null)", n)
        sql(f"SELECT * FROM lance.db.{n} ORDER BY id")
        sql(f"DESCRIBE lance.db.{n}")
    for fmt in ("2.1", "2.2"):
        case(f"blob, format {fmt}")
        n = "blob_" + fmt.replace(".", "_")
        make(n, "id INT, b BINARY", f"'file_format_version'='{fmt}','b.lance.encoding'='blob'")
        sql(f"INSERT INTO lance.db.{n} VALUES (1, X'010203'), (2, null), (3, X'')", n)
        sql(f"SELECT * FROM lance.db.{n} ORDER BY id")
        sql(f"SELECT id, b__blob_pos, b__blob_size FROM lance.db.{n} ORDER BY id")
        sql(f"SELECT id, b.size, b.kind FROM lance.db.{n} ORDER BY id")
    case("NOT NULL")
    make("nn", "id INT NOT NULL", rows="(1)")
    sql("INSERT INTO lance.db.nn SELECT CAST(NULL AS INT)", "nn")
    case("column names")
    for i, c in enumerate(("a b", "c.d", "É", "A", "a``b", "")):
        make(f"name{i}", f"id INT, `{c}` INT", rows="(1,2)")
        sql(f"SELECT `{c.lower()}` FROM lance.db.name{i}")
    make("names", "a INT, A INT", rows="(1,2)")
    spark.conf.set("spark.sql.caseSensitive", "true")
    make("names_cs", "a INT, A INT", rows="(1,2)")
    sql("SELECT a, A FROM lance.db.names_cs")
    spark.conf.unset("spark.sql.caseSensitive")
    case("time(6), time type enabled")
    step("SET spark.sql.timeType.enabled=true", lambda: spark.conf.set("spark.sql.timeType.enabled", "true"))
    make("time_on", "id INT, v TIME(6)", rows="(1, TIME'12:34:56.123456')")
    sql("SELECT * FROM lance.db.time_on")
    case("defaults, generated and identity columns")
    sql("CREATE TABLE lance.db.dflt (id INT, v INT DEFAULT 7) USING lance", "dflt")
    sql("CREATE TABLE lance.db.gen (id INT, v INT GENERATED ALWAYS AS (id + 1)) USING lance", "gen")
    sql("CREATE TABLE lance.db.ident (id BIGINT GENERATED ALWAYS AS IDENTITY, v INT) USING lance", "ident")
    case("partitioned and bucketed")
    sql("CREATE TABLE lance.db.part (id INT, p INT) USING lance PARTITIONED BY (p)", "part")
    sql("CREATE TABLE lance.db.buck (id INT, p INT) USING lance CLUSTERED BY (p) INTO 2 BUCKETS", "buck")


def write():
    def df(a, b):
        return spark.range(a, b, 1, 1).select(
            F.col("id").cast("int").alias("id"), F.concat(F.lit("s"), "id").alias("s")
        )

    path = OUT + "/wh/path.lance"
    case("path, each save mode")
    for mode in ("errorifexists", "errorifexists", "ignore", "append", "overwrite"):
        step(f"save mode {mode}", lambda m=mode: df(0, 3).write.format("lance").mode(m).save(path), "path")
        step("read", lambda: spark.read.format("lance").load(path).orderBy("id"))
    step("read missing path", lambda: spark.read.format("lance").load(OUT + "/wh/none.lance"))
    case("catalog table writers")
    step("saveAsTable", lambda: df(0, 2).write.format("lance").saveAsTable("lance.db.sat"), "sat")
    step("saveAsTable again", lambda: df(0, 2).write.format("lance").saveAsTable("lance.db.sat"), "sat")
    for mode in ("append", "overwrite"):
        step(
            f"saveAsTable {mode}",
            lambda m=mode: df(5, 6).write.format("lance").mode(m).saveAsTable("lance.db.sat"),
            "sat",
        )
    step("insertInto", lambda: df(6, 7).write.insertInto("lance.db.sat"), "sat")
    step("writeTo append", lambda: df(7, 8).writeTo("lance.db.sat").append(), "sat")
    step("writeTo overwrite true", lambda: df(8, 9).writeTo("lance.db.sat").overwrite(F.lit(True)), "sat")
    step("writeTo overwrite id = 8", lambda: df(8, 9).writeTo("lance.db.sat").overwrite(F.col("id") == 8), "sat")
    step("writeTo overwritePartitions", lambda: df(9, 10).writeTo("lance.db.sat").overwritePartitions(), "sat")
    step("writeTo create", lambda: df(0, 1).writeTo("lance.db.wtc").using("lance").create(), "wtc")
    step("writeTo replace", lambda: df(1, 2).writeTo("lance.db.wtc").using("lance").replace(), "wtc")
    step("writeTo createOrReplace", lambda: df(2, 3).writeTo("lance.db.wtc").using("lance").createOrReplace(), "wtc")
    sql("SELECT * FROM lance.db.wtc")
    sql("SELECT * FROM lance.db.sat ORDER BY id")
    case("CTAS and replace")
    sql("CREATE TABLE lance.db.ctas USING lance AS SELECT 1 AS id", "ctas")
    sql("CREATE TABLE lance.db.ctas USING lance AS SELECT 1 AS id", "ctas")
    sql("CREATE TABLE IF NOT EXISTS lance.db.ctas USING lance AS SELECT 2 AS id", "ctas")
    sql("CREATE OR REPLACE TABLE lance.db.ctas USING lance AS SELECT 'x' AS s", "ctas")
    sql("SELECT * FROM lance.db.ctas")
    sql("SELECT * FROM lance.db.ctas VERSION AS OF 1")
    sql("TRUNCATE TABLE lance.db.ctas", "ctas")
    sql("INSERT INTO lance.db.ctas SELECT 'x' WHERE false", "ctas")
    sql("DROP TABLE lance.db.ctas", "ctas")
    sql("SHOW TABLES IN lance.db LIKE 'ctas'")
    sql("SELECT * FROM lance.db.ctas")
    sql("CREATE TABLE lance.db.ctas (n INT) USING lance", "ctas")
    sql("SELECT * FROM lance.db.ctas VERSION AS OF 1")
    sql("DROP TABLE lance.db.ctas PURGE", "ctas")
    case("schema of the written rows")
    make("sch", "id INT, s STRING", rows="(1,'a')")
    sql("INSERT INTO lance.db.sch (s, id) VALUES ('b', 2)", "sch")
    sql("INSERT INTO lance.db.sch (id) VALUES (3)", "sch")
    sql("INSERT INTO lance.db.sch BY NAME SELECT 'd' AS s, 4 AS id", "sch")
    sql("INSERT INTO lance.db.sch VALUES (1)", "sch")
    sql("INSERT INTO lance.db.sch VALUES (1, 'a', 2)", "sch")
    sql("INSERT INTO lance.db.sch VALUES ('no', 'a')", "sch")
    step("append, extra column", lambda: df(0, 1).withColumn("x", F.lit(1)).writeTo("lance.db.sch").append(), "sch")
    step(
        "append, extra column, mergeSchema",
        lambda: df(0, 1).withColumn("x", F.lit(1)).writeTo("lance.db.sch").option("mergeSchema", "true").append(),
        "sch",
    )
    step(
        "append by path, extra column",
        lambda: df(0, 1).withColumn("x", F.lit(1)).write.format("lance").mode("append").save(path),
        "path",
    )
    step(
        "overwrite by path, other schema",
        lambda: spark.range(2).write.format("lance").mode("overwrite").save(path),
        "path",
    )
    sql("SELECT * FROM lance.db.sch ORDER BY id, s")
    case("options")
    for k, v in (
        ("max_row_per_file", "2"),
        ("max_rows_per_group", "1"),
        ("max_bytes_per_file", "1"),
        ("batch_size", "1"),
        ("file_format_version", "2.0"),
        ("file_format_version", "2.1"),
        ("file_format_version", "2.2"),
        ("file_format_version", "legacy"),
        ("file_format_version", "9.9"),
        ("enable_stable_row_ids", "true"),
        ("max_row_per_file", "x"),
        ("no_such_option", "1"),
    ):
        n = "o_" + re.sub(r"\W", "_", k + "_" + v)
        step(
            f"write 5 rows with {k}={v}",
            lambda k=k, v=v, n=n: df(0, 5).writeTo(f"lance.db.{n}").using("lance").option(k, v).create(),
            n,
        )
        sql(f"SELECT id, {META} FROM lance.db.{n} ORDER BY id")
        sql(f"SHOW TBLPROPERTIES lance.db.{n}")
    case("stable row ids as a write option")
    for how in ("option", "tableProperty"):
        n = f"srid_{how}"
        step(
            f"create with {how}",
            lambda how=how, n=n: getattr(df(0, 2).writeTo(f"lance.db.{n}").using("lance"), how)(
                "enable_stable_row_ids", "true"
            ).create(),
            n,
        )
        sql(f"INSERT INTO lance.db.{n} VALUES (2, 's2')", n)
        sql(f"SELECT id, {META} FROM lance.db.{n} ORDER BY id")
    case("read options")
    for k, v in (
        ("version", "1"),
        ("version", "9"),
        ("batch_size", "0"),
        ("batch_size", "2"),
        ("pushDownFilters", "false"),
        ("no_such_option", "1"),
    ):
        step(f"read with {k}={v}", lambda k=k, v=v: spark.read.option(k, v).table("lance.db.sat").orderBy("id"))


def saves():
    """Saves by path: which modes make a table, and which columns a table accepts."""

    def save(name, mode, df, **options):
        step(
            f"{mode} {name}: "
            + ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in df.schema)
            + "".join(f", option {k}={v}" for k, v in options.items()),
            lambda: df.write.format("lance").mode(mode).options(**options).save(f"{WH}/{name}.lance"),
            name,
        )

    def read(name):
        def rows():
            df = spark.read.format("lance").load(f"{WH}/{name}.lance")
            return df.orderBy(*df.columns)

        step(f"read {name}", rows)

    def one(value, data_type, nullable=True, metadata=None):
        field = T.StructField("c", data_type, nullable, metadata)
        return spark.createDataFrame([(value,)], T.StructType([field]))

    case("a missing path, each save mode")
    for mode in ("append", "overwrite", "ignore", "errorifexists"):
        save(f"new_{mode}", mode, spark.sql("SELECT 1 AS id"))
        read(f"new_{mode}")
    case("columns of an append")
    save("cols", "errorifexists", spark.sql("SELECT 1 AS id, 'a' AS name"))
    for query in (
        "SELECT 2 AS id",
        "SELECT 'c' AS name, 3 AS id",
        "SELECT 4L AS id, 'd' AS name",
        "SELECT 'x' AS id, 'd' AS name",
    ):
        save("cols", "append", spark.sql(query))
    read("cols")
    case("an overwrite with other columns")
    save("cols", "overwrite", spark.sql("SELECT 7 AS other"))
    read("cols")
    case("NOT NULL columns")
    save("nn", "errorifexists", one(1, T.IntegerType(), nullable=False))
    save("nn", "append", one(None, T.IntegerType()))
    read("nn")
    sql("CREATE TABLE lance.db.nns (c INT NOT NULL) USING lance", "nns")
    for mode in ("append", "overwrite"):
        step(
            f"{mode} NULL by path into a table made with NOT NULL",
            lambda m=mode: one(None, T.IntegerType()).write.format("lance").mode(m).save(folder("nns")),
            "nns",
        )
    case("vectors and column metadata")
    floats = T.ArrayType(T.FloatType())
    save("vec", "errorifexists", one([1.0, 2.0], floats, metadata={"arrow.fixed-size-list.size": 2}))
    read("vec")
    save("vec", "overwrite", one([3.0, 4.0], floats))
    save("vec", "append", one([5.0], floats))
    read("vec")
    save("vec_option", "errorifexists", one([1.0, 2.0], floats), **{"c.arrow.fixed-size-list.size": "2"})
    read("vec_option")
    save("meta", "errorifexists", one(1, T.IntegerType(), metadata={"comment": "hello", "k": 1}))
    read("meta")


def refs():
    for name, props in (("r", ""), ("rs", "'enable_stable_row_ids'='true'")):
        case("versions" + (", stable row ids" if props else ""))
        make(name, "id INT", props, "(1)")
        sql(f"INSERT INTO lance.db.{name} VALUES (2)", name)
        sql(f"DELETE FROM lance.db.{name} WHERE id = 1", name)
        for v in ("0", "1", "2", "3", "4", "5", "'3'", "'x'", "-1"):
            sql(f"SELECT * FROM lance.db.{name} VERSION AS OF {v} ORDER BY id")
        sql(f"SELECT * FROM lance.db.{name} TIMESTAMP AS OF '1990-01-01'")
        sql(f"SELECT * FROM lance.db.{name} TIMESTAMP AS OF '2990-01-01' ORDER BY id")
        sql(f"SELECT id, {META} FROM lance.db.{name} ORDER BY id")
    case("other names for the history")
    for suffix in ("history", "versions", "snapshots", "files", "fragments", "tags", "branches"):
        sql(f"SELECT * FROM lance.db.r.{suffix}")
    sql("DESCRIBE HISTORY lance.db.r")
    case("tags")
    t = "ALTER TABLE lance.db.r"
    sql(f"{t} CREATE TAG latest")
    for s in (
        "one AS OF VERSION 2",
        "one AS OF VERSION 3",
        "IF NOT EXISTS one AS OF VERSION 3",
        "none AS OF VERSION 99",
        "copy AS OF TAG one",
        "`a b`",
        "`123`",
    ):
        sql(f"{t} CREATE TAG {s}", "r")
    sql("SHOW TAGS FROM lance.db.r")
    for how in (
        "SELECT * FROM lance.db.r VERSION AS OF 'one'",
        "SELECT * FROM lance.db.r VERSION AS OF 'nope'",
        "SELECT * FROM lance.db.r.tag_one",
        "SELECT * FROM lance.db.r VERSION AS OF '123'",
    ):
        sql(how)
    step("read with tag=one", lambda: spark.read.option("tag", "one").table("lance.db.r"))
    step("read with tag=nope", lambda: spark.read.option("tag", "nope").table("lance.db.r"))
    step(
        "read with tag=one and version=3",
        lambda: spark.read.option("tag", "one").option("version", "3").table("lance.db.r"),
    )
    sql(f"{t} DROP TAG one")
    sql(f"{t} DROP TAG one")
    sql(f"{t} DROP TAG IF EXISTS one")
    case("branches")
    for s in (
        "b1",
        "b1",
        "IF NOT EXISTS b1",
        "b2 AS OF VERSION 2",
        "b3 AS OF BRANCH b2",
        "b4 AS OF TAG latest",
        "main",
        "`x/y`",
    ):
        sql(f"{t} CREATE BRANCH {s}", "r")
    sql("SHOW BRANCHES FROM lance.db.r")
    step("read with branch=b2", lambda: spark.read.option("branch", "b2").table("lance.db.r"))
    sql("SELECT * FROM lance.db.r VERSION AS OF 'b2'")
    sql("SELECT * FROM lance.db.r.branch_b2")
    sql("INSERT INTO lance.db.r.branch_b2 VALUES (9)", "r")
    step(
        "append with branch=b2",
        lambda: spark.range(1).selectExpr("cast(9 as int) id").writeTo("lance.db.r").option("branch", "b2").append(),
        "r",
    )
    step("read with branch=b2", lambda: spark.read.option("branch", "b2").table("lance.db.r"))
    sql("SELECT * FROM lance.db.r ORDER BY id")
    for s in ("b2", "b3", "b2", "IF EXISTS nope", "main"):
        sql(f"{t} DROP BRANCH {s}")
    sql("SHOW BRANCHES FROM lance.db.r")


def alter():
    case("columns")
    make("a", "id INT NOT NULL, s STRING, st STRUCT<x:INT>, f FLOAT", rows="(1,'a',named_struct('x',1),1f)")
    t = "ALTER TABLE lance.db.a"
    for s in (
        "ADD COLUMN n BIGINT",
        "ADD COLUMNS (n1 INT COMMENT 'c', n2 STRING)",
        "ADD COLUMN nn INT NOT NULL",
        "ADD COLUMN d INT DEFAULT 5",
        "ADD COLUMN first INT FIRST",
        "ADD COLUMN after INT AFTER id",
        "ADD COLUMN st.y INT",
        "ADD COLUMN s INT",
        "ADD COLUMN S INT",
        "RENAME COLUMN s TO s2",
        "RENAME COLUMN st.x TO x2",
        "RENAME COLUMN s TO id",
        "ALTER COLUMN id TYPE BIGINT",
        "ALTER COLUMN id TYPE STRING",
        "ALTER COLUMN f TYPE DOUBLE",
        "ALTER COLUMN id COMMENT 'key'",
        "ALTER COLUMN id DROP NOT NULL",
        "ALTER COLUMN s SET NOT NULL",
        "ALTER COLUMN s FIRST",
        "DROP COLUMN f",
        "DROP COLUMN nope",
        "DROP COLUMN IF EXISTS nope",
        "DROP COLUMN st.x",
        "DROP COLUMNS (s, f)",
    ):
        sql(f"{t} {s}", "a")
    sql("DESCRIBE lance.db.a")
    sql("SELECT * FROM lance.db.a")
    sql("INSERT INTO lance.db.a SELECT * FROM lance.db.a", "a")
    sql("SELECT * FROM lance.db.a VERSION AS OF 2")
    case("properties and names")
    for s in (
        "SET TBLPROPERTIES ('k'='v','env'='x')",
        "UNSET TBLPROPERTIES ('k')",
        "UNSET TBLPROPERTIES ('nope')",
        "UNSET TBLPROPERTIES IF EXISTS ('nope')",
        "SET TBLPROPERTIES ('enable_stable_row_ids'='true')",
        "RENAME TO lance.db.a2",
        "SET LOCATION '/tmp/x'",
    ):
        sql(f"{t} {s}", "a")
        sql("SHOW TBLPROPERTIES lance.db.a")
    sql("COMMENT ON TABLE lance.db.a IS 'c'", "a")
    case("primary key")
    make("pk", "id INT NOT NULL, b INT, s STRUCT<x:INT> NOT NULL", rows="(1,1,named_struct('x',1))")
    for c in ("b", "s", "nope", "id, id", "id", "id"):
        sql(f"ALTER TABLE lance.db.pk SET UNENFORCED PRIMARY KEY ({c})", "pk")
    sql("INSERT INTO lance.db.pk VALUES (1,2,named_struct('x',1))", "pk")
    sql("SELECT * FROM lance.db.pk ORDER BY b")
    sql("DESCRIBE EXTENDED lance.db.pk")
    case("columns from a view")
    make("bf", "id INT, s STRING", rows="(1,'a'),(2,'b'),(3,'c')")
    sql("CREATE OR REPLACE TEMP VIEW v AS SELECT _rowaddr, _fragid, id * 10 AS x FROM lance.db.bf WHERE id < 3")
    sql("ALTER TABLE lance.db.bf ADD COLUMNS x FROM v", "bf")
    sql("CREATE OR REPLACE TEMP VIEW u AS SELECT _rowaddr, _fragid, 'new' AS s FROM lance.db.bf WHERE id = 2")
    sql("ALTER TABLE lance.db.bf UPDATE COLUMNS s FROM u", "bf")
    sql(f"SELECT *, {META} FROM lance.db.bf ORDER BY id")


def dml():
    for stable in (False, True):
        tag, p = ("s", "'enable_stable_row_ids'='true'") if stable else ("n", "")
        label = "stable row ids" if stable else "no stable row ids"

        def look(name):
            sql(f"SELECT *, {META} FROM lance.db.{name} ORDER BY id, s")

        def fresh(name, stable=stable, look=look):
            step(
                "create",
                lambda: (
                    spark.range(0, 6, 1, 1)
                    .selectExpr("cast(id as int) id", "concat('s', id) s", "cast(id % 2 as int) k")
                    .writeTo(f"lance.db.{name}")
                    .using("lance")
                    .tableProperty("enable_stable_row_ids", str(stable).lower())
                    .option("enable_stable_row_ids", str(stable).lower())
                    .create()
                ),
                name,
            )
            look(name)

        for kind, stmts in {
            "delete": [
                "DELETE FROM {t} WHERE id = 1",
                "DELETE FROM {t} WHERE id = 99",
                "DELETE FROM {t} WHERE id IN (SELECT 2)",
                "DELETE FROM {t} WHERE s LIKE '%3' OR k IS NULL",
                "DELETE FROM {t}",
                "INSERT INTO {t} VALUES (7,'x',null)",
            ],
            "update": [
                "UPDATE {t} SET s = 'u' WHERE id = 1",
                "UPDATE {t} SET s = 'u' WHERE id = 99",
                "UPDATE {t} SET s = s",
                "UPDATE {t} SET id = id + 1 WHERE k = 0",
                "UPDATE {t} SET nope = 1",
                "UPDATE {t} SET id = 'x'",
            ],
            "merge": [
                "MERGE INTO {t} t USING (SELECT * FROM VALUES (1,'m',1),(9,'n',1) v(id,s,k)) v ON t.id = v.id "
                "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
                "MERGE INTO {t} t USING (SELECT 2 id) v ON t.id = v.id "
                "WHEN MATCHED THEN DELETE WHEN NOT MATCHED BY SOURCE AND t.id > 4 THEN UPDATE SET s = 'nms'",
                "MERGE INTO {t} t USING (SELECT * FROM VALUES (3,'a'),(3,'b') v(id,s)) v ON t.id = v.id "
                "WHEN MATCHED THEN UPDATE SET s = v.s",
                "MERGE INTO {t} t USING (SELECT 50 id) v ON t.id = v.id WHEN MATCHED THEN DELETE",
                "MERGE WITH SCHEMA EVOLUTION INTO {t} t USING (SELECT 3 id, 'e' s, 0 k, 1 extra) v ON t.id = v.id "
                "WHEN MATCHED THEN UPDATE SET *",
            ],
        }.items():
            case(f"{kind}, {label}")
            n = f"{kind}_{tag}"
            fresh(n)
            for s in stmts:
                sql(s.format(t=f"lance.db.{n}"), n)
                look(n)
        case(f"metadata columns, {label}")
        n = f"meta_{tag}"
        fresh(n)
        sql(f"INSERT INTO lance.db.{n} VALUES (6, 's6', 0)", n)
        for w in (
            "_rowid = 3",
            "_rowid IN (0, 6, 99)",
            "_rowid > 4",
            "_fragid = 1",
            "_rowaddr = 4294967296",
            "_row_created_at_version = 1",
            "_row_last_updated_at_version > 1",
        ):
            sql(f"SELECT id FROM lance.db.{n} WHERE {w} ORDER BY id")
        sql(f"INSERT INTO lance.db.{n} (id, _rowid) VALUES (1, 1)", n)
        make(f"clash_{tag}", "_rowid INT", p)


def vacuum(n, stable, options, tagged):
    """Four versions and one deletion file, then one VACUUM: the history is new for every option."""
    t = f"lance.db.{n}"
    make(n, "id INT", f"'enable_stable_row_ids'='{str(stable).lower()}'", "(1),(2)")
    if tagged:
        sql(f"ALTER TABLE {t} CREATE TAG keep")
    sql(f"INSERT INTO {t} VALUES (3)", n)
    sql(f"DELETE FROM {t} WHERE id = 1", n)
    sql(f"VACUUM {t}{f' WITH ({options})' if options else ''}", n)
    for v in ("1", "2", "4"):
        sql(f"SELECT * FROM {t} VERSION AS OF {v} ORDER BY id")
    if tagged:
        sql(f"SELECT * FROM {t} VERSION AS OF 'keep' ORDER BY id")


def maintain():
    for stable in (False, True):
        tag, label = ("s", "stable row ids") if stable else ("n", "no stable row ids")
        t = f"lance.db.m_{tag}"
        n = f"m_{tag}"

        def look(t=t):
            sql(f"SELECT id, {META} FROM {t} ORDER BY id")

        case(f"optimize, {label}")
        make(n, "id INT", f"'enable_stable_row_ids'='{str(stable).lower()}'")
        for i in range(4):
            sql(f"INSERT INTO {t} SELECT cast(id as int) FROM range({i * 3}, {i * 3 + 3}, 1, 1)", n)
        sql(f"DELETE FROM {t} WHERE id = 1", n)
        look()
        for w in (
            "(target_rows_per_fragment = 6)",
            "",
            "",
            "(target_rows_per_fragment = 0)",
            "(no_such = 1)",
            "(num_threads = 'x')",
            "(defer_index_remap = true)",
        ):
            sql(f"OPTIMIZE {t}{' WITH ' + w if w else ''}", n)
            look()
        for i, w in enumerate(
            (
                "",
                "before_version = 3",
                "before_version = 999",
                "before_version = 0",
                "before_version = -1",
                "no_such = 1",
                "before_timestamp_millis = 1",
                "before_timestamp_millis = 99999999999999",
                "delete_unverified = true",
                "retain_versions = 2",
                "before_version = 'x'",
            )
        ):
            case(f"vacuum ({w}), {label}")
            vacuum(f"v{i}_{tag}", stable, w, False)
        for i, w in enumerate(("", "error_if_tagged_old_versions = true", "error_if_tagged_old_versions = false")):
            case(f"vacuum ({w}) with a tag, {label}")
            vacuum(f"vt{i}_{tag}", stable, w, True)
    case("indexes")
    make("ix", "id INT, s STRING", rows="(1,'a'),(2,'b'),(3,null)")
    for s in (
        "i1 USING btree (id)",
        "i1 USING btree (id)",
        "z1 USING zonemap (id)",
        "f1 USING fts (s)",
        "x1 USING nosuch (id)",
        "y1 USING btree (nope)",
    ):
        sql(f"ALTER TABLE lance.db.ix CREATE INDEX {s}", "ix")
    sql("SHOW INDEXES FROM lance.db.ix")
    sql("SELECT id FROM lance.db.ix WHERE id = 2")
    sql("ALTER TABLE lance.db.ix OPTIMIZE INDEX i1", "ix")
    sql("ALTER TABLE lance.db.ix DROP INDEX i1", "ix")
    sql("ALTER TABLE lance.db.ix DROP INDEX i1", "ix")


def stream():
    case("streaming")
    make("st", "id INT", rows="(1)")

    def sink(target):
        q = (
            spark.readStream.format("rate-micro-batch")
            .option("rowsPerBatch", 2)
            .load()
            .selectExpr("cast(value as int) id")
            .writeStream.format("lance")
            .option("checkpointLocation", OUT + "/cp-" + target)
            .trigger(availableNow=True)
        )
        q = q.toTable("lance.db.st") if target == "table" else q.start(OUT + "/wh/sink.lance")
        q.awaitTermination(120)

    def source(df):
        q = df.writeStream.format("memory").queryName("mem").trigger(availableNow=True).start()
        q.awaitTermination(120)
        return spark.table("mem")

    step("readStream.table", lambda: source(spark.readStream.table("lance.db.st")))
    step("readStream.format(lance).load(path)", lambda: source(spark.readStream.format("lance").load(folder("st"))))
    step("writeStream.toTable", lambda: sink("table"), "st")
    step("writeStream.start(path)", lambda: sink("path"))


def search():
    """Full-text search: the table functions, the documented predicates, and the index behind them."""
    docs = (
        "(1,'red fox','the quick brown fox jumps over the lazy dog'),(2,'blue dog','a lazy dog sleeps'),"
        "(3,'fox','fox fox fox'),(4,null,null),(5,'Red','brown bread and brown butter'),(6,'','Foxes running, FOX!')"
    )

    def find(args, table="d", what="*", tail=""):
        sql(f"SELECT {what} FROM SEARCH(table => 'lance.db.{table}', {args}){tail}")

    body = "search_columns => array('body')"
    case("SEARCH without an index")
    make("n", "id INT, title STRING, body STRING", rows=docs)
    find(f"query => 'fox', {body}", "n")
    find(f"query => 'lazy dog', {body}", "n")
    find("query => 'fox', search_columns => array('title', 'body')", "n")
    find("query => 'fox', search_columns => array('id')", "n")
    case("index")
    make("d", "id INT, title STRING, body STRING", rows=docs)
    sql("ALTER TABLE lance.db.d CREATE INDEX fb USING fts (body) WITH (with_position = true)", "d")
    sql("ALTER TABLE lance.db.d CREATE INDEX ft USING fts (title)", "d")
    sql("SHOW INDEXES FROM lance.db.d")
    make("o", "id INT, body STRING", rows="(1,'the Running foxes'),(2,'caf\u00e9 fox')")
    for i, opt in enumerate(
        (
            "nosuch = 1",
            "base_tokenizer = 'whitespace'",
            "base_tokenizer = 'nosuch'",
            "language = 'Klingon'",
            "stem = 'maybe'",
            "stem = false, remove_stop_words = false, lower_case = false, ascii_folding = false",
        )
    ):
        sql(f"ALTER TABLE lance.db.o CREATE INDEX o{i} USING fts (body) WITH ({opt})", "o")
        for word in ("the", "running", "Running", "fox", "cafe"):
            find(f"query => '{word}', {body}", "o", "id")
        sql(f"ALTER TABLE lance.db.o DROP INDEX o{i}", "o")
    sql("ALTER TABLE lance.db.d CREATE INDEX bad USING fts (id)", "d")
    sql("ALTER TABLE lance.db.d CREATE INDEX bad USING fts (title, body)", "d")
    case("SEARCH")
    for q in ("fox", "FOX", "fox dog", "brown", "the", "nosuch", "", '"lazy dog"', "+fox -quick"):
        find(f"query => '{q}', {body}")
    find(f"query => null, {body}")
    find(f"query => concat('f', 'ox'), {body}")
    find("query => 'fox'")
    find("query => 'fox', search_columns => array()")
    find("query => 'fox', search_columns => 'body'")
    find("query => 'fox', search_columns => array('nosuch')")
    find("query => 'fox', search_columns => array('title', 'body')")
    find(body)
    find(f"query => 'fox', {body}, nosuch => 1")
    find(f"query => 'fox', {body}, query => 'dog'")
    for n in ("1", "0", "-1", "'2'", "null", "1 + 1"):
        find(f"query => 'fox', {body}, num_results => {n}")
    sql("SELECT * FROM SEARCH()")
    sql("SELECT * FROM SEARCH('lance.db.d', 'fox', array('body'))")
    sql(f"SELECT * FROM SEARCH(table => 'lance.db.nosuch', query => 'fox', {body})")
    sql(f"SELECT * FROM SEARCH(table => lance.db.d, query => 'fox', {body})")
    sql(f"SELECT * FROM SEARCH(table => TABLE(lance.db.d), query => 'fox', {body})")
    case("SEARCH in a query")
    find(f"query => 'fox', {body}", what="id, _score", tail=" WHERE id > 1 ORDER BY id")
    find(f"query => 'fox', {body}, num_results => 1", what="id", tail=" WHERE id = 1")
    find(f"query => 'fox', {body}", what="count(*), max(_score)")
    find(f"query => 'fox', {body}", what="s.id, d.title", tail=" s JOIN lance.db.d d ON s.id = d.id ORDER BY s.id")
    case("ties and the default number of rows")
    make("many", "id INT, body STRING")
    sql("INSERT INTO lance.db.many SELECT cast(id as int), 'fox' FROM range(0, 12, 1, 1)", "many")
    sql("ALTER TABLE lance.db.many CREATE INDEX m USING fts (body)", "many")
    find(f"query => 'fox', {body}", "many", "count(*), min(_score), max(_score)")
    find(f"query => 'fox', {body}, num_results => 100", "many", "id, _score", " ORDER BY id")
    case("rows written after the index")
    sql("INSERT INTO lance.db.d VALUES (7, 'late', 'a late fox')", "d")
    find(f"query => 'fox', {body}", what="id", tail=" ORDER BY id")
    sql("DELETE FROM lance.db.d WHERE id = 3", "d")
    find(f"query => 'fox', {body}", what="id", tail=" ORDER BY id")
    sql("ALTER TABLE lance.db.d OPTIMIZE INDEX fb", "d")
    find(f"query => 'fox', {body}", what="id, _score", tail=" ORDER BY id")
    case("documented predicates")
    sql("SHOW FUNCTIONS LIKE '*lance*'")
    sql("SHOW FUNCTIONS LIKE '*search*'")
    sql("SHOW USER FUNCTIONS IN lance.db")
    for f in (
        "lance_match(body, 'fox')",
        "lance_match_phrase(body, 'lazy dog')",
        "lance_multi_match('fox', title, body)",
    ):
        for prefix in ("", "lance.", "lance.db.", "lance.system."):
            sql(f"SELECT id FROM lance.db.d WHERE {prefix}{f} ORDER BY id")
    sql("USE lance.db")
    sql("SELECT id FROM d WHERE lance_match(body, 'fox')")
    sql("USE spark_catalog.default")
    case("qualified predicates in a query")
    for cond in (
        "lance.lance_match(body, 'fox dog')",
        "lance.lance_match(body, 'fox dog', 'operator=and')",
        "lance.lance_match(body, 'fx', 'fuzziness=2')",
        "lance.lance_match(body, 'fox', 'nosuch=1')",
        "lance.lance_match(body, 'fox', 'nosuch')",
        "lance.lance_match(body, '')",
        "lance.lance_match(body, null)",
        "lance.lance_match(body, title)",
        "lance.lance_match(id, 'fox')",
        "lance.lance_match(body)",
        "lance.lance_match(upper(body), 'fox')",
        "lance.lance_match_phrase(body, 'dog lazy')",
        "lance.lance_match_phrase(body, 'quick fox')",
        "lance.lance_match_phrase(body, 'quick fox', 'slop=1')",
        "lance.lance_match_phrase(body, 'quick fox', 1)",
        "lance.lance_match_phrase(title, 'red fox')",
        "lance.lance_multi_match('fox dog', title, body)",
        "lance.lance_multi_match('fox')",
        "lance.lance_match(body, 'fox') AND id > 1",
        "lance.lance_match(body, 'fox') OR id = 5",
        "NOT lance.lance_match(body, 'fox')",
        "lance.lance_match(body, 'fox') AND lance.lance_match(title, 'red')",
    ):
        sql(f"SELECT id FROM lance.db.d WHERE {cond} ORDER BY id")
    sql("SELECT id, _score FROM lance.db.d WHERE lance.lance_match(body, 'fox') ORDER BY id")
    sql("SELECT id, _score FROM lance.db.d ORDER BY id")
    sql("SELECT id, lance.lance_match(body, 'fox') FROM lance.db.d ORDER BY id")
    sql("SELECT id FROM lance.db.n WHERE lance.lance_match(body, 'fox') ORDER BY id")
    sql("SELECT id FROM lance.db.n WHERE lance.lance_match_phrase(body, 'lazy dog') ORDER BY id")
    sql("SELECT id FROM VALUES (1, 'fox') t(id, body) WHERE lance.lance_match(body, 'fox')")


def vector():
    """Vector and hybrid search. lance-spark's SQL cannot create a vector index, so every search here scans."""
    point = "array(cast(3 as float), cast(3 as float))"

    def near(args, table="v", what="*", tail=""):
        sql(f"SELECT {what} FROM VECTOR_SEARCH(table => 'lance.db.{table}', {args}){tail}")

    case("VECTOR_SEARCH")
    size = "'v.arrow.fixed-size-list.size'='2'"
    make("v", "id INT, s STRING, v ARRAY<FLOAT>", size)
    sql(
        "INSERT INTO lance.db.v SELECT cast(id as int), concat('w', id % 5), "
        "array(cast(id as float), cast(id * id % 7 as float)) FROM range(0, 40, 1, 1)",
        "v",
    )
    q, on = f"query_vector => {point}", "vector_column => 'v'"
    near(f"{q}, {on}", what="id, _distance", tail=" ORDER BY _distance, id")
    near(f"{q}, {on}, num_results => 2")
    near(f"{q}, {on}, num_results => 2, bypass_vector_index => true")
    near(f"{q}, {on}, num_results => 2, nosuch => 1")
    near(f"{q}, num_results => 2")
    near(f"{on}, num_results => 2")
    near(f"{q}, vector_column => 'nosuch', num_results => 2")
    near(f"{q}, vector_column => 's', num_results => 2")
    for n in ("0", "-1", "'2'", "null", "1 + 1"):
        near(f"{q}, {on}, num_results => {n}", what="id, _distance")
    for vec in (
        "array(3, 3)",
        "array(3.0, 3.0)",
        "array(3.0D, 3.0D)",
        "array(cast(3 as float))",
        "array()",
        "null",
        "array(cast(3 as float), null)",
        "array(cast('NaN' as float), cast(3 as float))",
        "'[3, 3]'",
    ):
        near(f"query_vector => {vec}, {on}, num_results => 2", what="id, _distance")
    for name in ("metric", "distance_type", "metric_type", "distance_metric"):
        for metric in ("l2", "cosine", "dot", "hamming", "nosuch"):
            near(f"{q}, {on}, num_results => 2, {name} => '{metric}'", what="id, _distance")
    for arg in ("nprobes => 1", "refine_factor => 1", "ef => 1", "k => 1", "filter => 'id > 9'", "where => 'id > 9'"):
        near(f"{q}, {on}, num_results => 2, {arg}")
    sql("SELECT * FROM VECTOR_SEARCH()")
    sql(f"SELECT * FROM VECTOR_SEARCH('lance.db.v', {point}, 'v', 3)")
    sql(f"SELECT * FROM VECTOR_SEARCH(table => 'lance.db.nosuch', {q}, {on})")
    near(f"{q}, {on}, num_results => 2", what="id", tail=" WHERE id > 3")
    case("vectors of other shapes")
    make("w", "id INT, v ARRAY<FLOAT>", size, "(1, array(1f, 1f)), (2, null), (3, array(5f, 5f))")
    near(f"{q}, {on}", "w", "id, _distance", " ORDER BY id")
    make("dbl", "id INT, v ARRAY<DOUBLE>", size, "(1, array(1d, 1d)), (2, array(5d, 5d))")
    near(f"{q}, {on}", "dbl", "id, _distance", " ORDER BY id")
    make("var", "id INT, v ARRAY<FLOAT>", "", "(1, array(1f, 1f)), (2, array(5f, 5f))")
    near(f"{q}, {on}", "var", "id, _distance", " ORDER BY id")
    make("e", "id INT, v ARRAY<FLOAT>", size)
    near(f"{q}, {on}", "e")
    case("vector index")
    for m in ("ivf_flat", "ivf_pq", "ivf_sq", "ivf_hnsw_pq", "ivf_hnsw_sq", "ivf_rq", "hnsw", "vector", "nosuch"):
        sql(f"ALTER TABLE lance.db.v CREATE INDEX vi USING {m} (v)", "v")
    sql("SHOW INDEXES FROM lance.db.v")
    case("HYBRID_SEARCH")
    make(
        "h",
        "id INT, body STRING, v ARRAY<FLOAT>",
        size,
        "(1,'red fox',array(3f,3f)),(2,'fox fox',array(9f,9f)),(3,'dog',array(3f,4f)),"
        "(4,null,array(4f,4f)),(5,'fox',null)",
    )

    def both(args, what="*", tail=""):
        sql(f"SELECT {what} FROM HYBRID_SEARCH(table => 'lance.db.h', {args}){tail}")

    text = "query => 'fox', search_columns => array('body')"
    both(f"{q}, {on}, {text}")
    sql("ALTER TABLE lance.db.h CREATE INDEX hb USING fts (body)", "h")
    both(f"{q}, {on}, {text}")
    both(f"{q}, {on}, {text}, num_results => 2")
    both(f"{q}, {on}, {text}, num_results => 1")
    for k in ("1", "0", "-1", "1.5"):
        both(f"{q}, {on}, {text}, rrf_k => {k}", "id, _relevance_score", " ORDER BY id")
    both(f"{q}, {on}, {text}, nosuch => 1")
    both(f"{q}, {on}")
    both(text)
    both(f"{q}, {on}, query => 'nosuch', search_columns => array('body')")
    both(f"{q}, {on}, {text}", "id, _relevance_score", " WHERE id > 1 ORDER BY id")
    sql("SELECT * FROM HYBRID_SEARCH()")


os.makedirs(WH, exist_ok=True)
spark.sql("CREATE NAMESPACE IF NOT EXISTS lance.db")
{
    "types": types,
    "write": write,
    "saves": saves,
    "refs": refs,
    "alter": alter,
    "dml": dml,
    "maintain": maintain,
    "stream": stream,
    "search": search,
    "vector": vector,
}[MODE]()
with open(os.path.join(OUT, MODE.upper() + ".json"), "w") as f:
    json.dump(cases, f, indent=1, ensure_ascii=False, sort_keys=True)
    f.write("\n")
