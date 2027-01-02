# SPDX-License-Identifier: Apache-2.0
"""What Spark + iceberg-spark-runtime 1.12.0 does for ``create_changelog_view`` and ``SELECT .. FROM t.changes``.

Writes ``changelog-view-spark-<version>.json`` to the folder given. ``{s0}`` stands for the id of a table's first
snapshot and ``{t0}`` for its time in ms; a row's ``_commit_snapshot_id`` is the snapshot's index. Run once per Spark
version, from ``tests/scripts`` (4.0.0 with ``4.0_2.13``; 3.5.9-scala2.12-java17-python3-ubuntu with ``3.5_2.12``)::

    docker run --rm -e TZ=UTC -v "$PWD:/scripts:ro" -v "$OUT:/out" --entrypoint /opt/spark/bin/spark-submit \\
      apache/spark:4.1.0 --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \\
      --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_changelog_view_goldens.py /out
"""

import json
import re
import sys

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record

OUT = sys.argv[1]
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.o.type", "hadoop")
    .config("spark.sql.catalog.o.warehouse", "/tmp/wh")
    .config("spark.sql.catalog.o.cache-enabled", "false")
    .config("spark.sql.catalog.c", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.c.type", "hadoop")
    .config("spark.sql.catalog.c.warehouse", "/tmp/wh")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.leafNodeDefaultParallelism", "1")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
sql = spark.sql
SNAPS: dict[str, list[int]] = {}
TIMES: dict[str, list[int]] = {}
RESULT: dict[str, object] = {}


def table(name, ddl, statements, props=""):
    sql(
        f"CREATE TABLE o.db.{name} ({ddl}) USING iceberg TBLPROPERTIES ('format-version'='2',"
        f"'write.distribution-mode'='none','write.delete.mode'='copy-on-write',"
        f"'write.update.mode'='copy-on-write','write.merge.mode'='copy-on-write'{props})"
    )
    for s in statements:
        sql(s.replace("$t", f"o.db.{name}"))
    note(name)


def note(name):
    rows = sql(
        f"SELECT snapshot_id, unix_millis(committed_at) ms FROM o.db.{name}.snapshots ORDER BY committed_at"
    ).collect()
    SNAPS[name] = [r[0] for r in rows]
    TIMES[name] = [r[1] for r in rows]


def fill(text, name):
    """``{s0}`` is the first snapshot's id, ``{t0}`` its time in ms, ``{t0-1}`` one ms before."""
    for i, (s, t) in enumerate(zip(SNAPS[name], TIMES[name], strict=True)):
        text = text.replace(f"{{s{i}}}", str(s)).replace(f"{{t{i}}}", str(t))
        text = text.replace(f"{{t{i}-1}}", str(t - 1)).replace(f"{{t{i}+1}}", str(t + 1))
    return text


def hide(text, name):
    for i, (s, t) in enumerate(zip(SNAPS[name], TIMES[name], strict=True)):
        text = text.replace(str(s), f"{{s{i}}}").replace(str(t), f"{{t{i}}}")
    text = re.sub(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(\+00:00|Z)?", "{time}", text)
    text = re.sub(r"(stage|task|TID) \d+(\.\d+)?", r"\1 {n}", text)
    return re.sub(r"\([0-9a-f]{12} executor driver\)", "({host} executor driver)", text)


def plain(x):
    """Binary as hex at any depth: PySpark 4.1 gives ``bytes``, older versions ``bytearray``."""
    if isinstance(x, (bytes, bytearray)):
        return x.hex()
    if isinstance(x, dict):
        return {str(k): plain(v) for k, v in sorted(x.items())}
    if isinstance(x, (list, tuple)):
        return [plain(v) for v in x]
    if isinstance(x, float):
        return repr(x)
    return x


def rows_of(df, name):
    cols = df.columns
    out = []
    for r in df.collect():
        v = [plain(x) for x in r]
        if "_commit_snapshot_id" in cols:
            i = cols.index("_commit_snapshot_id")
            v[i] = SNAPS[name].index(v[i]) if v[i] in SNAPS[name] else "unknown"
        out.append(v)
    return sorted(out, key=lambda v: json.dumps(v, default=str))


def record(key, name, f):
    try:
        got = f()
    except Exception as e:  # the refusal is the golden
        got = {"error": json.loads(hide(json.dumps(error_record(e), default=str), name))}
    RESULT[key] = got
    print("##", key, json.dumps(got, default=str), flush=True)


def call(key, name, args="", view=None, cat="o", read=None):
    def run():
        q = f"CALL {cat}.system.create_changelog_view(table => 'db.{name}'{', ' + fill(args, name) if args else ''})"
        res = sql(q)
        returned = [list(r) for r in res.collect()]
        out = {"args": args, "returned": returned, "result_schema": res.schema.simpleString()}
        try:
            df = sql(f"SELECT * FROM {read or returned[0][0]}")
            out["schema"] = [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema]
            out["rows"] = rows_of(df, name)
        except Exception as e:
            out["read_error"] = json.loads(hide(json.dumps(error_record(e), default=str), name))
        return out

    record(key, name, run)


def select(key, name, q):
    def run():
        df = sql(fill(q, name))
        return {
            "sql": q,
            "schema": [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema],
            "rows": rows_of(df, name),
        }

    record(key, name, run)


def opts(*pairs):
    return "options => map(" + ", ".join(f"'{k}', '{v}'" for k, v in pairs) + ")"


sql("CREATE NAMESPACE o.db")
table(
    "t",
    "id BIGINT, name STRING",
    [
        "INSERT INTO $t SELECT /*+ COALESCE(1) */ * FROM VALUES (1L,'a'),(2L,'b'),(3L,'c') AS v(id,name)",
        "UPDATE $t SET name='B' WHERE id=2",
        "INSERT INTO $t VALUES (4,'d')",
        "UPDATE $t SET name='b' WHERE id=2",
        "DELETE FROM $t WHERE id=1",
    ],
)
call("default", "t")
call("positional_names", "t", "changelog_view => 'v1'")
call("view_quoted", "t", "changelog_view => '`v 1`'")
call("view_unquoted_space", "t", "changelog_view => 'v 1'")
call("view_two_parts", "t", "changelog_view => 'a.b'")
call("view_empty", "t", "changelog_view => ''")
call("options_null", "t", "options => NULL")
call("start_s0", "t", opts(("start-snapshot-id", "{s0}")))
call("end_s1", "t", opts(("end-snapshot-id", "{s1}")))
call("start_eq_end", "t", opts(("start-snapshot-id", "{s1}"), ("end-snapshot-id", "{s1}")))
call("start_after_end", "t", opts(("start-snapshot-id", "{s2}"), ("end-snapshot-id", "{s1}")))
call("start_unknown", "t", opts(("start-snapshot-id", "42")))
call("end_unknown", "t", opts(("end-snapshot-id", "42")))
call("start_not_number", "t", opts(("start-snapshot-id", "x")))
call("option_case", "t", opts(("START-SNAPSHOT-ID", "{s3}")))
# Two names of one option that differ only in case: the order of a Java hash map says which one is used.
SPELLINGS = ["end-snapshot-id", "END-SNAPSHOT-ID", "End-Snapshot-Id", "end-SNAPSHOT-id"]
for i, first in enumerate(SPELLINGS):
    for j, second in enumerate(SPELLINGS):
        if i != j:
            call(f"option_twice_{i}{j}", "t", opts((first, "{s0}"), (second, "{s1}")))
call("option_unknown", "t", opts(("no-such-option", "1")))
for bad in ["snapshot-id", "as-of-timestamp", "branch", "tag"]:
    value = {"snapshot-id": "{s1}", "as-of-timestamp": "{t1}"}.get(bad, "main")
    call("option_" + bad, "t", opts((bad, value)))
call("ts_start_exact", "t", opts(("start-timestamp", "{t1}")))
call("ts_start_before", "t", opts(("start-timestamp", "{t1-1}")))
call("ts_start_before_all", "t", opts(("start-timestamp", "1")))
call("ts_start_after_all", "t", opts(("start-timestamp", "99999999999999")))
call("ts_end_exact", "t", opts(("end-timestamp", "{t1}")))
call("ts_end_between", "t", opts(("end-timestamp", "{t2-1}")))
call("ts_end_before_all", "t", opts(("end-timestamp", "1")))
call("ts_same", "t", opts(("start-timestamp", "{t1}"), ("end-timestamp", "{t1}")))
call("ts_range", "t", opts(("start-timestamp", "{t0}"), ("end-timestamp", "{t2}")))
call("ts_id_start_ts_end_before_all", "t", opts(("start-snapshot-id", "{s2}"), ("end-timestamp", "1")))
call("both_starts", "t", opts(("start-snapshot-id", "{s0}"), ("start-timestamp", "{t0}")))
call("both_ends", "t", opts(("end-snapshot-id", "{s0}"), ("end-timestamp", "{t0}")))
call("updates_ids", "t", "identifier_columns => array('id')")
call("updates_ids_quoted", "t", "identifier_columns => array('`id`')")
call("updates_ids_case", "t", "identifier_columns => array('ID')")
call("updates_ids_missing", "t", "identifier_columns => array('nope')")
call("updates_ids_empty", "t", "identifier_columns => array()")
call("updates_true_no_ids", "t", "compute_updates => true")
call("updates_false_ids", "t", "compute_updates => false, identifier_columns => array('id')")
call("net", "t", "net_changes => true")
call("net_ids", "t", "net_changes => true, identifier_columns => array('id')")
call("net_ids_no_updates", "t", "net_changes => true, compute_updates => false, identifier_columns => array('id')")
call("net_from_s0", "t", "net_changes => true, " + opts(("start-snapshot-id", "{s0}")))
call("missing_table", "t", "", read="x")
RESULT.pop("missing_table")
record("no_table", "t", lambda: sql("CALL o.system.create_changelog_view(table => 'db.nope')").collect())
record("empty_table_name", "t", lambda: sql("CALL o.system.create_changelog_view(table => '')").collect())

select("changes", "t", "SELECT * FROM o.db.t.changes")
select("changes_upper", "t", "SELECT * FROM o.db.t.CHANGES")
select("changes_projection", "t", "SELECT _change_type, id FROM o.db.t.changes WHERE id = 2 AND _change_ordinal > 0")
select("changes_metadata_columns", "t", "SELECT id, _change_type, _pos, _spec_id, _deleted FROM o.db.t.changes")
select("changes_version", "t", "SELECT * FROM o.db.t.changes VERSION AS OF {s1}")
select("changes_with", "t", "SELECT * FROM o.db.t.changes WITH (`start-snapshot-id` = '{s3}')")
select("changelog", "t", "SELECT * FROM o.db.t.changelog")
record(
    "changes_reader",
    "t",
    lambda: rows_of(spark.read.option("start-snapshot-id", SNAPS["t"][3]).table("o.db.t.changes"), "t"),
)
record("describe_changes", "t", lambda: [list(r) for r in sql("DESCRIBE o.db.t.changes").collect()])
record("insert_changes", "t", lambda: sql("INSERT INTO o.db.t.changes SELECT * FROM o.db.t.changes").collect())

# The view after a later commit, with and without the catalog's table cache.
for cat in ["o", "c"]:
    table(f"later_{cat}", "id BIGINT", ["INSERT INTO $t VALUES (1)"])
    sql(f"CALL {cat}.system.create_changelog_view(table => 'db.later_{cat}', changelog_view => 'later')")
    sql(f"INSERT INTO {cat}.db.later_{cat} VALUES (2)")
    note(f"later_{cat}")
    select(f"view_after_commit_{cat}", f"later_{cat}", "SELECT * FROM later")

table("empty", "id BIGINT", [])
call("empty", "empty")

table(
    "dup",
    "id BIGINT, name STRING",
    [
        "INSERT INTO $t SELECT /*+ COALESCE(1) */ * FROM VALUES (1L,'a'),(1L,'b'),(2L,'x') AS v(id,name)",
        "UPDATE $t SET name=concat(name,'1') WHERE id=1",
    ],
)
call("dup_updates", "dup", "identifier_columns => array('id')")
table(
    "dupins",
    "id BIGINT, name STRING",
    [
        "INSERT INTO $t VALUES (1,'a')",
        "INSERT OVERWRITE $t SELECT /*+ COALESCE(1) */ * FROM VALUES (1L,'b'),(1L,'c') AS v(id,name)",
        "INSERT INTO $t SELECT /*+ COALESCE(1) */ * FROM VALUES (7L,NULL),(NULL,'n'),(NULL,'n') AS v(id,name)",
        "UPDATE $t SET name='q' WHERE id=7 OR name='zz'",
    ],
)
call("dupins_updates", "dupins", "identifier_columns => array('id')")
call("dupins_net", "dupins", "net_changes => true")

for col, typ, a, b in [
    ("bin", "BINARY", "X'01'", "X'02'"),
    ("arr", "ARRAY<INT>", "array(1,2)", "array(3)"),
    ("stb", "STRUCT<x:BINARY>", "named_struct('x',X'01')", "named_struct('x',X'02')"),
    ("arb", "ARRAY<BINARY>", "array(X'01')", "array(X'02')"),
    ("map", "MAP<STRING,INT>", "map('k',1,'l',2)", "map('k',2)"),
    ("nan", "DOUBLE", "double('NaN')", "double('-0.0')"),
    ("nub", "BINARY", "X'01'", "CAST(NULL AS BINARY)"),
    ("arn", "ARRAY<DOUBLE>", "array(double('NaN'))", "array(double('1'), NULL)"),
    ("stn", "STRUCT<x:DOUBLE>", "named_struct('x',double('NaN'))", "named_struct('x',double('1'))"),
    ("sta", "STRUCT<x:ARRAY<BINARY>>", "named_struct('x',array(X'01'))", "named_struct('x',array())"),
    ("ars", "ARRAY<STRUCT<x:BINARY>>", "array(named_struct('x',X'01'))", "array()"),
    ("mpn", "MAP<STRING,DOUBLE>", "map('k',double('NaN'))", "map('k',double('-0.0'))"),
    ("mpb", "MAP<STRING,BINARY>", "map('k',X'01')", "map('k',CAST(NULL AS BINARY))"),
]:
    table(
        f"ty_{col}",
        f"id BIGINT, v {typ}",
        [
            f"INSERT INTO $t SELECT /*+ COALESCE(1) */ * FROM VALUES (1L,{a}),(2L,{b}),(3L,{b}) AS w(id,v)",
            "DELETE FROM $t WHERE id=3",
        ],
    )
    call(f"type_{col}", f"ty_{col}")
    call(f"type_{col}_net", f"ty_{col}", "net_changes => true")
    call(f"type_{col}_ids", f"ty_{col}", "identifier_columns => array('id')")
    call(f"type_{col}_ids_no_updates", f"ty_{col}", "compute_updates => false, identifier_columns => array('id')")

# Row equality is Java's (0.0 and -0.0 differ), the sort before it Spark's (they tie).
table(
    "zero",
    "id BIGINT, v DOUBLE",
    [
        "INSERT INTO $t SELECT /*+ COALESCE(1) */ * FROM VALUES (1L,double('0.0')),(2L,double('5')) AS w(id,v)",
        "INSERT OVERWRITE $t SELECT /*+ COALESCE(1) */ * FROM VALUES (1L,double('-0.0')),(2L,double('5')) AS w(id,v)",
    ],
)
call("zero_sign", "zero")
call("zero_sign_net", "zero", "net_changes => true")
call("zero_sign_ids", "zero", "identifier_columns => array('id')")
# The same inside an array, a struct and a map.
for col, typ, value in [
    ("arr", "ARRAY<DOUBLE>", "array(double('{}'))"),
    ("stb", "STRUCT<x:DOUBLE>", "named_struct('x',double('{}'))"),
    ("map", "MAP<STRING,DOUBLE>", "map('k',double('{}'))"),
]:
    table(
        f"zero_{col}",
        f"id BIGINT, v {typ}",
        [f"INSERT {how} $t VALUES (1L,{value.format(v)})" for how, v in [("INTO", "0.0"), ("OVERWRITE", "-0.0")]],
    )
    call(f"zero_{col}_ids", f"zero_{col}", "identifier_columns => array('id')")
    if col != "map":
        call(f"zero_{col}", f"zero_{col}")
        call(f"zero_{col}_net", f"zero_{col}", "net_changes => true")


def ancestors(key, args):
    def run():
        df = sql(fill(f"CALL o.system.ancestors_of({args})", "t"))
        rows = [[SNAPS["t"].index(r[0]), TIMES["t"].index(r[1])] for r in df.collect()]
        return {"args": args, "schema": df.schema.simpleString(), "rows": rows}

    record(key, "t", run)


ancestors("ancestors_current", "table => 'db.t'")
ancestors("ancestors_of_id", "table => 'db.t', snapshot_id => {s1}")
ancestors("ancestors_positional", "'db.t', {s0}")
ancestors("ancestors_unknown_id", "table => 'db.t', snapshot_id => 42")
ancestors("ancestors_null_id", "table => 'db.t', snapshot_id => NULL")
ancestors("ancestors_empty_table", "table => ''")
ancestors("ancestors_missing_table", "table => 'db.nope'")

table("idf", "id BIGINT NOT NULL, name STRING", ["ALTER TABLE $t SET IDENTIFIER FIELDS id"])
sql("INSERT INTO o.db.idf VALUES (1,'a')")
sql("UPDATE o.db.idf SET name='b'")
note("idf")
call("identifier_fields_default", "idf")
call("identifier_fields_updates", "idf", "compute_updates => true")

table(
    "expired",
    "id BIGINT",
    [
        "INSERT INTO $t VALUES (1)",
        "INSERT INTO $t VALUES (2)",
        "INSERT INTO $t VALUES (3)",
        "INSERT INTO $t VALUES (4)",
    ],
)
cut = TIMES["expired"][2]
cut_text = sql(f"SELECT CAST(timestamp_millis({cut}) AS STRING)").first()[0]  # 3.5's CALL takes only literals
sql(f"CALL o.system.expire_snapshots(table => 'db.expired', older_than => TIMESTAMP '{cut_text}', retain_last => 1)")
call("expired_no_start", "expired")
call("expired_start_expired_parent", "expired", opts(("start-snapshot-id", "{s1}")))
call("expired_start_expired_older", "expired", opts(("start-snapshot-id", "{s0}")))
call("expired_start_timestamp", "expired", opts(("start-timestamp", "{t2-1}")))
call("expired_start_timestamp_before_all", "expired", opts(("start-timestamp", "1")))

table(
    "mor",
    "id BIGINT",
    ["INSERT INTO $t SELECT /*+ COALESCE(1) */ * FROM VALUES (1L),(2L) AS v(id)", "INSERT INTO $t VALUES (3)"],
)
sql("ALTER TABLE o.db.mor SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')")
sql("DELETE FROM o.db.mor WHERE id=1")
sql("INSERT INTO o.db.mor VALUES (4)")
note("mor")
call("mor_all", "mor")
call("mor_before_delete", "mor", opts(("end-snapshot-id", "{s1}")))
call("mor_after_delete", "mor", opts(("start-snapshot-id", "{s2}")))

table("br", "id BIGINT", ["INSERT INTO $t VALUES (1)", "ALTER TABLE $t CREATE BRANCH b"])
sql("INSERT INTO o.db.br.branch_b VALUES (2)")
sql("INSERT INTO o.db.br VALUES (3)")
note("br")
call("branch_head_as_end", "br", opts(("end-snapshot-id", "{s1}")))
select("branch_changes", "br", "SELECT * FROM o.db.br.branch_b.changes")
record(
    "branch_procedure", "br", lambda: sql("CALL o.system.create_changelog_view(table => 'db.br.branch_b')").collect()
)

RESULT["_oracle"] = {"spark": spark.version, "iceberg": "1.12.0"}
with open(f"{OUT}/changelog-view-spark-{spark.version}.json", "w") as f:
    json.dump(RESULT, f, indent=1, sort_keys=True, default=str)
spark.stop()
