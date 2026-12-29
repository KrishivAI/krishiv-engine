# SPDX-License-Identifier: Apache-2.0
"""Goldens for ``ALTER TABLE`` on an Iceberg table, from a real Spark + iceberg-spark-runtime 1.12.0 run (P4 ice-alter).

Every case starts from its own new table ``cat.db.t`` in a Hadoop catalog, so no case depends on another. Per statement
the file holds the result (schema and rows) or the error (Java class, error condition, SQLSTATE, message), and after
each statement what the table's newest metadata file says: schemas, partition specs, sort orders, their current ids,
``last-column-id``, ``last-partition-id``, the user's properties, and the number of snapshots. ``committed`` is whether
the statement wrote a new metadata file: a change that alters nothing must not commit.

Run it from the repository root, once per Spark version (``out`` must be writable by uid 185):

    d=$(mktemp -d); mkdir -m 777 "$d/out"
    docker run --rm -e TZ=UTC -v "$PWD/tests/scripts:/scripts:ro" -v "$d/out:/out" \
        --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \
        --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_alter_goldens.py /out
    # 4.0.0: iceberg-spark-runtime-4.0_2.13
    # 3.5.9: iceberg-spark-runtime-3.5_2.12 on the image apache/spark:3.5.9-scala2.12-java17-python3-ubuntu
    # (Iceberg 1.12.0 needs Java 17; the plain 3.5.9 image has Java 11)
    # then: copy $d/out/alter-spark-<version>.json to tests/fixtures/iceberg-1.12.0/
"""

import glob
import json
import re
import shutil
import sys
import tempfile
from typing import Any

from pyspark.sql import SparkSession

OUT = sys.argv[1]
# Kept in a variable: the folder is removed when the script ends, after Spark has stopped.
WAREHOUSE = tempfile.TemporaryDirectory(prefix="alter-wh-")
WH = WAREHOUSE.name
T = "cat.db.t"

spark = (
    SparkSession.builder.config(
        "spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    )
    .config("spark.sql.catalog.cat", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.cat.type", "hadoop")
    .config("spark.sql.catalog.cat.warehouse", WH)
    .config("spark.sql.catalog.cat.cache-enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.default.parallelism", "1")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
spark.sql("CREATE NAMESPACE IF NOT EXISTS cat.db")

FLAT = f"CREATE TABLE {T} (id bigint NOT NULL, data string, n int, f float, d decimal(9,2), ts timestamp) USING iceberg"
NESTED = (
    f"CREATE TABLE {T} (id bigint, p struct<x: int, y: int>, l array<struct<a: int>>, "
    "m map<string, struct<v: int>>, e array<int>) USING iceberg"
)
PARTED = f"CREATE TABLE {T} (id bigint, cat string, ts timestamp) USING iceberg PARTITIONED BY (cat, days(ts))"
A = f"ALTER TABLE {T} "


def props(**kv: str) -> str:
    """``SET TBLPROPERTIES`` with ``__`` for a dot and ``_`` for a dash in the names."""
    names = {k.replace("__", ".").replace("_", "-"): v for k, v in kv.items()}
    return A + "SET TBLPROPERTIES (" + ", ".join(f"'{k}'='{v}'" for k, v in names.items()) + ")"


MAPPING = props(
    schema__name_mapping__default='[{"field-id":1,"names":["id"]},{"field-id":2,"names":["data","old"]},'
    '{"field-id":3,"names":["n"]}]'
)
NESTED_MAPPING = props(
    schema__name_mapping__default='[{"field-id":1,"names":["id"]},{"field-id":2,"names":["p"],"fields":'
    '[{"field-id":6,"names":["x"]},{"field-id":7,"names":["y"]}]}]'
)
METRICS = props(write__metadata__metrics__column__data="full", write__metadata__metrics__column__n="none")
BLOOM = props(
    write__parquet__bloom_filter_enabled__column__data="true",
    write__parquet__bloom_filter_fpp__column__data="0.05",
    write__parquet__stats_enabled__column__data="false",
)

# (case id, setup, statements). Statements are written without ``ALTER TABLE t`` when they start with ``@``.
CASES: list[tuple[str, list[str], list[str]]] = [
    # --- columns: add
    ("add.one", [FLAT], ["@ADD COLUMN c1 int"]),
    ("add.comment", [FLAT], ["@ADD COLUMN c1 int COMMENT 'a note'"]),
    ("add.several", [FLAT], ["@ADD COLUMNS (c1 int, c2 string COMMENT 'two')"]),
    ("add.first", [FLAT], ["@ADD COLUMN c1 int FIRST"]),
    ("add.after", [FLAT], ["@ADD COLUMN c1 int AFTER id"]),
    ("add.after-new", [FLAT], ["@ADD COLUMNS (c1 int FIRST, c2 int AFTER c1)"]),
    ("add.after-missing", [FLAT], ["@ADD COLUMN c1 int AFTER nope"]),
    ("add.exists", [FLAT], ["@ADD COLUMN data string"]),
    ("add.exists-case", [FLAT], ["@ADD COLUMN DATA string"]),
    ("add.twice", [FLAT], ["@ADD COLUMNS (c1 int, c1 string)"]),
    ("add.not-null", [FLAT], ["@ADD COLUMN c1 int NOT NULL"]),
    ("add.default-v2", [FLAT], ["@ADD COLUMN c1 int DEFAULT 5"]),
    ("add.default-v3", [FLAT + " TBLPROPERTIES ('format-version'='3')"], ["@ADD COLUMN c1 int DEFAULT 5"]),
    ("add.struct", [FLAT], ["@ADD COLUMN s struct<a: int, b: array<string>>"]),
    ("add.char", [FLAT], ["@ADD COLUMN c1 char(3)", "@ADD COLUMN c2 varchar(4)"]),
    ("add.small-types", [FLAT], ["@ADD COLUMN c1 tinyint", "@ADD COLUMN c2 smallint"]),
    ("add.interval", [FLAT], ["@ADD COLUMN c1 interval day to second"]),
    ("add.nested", [NESTED], ["@ADD COLUMN p.z int"]),
    ("add.nested-first", [NESTED], ["@ADD COLUMN p.z int FIRST", "@ADD COLUMN p.w int AFTER x"]),
    ("add.nested-element", [NESTED], ["@ADD COLUMN l.element.b int"]),
    ("add.nested-value", [NESTED], ["@ADD COLUMN m.value.w int"]),
    ("add.nested-key", [NESTED], ["@ADD COLUMN m.key.w int"]),
    ("add.nested-missing", [NESTED], ["@ADD COLUMN q.z int"]),
    ("add.nested-not-struct", [NESTED], ["@ADD COLUMN id.z int"]),
    (
        "add.after-snapshot",
        [FLAT, f"INSERT INTO {T} VALUES (1, NULL, NULL, NULL, NULL, NULL)"],
        ["@ADD COLUMN c1 int", f"SELECT * FROM {T}"],
    ),
    # --- columns: drop
    ("drop.one", [FLAT], ["@DROP COLUMN n"]),
    ("drop.several", [FLAT], ["@DROP COLUMNS (n, f)"]),
    ("drop.missing", [FLAT], ["@DROP COLUMN nope"]),
    ("drop.if-exists", [FLAT], ["@DROP COLUMN IF EXISTS nope", "@DROP COLUMNS IF EXISTS (nope, n)"]),
    ("drop.case", [FLAT], ["@DROP COLUMN DATA"]),
    ("drop.nested", [NESTED], ["@DROP COLUMN p.x", "@DROP COLUMN l.element.a"]),
    ("drop.element", [NESTED], ["@DROP COLUMN e.element"]),
    ("drop.partition-source", [PARTED], ["@DROP COLUMN cat"]),
    ("drop.sort-source", [FLAT, A + "WRITE ORDERED BY n"], ["@DROP COLUMN n"]),
    ("drop.identifier", [FLAT, A + "SET IDENTIFIER FIELDS id"], ["@DROP COLUMN id"]),
    ("drop.all", [f"CREATE TABLE {T} (a int) USING iceberg"], ["@DROP COLUMN a"]),
    ("drop.then-add", [FLAT], ["@DROP COLUMN n", "@ADD COLUMN n int"]),
    # --- columns: rename
    ("rename.one", [FLAT], ["@RENAME COLUMN data TO payload"]),
    ("rename.exists", [FLAT], ["@RENAME COLUMN data TO n"]),
    ("rename.same", [FLAT], ["@RENAME COLUMN data TO data"]),
    ("rename.case-only", [FLAT], ["@RENAME COLUMN data TO DATA"]),
    ("rename.missing", [FLAT], ["@RENAME COLUMN nope TO x"]),
    ("rename.nested", [NESTED], ["@RENAME COLUMN p.x TO xx"]),
    ("rename.dotted", [FLAT], ["@RENAME COLUMN data TO `a.b`"]),
    ("rename.partition-source", [PARTED], ["@RENAME COLUMN cat TO kind"]),
    ("rename.sort-source", [FLAT, A + "WRITE ORDERED BY n"], ["@RENAME COLUMN n TO n2"]),
    ("rename.identifier", [FLAT, A + "SET IDENTIFIER FIELDS id"], ["@RENAME COLUMN id TO key"]),
    # --- columns: type, nullability, comment, position, default
    ("type.int-bigint", [FLAT], ["@ALTER COLUMN n TYPE bigint"]),
    ("type.float-double", [FLAT], ["@ALTER COLUMN f TYPE double"]),
    ("type.decimal-wider", [FLAT], ["@ALTER COLUMN d TYPE decimal(12,2)"]),
    ("type.decimal-narrower", [FLAT], ["@ALTER COLUMN d TYPE decimal(8,2)"]),
    ("type.decimal-scale", [FLAT], ["@ALTER COLUMN d TYPE decimal(12,3)"]),
    ("type.bigint-int", [FLAT], ["@ALTER COLUMN id TYPE int"]),
    ("type.int-string", [FLAT], ["@ALTER COLUMN n TYPE string"]),
    ("type.same", [FLAT], ["@ALTER COLUMN n TYPE int"]),
    ("type.missing", [FLAT], ["@ALTER COLUMN nope TYPE int"]),
    ("type.struct", [NESTED], ["@ALTER COLUMN p TYPE struct<x: int>"]),
    ("type.array", [NESTED], ["@ALTER COLUMN e TYPE array<bigint>", "@ALTER COLUMN id TYPE array<bigint>"]),
    ("type.map", [NESTED], ["@ALTER COLUMN m TYPE map<string, int>"]),
    (
        "type.interval",
        [FLAT],
        ["@ALTER COLUMN n TYPE interval day", "@ALTER COLUMN n TYPE interval year", "@ALTER COLUMN n TYPE interval"],
    ),
    ("type.element", [NESTED], ["@ALTER COLUMN e.element TYPE bigint", "@ALTER COLUMN p.x TYPE bigint"]),
    ("type.change-column", [FLAT], ["@CHANGE COLUMN n n bigint", "@CHANGE COLUMN n n bigint COMMENT 'c'"]),
    (
        "type.partition-source",
        [f"CREATE TABLE {T} (n int) USING iceberg PARTITIONED BY (n)"],
        ["@ALTER COLUMN n TYPE bigint"],
    ),
    ("null.drop", [FLAT], ["@ALTER COLUMN id DROP NOT NULL"]),
    ("null.drop-again", [FLAT], ["@ALTER COLUMN data DROP NOT NULL"]),
    ("null.set", [FLAT], ["@ALTER COLUMN data SET NOT NULL"]),
    ("null.set-again", [FLAT], ["@ALTER COLUMN id SET NOT NULL"]),
    ("null.drop-identifier", [FLAT, A + "SET IDENTIFIER FIELDS id"], ["@ALTER COLUMN id DROP NOT NULL"]),
    (
        "comment.set",
        [FLAT],
        ["@ALTER COLUMN data COMMENT 'words'", "@ALTER COLUMN data COMMENT 'words'", "@ALTER COLUMN data COMMENT ''"],
    ),
    ("comment.on-column", [FLAT], [f"COMMENT ON COLUMN {T}.data IS 'words'", f"COMMENT ON COLUMN {T}.data IS NULL"]),
    ("position.first", [FLAT], ["@ALTER COLUMN data FIRST"]),
    ("position.after", [FLAT], ["@ALTER COLUMN id AFTER data"]),
    ("position.after-self", [FLAT], ["@ALTER COLUMN id AFTER id"]),
    ("position.after-missing", [FLAT], ["@ALTER COLUMN id AFTER nope"]),
    ("position.nested", [NESTED], ["@ALTER COLUMN p.y FIRST"]),
    ("default.set-v2", [FLAT], ["@ALTER COLUMN n SET DEFAULT 3"]),
    (
        "default.set-v3",
        [FLAT + " TBLPROPERTIES ('format-version'='3')"],
        ["@ALTER COLUMN n SET DEFAULT 3", "@ALTER COLUMN n DROP DEFAULT"],
    ),
    ("alter.several", [FLAT], ["@ALTER COLUMN n TYPE bigint, data COMMENT 'x'"]),
    ("replace.columns", [FLAT], ["@REPLACE COLUMNS (id bigint, other string)"]),
    # --- properties, comment, location
    (
        "props.set",
        [FLAT],
        ["@SET TBLPROPERTIES ('a'='1', 'b'='2')", "@SET TBLPROPERTIES ('a'='1')", "@SET TBLPROPERTIES ('a'='3')"],
    ),
    (
        "props.unset",
        [FLAT, A + "SET TBLPROPERTIES ('a'='1')"],
        ["@UNSET TBLPROPERTIES ('a')", "@UNSET TBLPROPERTIES ('nope')", "@UNSET TBLPROPERTIES IF EXISTS ('nope')"],
    ),
    ("props.comment", [FLAT], [f"COMMENT ON TABLE {T} IS 'hello'", f"COMMENT ON TABLE {T} IS NULL"]),
    (
        "props.format-up",
        [FLAT],
        ["@SET TBLPROPERTIES ('format-version'='3')", "@SET TBLPROPERTIES ('format-version'='2')"],
    ),
    (
        "props.format-bad",
        [FLAT],
        ["@SET TBLPROPERTIES ('format-version'='9')", "@SET TBLPROPERTIES ('format-version'='x')"],
    ),
    ("props.format-unset", [FLAT], ["@UNSET TBLPROPERTIES ('format-version')"]),
    (
        "props.reserved",
        [FLAT],
        [
            "@SET TBLPROPERTIES ('uuid'='x')",
            "@SET TBLPROPERTIES ('snapshot-count'='4')",
            "@SET TBLPROPERTIES ('current-snapshot-id'='4')",
            "@SET TBLPROPERTIES ('sort-order'='id')",
            "@SET TBLPROPERTIES ('identifier-fields'='id')",
        ],
    ),
    (
        "props.spark-reserved",
        [FLAT],
        [
            "@SET TBLPROPERTIES ('provider'='x')",
            "@SET TBLPROPERTIES ('location'='/x')",
            "@SET TBLPROPERTIES ('owner'='x')",
        ],
    ),
    ("props.bad-retry", [FLAT], ["@SET TBLPROPERTIES ('commit.retry.num-retries'='x')"]),
    ("props.bad-metrics", [FLAT], ["@SET TBLPROPERTIES ('write.metadata.metrics.column.nope'='full')"]),
    # --- properties that name columns, under a schema change
    ("mapping.add", [FLAT, MAPPING], ["@ADD COLUMN c1 int", "@ADD COLUMN s struct<a: int, b: array<string>>"]),
    ("mapping.add-nested", [NESTED, NESTED_MAPPING], ["@ADD COLUMN p.z int", "@ADD COLUMN l.element.b int"]),
    ("mapping.rename", [FLAT, MAPPING], ["@RENAME COLUMN data TO payload", "@RENAME COLUMN payload TO data"]),
    ("mapping.rename-nested", [NESTED, NESTED_MAPPING], ["@RENAME COLUMN p.x TO w"]),
    ("mapping.rename-unmapped", [FLAT, MAPPING], ["@RENAME COLUMN f TO g"]),
    ("mapping.drop", [FLAT, MAPPING], ["@DROP COLUMN data", "@ADD COLUMN data string"]),
    ("mapping.type", [FLAT, MAPPING], ["@ALTER COLUMN n TYPE bigint"]),
    ("mapping.reuse-name", [FLAT, MAPPING], ["@ADD COLUMN old int"]),
    ("mapping.bad", [FLAT, props(schema__name_mapping__default="nope")], ["@ADD COLUMN c1 int"]),
    ("metrics.rename", [FLAT, METRICS], ["@RENAME COLUMN data TO payload"]),
    ("metrics.drop", [FLAT, METRICS], ["@DROP COLUMN data"]),
    (
        "metrics.rename-parent",
        [NESTED, A + "SET TBLPROPERTIES ('write.metadata.metrics.column.p.x'='full')"],
        ["@RENAME COLUMN p TO q", "@DROP COLUMN q"],
    ),
    ("bloom.rename", [FLAT, BLOOM], ["@RENAME COLUMN data TO payload"]),
    ("bloom.drop", [FLAT, BLOOM], ["@DROP COLUMN data"]),
    ("location.set", [FLAT], ["@SET LOCATION '/tmp/elsewhere'"]),
    # --- partition fields
    ("part.add", [FLAT], ["@ADD PARTITION FIELD data", "@ADD PARTITION FIELD data"]),
    (
        "part.add-transforms",
        [FLAT],
        [
            "@ADD PARTITION FIELD bucket(16, id)",
            "@ADD PARTITION FIELD truncate(4, data)",
            "@ADD PARTITION FIELD days(ts)",
            "@ADD PARTITION FIELD hours(ts)",
        ],
    ),
    (
        "part.add-args-swapped",
        [FLAT],
        ["@ADD PARTITION FIELD truncate(data, 4)", "@ADD PARTITION FIELD bucket(id, 16)"],
    ),
    ("part.add-as", [FLAT], ["@ADD PARTITION FIELD bucket(16, id) AS shard"]),
    ("part.add-name-taken", [FLAT], ["@ADD PARTITION FIELD bucket(16, id) AS data"]),
    (
        "part.add-missing",
        [FLAT],
        [
            "@ADD PARTITION FIELD nope",
            "@ADD PARTITION FIELD days(data)",
            "@ADD PARTITION FIELD what(id)",
            "@ADD PARTITION FIELD bucket(0, id)",
        ],
    ),
    ("part.add-nested", [NESTED], ["@ADD PARTITION FIELD p.x", "@ADD PARTITION FIELD e"]),
    (
        "part.singular",
        [FLAT],
        [
            "@ADD PARTITION FIELD day(ts)",
            "@DROP PARTITION FIELD day(ts)",
            "@ADD PARTITION FIELD date(ts)",
            "@ADD PARTITION FIELD date_hour(ts)",
        ],
    ),
    ("part.drop", [PARTED], ["@DROP PARTITION FIELD cat", "@DROP PARTITION FIELD ts_day"]),
    ("part.drop-transform", [PARTED], ["@DROP PARTITION FIELD days(ts)"]),
    ("part.drop-missing", [PARTED], ["@DROP PARTITION FIELD id", "@DROP PARTITION FIELD bucket(4, id)"]),
    ("part.drop-add", [PARTED], ["@DROP PARTITION FIELD cat", "@ADD PARTITION FIELD cat"]),
    (
        "part.v1-drop",
        [
            f"CREATE TABLE {T} (id bigint, cat string) USING iceberg PARTITIONED BY (cat) "
            "TBLPROPERTIES ('format-version'='1')"
        ],
        ["@DROP PARTITION FIELD cat", "@ADD PARTITION FIELD cat"],
    ),
    (
        "part.replace",
        [PARTED],
        ["@REPLACE PARTITION FIELD ts_day WITH hours(ts)", "@REPLACE PARTITION FIELD cat WITH bucket(8, cat) AS shard"],
    ),
    ("part.replace-missing", [PARTED], ["@REPLACE PARTITION FIELD nope WITH hours(ts)"]),
    ("part.replace-same", [PARTED], ["@REPLACE PARTITION FIELD cat WITH cat"]),
    ("part.void", [PARTED], ["@ADD PARTITION (cat='a')", "@DROP PARTITION (cat='a')"]),
    # --- write order and distribution
    ("order.by", [FLAT], ["@WRITE ORDERED BY id", "@WRITE ORDERED BY id"]),
    ("order.directions", [FLAT], ["@WRITE ORDERED BY id DESC, data ASC NULLS LAST, n DESC NULLS FIRST"]),
    ("order.transforms", [FLAT], ["@WRITE ORDERED BY bucket(16, id), truncate(4, data), days(ts)"]),
    ("order.parens", [FLAT], ["@WRITE ORDERED BY (id, data)"]),
    ("order.missing", [FLAT], ["@WRITE ORDERED BY nope"]),
    ("order.locally", [FLAT], ["@WRITE LOCALLY ORDERED BY id"]),
    ("order.unordered", [FLAT, A + "WRITE ORDERED BY id"], ["@WRITE UNORDERED", "@WRITE UNORDERED"]),
    ("order.distributed", [PARTED], ["@WRITE DISTRIBUTED BY PARTITION"]),
    (
        "order.distributed-ordered",
        [PARTED],
        ["@WRITE DISTRIBUTED BY PARTITION ORDERED BY id", "@WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY id"],
    ),
    ("order.distributed-unpartitioned", [FLAT], ["@WRITE DISTRIBUTED BY PARTITION"]),
    ("order.reuse", [FLAT], ["@WRITE ORDERED BY id", "@WRITE ORDERED BY data", "@WRITE ORDERED BY id"]),
    # --- identifier fields
    ("ident.set", [FLAT], ["@SET IDENTIFIER FIELDS id", "@SET IDENTIFIER FIELDS id", "@DROP IDENTIFIER FIELDS id"]),
    ("ident.nullable", [FLAT], ["@SET IDENTIFIER FIELDS data"]),
    (
        "ident.missing",
        [FLAT],
        ["@SET IDENTIFIER FIELDS nope", "@DROP IDENTIFIER FIELDS nope", "@DROP IDENTIFIER FIELDS id"],
    ),
    (
        "ident.float",
        [f"CREATE TABLE {T} (f double NOT NULL, a array<int> NOT NULL) USING iceberg"],
        ["@SET IDENTIFIER FIELDS f", "@SET IDENTIFIER FIELDS a"],
    ),
    # --- the table is not there
    (
        "missing.table",
        [],
        [
            "@ADD COLUMN c1 int",
            "@SET TBLPROPERTIES ('a'='1')",
            "@ADD PARTITION FIELD id",
            "@WRITE ORDERED BY id",
            "@SET IDENTIFIER FIELDS id",
        ],
    ),
]


def clean(text: str) -> str:
    """Expression ids and Java object hashes differ between runs."""
    return re.sub(r"(TableChange\$\w+)@[0-9a-f]+", r"\1@H", re.sub(r"#\d+L?", "#N", text))


def error_of(e: Any) -> dict:
    """The error's Java class, condition, SQLSTATE, parameters and message (a parse error: its first paragraph)."""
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
    try:
        parameters = e.getMessageParameters()
    except Exception:
        parameters = None
    if parameters:
        out["parameters"] = {str(k): clean(str(v)) for k, v in dict(parameters).items()}
    return out


def metadata_version(path: str) -> int:
    """The number `n` in the name of a metadata file, `.../v<n>.metadata.json`."""
    found = re.search(r"/v(\d+)\.", path)
    if found is None:
        raise ValueError(f"no metadata version in {path}")
    return int(found.group(1))


def metadata() -> tuple[int, dict | None]:
    files = glob.glob(f"{WH}/db/t/metadata/v*.metadata.json")
    if not files:
        return 0, None
    newest = max(files, key=metadata_version)
    with open(newest) as f:
        m = json.load(f)
    keep = (
        "format-version",
        "last-column-id",
        "current-schema-id",
        "schemas",
        "default-spec-id",
        "partition-specs",
        "last-partition-id",
        "default-sort-order-id",
        "sort-orders",
    )
    state = {k: m[k] for k in keep if k in m}
    state["properties"] = dict(sorted(m.get("properties", {}).items()))
    state["properties"].pop("owner", None)
    state["snapshots"] = len(m.get("snapshots", []))
    return metadata_version(newest), state


def run(case: str, setup: list[str], statements: list[str]) -> dict:
    spark.sql(f"DROP TABLE IF EXISTS {T} PURGE")
    shutil.rmtree(f"{WH}/db/t", ignore_errors=True)
    for s in setup:
        spark.sql(s)
    version, before = metadata()
    steps = []
    for s in statements:
        sql = A + s[1:] if s.startswith("@") else s
        step: dict[str, Any] = {"sql": sql}
        try:
            df = spark.sql(sql)
            step["result"] = {
                "schema": [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields],
                "rows": [[None if v is None else str(v) for v in r] for r in df.collect()],
            }
        except Exception as e:
            step["error"] = error_of(e)
        now, state = metadata()
        step["committed"] = now != version
        if now != version:
            step["after"] = state
        version = now
        steps.append(step)
    return {"id": case, "setup": setup, "before": before, "steps": steps}


assert len({c[0] for c in CASES}) == len(CASES), "case ids must be unique"
doc = {
    "format_version": 1,
    "generator": "tests/scripts/gen_iceberg_alter_goldens.py",
    "spark": spark.version,
    "iceberg": "1.12.0",
    "catalog": "hadoop",
    "cases": [run(*c) for c in CASES],
}
with open(f"{OUT}/alter-spark-{spark.version}.json", "w") as f:
    json.dump(doc, f, indent=1, ensure_ascii=False)
    f.write("\n")
print("cases", len(CASES), "steps", sum(len(c["steps"]) for c in doc["cases"]))
spark.stop()
