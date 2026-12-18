# SPDX-License-Identifier: Apache-2.0
"""``CALL rewrite_data_files`` goldens (EN-C7, EN-S6) from a real Spark 4.1.0 + iceberg-spark-runtime 1.12.0 run:
the sort strategy, ``sort_order`` (columns, directions, null order, ``zorder``), the table's declared write order,
``where``, delete-file rewrite and the errors of each. Same harness and record layout as
``gen_iceberg_procedure_goldens.py`` (its helpers are copied here), plus per step ``data_files``: each live
data file of the table after the call, with its rows in file order, so a test sees the sort a rewrite wrote.

    d=$(mktemp -d); mkdir -m 777 "$d/out" "$d/wh"
    docker run --rm -e TZ=UTC -v "$PWD/tests/scripts:/scripts:ro" -v "$d/out:/out" -v "$d/wh:/wh" \
        --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.spark:spark-avro_2.13:4.1.0 \
        --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_rewrite_data_files_goldens.py /out
    # then: delete the *.crc files and replace tests/fixtures/iceberg-1.12.0/rewrite_data_files/ with $d/out
"""

import json
import os
import shutil
import sys
import time
from typing import Any

from pyspark.sql import SparkSession

OUT = sys.argv[1]
WH = "/wh"
DAY = 86400.0

spark = (
    SparkSession.builder.config(
        "spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    )
    .config("spark.sql.catalog.cat", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.cat.type", "hadoop")
    .config("spark.sql.catalog.cat.warehouse", WH)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.default.parallelism", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
spark.sql("CREATE NAMESPACE IF NOT EXISTS cat.ns")


def table_dir(name: str) -> str:
    return f"{WH}/ns/{name}"


class Ids:
    """Snapshot id -> ``S<n>`` in commit order, filled as snapshots appear."""

    def __init__(self) -> None:
        self.names: dict[int, str] = {}

    def learn(self, name: str) -> None:
        for (sid,) in spark.sql(f"SELECT snapshot_id FROM cat.ns.{name}.snapshots ORDER BY committed_at").collect():
            if sid not in self.names:
                self.names[sid] = f"S{len(self.names) + 1}"

    def of(self, name: str, n: int) -> int:
        """The id of the n-th snapshot (1-based) of the table."""
        self.learn(name)
        for sid, s in self.names.items():
            if s == f"S{n}":
                return sid
        raise KeyError(n)

    def text(self, value: object) -> Any:
        if isinstance(value, bool) or value is None:
            return value
        if isinstance(value, int):
            return self.names.get(value, value)
        if isinstance(value, str):
            out = value.replace("file:" + WH, WH)
            for sid, s in sorted(self.names.items(), key=lambda kv: -len(str(kv[0]))):
                out = out.replace(str(sid), s)
            return out
        if isinstance(value, list):
            return [self.text(v) for v in value]
        if isinstance(value, dict):
            return {str(self.text(k)): self.text(v) for k, v in value.items()}
        return str(value)


def files_on_storage(name: str) -> list[str]:
    root = table_dir(name)
    found = []
    for base, _dirs, files in os.walk(root):
        for f in files:
            if f.endswith(".crc"):
                continue
            found.append(os.path.relpath(os.path.join(base, f), root))
    return sorted(found)


def kind_counts(paths: list[str]) -> dict:
    counts = {"data": 0, "puffin": 0, "manifest": 0, "manifest_list": 0, "metadata_json": 0, "other": 0}
    for p in paths:
        b = os.path.basename(p)
        if p.startswith("metadata/") and b.startswith("snap-"):
            counts["manifest_list"] += 1
        elif p.startswith("metadata/") and b.endswith(".avro"):
            counts["manifest"] += 1
        elif b.endswith(".metadata.json"):
            counts["metadata_json"] += 1
        elif b.endswith(".puffin"):
            counts["puffin"] += 1
        elif b.endswith(".parquet"):
            counts["data"] += 1
        else:
            counts["other"] += 1
    return counts


def current_metadata(name: str) -> dict:
    meta = table_dir(name) + "/metadata"
    with open(f"{meta}/version-hint.text") as f:
        version = f.read().strip()
    with open(f"{meta}/v{version}.metadata.json") as f:
        doc = json.load(f)
    doc["_file"] = f"metadata/v{version}.metadata.json"
    return doc


def state(name: str, ids: Ids) -> dict:
    ids.learn(name)
    meta = current_metadata(name)
    snaps = spark.sql(
        f"SELECT snapshot_id, parent_id, operation, summary FROM cat.ns.{name}.snapshots ORDER BY committed_at"
    )
    refs = spark.sql(f"SELECT name, type, snapshot_id FROM cat.ns.{name}.refs ORDER BY name")
    manifests = spark.sql(
        f"SELECT content, partition_spec_id, added_data_files_count, existing_data_files_count, "
        f"deleted_data_files_count, added_delete_files_count, existing_delete_files_count, deleted_delete_files_count "
        f"FROM cat.ns.{name}.manifests ORDER BY content, partition_spec_id, existing_data_files_count, "
        f"added_data_files_count, existing_delete_files_count, added_delete_files_count"
    )
    paths = files_on_storage(name)
    current = meta.get("current-snapshot-id")
    current_summary = None
    for s in meta.get("snapshots", []):
        if s["snapshot-id"] == current:
            current_summary = s.get("summary")
    return ids.text(
        {
            "metadata_file": meta["_file"],
            "format_version": meta["format-version"],
            "next_row_id": meta.get("next-row-id"),
            "current_snapshot": current,
            "current_summary": current_summary,
            "snapshots": [
                {"id": r[0], "parent": r[1], "operation": r[2], "summary": dict(r[3] or {})} for r in snaps.collect()
            ],
            "refs": [{"name": r[0], "type": r[1], "snapshot": r[2]} for r in refs.collect()],
            "current_manifests": [list(r) for r in manifests.collect()],
            "spec_ids": sorted(s["spec-id"] for s in meta.get("partition-specs", [])),
            "default_spec_id": meta.get("default-spec-id"),
            "schema_ids": sorted(s["schema-id"] for s in meta.get("schemas", [])),
            "files": paths,
            "file_kinds": kind_counts(paths),
        }
    )


def manifest_list_rows(name: str, ids: Ids) -> list:
    """The current snapshot's manifest list as written (v3 row ids included)."""
    meta = current_metadata(name)
    current = meta.get("current-snapshot-id")
    for s in meta.get("snapshots", []):
        if s["snapshot-id"] == current:
            rows = spark.read.format("avro").load(s["manifest-list"]).collect()
            keep = (
                "content",
                "partition_spec_id",
                "added_files_count",
                "existing_files_count",
                "deleted_files_count",
                "added_rows_count",
                "existing_rows_count",
                "sequence_number",
                "min_sequence_number",
                "first_row_id",
            )
            out = [{k: r[k] for k in keep if k in r.asDict()} for r in rows]
            return ids.text(sorted(out, key=lambda d: json.dumps(d, sort_keys=True, default=str)))
    return []


def result(sql: str, name: str, ids: Ids, *, rows_relative: bool = False) -> dict:
    rec: dict = {"sql": ids.text(sql)}
    try:
        df = spark.sql(sql)
        rec["schema"] = json.loads(df.schema.json())
        rows = [list(r) for r in df.collect()]
        if rows_relative:
            loc = "file:" + table_dir(name) + "/"
            rows = sorted([[str(r[0]).replace(loc, "")] for r in rows])
        rec["rows"] = ids.text(rows)
    except Exception as e:  # every failure is a golden
        je = getattr(e, "java_exception", None)
        cond = getattr(e, "getCondition", None)
        st = getattr(e, "getSqlState", None)
        rec["error"] = {
            "class": je.getClass().getName() if je is not None else type(e).__name__,
            "condition": cond() if cond else None,
            "sqlstate": st() if st else None,
            "message": ids.text(str(je.getMessage()) if je is not None else str(e).split("\n")[0]),
        }
    ids.learn(name)
    rec["after"] = state(name, ids)
    return rec


def snapshot_before(scenario: str, name: str) -> None:
    dest = f"{OUT}/before/{scenario}/ns/{name}"
    shutil.copytree(table_dir(name), dest, ignore=shutil.ignore_patterns("*.crc"))


def age_all(name: str, days: float) -> None:
    """Set every file of the table to ``days`` old, so a listing sees them under ``older_than``."""
    t = time.time() - days * DAY
    for base, _dirs, files in os.walk(table_dir(name)):
        for f in files:
            os.utime(os.path.join(base, f), (t, t))


def plant(name: str, rel: str, age_days: float) -> dict:
    path = f"{table_dir(name)}/{rel}"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(b"orphan")
    t = time.time() - age_days * DAY
    os.utime(path, (t, t))
    return {"path": rel, "age_days": age_days}


def appends(name: str, n: int, partitioned: bool = True) -> None:
    for i in range(n):
        if partitioned:
            spark.sql(f"INSERT INTO cat.ns.{name} VALUES ({i}, 'a'), ({i + 100}, 'b')")
        else:
            spark.sql(f"INSERT INTO cat.ns.{name} VALUES ({i}, 'a')")
        time.sleep(0.02)


def scenario(name: str, setup_sql: list[str], calls: list, *, rows_relative: bool = False, extra=None) -> dict:
    """``calls`` holds SQL strings or callables ``(ids) -> SQL`` (for ids known only after the setup)."""
    spark.sql(f"DROP TABLE IF EXISTS cat.ns.{name} PURGE")
    ids = Ids()
    planted: list = []
    for s in setup_sql:
        if callable(s):
            got = s(ids)
            if isinstance(got, list):
                planted.extend(got)
        else:
            spark.sql(s)
            time.sleep(0.02)
    ids.learn(name)
    before = state(name, ids)
    snapshot_before(name, name)
    rec = {"table": f"ns.{name}", "planted": planted, "before": before, "steps": []}
    for c in calls:
        sql = c(ids) if callable(c) else c
        rec["steps"].append(result(sql, name, ids, rows_relative=rows_relative))
        if extra is not None:
            rec["steps"][-1].update(extra(name, ids))
    return rec


def ts_days_ago(days: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(time.time() - days * DAY))


FAR = "TIMESTAMP '2999-01-01 00:00:00'"
PART = "(id bigint, p string) USING iceberg PARTITIONED BY (p)"


def create(name: str, schema: str = PART, props: str = "") -> str:
    tbl = f" TBLPROPERTIES ({props})" if props else ""
    return f"CREATE TABLE cat.ns.{name} {schema}{tbl}"


def ins_rows(name: str, n: int):
    """``n`` appends of three rows per partition (ids ``10i + k`` in ``a``, ``100 + 10i + k`` in ``b``), so a row
    delete leaves a delete file instead of dropping a whole data file."""

    def go(_ids: Ids) -> None:
        for i in range(n):
            rows = ", ".join(f"({10 * i + k}, 'a'), ({100 + 10 * i + k}, 'b')" for k in range(3))
            spark.sql(f"INSERT INTO cat.ns.{name} VALUES {rows}")
            time.sleep(0.02)

    return go


def ins(name: str, n: int, partitioned: bool = True):
    def go(_ids: Ids) -> None:
        appends(name, n, partitioned)

    return go


goldens: dict = {}
CALL = "CALL cat.system.rewrite_data_files"
ALL = "options => map('min-input-files','1','rewrite-all','true')"


def data_files(name: str, ids: Ids) -> dict:
    """The live data files after the step, each with its rows in file order (a one-row-group read)."""
    root = "file:" + table_dir(name) + "/"
    rows = spark.sql(f"SELECT file_path FROM cat.ns.{name}.files WHERE content = 0 ORDER BY file_path").collect()
    out = {}
    for (path,) in rows:
        got = [list(r) for r in spark.read.parquet(path).collect()]
        out[path.replace(root, "")] = ids.text(got)
    return {"data_files": out, "data_file_count": len(out)}


def sc(name, setup, calls):
    return scenario(name, setup, calls, extra=data_files)


def scrambled(name: str, with_p: bool = True):
    """Four appends whose rows are out of order in every column, so a sort has work to do."""

    def go(_ids: Ids) -> None:
        batches = [[7, 3, 9], [1, 8, 4], [6, 2, 5], [0, 11, 10]]
        for b in batches:
            vals = ", ".join(
                f"({i}, '{'a' if i % 2 else 'b'}', {i % 4 if i % 5 else 'NULL'})" if with_p else f"({i}, {i % 4})"
                for i in b
            )
            spark.sql(f"INSERT INTO cat.ns.{name} VALUES {vals}")
            time.sleep(0.02)

    return go


FLAT = "(id bigint, p string, v int) USING iceberg"
PARTV = "(id bigint, p string, v int) USING iceberg PARTITIONED BY (p)"

# --------------------------------------------------------------------- binpack control and no-op
t = "rdf_binpack"
goldens[t] = sc(
    t,
    [create(t, FLAT), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}')",  # four small files, default min-input-files 5: nothing to do
        f"{CALL}(table => 'ns.{t}', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'binpack', {ALL})",
    ],
)

# --------------------------------------------------------------------- sort strategy, sort_order
t = "rdf_sort_columns"
goldens[t] = sc(
    t,
    [create(t, FLAT), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id DESC', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'p ASC, id DESC', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'SORT', sort_order => 'id ASC NULLS LAST', {ALL})",
    ],
)

t = "rdf_sort_nulls"
goldens[t] = sc(
    t,
    [create(t, FLAT), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'v ASC NULLS FIRST, id', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'v ASC NULLS LAST, id', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'v DESC NULLS FIRST, id', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'v DESC, id', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'v, id', {ALL})",
    ],
)

t = "rdf_sort_zorder"
goldens[t] = sc(
    t,
    [create(t, FLAT), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'zorder(id, v)', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'zorder(v, id)', {ALL})",
    ],
)

t = "rdf_sort_partitioned"
goldens[t] = sc(
    t,
    [create(t, PARTV), scrambled(t)],
    [f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id DESC', {ALL})"],
)

# --------------------------------------------------------------------- the declared write order (EN-S6)
t = "rdf_sort_declared"
goldens[t] = sc(
    t,
    [create(t, FLAT), f"ALTER TABLE cat.ns.{t} WRITE ORDERED BY id DESC", scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', {ALL})",  # no sort_order: the table's order
        f"{CALL}(table => 'ns.{t}', {ALL})",  # binpack; input already sorted above
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id ASC', {ALL})",  # explicit wins
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', {ALL})",  # table's order again
    ],
)

t = "rdf_sort_declared_zorder"
goldens[t] = sc(
    t,
    [create(t, FLAT), f"ALTER TABLE cat.ns.{t} WRITE ORDERED BY id", scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'zorder(id, v)', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', {ALL})",
    ],
)

t = "rdf_declared_after_write"
goldens[t] = sc(
    t,
    [
        create(t, FLAT),
        f"ALTER TABLE cat.ns.{t} WRITE ORDERED BY v DESC NULLS LAST, id",
        scrambled(t),
    ],
    [f"{CALL}(table => 'ns.{t}', strategy => 'sort', {ALL})"],
)

# binpack over unsorted files with the order declared after the inserts: does it apply the declared order?
t = "rdf_declared_after_write_binpack"
goldens[t] = sc(
    t,
    [
        create(t, FLAT),
        f"ALTER TABLE cat.ns.{t} WRITE ORDERED BY v DESC NULLS LAST, id",
        scrambled(t),
    ],
    [f"{CALL}(table => 'ns.{t}', {ALL})"],
)

# --------------------------------------------------------------------- where
t = "rdf_where"
goldens[t] = sc(
    t,
    [create(t, PARTV), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', where => \"p = 'a'\", {ALL})",
        f"{CALL}(table => 'ns.{t}', where => \"p = 'zzz'\", {ALL})",  # matches no file
        f"{CALL}(table => 'ns.{t}', where => 'id > 5', {ALL})",  # a non-partition column
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id DESC', where => \"p = 'b'\", {ALL})",
        f"{CALL}(table => 'ns.{t}', where => \"p = 'a' AND id < 100\", {ALL})",
        f"{CALL}(table => 'ns.{t}', where => 'true', {ALL})",
    ],
)

t = "rdf_where_flat"
goldens[t] = sc(
    t,
    [create(t, FLAT), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id', where => 'id >= 6', {ALL})",
        f"{CALL}(table => 'ns.{t}', where => 'v IS NULL', {ALL})",
    ],
)

# --------------------------------------------------------------------- delete files (EN-C7)
t = "rdf_deletes"
goldens[t] = sc(
    t,
    [
        create(t, PARTV, props="'format-version'='2', 'write.delete.mode'='merge-on-read'"),
        scrambled(t),
        f"DELETE FROM cat.ns.{t} WHERE id = 1",
        f"DELETE FROM cat.ns.{t} WHERE id = 6",
    ],
    [
        # min-input-files=100 does not stop this rewrite: a file with a delete file attached is picked whatever the
        # count (the result row says how many files and delete files it took)
        f"{CALL}(table => 'ns.{t}', options => map('min-input-files','100'))",
        # what is left after step 1; the threshold has nothing to act on here (see rdf_delete_threshold)
        f"{CALL}(table => 'ns.{t}', options => map('min-input-files','100','delete-file-threshold','1'))",
        f"{CALL}(table => 'ns.{t}', {ALL})",
    ],
)

# delete-file-threshold on a table that still has its delete files at the call
t = "rdf_delete_threshold"
goldens[t] = sc(
    t,
    [
        create(t, PARTV, props="'format-version'='2', 'write.delete.mode'='merge-on-read'"),
        scrambled(t),
        f"DELETE FROM cat.ns.{t} WHERE id = 1",
        f"DELETE FROM cat.ns.{t} WHERE id = 6",
    ],
    [
        f"{CALL}(table => 'ns.{t}', options => map('min-input-files','100','delete-file-threshold','100'))",
        f"{CALL}(table => 'ns.{t}', options => map('min-input-files','100','delete-file-threshold','1'))",
    ],
)

# control for rdf_deletes / rdf_delete_threshold: the same table and calls with no delete files
t = "rdf_deletes_control"
goldens[t] = sc(
    t,
    [
        create(t, PARTV, props="'format-version'='2', 'write.delete.mode'='merge-on-read'"),
        scrambled(t),
    ],
    [
        f"{CALL}(table => 'ns.{t}', options => map('min-input-files','100'))",
        f"{CALL}(table => 'ns.{t}', options => map('min-input-files','100','delete-file-threshold','1'))",
    ],
)

t = "rdf_deletes_rewrite_all"
goldens[t] = sc(
    t,
    [
        create(t, FLAT, props="'format-version'='2', 'write.delete.mode'='merge-on-read'"),
        scrambled(t),
        f"DELETE FROM cat.ns.{t} WHERE id IN (3, 8)",
    ],
    [f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id DESC', {ALL})"],
)

t = "rdf_deletes_v3"
goldens[t] = sc(
    t,
    [
        create(t, FLAT, props="'format-version'='3', 'write.delete.mode'='merge-on-read'"),
        scrambled(t),
        f"DELETE FROM cat.ns.{t} WHERE id IN (3, 8)",
    ],
    [f"{CALL}(table => 'ns.{t}', {ALL})"],
)

# --------------------------------------------------------------------- errors
t = "rdf_errors"
goldens[t] = sc(
    t,
    [create(t, PARTV), scrambled(t)],
    [
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', {ALL})",  # no sort_order, no declared order
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'nope', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'id SIDEWAYS', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => '', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'zorder(id)', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'sort', sort_order => 'zorder(id, nope)', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'zigzag', {ALL})",
        f"{CALL}(table => 'ns.{t}', strategy => 'binpack', sort_order => 'id', {ALL})",
        f"{CALL}(table => 'ns.{t}', where => 'nope = 1', {ALL})",
        f"{CALL}(table => 'ns.{t}', where => 'id >', {ALL})",
        f"{CALL}(table => 'ns.{t}', where => 'id = (SELECT 1)', {ALL})",
        f"{CALL}(table => 'ns.{t}', options => map('nope','1'))",
        f"{CALL}(table => 'ns.{t}', options => map('target-file-size-bytes','x'))",
        f"{CALL}(table => 'ns.nope')",
    ],
)

os.makedirs(OUT, exist_ok=True)
for name, rec in goldens.items():
    with open(f"{OUT}/{name}.json", "w") as f:
        json.dump(rec, f, indent=1, sort_keys=True, default=str)
        f.write("\n")
print("wrote", len(goldens), "scenarios:", " ".join(goldens), file=sys.stderr)
