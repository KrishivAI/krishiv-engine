# SPDX-License-Identifier: Apache-2.0
"""Iceberg maintenance procedure goldens from a real Spark 4.1.0 + iceberg-spark-runtime 1.12.0 run (PR-36e, design
``P3-T027-36e-maintenance.md`` section 7).

Each scenario builds a table in a Hadoop catalog whose warehouse is mounted at ``/wh``, copies the table as it stands
before the first ``CALL`` to ``<out>/before/<scenario>/`` (so a Krishiv test can run the same calls over the same
files), runs the scenario's statements and records, per statement, the result schema and rows or the error, and after
each statement the table's state: snapshots (as ``S1``, ``S2``, ... in commit order), refs, the current snapshot's
operation and summary, the manifests of the current snapshot, the partition specs and the files on storage.

Snapshot ids are random, so every id in rows, messages and states is rewritten to its ``S<n>`` name, and the
warehouse path to ``/wh``. Timestamps the procedures need are relative to the run (a file planted ``age_days`` before
the run); rows that name a file name it relative to the table location.

Run it from the repository root (the container user owns ``/wh``; ``out`` must be writable by uid 185):

    d=$(mktemp -d); mkdir -m 777 "$d/out" "$d/wh"
    docker run --rm -e TZ=UTC -v "$PWD/tests/scripts:/scripts:ro" -v "$d/out:/out" -v "$d/wh:/wh" \
        --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.spark:spark-avro_2.13:4.1.0 \
        --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_procedure_goldens.py /out
    # then: delete the *.crc files and replace tests/fixtures/iceberg-1.12.0/procedures/ with $d/out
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

# ---------------------------------------------------------------- expire_snapshots
t = "expire_basic"
goldens[t] = scenario(
    t,
    [create(t), ins(t, 6)],
    [
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}')",
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}', retain_last => 0)",
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}', max_concurrent_deletes => 0)",
        lambda ids: f"CALL cat.system.expire_snapshots(table => 'ns.{t}', snapshot_ids => array({ids.of(t, 1)}))",
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}', snapshot_ids => array(1))",
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}', retain_last => 2, older_than => {FAR})",
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}', retain_last => 1, older_than => {FAR})",
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}', retain_last => 1, older_than => {FAR})",
    ],
)

t = "expire_refs"
goldens[t] = scenario(
    t,
    [
        create(t),
        ins(t, 2),
        f"ALTER TABLE cat.ns.{t} CREATE TAG t1",
        ins(t, 2),
        f"ALTER TABLE cat.ns.{t} CREATE BRANCH b1",
        f"INSERT INTO cat.ns.{t}.branch_b1 VALUES (50, 'a')",
        ins(t, 2),
    ],
    [
        lambda ids: f"CALL cat.system.expire_snapshots(table => 'ns.{t}', snapshot_ids => array({ids.of(t, 2)}))",
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}', retain_last => 1, older_than => {FAR})",
    ],
)

t = "expire_deletes"
goldens[t] = scenario(
    t,
    [
        create(t, props="'format-version'='2', 'write.delete.mode'='merge-on-read'"),
        ins_rows(t, 3),
        f"DELETE FROM cat.ns.{t} WHERE id = 1",
        f"DELETE FROM cat.ns.{t} WHERE id = 111",
        f"INSERT INTO cat.ns.{t} VALUES (7, 'a')",
    ],
    [f"CALL cat.system.expire_snapshots(table => 'ns.{t}', retain_last => 1, older_than => {FAR})"],
)

t = "expire_dvs"
goldens[t] = scenario(
    t,
    [
        create(t, props="'format-version'='3', 'write.delete.mode'='merge-on-read'"),
        ins_rows(t, 3),
        f"DELETE FROM cat.ns.{t} WHERE id = 1",
        f"DELETE FROM cat.ns.{t} WHERE id = 2",
        f"INSERT INTO cat.ns.{t} VALUES (7, 'a')",
    ],
    [f"CALL cat.system.expire_snapshots(table => 'ns.{t}', retain_last => 1, older_than => {FAR})"],
)

t = "expire_clean_metadata"
goldens[t] = scenario(
    t,
    [
        create(t),
        ins(t, 2),
        f"ALTER TABLE cat.ns.{t} ADD COLUMN extra int",
        f"ALTER TABLE cat.ns.{t} DROP PARTITION FIELD p",
        f"ALTER TABLE cat.ns.{t} ADD PARTITION FIELD bucket(2, id)",
        f"INSERT INTO cat.ns.{t} VALUES (9, 'c', 1)",
        f"DELETE FROM cat.ns.{t} WHERE p IN ('a', 'b')",
    ],
    [
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}', retain_last => 1, older_than => {FAR})",
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}', retain_last => 1, older_than => {FAR}, "
        "clean_expired_metadata => true)",
    ],
)

t = "expire_gc_off"
goldens[t] = scenario(
    t,
    [create(t, props="'gc.enabled'='false'"), ins(t, 2)],
    [
        f"CALL cat.system.expire_snapshots(table => 'ns.{t}', retain_last => 1, older_than => {FAR})",
        f"CALL cat.system.remove_orphan_files(table => 'ns.{t}', dry_run => true)",
    ],
)

# ---------------------------------------------------------------- rewrite_manifests
t = "rewrite_partitioned"
goldens[t] = scenario(
    t,
    [create(t), ins(t, 6)],
    [
        f"CALL cat.system.rewrite_manifests(table => 'ns.{t}', spec_id => 7)",
        f"CALL cat.system.rewrite_manifests(table => 'ns.{t}', sort_by => array())",
        f"CALL cat.system.rewrite_manifests(table => 'ns.{t}', sort_by => array('nope'))",
        f"CALL cat.system.rewrite_manifests('ns.{t}')",
        f"CALL cat.system.rewrite_manifests('ns.{t}')",
    ],
)

t = "rewrite_unpartitioned"
goldens[t] = scenario(
    t,
    [create(t, "(id bigint, p string) USING iceberg"), ins(t, 3, partitioned=False)],
    [f"CALL cat.system.rewrite_manifests(table => 'ns.{t}', use_caching => false)"],
)

t = "rewrite_empty"
goldens[t] = scenario(t, [create(t)], [f"CALL cat.system.rewrite_manifests('ns.{t}')"])

t = "rewrite_deletes"
goldens[t] = scenario(
    t,
    [
        create(t, props="'format-version'='2', 'write.delete.mode'='merge-on-read'"),
        ins_rows(t, 3),
        f"DELETE FROM cat.ns.{t} WHERE id = 1",
        f"DELETE FROM cat.ns.{t} WHERE id = 2",
    ],
    [f"CALL cat.system.rewrite_manifests('ns.{t}')"],
)

t = "rewrite_spec_evolved"
goldens[t] = scenario(
    t,
    [
        create(t),
        ins(t, 2),
        f"ALTER TABLE cat.ns.{t} ADD PARTITION FIELD bucket(2, id)",
        ins(t, 2),
    ],
    [
        f"CALL cat.system.rewrite_manifests(table => 'ns.{t}', spec_id => 0)",
        f"CALL cat.system.rewrite_manifests('ns.{t}')",
    ],
)

t = "rewrite_v3"
goldens[t] = scenario(
    t,
    [create(t, props="'format-version'='3'"), ins(t, 4)],
    [f"CALL cat.system.rewrite_manifests('ns.{t}')"],
    extra=lambda name, ids: {"manifest_list": manifest_list_rows(name, ids)},
)


# ---------------------------------------------------------------- remove_orphan_files
def orphan_setup(name: str):
    def go(_ids: Ids) -> list:
        age_all(name, 4)
        return [
            plant(name, "data/p=a/orphan-1.parquet", 4),
            plant(name, "data/orphan-root.parquet", 4),
            plant(name, "metadata/orphan-manifest.avro", 4),
            plant(name, "orphan-top.txt", 4),
            plant(name, "data/p=a/young.parquet", 0.5),
            plant(name, "data/_temporary/hidden-1.parquet", 4),
            plant(name, "data/.hidden/hidden-2.parquet", 4),
            plant(name, "data/p=b/_hidden-3.parquet", 4),
            plant(name, "data/p=b/.hidden-4.parquet", 4),
            plant(name, "data/_u=x/hidden-5.parquet", 4),
        ]

    return go


t = "orphans"
goldens[t] = scenario(
    t,
    [create(t), ins(t, 3), f"DELETE FROM cat.ns.{t} WHERE p = 'b'", orphan_setup(t)],
    [
        f"CALL cat.system.remove_orphan_files(table => 'ns.{t}', older_than => {FAR})",
        f"CALL cat.system.remove_orphan_files(table => 'ns.{t}', prefix_mismatch_mode => 'nope')",
        f"CALL cat.system.remove_orphan_files(table => 'ns.{t}', dry_run => true)",
        f"CALL cat.system.remove_orphan_files(table => 'ns.{t}', older_than => TIMESTAMP '{ts_days_ago(2)}', "
        "dry_run => true, prefix_mismatch_mode => 'ignore')",
        f"CALL cat.system.remove_orphan_files(table => 'ns.{t}', older_than => TIMESTAMP '{ts_days_ago(2)}', "
        f"location => 'file:{table_dir(t)}/data', dry_run => true, prefix_mismatch_mode => 'DELETE')",
        f"CALL cat.system.remove_orphan_files(table => 'ns.{t}', older_than => TIMESTAMP '{ts_days_ago(2)}', "
        "max_concurrent_deletes => 0)",
        f"CALL cat.system.remove_orphan_files(table => 'ns.{t}', older_than => TIMESTAMP '{ts_days_ago(2)}')",
        f"CALL cat.system.remove_orphan_files(table => 'ns.{t}', older_than => TIMESTAMP '{ts_days_ago(2)}')",
    ],
    rows_relative=True,
)


def orphan_underscore_setup(name: str):
    def go(_ids: Ids) -> list:
        age_all(name, 4)
        return [plant(name, "data/_p=a/orphan.parquet", 4), plant(name, "data/_q=a/hidden.parquet", 4)]

    return go


t = "orphans_underscore_partition"
goldens[t] = scenario(
    t,
    [
        create(t, "(id bigint, _p string) USING iceberg PARTITIONED BY (_p)"),
        f"INSERT INTO cat.ns.{t} VALUES (1, 'a'), (2, 'b')",
        orphan_underscore_setup(t),
    ],
    [
        f"CALL cat.system.remove_orphan_files(table => 'ns.{t}', older_than => TIMESTAMP '{ts_days_ago(2)}', "
        "dry_run => true)"
    ],
    rows_relative=True,
)

os.makedirs(OUT, exist_ok=True)
for name, rec in goldens.items():
    with open(f"{OUT}/{name}.json", "w") as f:
        json.dump(rec, f, indent=1, sort_keys=True, default=str)
        f.write("\n")
print("wrote", len(goldens), "scenarios:", " ".join(goldens), file=sys.stderr)
