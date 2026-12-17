# SPDX-License-Identifier: Apache-2.0
"""PyIceberg writes tables; Krishiv reads, joins and aggregates them (time travel is refused in 0.3; two tests pin that).

Every expected value comes from PyIceberg's own scan (or pyarrow over it), never from Krishiv. Data and metadata
checks only: no UDFs.
"""

from __future__ import annotations

import datetime as dt
from collections import defaultdict

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from krishiv.errors import PySparkException
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DateType, DoubleType, LongType, NestedField, StringType

pytestmark = pytest.mark.docker

SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "region", StringType(), required=False),
    NestedField(3, "day", DateType(), required=False),
    NestedField(4, "amount", DoubleType(), required=False),
)
ARROW = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("region", pa.string()),
        pa.field("day", pa.date32()),
        pa.field("amount", pa.float64()),
    ]
)
REGIONS = ["eu", "us", "ap"]


def batch(first: int, n: int) -> pa.Table:
    """`n` rows starting at id `first`; amounts are multiples of 0.5 so double sums are exact."""
    ids = list(range(first, first + n))
    return pa.Table.from_pylist(
        [
            {
                "id": i,
                "region": REGIONS[i % 3],
                "day": dt.date(2026, 1, 1 + i % 5),
                "amount": i * 0.5,
            }
            for i in ids
        ],
        schema=ARROW,
    )


def key(row: tuple) -> tuple:
    return tuple((v is None, v) for v in row)


def krishiv_rows(spark, sql: str) -> list[tuple]:
    return sorted((tuple(r) for r in spark.sql(sql).collect()), key=key)


def scan_rows(table, columns: list[str], **scan) -> list[tuple]:
    t = table.scan(**scan).to_arrow()
    return sorted((tuple(r[c] for c in columns) for r in t.to_pylist()), key=key)


def make_table(catalog, ns: str, name: str, *, partitioned: bool = False, schema: Schema = SCHEMA):
    spec = (
        PartitionSpec(
            PartitionField(2, 1000, IdentityTransform(), "region"),
            PartitionField(3, 1001, IdentityTransform(), "day"),
        )
        if partitioned
        else PartitionSpec()
    )
    return catalog.create_table(f"{ns}.{name}", schema=schema, partition_spec=spec)


COLS = ["id", "region", "day", "amount"]


def test_unpartitioned_several_snapshots(pyiceberg_catalog, krishiv, ns):
    t = make_table(pyiceberg_catalog, ns, "plain")
    for first in (0, 100, 200):
        t.append(batch(first, 30))
    assert len(t.snapshots()) == 3
    assert krishiv_rows(krishiv, f"SELECT id, region, day, amount FROM lake.{ns}.plain") == scan_rows(t, COLS)
    assert krishiv.sql(f"SELECT count(*) FROM lake.{ns}.plain").collect()[0][0] == 90


def test_partitioned_read_with_filter_matches_pyiceberg(pyiceberg_catalog, krishiv, ns):
    t = make_table(pyiceberg_catalog, ns, "part", partitioned=True)
    t.append(batch(0, 60))
    t.append(batch(60, 60))
    assert krishiv_rows(krishiv, f"SELECT id, region, day, amount FROM lake.{ns}.part") == scan_rows(t, COLS)
    got = krishiv_rows(
        krishiv, f"SELECT id, region, day, amount FROM lake.{ns}.part WHERE region = 'eu' AND day >= DATE '2026-01-03'"
    )
    want = [r for r in scan_rows(t, COLS) if r[1] == "eu" and r[2] >= dt.date(2026, 1, 3)]
    assert got == want
    assert want, "the filter must keep some rows"


def test_schema_evolution(pyiceberg_catalog, krishiv, ns):
    t = make_table(pyiceberg_catalog, ns, "evolve")
    t.append(batch(0, 20))
    with t.update_schema() as u:
        u.add_column("note", StringType())
        u.rename_column("amount", "total")
    new = (
        batch(20, 20)
        .rename_columns(["id", "region", "day", "total"])
        .append_column("note", pa.array([f"n{i}" for i in range(20)], pa.string()))
    )
    t.append(new)
    cols = ["id", "region", "day", "total", "note"]
    got = krishiv_rows(krishiv, f"SELECT {', '.join(cols)} FROM lake.{ns}.evolve")
    assert got == scan_rows(t, cols)
    assert sum(1 for r in got if r[4] is None) == 20  # rows from before the column existed read as NULL


def test_delete_and_overwrite(pyiceberg_catalog, krishiv, new_session, ns):
    t = make_table(pyiceberg_catalog, ns, "del", partitioned=True)
    t.append(batch(0, 90))
    t.delete("id < 10")
    t.delete("region = 'ap'")
    after_deletes = scan_rows(t, COLS)
    assert 0 < len(after_deletes) < 90
    assert krishiv_rows(krishiv, f"SELECT id, region, day, amount FROM lake.{ns}.del") == after_deletes
    t.overwrite(batch(500, 12))
    # A declared catalog caches table metadata for 30 s and has no REFRESH TABLE, so a commit made outside the
    # session shows in a new session.
    krishiv = new_session()
    assert krishiv_rows(krishiv, f"SELECT id, region, day, amount FROM lake.{ns}.del") == scan_rows(t, COLS)


def _history(pyiceberg_catalog, ns):
    t = make_table(pyiceberg_catalog, ns, "tt")
    t.append(batch(0, 10))
    t.append(batch(10, 10))
    t.delete("id < 5")
    snaps = t.snapshots()
    assert len(snaps) == 3
    return t, snaps


@pytest.mark.parametrize("clause", ["version", "timestamp"])
def test_time_travel_is_refused_not_ignored(pyiceberg_catalog, krishiv, ns, clause):
    """0.3 documents Iceberg time travel as refused (docs/connectors/iceberg.md); a silent latest read is wrong.

    Each syntax is checked on its own, so refusing one cannot hide the other reading the latest snapshot.
    """
    _, snaps = _history(pyiceberg_catalog, ns)
    if clause == "version":
        sql = f"SELECT id FROM lake.{ns}.tt VERSION AS OF {snaps[0].snapshot_id}"
    else:
        ts = dt.datetime.fromtimestamp(snaps[1].timestamp_ms / 1000, dt.UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
        sql = f"SELECT id FROM lake.{ns}.tt TIMESTAMP AS OF '{ts}'"
    with pytest.raises(PySparkException) as err:
        krishiv.sql(sql).collect()
    assert err.value.getCondition() == "UNSUPPORTED_FEATURE.TIME_TRAVEL"


@pytest.mark.xfail(
    strict=True,
    raises=PySparkException,
    reason="Iceberg time travel is not supported in 0.3; strict so the day it works this fails",
)
def test_time_travel_reads_each_snapshot(pyiceberg_catalog, krishiv, ns):
    t, snaps = _history(pyiceberg_catalog, ns)
    for snap in snaps:
        want = scan_rows(t, COLS, snapshot_id=snap.snapshot_id)
        try:
            got = krishiv_rows(
                krishiv, f"SELECT id, region, day, amount FROM lake.{ns}.tt VERSION AS OF {snap.snapshot_id}"
            )
        except PySparkException as e:
            # The expected failure is this one refusal only; any other error class fails the test.
            if e.getCondition() != "UNSUPPORTED_FEATURE.TIME_TRAVEL":
                pytest.fail(f"expected UNSUPPORTED_FEATURE.TIME_TRAVEL, got {e.getCondition()}: {e}")
            raise
        assert got == want, f"snapshot {snap.snapshot_id}"
    second = snaps[1]
    ts = dt.datetime.fromtimestamp(second.timestamp_ms / 1000, dt.UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
    got = krishiv_rows(krishiv, f"SELECT id, region, day, amount FROM lake.{ns}.tt TIMESTAMP AS OF '{ts}'")
    assert got == scan_rows(t, COLS, snapshot_id=second.snapshot_id)


def test_join_two_iceberg_tables_and_aggregate(pyiceberg_catalog, krishiv, ns):
    facts = make_table(pyiceberg_catalog, ns, "facts", partitioned=True)
    facts.append(batch(0, 60))
    facts.append(batch(60, 30))
    dim_schema = Schema(NestedField(1, "region", StringType()), NestedField(2, "label", StringType()))
    dim = pyiceberg_catalog.create_table(f"{ns}.dim", schema=dim_schema)
    dim.append(
        pa.Table.from_pylist(
            [{"region": "eu", "label": "Europe"}, {"region": "us", "label": "Americas"}],
            schema=pa.schema(
                [pa.field("region", pa.string(), nullable=False), pa.field("label", pa.string(), nullable=False)]
            ),
        )
    )
    f, d = scan_rows(facts, COLS), {r[0]: r[1] for r in scan_rows(dim, ["region", "label"])}
    inner = sorted(((r[0], d[r[1]], r[3]) for r in f if r[1] in d), key=key)
    sql = f"SELECT f.id, d.label, f.amount FROM lake.{ns}.facts f JOIN lake.{ns}.dim d ON f.region = d.region"
    assert krishiv_rows(krishiv, sql) == inner
    left = sorted(((r[0], d.get(r[1]), r[3]) for r in f), key=key)
    sql = f"SELECT f.id, d.label, f.amount FROM lake.{ns}.facts f LEFT JOIN lake.{ns}.dim d ON f.region = d.region"
    assert krishiv_rows(krishiv, sql) == left
    sums: dict[str, float] = defaultdict(float)
    counts: dict[str, int] = defaultdict(int)
    for r in f:
        if r[1] in d:
            sums[d[r[1]]] += r[3]
            counts[d[r[1]]] += 1
    want = sorted(((label, counts[label], sums[label]) for label in sums), key=key)
    sql = (
        "SELECT d.label, count(*), sum(f.amount) "
        f"FROM lake.{ns}.facts f JOIN lake.{ns}.dim d ON f.region = d.region GROUP BY d.label"
    )
    assert krishiv_rows(krishiv, sql) == want


def test_join_iceberg_with_parquet_and_aggregate(pyiceberg_catalog, krishiv, ns, parquet_dir):
    t = make_table(pyiceberg_catalog, ns, "orders")
    t.append(batch(0, 45))
    t.append(batch(45, 45))
    pq_path = parquet_dir / "owners.parquet"
    pq.write_table(
        pa.table({"region": ["eu", "us", "ap"], "owner": ["ann", "bo", "cy"]}),
        pq_path,
    )
    krishiv.read.parquet(str(pq_path)).createOrReplaceTempView("owners")
    owner = {"eu": "ann", "us": "bo", "ap": "cy"}
    rows = scan_rows(t, COLS)
    sums: dict[str, float] = defaultdict(float)
    for r in rows:
        sums[owner[r[1]]] += r[3]
    want = sorted(((o, s) for o, s in sums.items()), key=key)
    sql = f"SELECT p.owner, sum(o.amount) FROM lake.{ns}.orders o JOIN owners p ON o.region = p.region GROUP BY p.owner"
    assert krishiv_rows(krishiv, sql) == want
    # min/max/avg per region on the Iceberg side alone.
    per: dict[str, list[float]] = defaultdict(list)
    for r in rows:
        per[r[1]].append(r[3])
    want = sorted(((k, min(v), max(v), sum(v) / len(v)) for k, v in per.items()), key=key)
    got = krishiv_rows(
        krishiv, f"SELECT region, min(amount), max(amount), avg(amount) FROM lake.{ns}.orders GROUP BY region"
    )
    assert [g[:3] for g in got] == [w[:3] for w in want]
    assert [g[3] for g in got] == pytest.approx([w[3] for w in want])


@pytest.mark.xfail(
    strict=True,
    raises=PySparkException,
    reason="a session temp view is not found when krishiv.catalog.default names a declared catalog",
)
def test_temp_view_with_declared_default_catalog(pyiceberg_catalog, rest_fixture, ns, parquet_dir):
    from krishiv.sql import SparkSession

    uri, warehouse = rest_fixture
    t = make_table(pyiceberg_catalog, ns, "dflt")
    t.append(batch(0, 3))
    path = parquet_dir / "v.parquet"
    pq.write_table(pa.table({"region": ["eu"]}), path)
    try:
        spark = (
            SparkSession.builder
            .config("krishiv.catalog.lake.type", "iceberg-rest")
            .config("krishiv.catalog.lake.uri", uri)
            .config("krishiv.catalog.lake.warehouse", warehouse)
            .config("krishiv.catalog.lake.storage", "allowed-prefixes")
            .config("krishiv.catalog.default", "lake")
            .create()
        )  # fmt: skip
        spark.read.parquet(str(path)).createOrReplaceTempView("v")
        got = spark.sql("SELECT count(*) FROM v").collect()[0][0]
    except PySparkException as e:
        # The expected failure is the view not being found, wherever it is raised; any other class fails the test.
        if not (e.getCondition() or "").startswith("TABLE_OR_VIEW_NOT_FOUND"):
            pytest.fail(f"expected TABLE_OR_VIEW_NOT_FOUND, got {e.getCondition()}: {e}")
        raise
    assert got == 1
