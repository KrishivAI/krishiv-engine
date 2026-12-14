# SPDX-License-Identifier: Apache-2.0
"""PyIceberg's ``SqlCatalog`` and Krishiv's declared ``sql`` catalog on one SQLite file (IF-2a PR 1).

(a) PyIceberg creates a namespace and a partitioned table and appends twice; Krishiv reads the table through the same
    ``.db`` file, and the rows it returns are the ones PyIceberg's own scan returns.
(b) Krishiv creates and appends through the catalog; PyIceberg loads the table and checks its schema, partition spec
    and rows. Skipped until Krishiv writes through declared catalogs (the reason names the PR).

Run with the pinned PyIceberg of ``uv.lock`` and a Krishiv wheel installed beside it (README.md)."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import LongType, NestedField, StringType

from krishiv.errors import PySparkException
from krishiv.sql import SparkSession

SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "name", StringType(), required=False),
    NestedField(3, "category", StringType(), required=False),
)
SPEC = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="category"))
ARROW = pa.schema([("id", pa.int64()), ("name", pa.string()), ("category", pa.string())])
FIRST = pa.Table.from_pylist(
    [{"id": 1, "name": "a", "category": "x"}, {"id": 2, "name": "b", "category": "y"}],
    schema=ARROW,
)
SECOND = pa.Table.from_pylist(
    [{"id": 3, "name": "c", "category": "x"}, {"id": 4, "name": "d's", "category": "z"}],
    schema=ARROW,
)


def _rows(table: pa.Table) -> list[tuple[Any, ...]]:
    return sorted(tuple(r.values()) for r in table.select(["id", "name", "category"]).to_pylist())


def _columns(db: Path) -> dict[str, list[str]]:
    with sqlite3.connect(db) as c:
        return {
            t: [r[1] for r in c.execute(f"PRAGMA table_info({t})")]
            for t in ("iceberg_tables", "iceberg_namespace_properties")
        }


@pytest.fixture
def lake(tmp_path: Path) -> tuple[SqlCatalog, Path]:
    db = tmp_path / "catalog.db"
    catalog = SqlCatalog("lake", uri=f"sqlite:///{db}", warehouse=f"file://{tmp_path / 'warehouse'}")
    return catalog, db


@pytest.fixture
def session_on(lake: tuple[SqlCatalog, Path]) -> Iterator[SparkSession]:
    _, db = lake
    s = (
        SparkSession.builder.config("krishiv.catalog.lake.type", "sql")
        .config("krishiv.catalog.lake.uri", f"sqlite:///{db}")
        .create()
    )
    try:
        yield s
    finally:
        s.stop()


def _pyiceberg_table(catalog: SqlCatalog) -> Any:
    catalog.create_namespace("db", {"owner": "interop"})
    table = catalog.create_table("db.events", schema=SCHEMA, partition_spec=SPEC)
    table.append(FIRST)
    table.append(SECOND)
    return catalog.load_table("db.events")


def test_a_krishiv_reads_a_partitioned_table_pyiceberg_wrote(
    lake: tuple[SqlCatalog, Path], session_on: SparkSession
) -> None:
    catalog, db = lake
    table = _pyiceberg_table(catalog)
    before = _columns(db)
    expected = _rows(table.scan().to_arrow())
    assert len(expected) == 4
    got = session_on.sql("SELECT id, name, category FROM lake.db.events").collect()
    assert sorted(tuple(r) for r in got) == expected
    # A filter on the partition column reads its partition's rows.
    x = session_on.sql("SELECT id FROM lake.db.events WHERE category = 'x'").collect()
    assert sorted(r[0] for r in x) == [1, 3]
    # The listings come from the same file.
    assert [r[0] for r in session_on.sql("SHOW NAMESPACES IN lake").collect()] == ["db"]
    assert [r["tableName"] for r in session_on.sql("SHOW TABLES IN lake.db").collect()] == ["events"]
    # Krishiv never changes the schema PyIceberg made.
    assert _columns(db) == before


def test_a_commit_by_pyiceberg_is_seen_by_the_next_krishiv_query(
    lake: tuple[SqlCatalog, Path], session_on: SparkSession
) -> None:
    catalog, _ = lake
    table = _pyiceberg_table(catalog)
    assert session_on.sql("SELECT count(*) FROM lake.db.events").collect()[0][0] == 4
    table.append(pa.Table.from_pylist([{"id": 5, "name": "e", "category": "y"}], schema=ARROW))
    assert session_on.sql("SELECT count(*) FROM lake.db.events").collect()[0][0] == 5


@pytest.mark.xfail(
    strict=True,
    raises=PySparkException,
    reason=(
        "the session refuses VERSION AS OF on every declared catalog table on main "
        "(UNSUPPORTED_FEATURE.TIME_TRAVEL until design 0.4-iceberg-branches-tags I1 lands); "
        "the catalog itself serves the snapshot (declared::sql_tests). PR #1320, question 7."
    ),
)
def test_a_krishiv_time_travels_to_pyiceberg_s_first_snapshot(
    lake: tuple[SqlCatalog, Path], session_on: SparkSession
) -> None:
    catalog, _ = lake
    table = _pyiceberg_table(catalog)
    first = table.history()[0].snapshot_id
    expected = _rows(table.scan(snapshot_id=first).to_arrow())
    assert len(expected) == 2
    try:
        got = session_on.sql(f"SELECT id, name, category FROM lake.db.events VERSION AS OF {first}").collect()
    except PySparkException as e:
        # The expected failure is this one refusal only; any other error class fails the test.
        if e.getCondition() != "UNSUPPORTED_FEATURE.TIME_TRAVEL":
            pytest.fail(f"expected UNSUPPORTED_FEATURE.TIME_TRAVEL, got {e.getCondition()}: {e}")
        raise
    assert sorted(tuple(r) for r in got) == expected


@pytest.mark.skip(
    reason=(
        "Krishiv does not write through declared catalogs from SQL or writeTo yet: waits for #1267 (INSERT INTO and "
        "writeTo into declared catalog tables) and for the follow-up PR after it that commits through the SQL catalog "
        "(PR #1320, question 2)"
    )
)
def test_b_pyiceberg_reads_a_partitioned_table_krishiv_wrote(
    lake: tuple[SqlCatalog, Path], session_on: SparkSession
) -> None:
    catalog, _ = lake
    s = session_on
    s.sql("CREATE NAMESPACE lake.kdb")
    s.sql(
        "CREATE TABLE lake.kdb.events (id BIGINT, name STRING, category STRING) USING iceberg "
        "PARTITIONED BY (category)"
    )
    s.sql("INSERT INTO lake.kdb.events VALUES (1, 'a', 'x'), (2, 'b', 'y')")
    s.createDataFrame([(3, "c", "x"), (4, "d's", "z")], "id BIGINT, name STRING, category STRING").writeTo(
        "lake.kdb.events"
    ).append()
    table = catalog.load_table("kdb.events")
    fields = [(f.name, str(f.field_type)) for f in table.schema().fields]
    assert fields == [("id", "long"), ("name", "string"), ("category", "string")]
    spec = table.spec()
    assert [(f.name, str(f.transform)) for f in spec.fields] == [("category", "identity")]
    assert table.schema().find_field(spec.fields[0].source_id).name == "category"
    assert _rows(table.scan().to_arrow()) == [(1, "a", "x"), (2, "b", "y"), (3, "c", "x"), (4, "d's", "z")]
    assert len(table.history()) == 2
