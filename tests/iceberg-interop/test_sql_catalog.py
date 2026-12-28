# SPDX-License-Identifier: Apache-2.0
"""PyIceberg's ``SqlCatalog`` and Krishiv's declared ``sql`` catalog on one SQLite file (IF-2a PR 1).

(a) PyIceberg creates a namespace and a partitioned table and appends twice; Krishiv reads the table through the same
    ``.db`` file, and the rows it returns are the ones PyIceberg's own scan returns.
(b) Krishiv appends to PyIceberg's table, and creates, renames and drops its own; PyIceberg loads them, checks
    schema, partition spec, properties and rows, and appends in turn.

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


def _writer_session(db: Path) -> SparkSession:
    return (
        SparkSession.builder.config("krishiv.catalog.lake.type", "sql")
        .config("krishiv.catalog.lake.uri", f"sqlite:///{db}")
        .config("krishiv.catalog.lake.warehouse", f"file://{db.parent / 'warehouse'}")
        .config("krishiv.catalog.lake.option.write", "true")
        .create()
    )


def test_b_pyiceberg_reads_a_partitioned_table_krishiv_appended_to(lake: tuple[SqlCatalog, Path]) -> None:
    catalog, db = lake
    table = _pyiceberg_table(catalog)
    s = _writer_session(db)
    s.sql("INSERT INTO lake.db.events VALUES (5, 'e', 'x'), (6, 'f', 'y')")
    s.createDataFrame([(7, "g", "x"), (8, "h's", "z")], "id BIGINT, name STRING, category STRING").writeTo(
        "lake.db.events"
    ).append()
    table = catalog.load_table("db.events")
    fields = [(f.name, str(f.field_type)) for f in table.schema().fields]
    assert fields == [("id", "long"), ("name", "string"), ("category", "string")]
    spec = table.spec()
    assert [(f.name, str(f.transform)) for f in spec.fields] == [("category", "identity")]
    assert table.schema().find_field(spec.fields[0].source_id).name == "category"
    assert len(table.history()) == 4
    assert [s.summary.operation.value for s in table.snapshots()] == ["append"] * 4
    # Krishiv's own files are read by PyIceberg through the partition filter (the planner reads no data).
    planned = {t.file.file_path for t in table.scan(row_filter="category == 'z'").plan_files()}
    assert len(planned) == 2
    # Krishiv reads the whole table back, written by both.
    got = s.sql("SELECT id, name, category FROM lake.db.events").collect()
    assert sorted(tuple(r) for r in got) == [
        (1, "a", "x"),
        (2, "b", "y"),
        (3, "c", "x"),
        (4, "d's", "z"),
        (5, "e", "x"),
        (6, "f", "y"),
        (7, "g", "x"),
        (8, "h's", "z"),
    ]


def test_b_pyiceberg_reads_and_appends_to_a_table_krishiv_created(lake: tuple[SqlCatalog, Path]) -> None:
    catalog, db = lake
    s = _writer_session(db)
    s.sql("CREATE SCHEMA lake.made COMMENT 'by krishiv'")
    assert catalog.load_namespace_properties("made")["comment"] == "by krishiv"
    s.sql(
        "CREATE TABLE lake.made.events (id BIGINT NOT NULL, category STRING) USING iceberg PARTITIONED BY (category) "
        "TBLPROPERTIES ('team' = 'a')"
    )
    table = catalog.load_table("made.events")
    assert table.location() == f"file://{db.parent / 'warehouse'}/made/events"
    assert [(f.name, str(f.field_type), f.required) for f in table.schema().fields] == [
        ("id", "long", True),
        ("category", "string", False),
    ]
    assert [(f.name, str(f.transform)) for f in table.spec().fields] == [("category", "identity")]
    assert table.properties["team"] == "a"

    s.sql("INSERT INTO lake.made.events VALUES (1, 'x')")
    arrow = pa.schema([pa.field("id", pa.int64(), nullable=False), ("category", pa.string())])
    table = catalog.load_table("made.events")
    table.append(pa.Table.from_pylist([{"id": 2, "category": "y"}], schema=arrow))
    got = s.sql("SELECT id, category FROM lake.made.events").collect()
    assert sorted(tuple(r) for r in got) == [(1, "x"), (2, "y")]

    s.sql("ALTER TABLE lake.made.events RENAME TO made.renamed")
    assert catalog.list_tables("made") == [("made", "renamed")]
    assert len(catalog.load_table("made.renamed").history()) == 2
    s.sql("DROP TABLE lake.made.renamed")
    s.sql("DROP SCHEMA lake.made")
    assert catalog.list_namespaces() == []


def test_b_krishiv_renames_and_drops_a_table_pyiceberg_created(lake: tuple[SqlCatalog, Path]) -> None:
    catalog, db = lake
    _pyiceberg_table(catalog)
    s = _writer_session(db)
    s.sql("ALTER TABLE lake.db.events RENAME TO db.moved")
    assert len(catalog.load_table("db.moved").scan().to_arrow()) == 4
    s.sql("DROP TABLE lake.db.moved")
    assert catalog.list_tables("db") == []
