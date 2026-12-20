# SPDX-License-Identifier: Apache-2.0
"""Krishiv writes Iceberg tables; PyIceberg reads them back (F5-PYI step 2).

PyIceberg creates the table (Krishiv's `CREATE TABLE ... USING iceberg` is refused in 0.3, pinned below), Krishiv
appends and overwrites through SQL and the DataFrame writer, and PyIceberg then loads the table from the REST
catalog and checks the schema, the partition spec, the snapshot summaries and the rows. Every expected value is
computed in the test (the rows it inserted) or read from PyIceberg; none comes from Krishiv's own read path.

Data and metadata checks only: no UDFs.
"""

from __future__ import annotations

import pytest
from krishiv.errors import PySparkException
from test_pyiceberg_writes import ARROW, SCHEMA, batch, make_table, scan_rows

pytestmark = pytest.mark.docker

COLUMNS = ["id", "region", "day", "amount"]


def values(table) -> str:
    """The rows of an Arrow table as a SQL `VALUES` list."""
    out = []
    for r in table.to_pylist():
        out.append(f"({r['id']}, '{r['region']}', DATE '{r['day'].isoformat()}', {r['amount']})")
    return ", ".join(out)


def expected(*batches) -> list[tuple]:
    rows = [tuple(r[c] for c in COLUMNS) for b in batches for r in b.to_pylist()]
    return sorted(rows, key=lambda row: tuple((v is None, v) for v in row))


def summary(snapshot) -> dict[str, str]:
    return {"operation": snapshot.summary.operation.value, **snapshot.summary.additional_properties}


def test_insert_into_appends_and_pyiceberg_reads_the_rows(pyiceberg_catalog, ns, krishiv_writer):
    make_table(pyiceberg_catalog, ns, "t")
    first, second = batch(0, 7), batch(100, 5)
    krishiv_writer.sql(f"INSERT INTO lake.{ns}.t VALUES {values(first)}")
    krishiv_writer.sql(f"INSERT INTO lake.{ns}.t VALUES {values(second)}")

    table = pyiceberg_catalog.load_table(f"{ns}.t")
    assert scan_rows(table, COLUMNS) == expected(first, second)
    # The schema and the field ids are the ones PyIceberg created: Krishiv wrote against them.
    assert table.schema() == SCHEMA
    assert table.spec().is_unpartitioned()
    # One snapshot per statement, each an append that adds only its own rows.
    # Commit order from the snapshot log: two commits can share a millisecond.
    snaps = [table.snapshot_by_id(h.snapshot_id) for h in table.history()]
    assert [summary(s)["operation"] for s in snaps] == ["append", "append"]
    assert [summary(s)["added-records"] for s in snaps] == ["7", "5"]
    assert summary(snaps[-1])["total-records"] == "12"
    assert table.current_snapshot().parent_snapshot_id == snaps[0].snapshot_id


def test_partitioned_append_lands_in_the_table_s_partitions(pyiceberg_catalog, ns, krishiv_writer):
    make_table(pyiceberg_catalog, ns, "p", partitioned=True)
    rows = batch(0, 30)
    krishiv_writer.sql(f"INSERT INTO lake.{ns}.p VALUES {values(rows)}")

    table = pyiceberg_catalog.load_table(f"{ns}.p")
    assert scan_rows(table, COLUMNS) == expected(rows)
    assert [(f.name, str(f.transform)) for f in table.spec().fields] == [("region", "identity"), ("day", "identity")]
    # One data file per (region, day) value Krishiv wrote, and a file's partition holds that value.
    want = {(r["region"], r["day"]) for r in rows.to_pylist()}
    files = table.inspect.files().to_pylist()
    got = {(f["partition"]["region"], f["partition"]["day"]) for f in files}
    assert got == want
    assert sum(f["record_count"] for f in files) == 30
    # PyIceberg prunes by the partition values Krishiv recorded: only the "eu" files are planned.
    planned = {t.file.file_path for t in table.scan(row_filter="region == 'eu'").plan_files()}
    eu_files = {f["file_path"] for f in files if f["partition"]["region"] == "eu"}
    assert planned == eu_files
    assert 0 < len(planned) < len(files)


@pytest.mark.xfail(
    strict=True,
    reason="Krishiv's data files embed an Arrow schema with string_view; pyarrow cannot filter it by a string literal; "
    "follow-up: engine row, the Iceberg writer emits plain string (ops/status/engine.md)",
)
def test_string_filter_reads_krishiv_written_rows(pyiceberg_catalog, ns, krishiv_writer):
    make_table(pyiceberg_catalog, ns, "pf", partitioned=True)
    rows = batch(0, 30)
    krishiv_writer.sql(f"INSERT INTO lake.{ns}.pf VALUES {values(rows)}")
    table = pyiceberg_catalog.load_table(f"{ns}.pf")
    eu = scan_rows(table, COLUMNS, row_filter="region == 'eu'")
    assert eu == [r for r in expected(rows) if r[1] == "eu"]


def test_dataframe_writer_appends(pyiceberg_catalog, ns, krishiv_writer):
    make_table(pyiceberg_catalog, ns, "df", partitioned=True)
    first, second = batch(0, 9), batch(50, 6)
    for b in (first, second):
        df = krishiv_writer.createDataFrame(
            [tuple(r[c] for c in COLUMNS) for r in b.to_pylist()],
            "id BIGINT, region STRING, day DATE, amount DOUBLE",
        )
        df.writeTo(f"lake.{ns}.df").append()

    table = pyiceberg_catalog.load_table(f"{ns}.df")
    assert scan_rows(table, COLUMNS) == expected(first, second)
    assert [summary(s)["operation"] for s in table.snapshots()] == ["append", "append"]
    assert len(table.history()) == 2


def test_insert_overwrite_replaces_the_table_and_keeps_the_old_snapshot(pyiceberg_catalog, ns, krishiv_writer):
    make_table(pyiceberg_catalog, ns, "o", partitioned=True)
    old, new = batch(0, 12), batch(200, 4)
    krishiv_writer.sql(f"INSERT INTO lake.{ns}.o VALUES {values(old)}")
    krishiv_writer.sql(f"INSERT OVERWRITE lake.{ns}.o VALUES {values(new)}")

    table = pyiceberg_catalog.load_table(f"{ns}.o")
    assert scan_rows(table, COLUMNS) == expected(new)
    # Commit order from the snapshot log: two commits can share a millisecond.
    snaps = [table.snapshot_by_id(h.snapshot_id) for h in table.history()]
    assert len(snaps) == 2
    assert summary(snaps[-1])["operation"] == "overwrite"
    assert summary(snaps[-1])["total-records"] == "4"
    # PyIceberg time-travels to the snapshot before the overwrite and still sees the old rows.
    assert scan_rows(table, COLUMNS, snapshot_id=snaps[0].snapshot_id) == expected(old)


def test_pyiceberg_appends_after_krishiv_and_krishiv_sees_both(pyiceberg_catalog, ns, krishiv_writer, new_session):
    """A table is shared in both directions: a commit by Krishiv, then one by PyIceberg, then a read by each."""
    table = make_table(pyiceberg_catalog, ns, "mix")
    a, b, c = batch(0, 5), batch(10, 5), batch(20, 5)
    krishiv_writer.sql(f"INSERT INTO lake.{ns}.mix VALUES {values(a)}")
    table = pyiceberg_catalog.load_table(f"{ns}.mix")
    table.append(b)
    krishiv_writer.sql(f"INSERT INTO lake.{ns}.mix VALUES {values(c)}")

    table = pyiceberg_catalog.load_table(f"{ns}.mix")
    assert len(table.history()) == 3
    assert [summary(s)["operation"] for s in table.snapshots()] == ["append"] * 3
    # A new session (sessions cache table metadata) sees all three commits.
    rows = new_session().sql(f"SELECT id, region, day, amount FROM lake.{ns}.mix").collect()
    assert sorted((tuple(r) for r in rows), key=lambda row: tuple((v is None, v) for v in row)) == expected(a, b, c)


@pytest.mark.xfail(
    strict=True,
    reason="a PyIceberg scan over Krishiv's files (string_view) and its own (string) cannot merge the column types; "
    "follow-up: engine row, the Iceberg writer emits plain string (ops/status/engine.md)",
)
def test_pyiceberg_scan_over_files_of_both_writers(pyiceberg_catalog, ns, krishiv_writer):
    make_table(pyiceberg_catalog, ns, "both")
    a, b = batch(0, 5), batch(10, 5)
    krishiv_writer.sql(f"INSERT INTO lake.{ns}.both VALUES {values(a)}")
    pyiceberg_catalog.load_table(f"{ns}.both").append(b)
    assert scan_rows(pyiceberg_catalog.load_table(f"{ns}.both"), COLUMNS) == expected(a, b)


def test_a_session_without_the_write_option_cannot_write(pyiceberg_catalog, ns, krishiv):
    make_table(pyiceberg_catalog, ns, "ro")
    with pytest.raises(PySparkException) as e:
        krishiv.sql(f"INSERT INTO lake.{ns}.ro VALUES {values(batch(0, 1))}")
    assert e.value.getCondition() == "UNSUPPORTED_FEATURE.TABLE_OPERATION"
    assert pyiceberg_catalog.load_table(f"{ns}.ro").current_snapshot() is None


@pytest.mark.parametrize(
    "ddl",
    [
        "CREATE TABLE lake.{ns}.c (id BIGINT)",
        pytest.param(
            "CREATE TABLE lake.{ns}.c (id BIGINT) USING iceberg",
            marks=pytest.mark.xfail(
                strict=True,
                raises=AssertionError,
                reason="refused with DATA_SOURCE_NOT_FOUND, not the KRISHIV_UNSUPPORTED_FEATURE that "
                "docs/connectors/iceberg.md states",
            ),
        ),
    ],
)
def test_create_table_is_refused_in_0_3(ns, krishiv_writer, pyiceberg_catalog, ddl):
    """Krishiv creates no Iceberg table in 0.3, so PyIceberg makes the tables above. A fix fails this test."""
    with pytest.raises(PySparkException) as e:
        krishiv_writer.sql(ddl.format(ns=ns))
    condition = e.value.getCondition()
    # Only the documented class, or today's wrong one with USING (the expected failure), may be seen.
    if condition not in ("KRISHIV_UNSUPPORTED_FEATURE", "DATA_SOURCE_NOT_FOUND"):
        pytest.fail(f"unexpected {condition}: {e.value}")
    assert not pyiceberg_catalog.table_exists(f"{ns}.c")
    assert condition == "KRISHIV_UNSUPPORTED_FEATURE"


def test_arrow_schema_matches_the_iceberg_schema():
    """Guards the helpers imported from the step 1 module: the Arrow schema is the Iceberg schema's."""
    assert [f.name for f in ARROW] == [f.name for f in SCHEMA.fields]
