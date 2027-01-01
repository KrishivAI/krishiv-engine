# SPDX-License-Identifier: Apache-2.0
"""ClickBench over an Iceberg table, for ``krishiv-io-bench --clickbench-rows``.

Each engine loads the first rows of ``hits.parquet`` into its own Iceberg table and runs the 43 queries on it. Each
answer is compared with DuckDB's over the same Parquet rows.
"""

from __future__ import annotations

import hashlib
import re
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path

from . import clickbench_queries, compare, io_data, io_tables
from .paths import data_root


def default_source() -> Path:
    return data_root() / "clickbench" / "hits.parquet"


class TooFewRows(ValueError):
    """The source holds fewer rows than were asked for. A file that cannot be read may be a ``ValueError`` too."""


def prepare(source: Path, rows: int) -> Path:
    """The first ``rows`` rows of ``source`` with types Iceberg holds: text as strings (the file has binary) and
    ``EventDate`` (unsigned days since 1970) as ``INT``, which the queries compare with day numbers. Written once for
    each source file and row count. A source with fewer rows is ``TooFewRows``."""
    import duckdb
    import pyarrow.parquet as papq

    have = papq.ParquetFile(source).metadata.num_rows
    if have < rows:
        raise TooFewRows(f"{source} has {have} rows, fewer than the {rows} asked for")
    stat = source.stat()
    key = hashlib.sha256(
        f"{source.resolve()}\0{stat.st_size}\0{stat.st_mtime_ns}\0{stat.st_ino}\0{stat.st_ctime_ns}".encode()
    ).hexdigest()[:12]
    out = data_root() / "io-bench" / io_data.VERSION / f"clickbench-{rows}-{key}" / "hits.parquet"
    if out.exists() and papq.ParquetFile(out).metadata.num_rows == rows:
        return out
    made = not out.parent.exists()
    out.parent.mkdir(parents=True, exist_ok=True)
    if made:  # the Spark container's user reads it; a directory that was there keeps its permissions
        out.parent.chmod(0o755)
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp, duckdb.connect() as con:
        part = Path(tmp) / out.name
        # Each path is quoted on its own: a brace in one must not be read as a format field.
        read, write = (str(p).replace("'", "''") for p in (source, part))
        con.execute(
            "COPY (SELECT * REPLACE (CAST(EventDate AS INTEGER) AS EventDate) "
            f"FROM read_parquet('{read}', binary_as_string=true) LIMIT {int(rows)}) TO '{write}' (FORMAT parquet)"
        )
        part.replace(out)
    return out


def reference(path: Path, queries: dict[str, str]) -> dict[str, list[tuple]]:
    """DuckDB's answers, with Spark's NULL order (first ascending, last descending)."""
    import duckdb

    with duckdb.connect() as con:
        con.execute("SET default_null_order='nulls_first_on_asc_last_on_desc'")
        con.execute("CREATE VIEW hits AS SELECT * FROM read_parquet('{}')".format(str(path).replace("'", "''")))
        return {q: con.execute(sql).fetchall() for q, sql in queries.items()}


def load(spark, source: str, namespace: str) -> None:
    """``namespace.hits`` from the Parquet at ``source``, made the session's current namespace."""
    catalog = io_tables.CATALOG
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{namespace}").collect()
    frame = spark.read.parquet(source)
    # CREATE TABLE then append, as the table steps do: Krishiv has no writeTo(...).create() on a catalog table yet.
    columns = []
    for field in frame.schema.fields:
        name, kind = field.name.replace("`", "``"), field.dataType.simpleString()
        # A nested type spells its field names unquoted, so a file could write SQL with them. ClickBench has none.
        if "<" in kind:
            raise ValueError(f"the column `{name}` has a nested type, which ClickBench does not have")
        columns.append(f"`{name}` {kind}")
    columns = ", ".join(columns)
    spark.sql(f"CREATE TABLE {catalog}.{namespace}.hits ({columns}) USING iceberg").collect()
    frame.writeTo(f"{catalog}.{namespace}.hits").append()
    spark.sql(f"USE {catalog}.{namespace}").collect()


def arrow_rows(table) -> list[tuple]:
    """``table``'s rows as ``collect`` gives them: a timestamp without its zone."""
    import pyarrow as pa

    columns = []
    for column in table.columns:
        if pa.types.is_timestamp(column.type) and column.type.tz is not None:
            column = column.cast(pa.timestamp(column.type.unit))
        columns.append(column.to_pylist())
    return list(zip(*columns, strict=True))


def uncut_rows(path: Path, sql: str) -> Iterable[tuple]:
    """DuckDB's answer to ``sql`` without its final ``LIMIT`` and ``OFFSET``, a batch at a time."""
    import duckdb

    whole = re.sub(r"(?i)\s+limit\s+\d+(\s+offset\s+\d+)?\s*;?\s*$", "", sql)
    with duckdb.connect() as con:
        con.execute("SET default_null_order='nulls_first_on_asc_last_on_desc'")
        con.execute("CREATE VIEW hits AS SELECT * FROM read_parquet('{}')".format(str(path).replace("'", "''")))
        cursor = con.execute(whole)
        while batch := cursor.fetchmany(10_000):
            yield from batch


def _exact(row: tuple) -> tuple:
    """``row`` with its text marked at the end: the comparison drops trailing spaces, which pad a CHAR column, and
    ClickBench has none."""
    return tuple(v + "\0" if isinstance(v, str) else v for v in row)


def check(rows: list[tuple], want: list[tuple], sql: str, uncut: Callable[[], Iterable[tuple]]) -> tuple[bool, str]:
    """Whether ``rows`` answer ``sql`` as ``want`` does, text to the last space. Rows that differ in the tie group a
    ``LIMIT`` or ``OFFSET`` cut are right only if the answer without the cut (``uncut``) holds them."""
    rows = [_exact(r) for r in rows]
    result = compare.compare_rows(rows, [_exact(r) for r in want], compare.has_top_level_order_by(sql), sql=sql)
    if result.status != "tie-at-limit":
        return result.ok, result.message
    missing = list(rows)
    for row in map(_exact, uncut()):
        for i, candidate in enumerate(missing):
            if compare.row_equal(candidate, row):
                del missing[i]
                break
        if not missing:
            return True, result.message
    return False, f"a row the whole answer does not hold: {missing[0]!r}"


def queries(engine: str) -> dict[str, str]:
    """The pinned upstream queries as ``engine`` (``duckdb`` or a Spark engine) reads them."""
    return clickbench_queries.load(engine)
