# SPDX-License-Identifier: Apache-2.0
"""The data of BENCH-IO's file cases, its neutral writers and readers, and the answer every engine must give.

One table with a fixed seed. Each format's input is written by a library that is none of the engines' own writer
where one exists (pyarrow, DuckDB, Polars, the standard library), so every engine scans the same bytes.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import json
import os
import shutil
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path
from xml.sax.saxutils import escape

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.orc as paorc
import pyarrow.parquet as papq

from . import io_formats
from .paths import data_root

VERSION = "v1"
FORMATS = ("parquet", "orc", "csv", "json", "xml", "text", "avro", "excel", "protobuf", "vortex")
SCHEMA_DDL = "id BIGINT, category STRING, amount DOUBLE, qty INT, day DATE, note STRING"
COLUMNS = ("id", "category", "amount", "qty", "day", "note")

# ``note`` is one of these and the row's id.
WORDS = ("alpha", "beta, gamma", 'say "hi"', "<tag> & more", "delta", "ünï")

PRIME = 1_000_000_007

# One row, computed by each engine over what it read. Integers only (money in cents), so equality is exact.
SUMMARY_SQL = (
    "count(*)",
    # Every column: a value read as NULL may leave each sum and distinct count as it was (the id 0).
    *(f"count({c})" for c in COLUMNS),
    "sum(cast(id AS BIGINT))",
    "sum(cast(qty AS BIGINT))",
    # Which row holds which quantity: the total alone is the same after an update of the wrong rows.
    "sum(cast(id AS BIGINT) * cast(qty AS BIGINT))",
    # Two copies of a row, as after an append: one updated twice and the other not at all keeps both sums above.
    f"sum(((cast(id AS BIGINT) + 1) * (cast(qty AS BIGINT) * cast(qty AS BIGINT) + 1)) % {PRIME})",
    "sum(cast(round(amount * 100) AS BIGINT))",
    # Which row holds which amount, day, note and category: (id + 1) * (value + 1) modulo a prime above every id and
    # value here. Two rows that exchange different values, or a value and a NULL, change the sum. The product stays
    # below 2^63 for ids and values below 10^9, and so does the sum of the residues.
    *(
        f"sum(((cast(id AS BIGINT) + 1) * ({value} + 1)) % {PRIME})"
        for value in (
            "cast(round(amount * 100) AS BIGINT)",
            "(cast(replace(cast(day AS STRING), '-', '') AS BIGINT) % 1000000)",
            "cast(nullif(regexp_extract(note, '[0-9]+$', 0), '') AS BIGINT)",
            "cast(substr(category, 2) AS BIGINT)",
        )
    ),
    "count(DISTINCT category)",
    "sum(length(note))",
    # The content of the strings, and which row holds it: counts and lengths stay when characters are replaced.
    *(f"sum(CASE WHEN note LIKE '{w} %' THEN cast(id AS BIGINT) + 1 ELSE 0 END)" for w in WORDS),
    # ``category`` is ``c`` and three digits, the first below 5.
    *(f"sum(CASE WHEN category LIKE 'c{h}__' THEN cast(id AS BIGINT) + 1 ELSE 0 END)" for h in range(5)),
    "min(cast(day AS STRING))",
    "max(cast(day AS STRING))",
)
TEXT_SUMMARY_SQL = (
    "count(*)",
    "sum(length(value))",
    # A line that lost its number leaves every sum of the numbers as it was when the number was 0.
    "count(cast(nullif(regexp_extract(value, '[0-9]+$', 0), '') AS BIGINT))",
    # The number each line ends with: the same lengths and words may carry other numbers.
    "sum(cast(nullif(regexp_extract(value, '[0-9]+$', 0), '') AS BIGINT))",
    # The squares tell a lost line and a second copy of another from the two lines: 10 and 12 are not 11 and 11.
    "sum((cast(nullif(regexp_extract(value, '[0-9]+$', 0), '') AS BIGINT) % 100003)"
    " * (cast(nullif(regexp_extract(value, '[0-9]+$', 0), '') AS BIGINT) % 100003))",
    "min(value)",
    "max(value)",
    *(f"count(CASE WHEN value LIKE '{w} %' THEN 1 END)" for w in WORDS),
    # Which word each number follows: two lines that exchange their numbers keep every total above.
    *(
        f"sum(CASE WHEN value LIKE '{w} %' THEN cast(nullif(regexp_extract(value, '[0-9]+$', 0), '') AS BIGINT) END)"
        for w in WORDS
    ),
)


def summary_exprs(fmt: str) -> tuple[str, ...]:
    """The aggregate expressions of ``fmt``'s case (``text`` has the single column ``value``)."""
    return TEXT_SUMMARY_SQL if fmt == "text" else SUMMARY_SQL


def normalise(row) -> list:
    """An engine's summary row as plain ints and strings (DuckDB returns ``HUGEINT`` sums as Python ints). A number
    with a fraction stays one, as its text: cut off or rounded to a float, a wrong answer would pass as an integer."""
    return [v if v is None or isinstance(v, str) else int(v) if int(v) == v else str(v) for v in row]


def make_table(rows: int, seed: int = 42) -> pa.Table:
    """``rows`` rows. ``amount`` is NULL in every 97th row; ``note`` holds commas and quotes (CSV quoting)."""
    rng = np.random.default_rng(seed)
    ids = np.arange(rows, dtype=np.int64)
    cents = rng.integers(0, 10_000_000, rows)
    words = np.array(WORDS)
    picks = words[rng.integers(0, len(words), rows)]
    days = rng.integers(0, 3650, rows)
    return pa.table(
        {
            "id": pa.array(ids),
            "category": pa.array([f"c{c:03d}" for c in rng.integers(0, 500, rows)], pa.string()),
            "amount": pa.array([None if i % 97 == 0 else c / 100 for i, c in enumerate(cents.tolist())], pa.float64()),
            "qty": pa.array(rng.integers(1, 100, rows), pa.int32()),
            "day": pa.array([dt.date(2015, 1, 1) + dt.timedelta(d) for d in days.tolist()], pa.date32()),
            "note": pa.array([f"{w} {i}" for i, w in enumerate(picks.tolist())], pa.string()),
        }
    )


def root_dir(rows: int) -> Path:
    return data_root() / "io-bench" / VERSION / str(rows)


def input_path(rows: int, fmt: str) -> Path:
    # The Excel readers choose the workbook's kind by its extension.
    return root_dir(rows) / f"input.{'xlsx' if fmt == 'excel' else fmt}"


def _write(table: pa.Table, fmt: str, path: Path) -> None:
    if fmt == "parquet":
        papq.write_table(table, path)
    elif fmt == "orc":
        paorc.write_table(table, path)
    elif fmt == "csv":
        pacsv.write_csv(table, path)
    elif fmt == "json":
        con = duckdb.connect()
        con.register("t", table)
        con.execute("COPY t TO '{}' (FORMAT json)".format(str(path).replace("'", "''")))
        con.close()
    elif fmt == "avro":
        import polars as pl

        frame = pl.from_arrow(table)
        assert isinstance(frame, pl.DataFrame)  # a table, not a single column
        frame.write_avro(path, name="row")
    elif fmt == "text":
        path.write_text("".join(f"{v}\n" for v in table["note"].to_pylist()), encoding="utf-8")
    elif fmt == "xml":
        with path.open("w", encoding="utf-8") as f:
            f.write("<ROWS>\n")
            for row in table.to_pylist():
                cells = "".join(f"<{k}>{escape(str(v))}</{k}>" for k, v in row.items() if v is not None)
                f.write(f"<ROW>{cells}</ROW>\n")
            f.write("</ROWS>\n")
    elif fmt == "excel":
        io_formats.write_xlsx(table, path)
    elif fmt == "protobuf":
        io_formats.write_protobuf(table, path)
    elif fmt == "vortex":
        with vortex_connection() as con:
            con.register("t", table)
            con.execute("COPY t TO '{}' (FORMAT vortex)".format(str(path).replace("'", "''")))
    else:
        raise ValueError(f"unknown format {fmt!r}")


def vortex_connection() -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with its Vortex extension (downloaded from DuckDB's repository the first time)."""
    con = duckdb.connect()
    con.execute("INSTALL vortex")
    con.execute("LOAD vortex")
    return con


def generate(rows: int, formats: tuple[str, ...] | list[str] = FORMATS) -> Path:
    """Writes the inputs of ``formats`` that are not there yet, and the Parquet and text ones every check reads; an
    existing input is never rewritten."""
    out = root_dir(rows)
    source = input_path(rows, "parquet")
    if source.exists() and (found := papq.read_metadata(source).num_rows) != rows:
        raise ValueError(f"{source} holds {found} rows, not {rows}: remove {out} to write the inputs again")
    wanted = [f for f in FORMATS if f in {"parquet", "text", *formats} and not input_path(rows, f).exists()]
    if not wanted:
        return out
    out.mkdir(parents=True, exist_ok=True)
    # A directory of this call's own, so a run beside it cannot remove or publish a half-written file.
    tmp = Path(tempfile.mkdtemp(prefix=".tmp-", dir=out))
    try:
        table = make_table(rows)
        for fmt in wanted:
            path = input_path(rows, fmt)
            _write(table, fmt, tmp / path.name)
            # A link never replaces: of two runs that write one input, both use the first one published.
            with contextlib.suppress(FileExistsError):
                os.link(tmp / path.name, path)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return out


def data_files(path: Path) -> list[Path]:
    """The data files of ``path``: itself, or a writer's part files (not ``_SUCCESS``, a commit log such as
    ``_krishiv_log/`` or checksum side files)."""
    if path.is_file():
        return [path]
    return sorted(
        p
        for p in path.rglob("*")
        if p.is_file() and not any(part.startswith((".", "_")) for part in p.relative_to(path).parts)
    )


def _read_one(fmt: str, path: Path) -> pa.Table:
    schema = make_table(0).schema
    if fmt == "parquet":
        return papq.read_table(path)
    if fmt == "orc":
        return paorc.ORCFile(path).read()
    if fmt == "csv":
        opts = pacsv.ConvertOptions(column_types=schema, strings_can_be_null=True)
        return pacsv.read_csv(path, convert_options=opts)
    if fmt == "avro":  # not Polars, which is under test
        with duckdb.connect() as con:
            con.execute("INSTALL avro")
            con.execute("LOAD avro")
            return con.sql("SELECT * FROM read_avro('{}')".format(str(path).replace("'", "''"))).to_arrow_table()
    if fmt == "excel":
        return io_formats.read_xlsx(path, schema)
    if fmt == "protobuf":
        return io_formats.read_protobuf(path, schema)
    if fmt == "vortex":
        with vortex_connection() as con:
            return con.sql("SELECT * FROM read_vortex('{}')".format(str(path).replace("'", "''"))).to_arrow_table()
    if fmt == "text":
        lines = path.read_text(encoding="utf-8").split("\n")
        return pa.table({"value": pa.array(lines[:-1] if lines[-1] == "" else lines, pa.string())})
    if fmt in ("json", "xml"):
        if fmt == "json":  # not DuckDB, which is under test
            with path.open(encoding="utf-8") as f:
                records = [json.loads(line) for line in f if line.strip()]
        else:
            root = ET.parse(path).getroot()
            if len(root.findall("ROW")) != len(root):  # the reader's rowTag would not find them
                raise ValueError(f"{path.name} has elements other than ROW under its root")
            records = [{c.tag: c.text for c in row} for row in root]
        types = {f.name: pa.string() if fmt == "xml" or f.name == "day" else f.type for f in schema}
        return pa.table({c: pa.array([r.get(c) for r in records], types[c]) for c in COLUMNS}).cast(schema)
    raise ValueError(f"unknown format {fmt!r}")


def neutral_summary(fmt: str, path: Path) -> list:
    """The summary of the files at ``path``, read by a library that is not an engine under test where one exists."""
    table = pa.concat_tables([_read_one(fmt, p) for p in data_files(path)], promote_options="permissive")
    return table_summary(fmt, table)


def source_summary(rows: int, fmt: str) -> list:
    """The answer of ``fmt``'s case, from the Parquet source (``text`` holds its ``note`` column)."""
    source = input_path(rows, "parquet")
    if fmt != "text":
        return neutral_summary("parquet", source)
    return table_summary("text", pa.table({"value": papq.read_table(source, columns=["note"])["note"]}))


def table_summary(fmt: str, table: pa.Table) -> list:
    con = duckdb.connect()
    con.register("t", table)
    select = ", ".join(e.replace("AS STRING", "AS VARCHAR") for e in summary_exprs(fmt))
    row = con.execute(f"SELECT {select} FROM t").fetchone()
    con.close()
    return normalise(row)
