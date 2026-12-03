# SPDX-License-Identifier: Apache-2.0
"""Reads what ClickBench entries print per query and compares the values between entries.

The board's driver discards each query's output; ``bench/scripts/clickbench_samebox.sh`` keeps one copy per entry in
``<out>/answers/<entry>/qNN.txt``. Every entry prints in its own form, so there is one reader per form:

* a framed table: DuckDB's box (``│`` columns, a name and a type line, a ``N rows (M shown)`` line), Polars' frame
  (``shape: (N, M)``, ``┆`` columns, three header lines), and the ``+---+`` tables of datafusion-cli
  (``N row(s) fetched.``) and of Spark's ``show`` (``only showing top N rows``). Cells are cut at the columns of the
  frame's first line, by display width, so a ``|`` inside a value does not split it;
* a Python value: the Polars entry prints ``repr`` of a number or of one row (a tuple) for some queries;
* a bare row count: our entry prints only the number of rows of its result.

What a form does not print cannot be compared, and the verdict says so instead of guessing:

* ``same``: both entries printed every row and the rows are equal as unordered sets;
* ``differs``: both printed every row and they are not equal. With ``LIMIT`` and ties in the ordering two right
  answers can differ, so this is a query to read, not yet a wrong answer;
* ``rows``: the row counts are equal and the values were not compared (an entry prints no rows, or not all of them:
  DuckDB's box shows 40 rows, datafusion-cli 40, Spark's ``show(100)`` 100);
* ``rows N/M``: the row counts differ (this entry / the base);
* ``partial``: a row count is not printed by one of the two (Spark past 100 rows);
* ``unread``: the text is in none of the forms above (an error message, a value with a line break in it);
* ``-``: no file.

Losses that stay: an empty string and NULL are one value (datafusion-cli prints both as nothing); numbers are equal
within 1e-5 relative unless both are integers (Polars prints six decimals); against a Spark entry strings are
compared on their first 17 characters (``show`` cuts at 20 with ``...``); column names and order of rows are not
compared. The DuckDB reader was written against the box of the Python package 2.0.1 and accepts the count line
inside or below the frame; a release whose CLI prints another box reads as ``unread``, never as ``same``.
"""

from __future__ import annotations

import ast
import math
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path

_RULE_START = "┌├└╞+"
_RULE_CHARS = frozenset("┌┬┐├┼┤└┴┘╞╪╡─═+-")
_BARS = "│┆|"
_NULLS = frozenset({"", "NULL", "null", "None"})
_SPARK_CLIP = 17
_REL_TOL = 1e-5

_DUCK_COUNT = re.compile(r"^[\s│]*(\d+) rows?(?: \((\d+) shown\))?(?:\s+\d+ columns?)?[\s│]*$")
_DF_COUNT = re.compile(r"^(\d+) row\(s\) fetched\.(.*)$")
_SPARK_TOP = re.compile(r"^only showing top (\d+) rows?$")
_POLARS_SHAPE = re.compile(r"^shape: \((\d+), (\d+)\)$")
_PY_DATE = re.compile(r"datetime\.date\((\d+), (\d+), (\d+)\)")
_PY_DATETIME = re.compile(r"datetime\.datetime\((\d+), (\d+), (\d+)((?:, \d+)*)\)")
_INT = re.compile(r"^[+-]?\d+$")


@dataclass(frozen=True)
class Answer:
    """One entry's answer to one query.

    ``count`` is the number of rows of the result where the form prints it. ``rows`` holds the printed cells when
    every row was printed, otherwise ``None``. ``clip`` is the length strings are cut to before a comparison.
    """

    count: int | None
    rows: tuple[tuple[str, ...], ...] | None
    clip: int | None = None


def _width(ch: str) -> int:
    if unicodedata.combining(ch):
        return 0
    return 2 if unicodedata.east_asian_width(ch) in "WF" else 1


def _is_rule(line: str) -> bool:
    return bool(line) and line[0] in _RULE_START and len(line) > 1 and all(c in _RULE_CHARS for c in line)


def _cuts(rule: str) -> list[int]:
    """Columns of the frame's corners and joints, in display cells."""
    return [i for i, c in enumerate(rule) if c not in "─═-"]


def _by_columns(line: str, cuts: list[int]) -> tuple[str, ...] | None:
    out: list[str] = []
    cell: list[str] = []
    col = 0
    want = 0
    for ch in line:
        if want < len(cuts) and col == cuts[want]:
            if ch not in _BARS:
                return None
            if want:
                out.append("".join(cell).strip())
            cell = []
            want += 1
        else:
            cell.append(ch)
        col += _width(ch)
    return tuple(out) if want == len(cuts) and not cell else None


def _cells(line: str, cuts: list[int]) -> tuple[str, ...] | None:
    """The cells of one table line, cut at the frame's columns; ``None`` if the line does not fit the frame."""
    cells = _by_columns(line, cuts)
    if cells is not None:
        return cells
    # Display widths did not add up (a character this table counts differently): split at the bars instead.
    parts = re.split("[│┆]", line) if line[0] in "│┆" else line.split("|")
    if len(parts) != len(cuts) + 1 or parts[0] or parts[-1].strip():
        return None
    return tuple(p.strip() for p in parts[1:-1])


def _last_table(lines: list[str]) -> tuple[int, int] | None:
    """Line range ``[start, end)`` of the last framed table; ``None`` if there is none or its frame is not closed."""
    found = None
    i = 0
    while i < len(lines):
        if not _is_rule(lines[i]):
            i += 1
            continue
        start = i
        rules = 0
        closed = False
        while not closed and i < len(lines) and lines[i] and (_is_rule(lines[i]) or lines[i][0] in _BARS):
            if _is_rule(lines[i]):
                rules += 1
                closed = lines[i][0] == "└" or (lines[i][0] == "+" and rules == 3)
            i += 1
        found = (start, i) if closed else None
    return found


def read_table(text: str, clip: int | None = None) -> Answer | None:
    """Reads the last framed table of ``text``; ``None`` when there is none or a line does not fit its frame."""
    lines = [ln.rstrip("\r") for ln in text.splitlines()]
    span = _last_table(lines)
    if span is None:
        return None
    start, end = span
    cuts = _cuts(lines[start])
    segments: list[list[tuple[str, ...]]] = [[]]
    for line in lines[start + 1 : end]:
        if _is_rule(line):
            segments.append([])
            continue
        if _DUCK_COUNT.match(line):
            continue  # DuckDB's CLI prints the count line inside the frame
        cells = _cells(line, cuts)
        if cells is None:
            return None
        segments[-1].append(cells)
    body = segments[1] if len(segments) > 1 else []
    rows = [r for r in body if not all(c and set(c) <= {"·"} for c in r)]
    dotted = len(rows) != len(body)

    count: int | None = len(rows)
    complete = not dotted
    # Only the lines of this table count: an earlier statement of the same text has its own count line
    # (``0 rows`` of a ``SET``, ``0 row(s) fetched.`` of a ``CREATE VIEW``). Polars prints its shape above the frame.
    if start and (m := _POLARS_SHAPE.match(lines[start - 1].strip())):
        count = int(m.group(1))
    for line in lines[start:]:
        stripped = line.strip()
        if m := _DUCK_COUNT.match(stripped):
            count = int(m.group(1))
            complete = complete and m.group(2) is None
        elif m := _DF_COUNT.match(stripped):
            count = int(m.group(1))
            complete = complete and "displayed" not in m.group(2)
        elif _SPARK_TOP.match(stripped) or stripped == "Data truncated.":
            count = None
            complete = False
    if complete and count != len(rows):
        return None
    return Answer(count, tuple(rows) if complete else None, clip)


def _py_text(value: object) -> str:
    return "" if value is None else str(value)


def read_python(text: str) -> Answer | None:
    """Reads ``repr`` of a number, a string, ``None`` or one row of them (a tuple), dates included."""
    src = _PY_DATE.sub(lambda m: f"'{int(m[1]):04d}-{int(m[2]):02d}-{int(m[3]):02d}'", text.strip())

    def stamp(m: re.Match[str]) -> str:
        rest = [int(x) for x in m[4].split(", ")[1:]] + [0, 0, 0]
        return f"'{int(m[1]):04d}-{int(m[2]):02d}-{int(m[3]):02d} {rest[0]:02d}:{rest[1]:02d}:{rest[2]:02d}'"

    src = _PY_DATETIME.sub(stamp, src)
    try:
        value = ast.literal_eval(src)
    except (ValueError, SyntaxError, MemoryError, RecursionError):
        return None
    row = value if isinstance(value, tuple) else (value,)
    if not all(v is None or isinstance(v, (int, float, str)) for v in row):
        return None
    return Answer(1, (tuple(_py_text(v) for v in row),))


def read_count(text: str) -> Answer | None:
    """Reads a bare row count (our entry's form)."""
    stripped = text.strip()
    return Answer(int(stripped), None) if stripped.isdigit() else None


def read_answer(entry: str, text: str) -> Answer | None:
    """Reads one entry's text for one query; ``None`` when it is in no known form."""
    table = read_table(text, _SPARK_CLIP if entry.startswith("spark") else None)
    if table is not None:
        return table
    if entry.startswith("polars"):
        return read_python(text)
    if entry.startswith("krishiv"):
        return read_count(text)
    return None


def _number(cell: str) -> float | None:
    try:
        x = float(cell)
    except ValueError:
        return None
    return x if math.isfinite(x) else None


def _key(cell: str, clip: int | None) -> tuple[int, str]:
    if cell in _NULLS:
        return (0, "")
    x = _number(cell)
    if x is not None:
        return (1, f"{x:.5g}")
    return (2, cell if clip is None else cell[:clip])


def _cell_equal(a: str, b: str, clip: int | None) -> bool:
    if a in _NULLS or b in _NULLS:
        return a in _NULLS and b in _NULLS
    x, y = _number(a), _number(b)
    if x is not None and y is not None:
        if _INT.match(a) and _INT.match(b):
            return int(a) == int(b)
        return math.isclose(x, y, rel_tol=_REL_TOL, abs_tol=1e-9)
    if x is not None or y is not None:
        return False
    return a == b if clip is None else a[:clip] == b[:clip]


def rows_equal(a: tuple[tuple[str, ...], ...], b: tuple[tuple[str, ...], ...], clip: int | None = None) -> bool:
    """Whether two sets of printed rows hold the same values, whatever their order."""
    if len(a) != len(b):
        return False

    def ordered(rows: tuple[tuple[str, ...], ...]) -> list[tuple[str, ...]]:
        return sorted(rows, key=lambda r: [_key(c, clip) for c in r])

    return all(
        len(r) == len(s) and all(_cell_equal(c, d, clip) for c, d in zip(r, s, strict=True))
        for r, s in zip(ordered(a), ordered(b), strict=True)
    )


def verdict(ours: Answer | None, base: Answer | None) -> str:
    """One entry's answer against the base entry's; the words are explained in the module text."""
    if ours is None or base is None:
        return "unread"
    if ours.count is None or base.count is None:
        return "partial"
    if ours.count != base.count:
        return f"rows {ours.count}/{base.count}"
    if ours.rows is None or base.rows is None:
        return "rows"
    clips = [c for c in (ours.clip, base.clip) if c is not None]
    return "same" if rows_equal(ours.rows, base.rows, min(clips) if clips else None) else "differs"


def query_label(q: int) -> str:
    """The name of query ``q`` in every ClickBench report and kept file here: ``q00``..``q42``.

    It is the page's number (``Q0``..``Q42``), the line of ``queries.sql`` counted from 0 with blank lines
    skipped. The board driver's ``result.csv`` counts the same queries from 1.
    """
    return f"q{q:02d}"


def compare(out: Path, entries: list[str], base: str, n: int) -> dict[str, list[str]]:
    """Per entry other than ``base``, the verdict of each of the ``n`` queries against ``base``."""
    result: dict[str, list[str]] = {name: [] for name in entries if name != base}
    for q in range(n):
        texts = {}
        for name in entries:
            path = out / "answers" / name / f"{query_label(q)}.txt"
            texts[name] = path.read_text(errors="replace") if path.is_file() else None
        base_text = texts.get(base)
        base_answer = None if base_text is None else read_answer(base, base_text)
        for name, verdicts in result.items():
            text = texts[name]
            if text is None or base_text is None:
                verdicts.append("-")
            else:
                verdicts.append(verdict(read_answer(name, text), base_answer))
    return result
