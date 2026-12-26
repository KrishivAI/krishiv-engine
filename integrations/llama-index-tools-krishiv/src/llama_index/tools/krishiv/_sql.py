# SPDX-License-Identifier: Apache-2.0
"""The read gate, the limits and the three reads behind the SQL tools.

``llama-index-tools-krishiv`` has a copy of this file: change both (a test there compares them).

The gate keeps a model from writing by accident. It is not the security boundary: that is what the server's
token is granted.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from typing import Any

_READS = ("SELECT", "WITH", "VALUES", "TABLE", "SHOW", "DESCRIBE", "DESC")
# After a common table expression, Spark's grammar also allows each of these.
_WRITES_AFTER_WITH = frozenset({"INSERT", "UPDATE", "DELETE", "MERGE"})

_TOKEN = re.compile(
    r"""
      (?P<line>--[^\r\n]*)
    | (?P<block>/\*.*?\*/)
    | (?P<raw>(?<![0-9A-Za-z_])[rR](?:'[^']*'|"[^"]*"))
    | (?P<string>'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*")
    | (?P<name>`(?:[^`]|``)*`)
    | (?P<word>[0-9A-Za-z_]+)
    | (?P<unclosed>/\*|['"`])
    | (?P<other>\S)
    """,
    re.DOTALL | re.VERBOSE,
)
# One part of a dotted name and the dot after it, if there is one.
_PART = re.compile(r"(?:`((?:[^`]|``)*)`|([^.`][^.]*))(?:(\.)|\Z)")


class Refused(ValueError):
    """A statement the query tool does not run."""


def read_statement(sql: str) -> str:
    """``sql`` without a closing ``;``, or :class:`Refused` when it is not one statement that only reads."""
    words: list[str] = []
    end: int | None = None
    for found in _TOKEN.finditer(sql):
        kind, text = found.lastgroup, found.group()
        # Where this scan and the engine could disagree on the end of a comment, refuse.
        if (kind == "block" and "/*" in text[2:]) or (kind == "line" and text.endswith("\\")):
            raise Refused("nested or continued comments are not accepted")
        # The engine reads the inside of a hint as code, so a quoted "*/" there does not end it.
        if kind == "block" and text.startswith("/*+"):
            raise Refused("optimizer hints are not accepted")
        # Outside quotes, the engine reads dollar quotes, URIs (which may hold "--") and
        # non-ASCII letters (which may precede an r'...') differently from this scan.
        if kind == "other" and (
            text == "$" or not text.isascii() or (text == ":" and sql.startswith("//", found.end()))
        ):
            raise Refused("'$', '://' and non-ASCII characters are only accepted inside quotes")
        if kind == "unclosed":
            raise Refused("the statement has an unclosed quote or comment")
        if kind in ("line", "block"):
            continue
        if text == ";":
            end = found.start() if end is None else end
            continue
        if end is not None:
            raise Refused("only one statement is accepted")
        if kind == "word":
            words.append(text.upper())
        elif not words and text != "(":
            raise Refused(f"only statements that start with {', '.join(_READS)} are accepted")
    if not words or words[0] not in _READS:
        raise Refused(f"only statements that start with {', '.join(_READS)} are accepted")
    if words[0] == "WITH" and (writes := _WRITES_AFTER_WITH.intersection(words)):
        raise Refused(
            f"a WITH statement with {', '.join(sorted(writes))} is not accepted; "
            "if that is a column name, write it in backquotes"
        )
    return sql if end is None else sql[:end]


def _quoted(name: str) -> str:
    """A ``table``, ``schema.table`` or ``catalog.schema.table`` name, each part backquoted."""
    text = name.strip()
    parts: list[str] = []
    position = 0
    # A dot inside backquotes is part of the name, and two backquotes there stand for one.
    while found := _PART.match(text, position):
        quoted, plain, dot = found.groups()
        parts.append(plain if quoted is None else quoted.replace("``", "`"))
        position = found.end()
        if not dot:
            break
    else:
        parts = []
    if not 1 <= len(parts) <= 3 or not all(parts):
        raise Refused(f"not a table or schema name: {name!r}")
    return ".".join("`" + p.replace("`", "``") + "`" for p in parts)


class Database:
    """Runs reads, one connection per call, so the tools can be called from any thread.

    ``max_rows`` and ``max_chars`` bound what a call returns to the model, not what the query costs.
    """

    def __init__(self, connect: Callable[[], Any], *, max_rows: int = 100, max_chars: int = 20_000) -> None:
        if max_rows < 1 or max_chars < 1:
            raise ValueError("max_rows and max_chars are at least 1")
        self._connect = connect
        self.max_rows = max_rows
        self.max_chars = max_chars

    def _read(self, sql: str) -> str:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(sql)
            columns = [c[0] for c in cursor.description or ()]
            fetched = cursor.fetchmany(self.max_rows + 1) if columns else []
        rows: list[str] = []
        size = len(json.dumps(columns))
        if size > self.max_chars:
            raise Refused(f"the column names alone are over {self.max_chars} characters; select fewer columns")
        for row in fetched[: self.max_rows]:
            text = json.dumps(list(row), default=str)
            size += len(text) + 2
            if size > self.max_chars:
                break
            rows.append(text)
        truncated = json.dumps(len(rows) < len(fetched))
        return f'{{"columns": {json.dumps(columns)}, "rows": [{", ".join(rows)}], "truncated": {truncated}}}'

    def list_tables(self, schema_name: str = "") -> str:
        """The tables and views of a schema, the current one when ``schema_name`` is empty."""
        return self._read(f"SHOW TABLES IN {_quoted(schema_name)}" if schema_name else "SHOW TABLES")

    def describe_table(self, table: str) -> str:
        """The columns and types of a table or view."""
        return self._read(f"DESCRIBE TABLE {_quoted(table)}")

    def run_query(self, query: str) -> str:
        """The result of one read statement."""
        return self._read(read_statement(query))


def connector(url: str, connect_args: dict[str, Any]) -> Callable[[], Any]:
    """Opens ``krishiv.dbapi`` connections to ``url``."""

    def connect() -> Any:
        from krishiv import dbapi

        return dbapi.connect(url, **connect_args)

    return connect
