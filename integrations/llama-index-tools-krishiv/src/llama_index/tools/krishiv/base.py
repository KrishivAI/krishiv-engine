# SPDX-License-Identifier: Apache-2.0
"""The tool spec."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from llama_index.core.tools.tool_spec.base import BaseToolSpec

from llama_index.tools.krishiv._sql import Database, connector


def _answer(function: Callable[[str], str], argument: str) -> str:
    try:
        return function(argument)
    except Exception as error:
        # The model reads the message and can correct its statement.
        return f"{type(error).__name__}: {error}"


class KrishivToolSpec(BaseToolSpec):
    """``list_tables``, ``describe_table`` and ``run_query``; get them with ``to_tool_list()``.

    Give the ``url`` of ``krishiv.dbapi.connect`` with its other arguments, or ``connect``, a function
    that returns a new connection.
    """

    spec_functions = ["list_tables", "describe_table", "run_query"]  # noqa: RUF012 (the base class declares an instance attribute)

    def __init__(
        self,
        url: str | None = None,
        *,
        connect: Callable[[], Any] | None = None,
        max_rows: int = 100,
        max_chars: int = 20_000,
        **connect_args: Any,
    ) -> None:
        if (url is None) == (connect is None):
            raise ValueError("give either url or connect")
        opener = connect if connect is not None else connector(str(url), connect_args)
        self._database = Database(opener, max_rows=max_rows, max_chars=max_chars)

    def list_tables(self, schema_name: str = "") -> str:
        """List the tables and views of a schema, the current one when schema_name is empty."""
        return _answer(self._database.list_tables, schema_name)

    def describe_table(self, table: str) -> str:
        """The columns and types of a table or view."""
        return _answer(self._database.describe_table, table)

    def run_query(self, query: str) -> str:
        """Run one Spark SQL statement that only reads (SELECT, WITH, VALUES, TABLE, SHOW, DESCRIBE).

        The result is JSON; only the first rows come back, and 'truncated' says when rows are left out.
        """
        return _answer(self._database.run_query, query)
