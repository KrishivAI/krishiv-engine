# SPDX-License-Identifier: Apache-2.0
"""LangChain tools that list, describe and query Krishiv tables."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from langchain_core.tools import BaseTool, StructuredTool, ToolException

from langchain_krishiv._sql import Database, connector


def _tool(function: Callable[..., str], name: str, description: str) -> BaseTool:
    def run(**arguments: Any) -> str:
        try:
            return function(**arguments)
        except Exception as error:
            # The model reads the message and can correct its statement.
            raise ToolException(f"{type(error).__name__}: {error}") from error

    schema = StructuredTool.from_function(function, name=name, description=description).args_schema
    return StructuredTool(name=name, description=description, args_schema=schema, func=run, handle_tool_error=True)


def sql_tools(
    url: str | None = None,
    *,
    connect: Callable[[], Any] | None = None,
    max_rows: int = 100,
    max_chars: int = 20_000,
    **connect_args: Any,
) -> list[BaseTool]:
    """The tools ``krishiv_list_tables``, ``krishiv_describe_table`` and ``krishiv_query``.

    Give the ``url`` of ``krishiv.dbapi.connect`` with its other arguments, or ``connect``, a function
    that returns a new connection.
    """
    if (url is None) == (connect is None):
        raise ValueError("give either url or connect")
    opener = connect if connect is not None else connector(str(url), connect_args)
    database = Database(opener, max_rows=max_rows, max_chars=max_chars)
    limits = f"At most {max_rows} rows and {max_chars} characters come back; 'truncated' says rows are left out."
    return [
        _tool(
            database.list_tables,
            "krishiv_list_tables",
            "List the tables and views of a schema (the current one when 'schema_name' is empty). " + limits,
        ),
        _tool(database.describe_table, "krishiv_describe_table", "The columns and types of a table. " + limits),
        _tool(
            database.run_query,
            "krishiv_query",
            "Run one Spark SQL statement that only reads (SELECT, WITH, VALUES, TABLE, SHOW, DESCRIBE). " + limits,
        ),
    ]
