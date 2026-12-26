# SPDX-License-Identifier: Apache-2.0
"""Calls the tools against a server (``run.sh``), as an agent would with these arguments. No model."""

from __future__ import annotations

import os

from krishiv import dbapi

from llama_index.tools.krishiv import KrishivToolSpec

URL = f"krishiv://127.0.0.1:{os.environ['KRISHIV_PORT']}"


def main() -> None:
    with dbapi.connect(URL) as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE notes (id INT) USING delta")
        cursor.execute("INSERT INTO notes VALUES (1), (2)")

    tools = {t.metadata.name: t for t in KrishivToolSpec(URL).to_tool_list()}
    count = "SELECT count(*) AS n FROM notes"
    assert "notes" in str(tools["list_tables"].call())
    assert "id" in str(tools["describe_table"].call(table="notes"))
    assert '"rows": [[2]]' in str(tools["run_query"].call(query=count))
    assert str(tools["run_query"].call(query="DELETE FROM notes")).startswith("Refused")
    assert '"rows": [[2]]' in str(tools["run_query"].call(query=count))
    print("tools: ok")


if __name__ == "__main__":
    main()
