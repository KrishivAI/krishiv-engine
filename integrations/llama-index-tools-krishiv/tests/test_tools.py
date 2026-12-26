# SPDX-License-Identifier: Apache-2.0
import json
from pathlib import Path

from fake import Connection

from llama_index.tools.krishiv import KrishivToolSpec


def test_the_copied_helper_is_the_same() -> None:
    here = Path(__file__).parents[2]
    original = here / "langchain-krishiv/src/langchain_krishiv/_sql.py"
    copy = here / "llama-index-tools-krishiv/src/llama_index/tools/krishiv/_sql.py"
    assert copy.read_text() == original.read_text()


def test_tools_read_and_refuse() -> None:
    connection = Connection(["n"], [(1,)])
    tools = {t.metadata.name: t for t in KrishivToolSpec(connect=lambda: connection).to_tool_list()}
    assert sorted(t for t in tools if t) == ["describe_table", "list_tables", "run_query"]
    assert json.loads(str(tools["run_query"].call(query="SELECT 1 AS n")))["rows"] == [[1]]
    assert str(tools["run_query"].call(query="DROP TABLE t")).startswith("Refused")
    hidden = "WITH a AS (SELECT /*+ x('*/') */ 1) INSERT INTO t SELECT * FROM a -- '"
    assert str(tools["run_query"].call(query=hidden)).startswith("Refused")
    assert connection.ran == ["SELECT 1 AS n"]
