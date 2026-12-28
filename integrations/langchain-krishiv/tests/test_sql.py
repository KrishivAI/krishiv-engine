# SPDX-License-Identifier: Apache-2.0
import json

import pytest
from fake import Connection

from langchain_krishiv import KrishivLoader, Refused, sql_tools
from langchain_krishiv._sql import Database, read_statement


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "  -- why\n (select 1) union (select 2);",
        "/* why */ SELECT * FROM t",
        "WITH a AS (SELECT 1) SELECT * FROM a",
        "WITH a AS (SELECT 'insert' AS `delete`) SELECT * FROM a",
        "SELECT ';DROP TABLE t', `a;b`, 'it\\'s', r'c:\\' FROM t",
        "SELECT '$a://é' AS `é` FROM t",
        "SHOW TABLES",
        "desc t",
    ],
)
def test_reads_pass(sql: str) -> None:
    assert read_statement(sql) == sql.removesuffix(";")


@pytest.mark.parametrize(
    "sql",
    [
        "",
        "DROP TABLE t",
        "INSERT INTO t VALUES (1)",
        "FROM s INSERT INTO t SELECT *",
        "SET spark.sql.ansi.enabled=false",
        "SELECT 1; DROP TABLE t",
        "WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a",
        "with a as (select 1) delete from t",
        "SELECT r'\\'; DROP TABLE t; --'",
        "SELECT 1 /* /* */ ' */ ; DROP TABLE t --'",
        "SELECT 1 -- a \\\n'\n; DROP TABLE t --'",
        "SELECT 'open",
        "SELECT 1 /* open",
        "/*+ BROADCAST(t) */ SELECT * FROM t",
        "WITH a AS (SELECT /*+ x('*/') */ 1) INSERT INTO t SELECT * FROM a -- '",
        "SELECT $$'$$; DROP TABLE t -- '",
        "SELECT \u00e9r'\\' '; DROP TABLE t -- '",
        "WITH a AS (SELECT 1 AS x://--) INSERT INTO t SELECT * FROM a",
    ],
)
def test_writes_and_tricks_are_refused(sql: str) -> None:
    with pytest.raises(Refused):
        read_statement(sql)


def test_limits_on_rows_and_size() -> None:
    connection = Connection(["n"], [(i,) for i in range(5)])
    out = json.loads(Database(lambda: connection, max_rows=3).run_query("SELECT n FROM t"))
    assert out == {"columns": ["n"], "rows": [[0], [1], [2]], "truncated": True}
    out = json.loads(Database(lambda: connection, max_chars=12).run_query("SELECT n FROM t"))
    assert out["truncated"]
    assert len(out["rows"]) < 5


def test_names_are_quoted() -> None:
    connection = Connection([], [])
    database = Database(lambda: connection)
    database.describe_table("sales.`odd`")
    database.list_tables("x`; DROP")
    assert connection.ran == ["DESCRIBE TABLE `sales`.`odd`", "SHOW TABLES IN `x``; DROP`"]


@pytest.mark.parametrize(
    ("name", "quoted"),
    [
        ("default.`my.table`", "`default`.`my.table`"),
        ("sales.`a``b`", "`sales`.`a``b`"),
        ("`a`.b.`c`", "`a`.`b`.`c`"),
    ],
)
def test_a_quoted_part_keeps_its_dots_and_backticks(name: str, quoted: str) -> None:
    connection = Connection([], [])
    Database(lambda: connection).describe_table(name)
    assert connection.ran == [f"DESCRIBE TABLE {quoted}"]


@pytest.mark.parametrize("name", ["", "a.", ".a", "a..b", "a.b.c.d", "`abc", "`a`b"])
def test_a_name_that_is_not_a_name_is_refused(name: str) -> None:
    connection = Connection([], [])
    with pytest.raises(Refused):
        Database(lambda: connection).describe_table(name)
    assert connection.ran == []


def test_column_names_over_the_size_limit_are_refused() -> None:
    connection = Connection(["x" * 100], [(1,)])
    with pytest.raises(Refused, match="column names"):
        Database(lambda: connection, max_chars=50).run_query("SELECT 1")


def test_a_tool_tells_the_model_about_a_refusal() -> None:
    connection = Connection([], [])
    query = sql_tools(connect=lambda: connection)[2]
    assert "Refused" in query.invoke({"query": "DROP TABLE t"})
    assert connection.ran == []


def test_loader_splits_content_and_metadata() -> None:
    connection = Connection(["id", "title", "body"], [(1, "a", None), (2, "b", "x")])
    one = list(KrishivLoader("q", connect=lambda: connection, content_columns=["body"], batch_size=1).lazy_load())
    assert [(d.page_content, d.metadata) for d in one] == [
        ("", {"id": 1, "title": "a"}),
        ("x", {"id": 2, "title": "b"}),
    ]
    two = KrishivLoader("q", connect=lambda: connection, content_columns=["title", "body"]).load()
    assert two[1].page_content == "title: b\nbody: x"
    with pytest.raises(ValueError, match="no column"):
        KrishivLoader("q", connect=lambda: connection, content_columns=["nope"]).load()
