# SPDX-License-Identifier: Apache-2.0
"""The dialect on the embedded engine: URLs, the pool, batched inserts, DDL and reflection.

The SQLAlchemy compliance suite is in ``suite/``.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import event, exc, util
from sqlalchemy.engine import default

from krishiv_sqlalchemy import MAP, STRUCT, TIMESTAMP_NTZ, TINYINT, VARIANT, KrishivDialect, KrishivTLSDialect, base
from krishiv_sqlalchemy.types import parse_type


@pytest.fixture
def engine() -> Iterator[sa.Engine]:
    engine = sa.create_engine("krishiv:///")
    yield engine
    engine.dispose()


@pytest.fixture
def name(engine: sa.Engine) -> Iterator[str]:
    """A table name of this test's own: every ``krishiv:///`` connection shares one session."""
    name = f"t_{uuid.uuid4().hex}"
    yield name
    with engine.connect() as c:
        c.exec_driver_sql(f"DROP VIEW IF EXISTS {name}_view")
        c.exec_driver_sql(f"DROP TABLE IF EXISTS {name}")


def _inserts(engine: sa.Engine) -> list[str]:
    statements: list[str] = []

    @event.listens_for(engine, "before_cursor_execute")
    def record(conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool) -> None:
        if statement.startswith("INSERT"):
            statements.append(statement)

    return statements


@pytest.mark.parametrize(
    ("url", "dialect", "dsn"),
    [
        ("krishiv:///", KrishivDialect, "krishiv:///"),
        ("krishiv+dbapi://host:15002/sales", KrishivDialect, "krishiv://host:15002/sales"),
        ("krishivs://u:p%40ss@[::1]:443/s?catalog=c", KrishivTLSDialect, "krishivs://u:p%40ss@[::1]:443/s?catalog=c"),
    ],
)
def test_the_url_reaches_the_driver(url: str, dialect: type, dsn: str) -> None:
    parsed = sa.make_url(url)
    assert parsed.get_dialect() is dialect
    assert dialect().create_connect_args(parsed) == ([dsn], {})


def test_a_token_is_never_taken_from_the_environment() -> None:
    engine = sa.create_engine("krishiv:///", connect_args={"token_from_env": True})
    with pytest.raises(exc.ArgumentError, match="environment"):
        engine.connect()


def test_only_a_remote_engine_recycles_its_connections(engine: sa.Engine) -> None:
    assert engine.pool._recycle == -1
    assert sa.create_engine("krishiv://localhost:1").pool._recycle == 1800
    assert sa.create_engine("krishiv://localhost:1", pool_recycle=60).pool._recycle == 60


def test_checkout_returns_a_connection_to_its_schema(engine: sa.Engine, name: str) -> None:
    with engine.connect() as c:
        c.exec_driver_sql(f"CREATE SCHEMA {name}_schema")
    own = sa.create_engine(f"krishiv:///{name}_schema")
    try:
        with own.connect() as c:
            c.exec_driver_sql("USE default")
        with own.connect() as c:
            assert c.exec_driver_sql("SELECT current_schema()").scalar() == f"{name}_schema"
    finally:
        own.dispose()
        with engine.connect() as c:
            c.exec_driver_sql(f"DROP SCHEMA {name}_schema")


def test_executemany_is_batched_by_rows(engine: sa.Engine, name: str) -> None:
    table = sa.Table(name, sa.MetaData(), sa.Column("i", sa.Integer))
    statements = _inserts(engine)
    with engine.connect() as c:
        table.create(c)
        c.execute(table.insert(), [{"i": i} for i in range(2500)])
        assert c.execute(sa.select(sa.func.count(), sa.func.sum(table.c.i))).one() == (2500, sum(range(2500)))
    assert len(statements) == 3


def test_executemany_of_long_strings_is_batched_by_bytes(engine: sa.Engine, name: str) -> None:
    table = sa.Table(name, sa.MetaData(), sa.Column("s", sa.String))
    statements = _inserts(engine)
    with engine.connect() as c:
        table.create(c)
        c.execute(table.insert(), [{"s": "é" * 10_000} for _ in range(300)])
        assert c.execute(sa.select(sa.func.count(), sa.func.sum(sa.func.length(table.c.s)))).one() == (300, 3_000_000)
    # 300 rows of 20,000 bytes: no statement may carry a mebibyte of them.
    assert all(s.count("?") * 20_000 <= 1024 * 1024 for s in statements)
    assert len(statements) > 1


def test_an_index_is_not_created(engine: sa.Engine, name: str) -> None:
    table = sa.Table(name, sa.MetaData(), sa.Column("i", sa.Integer, index=True))
    with engine.connect() as c:
        table.create(c)
        assert sa.inspect(c).get_indexes(name) == []
        sa.Index(f"ix_{name}_i", table.c.i).drop(c)


def test_types_and_comments_are_reflected(engine: sa.Engine, name: str) -> None:
    with engine.connect() as c:
        c.exec_driver_sql(
            f"CREATE TABLE {name} (t TINYINT COMMENT 'it''s small', n TIMESTAMP_NTZ, d DECIMAL(10,2), "
            "a ARRAY<INT>, m MAP<STRING, BIGINT>, s STRUCT<x: INT, `y z`: STRING>, v VARIANT) "
            "USING parquet COMMENT 'every type'"
        )
        inspector = sa.inspect(c)
        columns = {column["name"]: column for column in inspector.get_columns(name)}
        assert inspector.get_table_comment(name) == {"text": "every type"}
    assert [type(column["type"]) for column in columns.values()] == [
        TINYINT,
        TIMESTAMP_NTZ,
        sa.DECIMAL,
        sa.ARRAY,
        MAP,
        STRUCT,
        VARIANT,
    ]
    assert columns["t"]["comment"] == "it's small"
    assert columns["n"]["comment"] is None
    struct = columns["s"]["type"]
    assert isinstance(struct, STRUCT)
    assert [field for field, _ in struct.fields] == ["x", "y z"]


@pytest.mark.parametrize("text", ["interval day", "array<int", "decimal(10)", "struct<a int>", "int int", "é"])
def test_an_unknown_type_name_is_none(text: str) -> None:
    assert parse_type(text) is None


def test_nested_arrays_are_one_array_with_dimensions() -> None:
    nested = parse_type("array<array<array<int>>>")
    assert isinstance(nested, sa.ARRAY)
    assert isinstance(nested.item_type, sa.Integer)
    assert nested.dimensions == 3


def test_type_names_with_lengths_and_collations() -> None:
    struct = parse_type("struct<a-b:int,`c:d`:int,é :int>")
    assert isinstance(struct, STRUCT)
    assert [field for field, _ in struct.fields] == ["a-b", "c:d", "é"]
    varchar = parse_type("varchar(12)")
    assert isinstance(varchar, sa.String)
    assert varchar.length == 12
    decimal = parse_type("decimal(5,-2)")
    assert isinstance(decimal, sa.Numeric)
    assert decimal.scale == -2
    collated = parse_type("string collate UTF8_LCASE")
    assert isinstance(collated, sa.String)
    assert collated.collation == "UTF8_LCASE"
    compiler = KrishivDialect().type_compiler
    assert compiler.process(collated) == "STRING COLLATE UTF8_LCASE"
    assert compiler.process(sa.CHAR(collation="UTF8_LCASE")) == "STRING COLLATE UTF8_LCASE"
    for sized in (sa.String(3), sa.CHAR(3), sa.NCHAR(3)):
        sized.collation = "UTF8_LCASE"
        with pytest.raises(sa.exc.CompileError, match="collation on STRING only"):
            compiler.process(sized)
    not_null = parse_type("struct<a: int not null, b: string>")
    assert isinstance(not_null, STRUCT)
    assert not_null.fields[1][0] == "b"


def test_views_temporary_views_and_tables_are_told_apart(engine: sa.Engine, name: str) -> None:
    with engine.connect() as c:
        c.exec_driver_sql(f"CREATE TABLE {name} (i INT) USING parquet")
        c.exec_driver_sql(f"CREATE VIEW {name}_view AS SELECT i FROM {name}")
        c.exec_driver_sql(f"CREATE TEMPORARY VIEW {name}_temp AS SELECT 1 AS i")
        try:
            inspector = sa.inspect(c)
            assert name in inspector.get_table_names()
            assert f"{name}_view" not in inspector.get_table_names()
            assert f"{name}_view" in inspector.get_view_names()
            assert f"{name}_temp" in inspector.get_temp_view_names()
            assert f"{name}_temp" not in inspector.get_table_names() + inspector.get_view_names()
            assert [column["name"] for column in inspector.get_columns(f"{name}_temp")] == ["i"]
            assert name in inspector.get_view_definition(f"{name}_view")
            with pytest.raises(exc.NoSuchTableError):
                inspector.get_view_definition(name)
        finally:
            c.exec_driver_sql(f"DROP VIEW {name}_temp")


def test_what_krishiv_has_none_of(engine: sa.Engine, name: str) -> None:
    with engine.connect() as c:
        inspector = sa.inspect(c)
        assert inspector.get_table_names(schema="no_such_schema") == []
        assert not inspector.has_table(name)
        assert inspector.get_materialized_view_names() == []
        assert not inspector.has_sequence(name)
        with pytest.raises(exc.NoSuchTableError):
            inspector.get_pk_constraint(name)
        c.exec_driver_sql(f"CREATE TABLE {name} (i INT) USING parquet")
        inspector = sa.inspect(c)
        assert inspector.get_pk_constraint(name) == {"constrained_columns": [], "name": None}
        assert inspector.get_foreign_keys(name) == []
        assert inspector.get_indexes(name) == []


def test_a_closed_connection_is_a_disconnect(engine: sa.Engine) -> None:
    with engine.connect() as c:
        raw = c.connection.dbapi_connection
        assert raw is not None
        raw.close()
        with pytest.raises(exc.InterfaceError) as raised:
            c.exec_driver_sql("SELECT 1")
        assert raised.value.connection_invalidated
    with engine.connect() as c:
        assert c.exec_driver_sql("SELECT 1").scalar() == 1


@pytest.mark.parametrize("spare", [-1, 0, 1])
def test_a_page_of_rows_leaves_room_for_the_statement(monkeypatch: pytest.MonkeyPatch, spare: int) -> None:
    pages: list[int] = []

    def deliver(self: Any, *args: Any) -> None:
        context = args[-1]
        pages.append(context.execution_options.get("insertmanyvalues_page_size", 4))

    class Context:
        execution_options: Any = util.immutabledict()

    statement = "INSERT INTO t VALUES (?)"
    monkeypatch.setattr(default.DefaultDialect, "_deliver_insertmanyvalues_batches", deliver)
    # Four rows of one width fill the limit, give or take, before the statement is counted.
    widest = base._MAX_STATEMENT_BYTES // 4
    monkeypatch.setattr(base, "_estimated_bytes", lambda _: widest + spare)
    dialect = KrishivDialect()
    dialect.insertmanyvalues_page_size = 4
    dialect._deliver_insertmanyvalues_batches(None, None, statement, [(b"",)], None, Context())
    assert pages[0] * (widest + spare) + len(statement) <= base._MAX_STATEMENT_BYTES


def test_checkout_recovers_after_its_schema_was_dropped(engine: sa.Engine, name: str) -> None:
    schema = f"{name}_gone"
    with engine.connect() as c:
        c.exec_driver_sql(f"CREATE SCHEMA {schema}")
    own = sa.create_engine(f"krishiv:///{schema}", pool_size=1, max_overflow=0)
    try:
        with own.connect() as c:
            c.exec_driver_sql("USE default")
        with engine.connect() as c:
            c.exec_driver_sql(f"DROP SCHEMA {schema}")
        with pytest.raises(exc.DBAPIError), own.connect():
            pass
        with engine.connect() as c:
            c.exec_driver_sql(f"CREATE SCHEMA {schema}")
        with own.connect() as c:
            assert c.exec_driver_sql("SELECT current_schema()").scalar() == schema
    finally:
        own.dispose()
        with engine.connect() as c:
            c.exec_driver_sql(f"DROP SCHEMA IF EXISTS {schema}")
