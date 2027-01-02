# SPDX-License-Identifier: Apache-2.0
"""Spark SQL for SQLAlchemy's statements, DDL and types."""

from __future__ import annotations

from typing import Any

from sqlalchemy import exc
from sqlalchemy import types as sqltypes
from sqlalchemy.sql import compiler


class KrishivCompiler(compiler.SQLCompiler):
    def limit_clause(self, select: Any, **kw: Any) -> str:
        text = ""
        if select._limit_clause is not None:
            text += " \n LIMIT " + self.process(select._limit_clause, **kw)
        if select._offset_clause is not None:
            text += " \n OFFSET " + self.process(select._offset_clause, **kw)
        return text

    def render_literal_value(self, value: Any, type_: sqltypes.TypeEngine[Any]) -> str:
        # Spark reads backslash escapes in string literals; `''` is a quote only from Spark 4.0.
        if isinstance(value, str) and isinstance(type_, sqltypes.String):
            escaped = value.replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'"
        return super().render_literal_value(value, type_)


class KrishivDDLCompiler(compiler.DDLCompiler):
    """Tables without keys, constraints or indexes: a Spark table has none."""

    def create_table_constraints(self, table: Any, _include_foreign_key_constraints: Any = None, **kw: Any) -> str:
        return ""

    def get_column_specification(self, column: Any, **kw: Any) -> str:
        text = super().get_column_specification(column, **kw)
        return text if column.comment is None else f"{text} COMMENT {self._string(column.comment)}"

    def post_create_table(self, table: Any) -> str:
        return "" if table.comment is None else f" COMMENT {self._string(table.comment)}"

    def _string(self, value: str) -> str:
        return self.sql_compiler.render_literal_value(value, sqltypes.String())

    def visit_primary_key_constraint(self, constraint: Any, **kw: Any) -> str:
        return ""

    def visit_foreign_key_constraint(self, constraint: Any, **kw: Any) -> str:
        return ""

    def visit_unique_constraint(self, constraint: Any, **kw: Any) -> str:
        return ""

    def visit_check_constraint(self, constraint: Any, **kw: Any) -> str:
        return ""

    def visit_column_check_constraint(self, constraint: Any, **kw: Any) -> str:
        return ""

    # An index is left out like a constraint: pandas' to_sql asks for one by default. The empty
    # statement is dropped in KrishivDialect.do_execute.
    def visit_create_index(
        self, create: Any, include_schema: bool = False, include_table_schema: bool = True, **kw: Any
    ) -> str:
        return ""

    def visit_drop_index(self, drop: Any, **kw: Any) -> str:
        return ""


class KrishivTypeCompiler(compiler.GenericTypeCompiler):
    def _sized(self, name: str, type_: Any) -> str:
        if type_.collation is not None:
            raise exc.CompileError(f"Krishiv takes a collation on STRING only, not on {name}({type_.length})")
        return f"{name}({type_.length})"

    def visit_string(self, type_: Any, **kw: Any) -> str:
        if type_.length is not None:
            return self._sized("VARCHAR", type_)
        # A reflected collated string keeps its collation; only STRING takes one here.
        return "STRING" if type_.collation is None else f"STRING COLLATE {type_.collation}"

    def visit_text(self, type_: Any, **kw: Any) -> str:
        return self.visit_string(type_, **kw)

    visit_unicode = visit_string
    visit_unicode_text = visit_text
    visit_VARCHAR = visit_string
    visit_NVARCHAR = visit_string
    visit_TEXT = visit_string
    visit_CLOB = visit_string
    visit_NCLOB = visit_string

    def visit_CHAR(self, type_: Any, **kw: Any) -> str:
        return self.visit_string(type_, **kw) if type_.length is None else self._sized("CHAR", type_)

    visit_NCHAR = visit_CHAR

    def visit_INTEGER(self, type_: Any, **kw: Any) -> str:
        return "INT"

    def visit_TINYINT(self, type_: Any, **kw: Any) -> str:
        return "TINYINT"

    def visit_float(self, type_: Any, **kw: Any) -> str:
        # SQLAlchemy's generic Float is a Python float, so it keeps 64 bits unless asked for fewer.
        return "FLOAT" if 0 < (type_.precision or 0) <= 24 else "DOUBLE"

    def visit_FLOAT(self, type_: Any, **kw: Any) -> str:
        return "DOUBLE" if (type_.precision or 0) > 24 else "FLOAT"

    def visit_REAL(self, type_: Any, **kw: Any) -> str:
        return "FLOAT"

    def visit_double(self, type_: Any, **kw: Any) -> str:
        return "DOUBLE"

    visit_DOUBLE = visit_double
    visit_DOUBLE_PRECISION = visit_double

    def visit_numeric(self, type_: Any, **kw: Any) -> str:
        if type_.precision is None:
            return "DECIMAL(38,18)"
        return f"DECIMAL({type_.precision},{type_.scale or 0})"

    visit_NUMERIC = visit_numeric
    visit_DECIMAL = visit_numeric

    def visit_large_binary(self, type_: Any, **kw: Any) -> str:
        return "BINARY"

    visit_BLOB = visit_large_binary
    visit_BINARY = visit_large_binary
    visit_VARBINARY = visit_large_binary

    def visit_datetime(self, type_: Any, **kw: Any) -> str:
        return "TIMESTAMP" if type_.timezone else "TIMESTAMP_NTZ"

    visit_DATETIME = visit_datetime

    def visit_TIMESTAMP(self, type_: Any, **kw: Any) -> str:
        # `TIMESTAMP` named outright is Spark's instant type.
        return "TIMESTAMP"

    def visit_TIMESTAMP_NTZ(self, type_: Any, **kw: Any) -> str:
        return "TIMESTAMP_NTZ"

    def visit_time(self, type_: Any, **kw: Any) -> str:
        raise exc.CompileError("Krishiv's DB-API has no TIME type")

    visit_TIME = visit_time

    def visit_ARRAY(self, type_: Any, **kw: Any) -> str:
        inner = self.process(type_.item_type, **kw)
        for _ in range(type_.dimensions or 1):
            inner = f"ARRAY<{inner}>"
        return inner

    def visit_MAP(self, type_: Any, **kw: Any) -> str:
        return f"MAP<{self.process(type_.key_type, **kw)}, {self.process(type_.value_type, **kw)}>"

    def visit_STRUCT(self, type_: Any, **kw: Any) -> str:
        fields = ", ".join(
            f"{self.dialect.identifier_preparer.quote(name)}: {self.process(t, **kw)}" for name, t in type_.fields
        )
        return f"STRUCT<{fields}>"

    def visit_VARIANT(self, type_: Any, **kw: Any) -> str:
        return "VARIANT"


class KrishivIdentifierPreparer(compiler.IdentifierPreparer):
    def __init__(self, dialect: Any) -> None:
        super().__init__(dialect, initial_quote="`", escape_quote="`")
