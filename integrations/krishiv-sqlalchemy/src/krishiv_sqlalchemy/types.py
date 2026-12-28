# SPDX-License-Identifier: Apache-2.0
"""The Spark SQL types SQLAlchemy has no class for, and the parser of the type names ``DESCRIBE TABLE`` gives."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

from sqlalchemy import types as sqltypes


class TINYINT(sqltypes.Integer):
    __visit_name__ = "TINYINT"


class TIMESTAMP_NTZ(sqltypes.DateTime):
    __visit_name__ = "TIMESTAMP_NTZ"


class MAP(sqltypes.TypeEngine[dict]):
    """``MAP<key, value>``. Read as a list of pairs; not written through ``insert()``."""

    __visit_name__ = "MAP"

    def __init__(self, key_type: Any, value_type: Any) -> None:
        self.key_type = sqltypes.to_instance(key_type)
        self.value_type = sqltypes.to_instance(value_type)


class STRUCT(sqltypes.TypeEngine[dict]):
    """``STRUCT<name: type, ...>``. Read as a dict; not written through ``insert()``."""

    __visit_name__ = "STRUCT"

    def __init__(self, *fields: tuple[str, Any]) -> None:
        self.fields: Sequence[tuple[str, Any]] = tuple((name, sqltypes.to_instance(t)) for name, t in fields)


class VARIANT(sqltypes.TypeEngine[str]):
    """``VARIANT``. Select it with ``to_json``."""

    __visit_name__ = "VARIANT"


_SIMPLE: dict[str, type[sqltypes.TypeEngine[Any]]] = {
    "boolean": sqltypes.BOOLEAN,
    "tinyint": TINYINT,
    "smallint": sqltypes.SMALLINT,
    "int": sqltypes.INTEGER,
    "bigint": sqltypes.BIGINT,
    "float": sqltypes.FLOAT,
    "double": sqltypes.DOUBLE,
    "binary": sqltypes.BINARY,
    "date": sqltypes.DATE,
    "timestamp": sqltypes.TIMESTAMP,
    "timestamp_ntz": TIMESTAMP_NTZ,
    "variant": VARIANT,
}

#: A name, a number, or one punctuation mark.
_TOKEN = re.compile(r"\s*([A-Za-z_]\w*|\d+|-|[<>(),:])")
#: A struct field's name, with its colon: `DESCRIBE TABLE` writes it as it is, spaces and all.
_FIELD = re.compile(r"\s*(`(?:[^`]|``)*`|[^:<>,`]+?)\s*:")


class _Unknown(Exception):
    pass


class _Parser:
    def __init__(self, text: str) -> None:
        self.text = text.rstrip()
        self.position = 0

    def match(self, pattern: re.Pattern[str]) -> str:
        found = pattern.match(self.text, self.position)
        if found is None:
            raise _Unknown
        self.position = found.end()
        return found[1]

    def take(self, expected: str | None = None) -> str:
        token = self.match(_TOKEN)
        if expected is not None and token != expected:
            raise _Unknown
        return token

    def accept(self, token: str) -> bool:
        found = _TOKEN.match(self.text, self.position)
        if found is None or found[1] != token:
            return False
        self.position = found.end()
        return True

    def number(self) -> int:
        sign = -1 if self.accept("-") else 1
        token = self.take()
        if not token.isdigit():
            raise _Unknown
        return sign * int(token)

    def type(self) -> sqltypes.TypeEngine[Any]:
        name = self.take().lower()
        if name in _SIMPLE:
            return _SIMPLE[name]()
        if name == "string":
            # A collated string names its collation: `string collate UTF8_LCASE`.
            if self.accept("collate"):
                return sqltypes.String(collation=self.take())
            return sqltypes.String()
        if name in ("varchar", "char"):
            self.take("(")
            length = self.number()
            self.take(")")
            return (sqltypes.VARCHAR if name == "varchar" else sqltypes.CHAR)(length)
        if name == "decimal":
            self.take("(")
            precision = self.number()
            self.take(",")
            scale = self.number()
            self.take(")")
            return sqltypes.DECIMAL(precision, scale)
        if name == "array":
            self.take("<")
            item = self.type()
            self.take(">")
            # SQLAlchemy refuses an ARRAY of ARRAY: nesting is one ARRAY with `dimensions`.
            if isinstance(item, sqltypes.ARRAY):
                return sqltypes.ARRAY(item.item_type, dimensions=(item.dimensions or 1) + 1)
            return sqltypes.ARRAY(item)
        if name == "map":
            self.take("<")
            key = self.type()
            self.take(",")
            value = self.type()
            self.take(">")
            return MAP(key, value)
        if name == "struct":
            self.take("<")
            fields: list[tuple[str, Any]] = []
            while not self.accept(">"):
                field = self.match(_FIELD)
                if field.startswith("`"):
                    field = field[1:-1].replace("``", "`")
                fields.append((field, self.type()))
                if self.accept("not"):
                    self.take("null")
                self.accept(",")
            return STRUCT(*fields)
        raise _Unknown


def parse_type(text: str) -> sqltypes.TypeEngine[Any] | None:
    """The SQLAlchemy type of a Spark type name, or ``None`` for one the dialect does not know."""
    try:
        parser = _Parser(text)
        found = parser.type()
    except _Unknown:
        return None
    return found if parser.position == len(parser.text) else None
