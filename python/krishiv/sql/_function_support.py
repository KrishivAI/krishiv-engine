# SPDX-License-Identifier: Apache-2.0
"""What the generated function wrappers (``_generated_functions``) and ``functions`` call."""

from __future__ import annotations

import random
import warnings
from collections.abc import Callable, Iterable
from typing import Any, NoReturn

from krishiv import _native
from krishiv.errors import PySparkValueError, not_expected_type, unsupported_feature
from krishiv.sql.column import Column, _literal, _named
from krishiv.sql.types import DataType, StructType

__all__ = [
    "ColumnOrName",
    "_at_least",
    "_call",
    "_cols",
    "_cols_or_list",
    "_deprecated",
    "_int_or_col",
    "_lit",
    "_lit_or_list",
    "_named",
    "_num_or_col",
    "_one_of",
    "_opt",
    "_opts",
    "_schema",
    "_struct_schema",
    "_unsupported",
]

ColumnOrName = Column | str


def _unsupported(name: str) -> NoReturn:
    """Raises the engine's unsupported-feature error for the function ``name``, which Spark's catalog lists and
    the engine does not implement (so a call could only fail when the query is analyzed)."""
    raise unsupported_feature(f"function {name}")


def _call(name: str, *args: _native.Column) -> Column:
    """A call of the registry function ``name``."""
    return Column(_native.call_function(name, list(args)))


def _num_or_col(value: Any, arg: str) -> _native.Column:
    """A Column or column name; an ``int`` or ``float`` is a literal (``atan2(1.0, "x")``), for the parameters
    PySpark annotates ``ColumnOrName | float``."""
    if isinstance(value, int | float) and not isinstance(value, bool):
        return _literal(value)
    return _named(value, arg)


def _int_or_col(value: Any, arg: str) -> _native.Column:
    """A Column or column name; an ``int`` is a literal (``date_add("d", 1)``) and a ``float`` is not (it is
    neither a Column nor a name), for the parameters PySpark annotates ``ColumnOrName | int``."""
    if isinstance(value, int) and not isinstance(value, bool):
        return _literal(value)
    return _named(value, arg)


def _lit(value: Any, arg: str) -> _native.Column:
    """A Column stays one; any other value is a literal (``lpad("s", 5, "-")``)."""
    if isinstance(value, Column):
        return value._c
    if value is None or isinstance(value, bool | int | float | str):
        return _literal(value)
    raise not_expected_type(arg, "Column, bool, int, float or str", value)


def _lit_or_list(value: Any, arg: str) -> _native.Column:
    """As ``_lit``; a list or tuple is an array literal (``percentile("x", [0.25, 0.5])``)."""
    return _literal(list(value)) if isinstance(value, list | tuple) else _lit(value, arg)


def _schema(value: Any, arg: str) -> _native.Column:
    """A schema argument: a type object is a literal of its JSON, anything else as ``_lit``."""
    return _literal(value.json()) if isinstance(value, DataType) else _lit(value, arg)


def _struct_schema(value: Any, arg: str) -> _native.Column:
    """As ``_schema``, for a function that takes a ``StructType`` and no other type."""
    return _literal(value.json()) if isinstance(value, StructType) else _lit(value, arg)


def _opts(value: Any, arg: str) -> _native.Column:
    """A Column stays one; a ``dict[str, str]`` is a map literal (``from_json("c", "s", {"mode": "x"})``);
    any other value is a literal, as with ``_lit``."""
    if isinstance(value, Column):
        return value._c
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str) or not isinstance(item, str):
                raise not_expected_type(arg, "dict[str, str]", value)
        return _native.map_literal(list(value.items()))
    return _lit(value, arg)


def _opt(convert: Callable[[Any, str], _native.Column], value: Any, arg: str) -> tuple[_native.Column, ...]:
    """The converted argument, or none when it is ``None`` (an optional argument left out)."""
    return () if value is None else (convert(value, arg),)


def _random_int() -> int:
    """A random seed for ``count_min_sketch`` when none is given. PySpark draws up to ``sys.maxsize`` and only
    the low 32 bits count, so a random 32-bit integer is the same kind of seed."""
    return random.randint(-(2**31), 2**31 - 1)


def _cols(values: Iterable[Any]) -> list[_native.Column]:
    return [_named(v, "cols") for v in values]


def _cols_or_list(values: tuple[Any, ...]) -> list[_native.Column]:
    """As ``_cols``; one list or set stands for its items (``array(["a", "b"])``), for the functions PySpark
    unwraps it in."""
    return _cols(values[0] if len(values) == 1 and isinstance(values[0], list | set) else values)


def _at_least(func_name: str, cols: tuple[Any, ...], n: int) -> None:
    if len(cols) < n:
        raise PySparkValueError(
            errorClass="WRONG_NUM_COLUMNS", messageParameters={"func_name": func_name, "num_cols": str(n)}
        )


def _one_of(arg: str, value: Any, allowed: tuple[int, ...]) -> None:
    if value not in allowed:
        raise PySparkValueError(
            errorClass="VALUE_NOT_ALLOWED",
            messageParameters={"arg_name": arg, "allowed_values": str(list(allowed))},
        )


def _deprecated(message: str) -> None:
    warnings.warn(message, FutureWarning, stacklevel=3)
