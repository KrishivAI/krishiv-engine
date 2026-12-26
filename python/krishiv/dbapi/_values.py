# SPDX-License-Identifier: Apache-2.0
"""Arrow to Python and Python to Arrow, and the PEP 249 type objects."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from krishiv.dbapi._errors import DataError, NotSupportedError, ProgrammingError


def require_pyarrow() -> Any:
    try:
        import pyarrow as pa
    except ImportError as e:
        raise ImportError("krishiv.dbapi needs pyarrow; install it with `pip install krishiv[dbapi]`") from e
    return pa


class DBAPIType:
    """A PEP 249 type object: equal to the Arrow types (``description[i][1]``) of its family."""

    def __init__(self, name: str, *predicates: str) -> None:
        self.name = name
        self._predicates = predicates

    def __eq__(self, other: object) -> bool:
        if isinstance(other, DBAPIType):
            return other is self
        pa = require_pyarrow()
        if not isinstance(other, pa.DataType):
            return NotImplemented
        return any(getattr(pa.types, p)(other) for p in self._predicates)

    def __hash__(self) -> int:
        return hash(self.name)

    def __repr__(self) -> str:
        return f"krishiv.dbapi.{self.name}"


STRING = DBAPIType("STRING", "is_string", "is_large_string", "is_string_view")
BINARY = DBAPIType("BINARY", "is_binary", "is_large_binary", "is_binary_view", "is_fixed_size_binary")
NUMBER = DBAPIType("NUMBER", "is_integer", "is_floating", "is_decimal")
DATETIME = DBAPIType("DATETIME", "is_date", "is_timestamp")
#: The engine has no row ids: no column is one.
ROWID = DBAPIType("ROWID")


def _refused(arrow_type: Any, pa: Any) -> str | None:
    """The first type, at any depth, that the driver does not return."""
    if pa.types.is_time(arrow_type):
        return "TIME"
    if pa.types.is_timestamp(arrow_type) and arrow_type.unit == "ns":
        return "nanosecond TIMESTAMP"
    if pa.types.is_struct(arrow_type):
        fields = [arrow_type.field(i) for i in range(arrow_type.num_fields)]
        for f in fields:
            tags = f.metadata or {}
            if tags.get(b"variant") == b"true":
                return "VARIANT"
            if tags.get(b"geometry") == b"true":
                return "GEOMETRY"
            if tags.get(b"geography") == b"true":
                return "GEOGRAPHY"
        children = [f.type for f in fields]
    elif pa.types.is_map(arrow_type):
        children = [arrow_type.key_type, arrow_type.item_type]
    elif pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type):
        children = [arrow_type.value_type]
    elif str(arrow_type) in ("month_interval", "month_day_nano_interval"):
        return "year-month or calendar INTERVAL"
    else:
        return None
    return next((n for n in (_refused(c, pa) for c in children) if n is not None), None)


def description(names: Sequence[str], schema: Any) -> list[tuple[Any, ...]] | None:
    """``cursor.description`` for a result, ``None`` for a result without columns. Raises for a column of a
    type the driver does not return."""
    pa = require_pyarrow()
    out = []
    for name, f in zip(names, schema, strict=True):
        if (kind := _refused(f.type, pa)) is not None:
            raise NotSupportedError(
                f"column '{name}' is {kind}, which krishiv.dbapi does not return; "
                "select it as CAST(... AS STRING) or to_json(...)",
                "UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION",
                "0A000",
            )
        out.append((name, f.type, None, None, None, None, f.nullable))
    return out or None


def rows(batch: Any) -> list[tuple[Any, ...]]:
    """The rows of an Arrow batch as tuples of Python values."""
    try:
        columns = [column.to_pylist() for column in batch.columns]
    except (ValueError, OverflowError) as e:
        raise DataError(f"a value of the result has no Python form: {e}") from e
    return list(zip(*columns, strict=True))


def check_parameters(parameters: Any) -> tuple[Any, ...]:
    """The parameter values of one statement, for its ``?`` markers in order."""
    if isinstance(parameters, (str, bytes, dict)) or not isinstance(parameters, Sequence):
        raise ProgrammingError("the parameters of a 'qmark' statement are a list or tuple")
    values = tuple(parameters)
    for position, value in enumerate(values, 1):
        if isinstance(value, (list, tuple, dict, set, frozenset)):
            raise NotSupportedError(
                f"parameter {position} is a {type(value).__name__}; only scalar values can be bound, "
                "use the DataFrame API for arrays, maps and structs"
            )
    return values


def _integer_type(column: Sequence[Any], pa: Any) -> Any:
    """``INT`` for a column of Python ints that all fit one, as PySpark types them; Arrow would say
    ``BIGINT``, which ``LIMIT`` and functions such as ``date_add`` refuse. ``None`` leaves the type to Arrow."""
    numbers = [v for v in column if v is not None]
    if numbers and all(type(v) is int and -(2**31) <= v < 2**31 for v in numbers):
        return pa.int32()
    return None


def parameter_batch(rows_of_values: Sequence[tuple[Any, ...]]) -> Any:
    """An Arrow batch with a column per marker and a row per parameter list (each with at least one value)."""
    pa = require_pyarrow()
    widths = {len(r) for r in rows_of_values}
    if len(widths) != 1:
        raise ProgrammingError("the parameter lists differ in length")
    arrays = []
    for position, column in enumerate(zip(*rows_of_values, strict=True), 1):
        try:
            arrays.append(pa.array(list(column), type=_integer_type(column, pa)))
        except OverflowError as e:
            raise DataError(f"parameter {position} is out of range: {e}") from e
        except (pa.ArrowException, TypeError, ValueError) as e:
            raise ProgrammingError(f"parameter {position} cannot be bound: {e}") from e
    return pa.record_batch(arrays, names=[str(i) for i in range(1, len(arrays) + 1)])
