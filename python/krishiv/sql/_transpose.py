# SPDX-License-Identifier: Apache-2.0
"""The type rules of ``DataFrame.transpose``, as Spark 4.2.1 applies them.

``transpose`` brings its value columns to one type with Spark's *strict* widening, which never turns a
number into a string: ``int`` with ``bigint`` is ``bigint``, ``int`` with ``string`` is an error. The rules
are compared with a recorded Spark run in ``tests/test_transpose_types.py``."""

from __future__ import annotations

import re

from krishiv.sql.types import (
    ArrayType,
    AtomicType,
    ByteType,
    CalendarIntervalType,
    CharType,
    DataType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
    VarcharType,
    YearMonthIntervalType,
)

#: The integer types from narrow to wide, with the decimal digits each one needs.
_INTEGER_DIGITS: dict[type[DataType], int] = {ByteType: 3, ShortType: 5, IntegerType: 10, LongType: 20}
_INTEGERS = tuple(_INTEGER_DIGITS)
_PLAIN_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def is_atomic(data_type: DataType) -> bool:
    """Whether Spark counts ``data_type`` as atomic, so that it can be the index column's type."""
    return isinstance(data_type, AtomicType) and not isinstance(data_type, CalendarIntervalType)


def value_type(data_type: DataType) -> DataType:
    """``data_type`` as an expression sees it: ``char(n)`` and ``varchar(n)`` are read as ``string``."""
    return StringType() if isinstance(data_type, CharType | VarcharType) else data_type


def common_type(left: DataType, right: DataType, case_sensitive: bool = False) -> DataType | None:
    """The type both sides widen to, or ``None`` when Spark reports ``TRANSPOSE_NO_LEAST_COMMON_TYPE``."""
    left, right = value_type(left), value_type(right)
    if isinstance(left, NullType):
        return right
    if isinstance(right, NullType):
        return left
    if isinstance(left, ArrayType) and isinstance(right, ArrayType):
        element = common_type(left.elementType, right.elementType, case_sensitive)
        return None if element is None else ArrayType(element, left.containsNull or right.containsNull)
    if isinstance(left, MapType) and isinstance(right, MapType):
        key = common_type(left.keyType, right.keyType, case_sensitive)
        value = common_type(left.valueType, right.valueType, case_sensitive)
        if key is None or value is None:
            return None
        return MapType(key, value, left.valueContainsNull or right.valueContainsNull)
    if isinstance(left, StructType) and isinstance(right, StructType):
        return _common_struct(left, right, case_sensitive)
    if left == right:
        return left
    return _common_atomic(left, right)


def _common_struct(left: StructType, right: StructType, case_sensitive: bool) -> StructType | None:
    if len(left.fields) != len(right.fields):
        return None
    fields = []
    for a, b in zip(left.fields, right.fields, strict=True):
        if (a.name != b.name) if case_sensitive else (a.name.lower() != b.name.lower()):
            return None
        data_type = common_type(a.dataType, b.dataType, case_sensitive)
        if data_type is None:
            return None
        fields.append(StructField(a.name, data_type, a.nullable or b.nullable))
    return StructType(fields)


def _common_atomic(left: DataType, right: DataType) -> DataType | None:
    """The common type of two different atomic types."""
    pair = (left, right)
    integers = [t for t in pair if isinstance(t, _INTEGERS)]
    if len(integers) == 2:
        return max(integers, key=lambda t: _INTEGER_DIGITS[type(t)])
    if all(isinstance(t, (*_INTEGERS, FloatType, DoubleType)) for t in pair):
        return DoubleType()
    if integers:
        decimal = right if integers[0] is left else left
        if isinstance(decimal, DecimalType) and decimal.precision - decimal.scale >= _INTEGER_DIGITS[type(integers[0])]:
            return decimal
        return None
    if all(isinstance(t, DateType | TimestampType | TimestampNTZType) for t in pair):
        # Spark 4.2.1 fails with an internal error where one side is a timestamp with time zone.
        return TimestampType() if any(isinstance(t, TimestampType) for t in pair) else TimestampNTZType()
    for interval in (DayTimeIntervalType, YearMonthIntervalType):
        if isinstance(left, interval) and isinstance(right, interval):
            return interval(min(left.startField, right.startField), max(left.endField, right.endField))
    return None


def sql_type_name(data_type: DataType) -> str:
    """``data_type`` as Spark's error messages write it, for example ``STRUCT<a: INT NOT NULL>``."""
    if isinstance(data_type, ArrayType):
        return f"ARRAY<{sql_type_name(data_type.elementType)}>"
    if isinstance(data_type, MapType):
        return f"MAP<{sql_type_name(data_type.keyType)}, {sql_type_name(data_type.valueType)}>"
    if isinstance(data_type, StructType):
        fields = (
            f"{_quote_if_needed(f.name)}: {sql_type_name(f.dataType)}{'' if f.nullable else ' NOT NULL'}"
            for f in data_type.fields
        )
        return f"STRUCT<{', '.join(fields)}>"
    return data_type.simpleString().upper()


def catalyst_type_name(data_type: DataType) -> str:
    """``data_type`` as its class prints in Spark, for example ``ArrayType(IntegerType,true)``."""

    def flag(value: bool) -> str:
        return "true" if value else "false"

    name = type(data_type).__name__
    if isinstance(data_type, ArrayType):
        return f"{name}({catalyst_type_name(data_type.elementType)},{flag(data_type.containsNull)})"
    if isinstance(data_type, MapType):
        inner = f"{catalyst_type_name(data_type.keyType)},{catalyst_type_name(data_type.valueType)}"
        return f"{name}({inner},{flag(data_type.valueContainsNull)})"
    if isinstance(data_type, StructType):
        fields = (f"StructField({f.name},{catalyst_type_name(f.dataType)},{flag(f.nullable)})" for f in data_type)
        return f"{name}({','.join(fields)})"
    if isinstance(data_type, DecimalType):
        return f"{name}({data_type.precision},{data_type.scale})"
    if isinstance(data_type, DayTimeIntervalType | YearMonthIntervalType):
        return f"{name}({data_type.startField},{data_type.endField})"
    if isinstance(data_type, CharType | VarcharType):
        return f"{name}({data_type.length})"
    if type(data_type).__name__ == "TimeType":  # by name: `krishiv.sql.types` gets the class with SVF-1
        return f"{name}({getattr(data_type, 'precision', 6)})"
    return name


def name_parts(reference: str) -> list[str]:
    """The unquoted parts of a dotted column reference: ``a.`b.c``` gives ``["a", "b.c"]``."""
    return [
        part[1:-1].replace("``", "`") if part.startswith("`") else part
        for part in re.findall(r"`(?:[^`]|``)*`|[^.`]+", reference)
    ]


def _quote_if_needed(name: str) -> str:
    return name if _PLAIN_NAME.fullmatch(name) else "`" + name.replace("`", "``") + "`"
