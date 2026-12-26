# SPDX-License-Identifier: Apache-2.0
"""``createDataFrame`` over Python rows: the Arrow type of a Spark type, the check of a value
against a type (``verifySchema``, as ``pyspark.sql.types._make_type_verifier``) and the
conversion of a value to what pyarrow takes, for flat and nested (array, map, struct) types.

A struct value is a ``Row`` or tuple (read by position) or a ``dict`` (read by field name); a map
is a ``dict``; an array a ``list``, ``tuple`` or ``array.array``. A ``string`` column takes any
value (``convert_string``: its ``str``); a ``decimal`` is rounded half up to the scale.
"""

from __future__ import annotations

import array
import datetime
import importlib
from decimal import ROUND_HALF_UP, Context, Decimal
from typing import Any

from krishiv.errors import (
    ArithmeticException,
    PySparkTypeError,
    PySparkValueError,
    unsupported_feature,
)
from krishiv.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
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
    StructType,
    TimestampNTZType,
    TimestampType,
    TimeType,
)

_INT_BOUNDS: dict[Any, tuple[int, int]] = {
    ByteType: (-(2**7), 2**7 - 1),
    ShortType: (-(2**15), 2**15 - 1),
    IntegerType: (-(2**31), 2**31 - 1),
    LongType: (-(2**63), 2**63 - 1),
}


def pa_type(data_type: DataType, pa: Any) -> Any:
    """The Arrow type holding ``data_type`` values when ``createDataFrame`` converts rows."""
    if isinstance(data_type, NullType):
        return pa.null()
    if isinstance(data_type, BooleanType):
        return pa.bool_()
    if isinstance(data_type, ByteType):
        return pa.int8()
    if isinstance(data_type, ShortType):
        return pa.int16()
    if isinstance(data_type, IntegerType):
        return pa.int32()
    if isinstance(data_type, LongType):
        return pa.int64()
    if isinstance(data_type, FloatType):
        return pa.float32()
    if isinstance(data_type, DoubleType):
        return pa.float64()
    if isinstance(data_type, StringType):
        if data_type._collated():
            raise unsupported_feature(f"createDataFrame with {data_type.simpleString()} columns")
        return pa.string()
    if isinstance(data_type, BinaryType):
        return pa.binary()
    if isinstance(data_type, DecimalType):
        return pa.decimal128(data_type.precision, data_type.scale)
    if isinstance(data_type, DateType):
        return pa.date32()
    if isinstance(data_type, TimestampType):
        return pa.timestamp("us", tz="UTC")
    if isinstance(data_type, TimestampNTZType):
        return pa.timestamp("us")
    if isinstance(data_type, TimeType):
        return pa.time64("ns")
    if isinstance(data_type, DayTimeIntervalType):
        return pa.duration("us")
    if isinstance(data_type, ArrayType):
        return pa.list_(_field("element", data_type.elementType, data_type.containsNull, pa))
    if isinstance(data_type, MapType):
        return pa.map_(
            _field("key", data_type.keyType, False, pa),
            _field("value", data_type.valueType, data_type.valueContainsNull, pa),
        )
    if isinstance(data_type, StructType):
        return pa.struct([_field(f.name, f.dataType, f.nullable, pa) for f in data_type.fields])
    raise unsupported_feature(f"createDataFrame with {data_type.simpleString()} columns")


def _field(name: str, data_type: DataType, nullable: bool, pa: Any) -> Any:
    """The Arrow field of a value of ``data_type``. A ``time(p)`` other than the default ``time(6)`` is named in
    the field's metadata, since the Arrow type does not carry the precision."""
    metadata = None
    if isinstance(data_type, TimeType) and data_type.precision != 6:
        metadata = {"krishiv.spark_type": data_type.simpleString()}
    return pa.field(name, pa_type(data_type, pa), nullable=nullable, metadata=metadata)


def pa_schema(struct: StructType, pa: Any) -> Any:
    """The Arrow schema of ``struct``."""
    return pa.schema([_field(f.name, f.dataType, f.nullable, pa) for f in struct.fields])


def converts_by_value(data_type: DataType) -> bool:
    """Whether a pandas column of ``data_type`` is converted value by value (:func:`pandas_value`): it is or holds
    a map, or holds a ``timestamp`` inside a container."""
    if isinstance(data_type, ArrayType):
        children = [data_type.elementType]
    elif isinstance(data_type, StructType):
        children = [f.dataType for f in data_type.fields]
    else:
        return isinstance(data_type, MapType)
    return any(isinstance(c, TimestampType) or converts_by_value(c) for c in children)


def _is_sequence(value: Any) -> bool:
    return isinstance(value, list | tuple | array.array)


def _struct_values(value: Any, struct: StructType) -> list[Any] | None:
    """The values of one struct value in field order, or ``None`` when ``value`` is not one."""
    if isinstance(value, dict):
        return [value.get(f.name) for f in struct.fields]
    if isinstance(value, list | tuple):
        return list(value)
    if hasattr(value, "__dict__") and not isinstance(value, type):
        return [getattr(value, f.name, None) for f in struct.fields]  # an object read by field name, as Spark does
    return None


def unacceptable(name: str | None, data_type: DataType, value: Any) -> PySparkTypeError:
    params = {"data_type": repr(data_type), "obj": repr(value), "obj_type": str(type(value))}
    if name is None:
        return PySparkTypeError(errorClass="FIELD_DATA_TYPE_UNACCEPTABLE", messageParameters=params)
    return PySparkTypeError(
        errorClass="FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME", messageParameters={"field_name": name, **params}
    )


def verify(value: Any, data_type: DataType, nullable: bool = True, name: str | None = None) -> None:
    """Checks ``value`` against ``data_type``, nested values included, and raises as PySpark's
    classic ``createDataFrame`` verification does."""
    if value is None or (isinstance(data_type, DecimalType) and isinstance(value, Decimal) and value.is_nan()):
        if not nullable:  # Spark reads a decimal NaN as null
            if name is None:
                raise PySparkValueError(errorClass="FIELD_NOT_NULLABLE")
            raise PySparkValueError(errorClass="FIELD_NOT_NULLABLE_WITH_NAME", messageParameters={"field_name": name})
        return
    if isinstance(data_type, NullType | StringType):
        return
    if isinstance(data_type, BooleanType):
        ok = isinstance(value, bool)
    elif isinstance(data_type, ByteType | ShortType | IntegerType | LongType):
        ok = isinstance(value, int) and not isinstance(value, bool)
        if ok:
            low, high = _INT_BOUNDS[type(data_type)]
            if not low <= value <= high:
                raise PySparkValueError(
                    errorClass="VALUE_OUT_OF_BOUNDS",
                    messageParameters={
                        "arg_name": "obj",
                        "lower_bound": str(low),
                        "upper_bound": str(high),
                        "actual": str(value),
                    },
                )
    elif isinstance(data_type, FloatType | DoubleType):
        ok = isinstance(value, float)
    elif isinstance(data_type, DecimalType):
        ok = isinstance(value, Decimal)
    elif isinstance(data_type, BinaryType):
        ok = isinstance(value, bytes | bytearray)
    elif isinstance(data_type, DateType):
        ok = isinstance(value, datetime.date)
    elif isinstance(data_type, TimestampType | TimestampNTZType):
        ok = isinstance(value, datetime.datetime)
    elif isinstance(data_type, TimeType):
        ok = isinstance(value, datetime.time)
    elif isinstance(data_type, DayTimeIntervalType):
        ok = isinstance(value, datetime.timedelta)
    elif isinstance(data_type, ArrayType):
        if not _is_sequence(value):
            raise unacceptable(name, data_type, value)
        element_name = f"element in array {name}" if name else "element in array"
        for item in value:
            verify(item, data_type.elementType, data_type.containsNull, element_name)
        return
    elif isinstance(data_type, MapType):
        if not isinstance(value, dict):
            raise unacceptable(name, data_type, value)
        key_name = f"key of map {name}" if name else "key of map"
        value_name = f"value of map {name}" if name else "value of map"
        for k, v in value.items():
            verify(k, data_type.keyType, False, key_name)
            verify(v, data_type.valueType, data_type.valueContainsNull, value_name)
        return
    elif isinstance(data_type, StructType):
        values = _struct_values(value, data_type)
        if values is None:
            raise unacceptable(name, data_type, value)
        if _is_sequence(value) and len(values) != len(data_type.fields):
            params = {"object_length": str(len(values)), "field_length": str(len(data_type.fields))}
            if name is None:
                raise PySparkValueError(errorClass="FIELD_STRUCT_LENGTH_MISMATCH", messageParameters=params)
            raise PySparkValueError(
                errorClass="FIELD_STRUCT_LENGTH_MISMATCH_WITH_NAME", messageParameters={"field_name": name, **params}
            )
        for field, item in zip(data_type.fields, values, strict=True):
            verify(
                item, field.dataType, field.nullable, f"field {field.name} in {name}" if name else f"field {field.name}"
            )
        return
    else:
        ok = True  # a type this layer does not model: the Arrow conversion reports it
    if not ok:
        raise unacceptable(name, data_type, value)


_WIDE = Context(prec=200)


def _decimal(value: Decimal, data_type: DecimalType) -> Decimal:
    """``value`` rounded half up to the scale, or ``NUMERIC_VALUE_OUT_OF_RANGE`` when its
    integer digits do not fit the precision."""
    if value.is_nan():
        return value
    step = Decimal(1).scaleb(-data_type.scale)
    rounded = value.quantize(step, rounding=ROUND_HALF_UP, context=_WIDE) if value.is_finite() else value
    if not rounded.is_finite() or len(rounded.as_tuple().digits) > data_type.precision:
        raise ArithmeticException(
            errorClass="NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION",
            messageParameters={
                "roundedValue": format(rounded, "f"),
                "originalValue": format(value, "f"),
                "precision": str(data_type.precision),
                "scale": str(data_type.scale),
            },
            sqlState="22003",
        )
    return rounded


def convert(value: Any, data_type: DataType, zone: Any) -> Any:
    """One value as pyarrow takes it for ``pa_type(data_type)``.

    ``zone`` gives the session time zone (called only for a naive ``timestamp_ntz`` of an aware
    datetime). A naive datetime for a ``timestamp`` column is read in the Python process's local
    time zone, as PySpark reads it."""
    if value is None:
        return None
    if isinstance(data_type, ArrayType):
        if not isinstance(value, list | tuple | array.array):
            return value  # not a container: pyarrow refuses it (a type error, or NULL when unchecked)
        return [convert(v, data_type.elementType, zone) for v in value]
    if isinstance(data_type, MapType):
        if not isinstance(value, dict):
            return value  # not a mapping: pyarrow refuses it (a type error, or NULL when unchecked)
        return [(convert(k, data_type.keyType, zone), convert(v, data_type.valueType, zone)) for k, v in value.items()]
    if isinstance(data_type, StructType):
        values = _struct_values(value, data_type)
        if values is None:
            return value
        _check_struct_values(value, values, data_type)
        return {f.name: convert(v, f.dataType, zone) for f, v in zip(data_type.fields, values, strict=True)}
    if isinstance(data_type, StringType):
        if isinstance(value, str):
            return value
        if isinstance(value, bool):
            return "true" if value else "false"
        return str(value)
    if isinstance(data_type, DecimalType):
        if not isinstance(value, Decimal):
            return value
        return None if value.is_nan() else _decimal(value, data_type)
    if isinstance(data_type, DateType):
        if isinstance(value, datetime.datetime):
            return value.date()
        return value
    if isinstance(data_type, TimeType) and isinstance(value, datetime.time):
        # Digits past the precision are dropped, as Spark drops them.
        step = 10 ** (6 - data_type.precision)
        return value.replace(microsecond=value.microsecond // step * step)
    if isinstance(value, datetime.datetime):
        if isinstance(data_type, TimestampType):
            if value.tzinfo is None:
                return value.astimezone(datetime.UTC)
            return value
        if isinstance(data_type, TimestampNTZType):
            # As PySpark's TimestampNTZType.toInternal: the wall-clock fields, the offset is dropped.
            return value.replace(tzinfo=None)
    if isinstance(value, array.array):
        return list(value)
    return value


def pandas_value(value: Any, data_type: DataType, zone: Any) -> Any:
    """One value of a pandas column as PySpark's Connect client hands it to Arrow: dicts become items, a naive
    datetime of a ``timestamp`` is read in the session zone (``zone()``), and Arrow converts, or refuses, the rest.
    Unlike :func:`convert`, no number becomes a string."""
    if value is None:
        return None
    if getattr(getattr(value, "dtype", None), "kind", None) == "M" and getattr(value, "ndim", None) == 0:
        value = value.astype("datetime64[us]").item()  # a ``numpy.datetime64`` element of an array cell
        if value is None:
            return None
    if isinstance(data_type, ArrayType):
        if not (_is_sequence(value) or getattr(value, "ndim", 0) == 1):
            return value
        return [pandas_value(v, data_type.elementType, zone) for v in value]
    if isinstance(data_type, MapType):
        if not isinstance(value, dict):
            return value
        return [
            (pandas_value(k, data_type.keyType, zone), pandas_value(v, data_type.valueType, zone))
            for k, v in value.items()
        ]
    if isinstance(data_type, StructType):
        values = _struct_values(value, data_type)
        if values is None:
            return value
        _check_struct_values(value, values, data_type)
        return {f.name: pandas_value(v, f.dataType, zone) for f, v in zip(data_type.fields, values, strict=True)}
    if isinstance(data_type, StringType):
        return value
    if isinstance(value, datetime.datetime):
        if value != value:  # ``pandas.NaT``
            return None
        if isinstance(data_type, TimestampType):
            return value if value.tzinfo is not None else _pandas_instant(value, zone())
    return convert(value, data_type, zone)


def _pandas_instant(value: datetime.datetime, zone: datetime.tzinfo) -> datetime.datetime:
    """The naive ``value`` of a pandas column's nested cell read in ``zone``. A wall time that a DST gap skips or
    that occurs twice raises pandas' own error, as it does in PySpark's Connect client."""
    first = value.replace(tzinfo=zone, fold=0)
    if first.utcoffset() == first.replace(fold=1).utcoffset():
        return first
    pd = importlib.import_module("pandas")  # no inline types: a static import fails a user's ``mypy --strict``

    instant: datetime.datetime = pd.Timestamp(value).tz_localize(str(zone)).to_pydatetime()
    return instant


def _check_struct_values(value: Any, values: list[Any], data_type: StructType) -> None:
    """Refuses a sequence of another length than the struct, and a struct two of whose fields share a name."""
    if _is_sequence(value) and len(values) != len(data_type.fields):
        raise PySparkValueError(
            errorClass="STRUCT_ARRAY_LENGTH_MISMATCH",
            messageParameters={"expected": str(len(data_type.fields)), "actual": str(len(values))},
            sqlState="2201E",
        )
    names = [f.name for f in data_type.fields]
    if len(set(names)) != len(names):
        # pyarrow reads a struct from a dict, which cannot hold two fields of one name.
        raise unsupported_feature(f"createDataFrame with duplicate field names in {data_type.simpleString()}")


def _arrow_unsupported(arrow_type: Any) -> PySparkTypeError:
    return PySparkTypeError(
        errorClass="UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION", messageParameters={"data_type": str(arrow_type)}
    )


def _truncating_cast(pc: Any, pa: Any, column: Any, target: Any) -> Any:
    """Cast ``column`` to ``target``; a nanosecond timestamp is floored to microseconds first (Spark floors, Arrow's
    truncating cast rounds toward zero, so -1001 ns would become -1 us rather than -2)."""
    if pa.types.is_timestamp(column.type) and column.type.unit == "ns" and pa.types.is_timestamp(target):
        if column.type.tz is not None:
            # Floored as an instant: in a zone, pyarrow refuses a wall time that occurs twice.
            column = column.cast(pa.timestamp("ns", tz="UTC"))
        column = pc.floor_temporal(column, unit="microsecond")
    return pc.cast(column, options=pc.CastOptions(target_type=target, allow_time_truncate=True))


def normalize_arrow_type(t: Any, pa: Any) -> Any:
    """The Arrow type the engine holds for the Arrow type ``t`` of a pyarrow or pandas column:
    large and fixed-size lists, large strings and binaries, dictionaries, 256-bit decimals and
    nanosecond timestamps map to their plain forms, and ``time64`` to the engine's ``time``; types Spark has no
    counterpart for (unsigned integers, ``date64``, ``float16``, ``time32``) are refused as PySpark does."""
    types = pa.types
    if types.is_large_string(t):
        return pa.string()
    if types.is_large_binary(t):
        return pa.binary()
    if types.is_dictionary(t):
        return normalize_arrow_type(t.value_type, pa)
    if types.is_map(t):
        return pa.map_(
            pa.field("key", normalize_arrow_type(t.key_type, pa), nullable=False),
            pa.field("value", normalize_arrow_type(t.item_type, pa), nullable=True),
        )
    if types.is_list(t) or types.is_large_list(t) or types.is_fixed_size_list(t):
        return pa.list_(pa.field("element", normalize_arrow_type(t.value_type, pa), nullable=True))
    if types.is_struct(t):
        return pa.struct([pa.field(f.name, normalize_arrow_type(f.type, pa), nullable=True) for f in t])
    if types.is_decimal(t):
        return pa.decimal128(t.precision, t.scale)
    if types.is_timestamp(t):
        # The engine holds every instant as UTC, at any depth.
        return pa.timestamp("us", tz="UTC" if t.tz else None)
    if types.is_duration(t):
        return pa.duration("us")
    if types.is_time64(t):
        return pa.time64("ns")
    if types.is_time32(t) or types.is_date64(t) or types.is_unsigned_integer(t) or types.is_float16(t):
        raise _arrow_unsupported(t)
    return t


def _decoded_view_type(t: Any, pa: Any) -> Any:
    """``t`` with each dictionary of ``string_view`` or ``binary_view`` values, at any depth, as plain ``string`` or
    ``binary``."""

    def decoded(f: Any) -> Any:
        return f.with_type(_decoded_view_type(f.type, pa))

    types = pa.types
    if types.is_dictionary(t):
        if t.value_type == pa.string_view():
            return pa.string()
        if t.value_type == pa.binary_view():
            return pa.binary()
        return t
    if types.is_struct(t):
        return pa.struct([decoded(f) for f in t])
    if types.is_map(t):
        return pa.map_(decoded(t.key_field), decoded(t.item_field), keys_sorted=t.keys_sorted)
    if types.is_list(t):
        return pa.list_(decoded(t.value_field))
    if types.is_large_list(t):
        return pa.large_list(decoded(t.value_field))
    if types.is_fixed_size_list(t):
        return pa.list_(decoded(t.value_field), t.list_size)
    return t


def _decoded_view_dictionaries(column: Any, pa: Any) -> Any:
    """``column`` with its dictionaries of views (a Polars ``Categorical``) decoded; any other column as it is.
    Arrow has no cast from such a dictionary."""
    plain = _decoded_view_type(column.type, pa)
    if plain.equals(column.type):
        return column
    if pa.types.is_dictionary(column.type):
        chunks = [pa.array(c.dictionary.to_pylist(), plain).take(c.indices) for c in column.chunks]
    else:  # nested in a list, struct or map: through Python values
        chunks = [pa.array(c.to_pylist(), plain) for c in column.chunks]
    return pa.chunked_array(chunks, type=plain)


def _holds_naive_timestamp(t: Any, pa: Any) -> bool:
    if pa.types.is_timestamp(t):
        return t.tz is None
    if pa.types.is_dictionary(t):
        return _holds_naive_timestamp(t.value_type, pa)
    if pa.types.is_map(t):
        return _holds_naive_timestamp(t.key_type, pa) or _holds_naive_timestamp(t.item_type, pa)
    if pa.types.is_struct(t):
        return any(_holds_naive_timestamp(t.field(i).type, pa) for i in range(t.num_fields))
    value_type = getattr(t, "value_type", None)  # the list types
    return value_type is not None and _holds_naive_timestamp(value_type, pa)


def _as_utc(t: Any, pa: Any) -> Any:
    """``t`` with every naive timestamp an instant in UTC (a dictionary decoded)."""

    def field(f: Any) -> Any:
        return pa.field(f.name, _as_utc(f.type, pa), nullable=f.nullable)

    if pa.types.is_timestamp(t):
        return pa.timestamp(t.unit, t.tz or "UTC")
    if pa.types.is_dictionary(t):
        return _as_utc(t.value_type, pa)
    if pa.types.is_map(t):
        return pa.map_(_as_utc(t.key_type, pa), field(t.item_field))
    if pa.types.is_struct(t):
        return pa.struct([field(t.field(i)) for i in range(t.num_fields)])
    if pa.types.is_list(t):
        return pa.list_(field(t.value_field))
    if pa.types.is_large_list(t):
        return pa.large_list(field(t.value_field))
    if pa.types.is_fixed_size_list(t):
        return pa.list_(field(t.value_field), t.list_size)
    return t


def _localized(array: Any, target: DataType | None, zone: str, pa: Any, pc: Any, ambiguous: str) -> Any:
    """``array`` with the naive timestamps that become Spark ``timestamp`` values made instants, as PySpark's
    Connect client does it: read in the session zone ``zone`` at the top level and inside structs, lists and maps.
    ``target`` is the explicit schema's type, or ``None`` for an inferred ``timestamp``; under an inferred type, a
    naive timestamp inside any other Arrow container (a large or fixed-size list, a dictionary) is read as UTC.
    A wall time that a DST gap skips raises. One that occurs twice raises too when ``ambiguous`` is ``raise`` (an
    Arrow table), and is the later instant when it is ``latest`` (a pandas column)."""
    t = array.type
    if not _holds_naive_timestamp(t, pa):
        return array
    if pa.types.is_timestamp(t):
        if target is not None and not isinstance(target, TimestampType):
            return array
        try:
            return pc.assume_timezone(array, zone, ambiguous=ambiguous, nonexistent="raise")
        except pa.ArrowInvalid:
            if ambiguous == "latest":
                # PySpark localizes a pandas column with pandas: raise the error its client raises.
                array.to_pandas().dt.tz_localize(zone, ambiguous=False)
            raise

    def child(values: Any, kind: type, attribute: str) -> Any:
        if target is None:
            return _localized(values, None, zone, pa, pc, ambiguous)
        if not isinstance(target, kind):
            return values
        return _localized(values, getattr(target, attribute), zone, pa, pc, ambiguous)

    # The parents are rebuilt around the new children: a fresh validity bitmap and offsets, so a slice stays one.
    validity = array.is_valid().buffers()[1] if array.null_count else None
    if pa.types.is_struct(t):
        if isinstance(target, StructType) and len(target.fields) == t.num_fields:
            targets: list[DataType | None] = [f.dataType for f in target.fields]
        elif target is None:
            targets = [None] * t.num_fields
        else:
            return array
        children = [_localized(array.field(i), targets[i], zone, pa, pc, ambiguous) for i in range(t.num_fields)]
        new_type = pa.struct(
            [pa.field(t.field(i).name, c.type, nullable=t.field(i).nullable) for i, c in enumerate(children)]
        )
        return pa.Array.from_buffers(new_type, len(array), [validity], array.null_count, children=children)
    if pa.types.is_list(t) or pa.types.is_map(t):
        offsets = pc.subtract(array.offsets, pa.scalar(0, pa.int32())).buffers()[1]
        if pa.types.is_list(t):
            values = child(array.values, ArrayType, "elementType")
            new_type = pa.list_(pa.field(t.value_field.name, values.type, nullable=t.value_field.nullable))
        else:
            keys = child(array.keys, MapType, "keyType")
            items = child(array.items, MapType, "valueType")
            new_type = pa.map_(keys.type, pa.field(t.item_field.name, items.type, nullable=t.item_field.nullable))
            # A kernel leaves the keys' null count unknown, and pyarrow 16 aborts on a map built from such keys.
            # Reading the count stores it.
            _ = keys.null_count
            values = pa.StructArray.from_arrays([keys, items], fields=[new_type.key_field, new_type.item_field])
        return pa.Array.from_buffers(new_type, len(array), [validity, offsets], array.null_count, children=[values])
    return array.cast(_as_utc(t, pa)) if target is None else array


def truncate_times(array: Any, data_type: DataType, pa: Any, pc: Any) -> Any:
    """``array`` with the digits of its times past the precision of ``data_type`` dropped, as Spark drops them,
    at the top level and inside structs, lists and maps."""
    t = array.type
    if isinstance(array, pa.ChunkedArray):
        chunks = [truncate_times(c, data_type, pa, pc) for c in array.chunks]
        return pa.chunked_array(chunks, type=t)
    if isinstance(data_type, TimeType) and pa.types.is_time64(t) and t.unit == "ns":
        step = pa.scalar(10 ** (9 - data_type.precision), pa.int64())
        return pc.multiply(pc.divide(array.cast(pa.int64()), step), step).cast(t)
    validity = array.is_valid().buffers()[1] if array.null_count else None
    if isinstance(data_type, StructType) and pa.types.is_struct(t) and len(data_type.fields) == t.num_fields:
        children = [truncate_times(array.field(i), f.dataType, pa, pc) for i, f in enumerate(data_type.fields)]
        return pa.Array.from_buffers(t, len(array), [validity], array.null_count, children=children)
    if isinstance(data_type, ArrayType) and pa.types.is_list(t):
        values = truncate_times(array.values, data_type.elementType, pa, pc)
    elif isinstance(data_type, MapType) and pa.types.is_map(t):
        keys = truncate_times(array.keys, data_type.keyType, pa, pc)
        items = truncate_times(array.items, data_type.valueType, pa, pc)
        _ = keys.null_count  # stored before the map is built: see _localized
        values = pa.StructArray.from_arrays([keys, items], fields=[t.key_field, t.item_field])
    else:
        return array
    offsets = pc.subtract(array.offsets, pa.scalar(0, pa.int32())).buffers()[1]
    # ``offsets`` keep their positions in the whole child, so a slice stays one.
    return pa.Array.from_buffers(t, len(array), [validity, offsets], array.null_count, children=[values])


def normalize_arrow_table(
    table: Any,
    pa: Any,
    zone: str | None = None,
    targets: list[DataType | None] | None = None,
    ntz: bool = False,
    ambiguous: str = "raise",
) -> Any:
    """``table`` cast column by column to the types of :func:`normalize_arrow_type` (all nullable).

    With ``zone`` (the session time zone), naive timestamps that become ``timestamp`` values are read in it
    (see :func:`_localized`); the others stay ``timestamp_ntz``. ``targets`` holds each column's type in an
    explicit schema; a column without one is inferred, as ``timestamp`` unless ``ntz``. ``ambiguous`` is
    :func:`_localized`'s."""
    import pyarrow.compute as pc

    columns = []
    for index, source in enumerate(table.columns):
        column = _decoded_view_dictionaries(source, pa)
        target = None if targets is None else targets[index]
        if zone is not None and (target is not None or not ntz) and _holds_naive_timestamp(column.type, pa):
            # An empty array stands for a column without chunks, so the new type is still known.
            chunks = column.chunks or [pa.array([], column.type)]
            column = pa.chunked_array([_localized(c, target, zone, pa, pc, ambiguous) for c in chunks])
        columns.append(column)
    if not columns:
        return table  # a table with no columns can still have rows: rebuilding it would drop them
    table = pa.table(columns, names=table.column_names)
    schema = pa.schema([pa.field(f.name, normalize_arrow_type(f.type, pa), nullable=True) for f in table.schema])
    if table.schema.equals(schema):
        return table
    # Nanosecond times lose their sub-microsecond part (Spark has no finer type); other casts stay checked.
    cast = [
        c if c.type.equals(f.type) else _truncating_cast(pc, pa, c, f.type)
        for c, f in zip(table.columns, schema, strict=True)
    ]
    return pa.table(cast, schema=schema)


def arrow_array(values: list[Any], arrow_type: Any, pa: Any, null_on_error: bool) -> Any:
    """``pa.array(values, type=arrow_type)``; with ``null_on_error`` (``verifySchema=False``) a value
    pyarrow cannot take is NULL, as the JVM conversion of classic PySpark leaves it."""
    if null_on_error and pa.types.is_floating(arrow_type):
        # Spark's unchecked conversion takes only a floating-point object for a double target (an int is NULL);
        # pyarrow would accept the int.
        values = [None if isinstance(v, int) else v for v in values]
    if null_on_error:
        values = [_containers_only(v, arrow_type, pa) for v in values]
    try:
        return pa.array(values, type=arrow_type)
    except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError, OverflowError, ValueError, TypeError):
        if not null_on_error:
            raise
    cells = [_recovered(v, arrow_type, pa) for v in values]
    return pa.array(cells, type=arrow_type)


def _containers_only(value: Any, arrow_type: Any, pa: Any) -> Any:
    """``value`` with every non-container found where a list is expected NULL (pyarrow would read a str as
    a sequence of characters; Spark's unchecked conversion yields NULL)."""
    if value is None or not (pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type)):
        return value
    if not isinstance(value, list | tuple | array.array):
        return None
    return [_containers_only(v, arrow_type.value_type, pa) for v in value]


def _recovered(value: Any, arrow_type: Any, pa: Any) -> Any:
    """``value`` as a Python value of ``arrow_type``, with every part pyarrow cannot take NULL: an
    array's bad element is NULL and its good ones stay (as the JVM conversion of classic PySpark does);
    a value that is not a container at all is NULL."""
    if value is None:
        return None
    errors = (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError, OverflowError, ValueError, TypeError)
    try:
        return pa.array([value], type=arrow_type)[0].as_py()
    except errors:
        pass
    if pa.types.is_integer(arrow_type) and isinstance(value, int) and not isinstance(value, bool):
        # Spark's unchecked conversion narrows an integer to the target width (128 as tinyint is -128).
        # An integer outside the JVM Long range (pickle keeps it as a BigInteger) is NULL.
        if not -(1 << 63) <= value < 1 << 63:
            return None
        bits = arrow_type.bit_width
        wrapped = value & ((1 << bits) - 1)
        if pa.types.is_signed_integer(arrow_type) and wrapped >= 1 << (bits - 1):
            wrapped -= 1 << bits
        return wrapped
    if pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type) or pa.types.is_fixed_size_list(arrow_type):
        if not isinstance(value, list | tuple):
            return None
        return [_recovered(v, arrow_type.value_type, pa) for v in value]
    return None
