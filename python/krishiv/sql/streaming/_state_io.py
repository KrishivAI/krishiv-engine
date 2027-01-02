# SPDX-License-Identifier: Apache-2.0
# The conversions are ported from Apache Spark v4.2.0, python/pyspark/sql/types.py (each type's `toInternal` and
# `fromInternal`; Apache License 2.0, see NOTICE).
"""What the vendored state clients need around them in an embedded session: the channel their requests go through
(instead of PySpark's socket), and the pickled form of a state row (instead of ``CPickleSerializer`` and the
``toInternal``/``fromInternal`` methods, which ``krishiv.sql.types`` does not have)."""

from __future__ import annotations

import calendar
import datetime
import importlib.util
import io
import json
import pickle
import struct
import time
from collections.abc import Callable
from typing import Any

from krishiv._udf._localtime import _local_naive, _naive_to_utc
from krishiv.errors import PySparkNotImplementedError, PySparkValueError
from krishiv.sql import types as T
from krishiv.sql.row import Row, _create_row
from krishiv.sql.variant import VariantVal

have_numpy = importlib.util.find_spec("numpy") is not None

_EPOCH = datetime.date(1970, 1, 1).toordinal()
_UTC_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)

_Convert = Callable[[Any], Any]


class StateChannel:
    """The file the state client writes requests to and reads answers from. ``ask`` takes one request (the message
    without its version and length) and returns the framed answer."""

    def __init__(self, ask: Callable[[bytes], bytes]) -> None:
        self._ask = ask
        self._request = bytearray()
        self._answer = io.BytesIO()

    def write(self, data: bytes) -> None:
        self._request += data

    def flush(self) -> None:
        request = bytes(self._request[8:])
        self._request.clear()
        self._answer = io.BytesIO(self._ask(request))

    def read(self, size: int) -> bytes:
        return self._answer.read(size)


def write_int(value: int, stream: StateChannel) -> None:
    stream.write(struct.pack("!i", value))


def read_int(stream: StateChannel) -> int:
    data = stream.read(4)
    if len(data) < 4:
        raise EOFError
    return struct.unpack("!i", data)[0]


def _parse_json(text: str) -> T.DataType:
    return T.StructType.fromJson(json.loads(text))


def _converter(data_type: T.DataType) -> Callable[..., Any]:
    return lambda *values: from_internal(data_type, values)


class _Unpickler(pickle.Unpickler):
    """Reads what the engine writes: ``pyspark.sql.types`` names stand for this package's."""

    _NAMES = {  # noqa: RUF012
        "_parse_datatype_json_string": _parse_json,
        "_create_row_inbound_converter": _converter,
        "_create_row": _create_row,
    }

    def find_class(self, module: str, name: str) -> Any:
        if module == "pyspark.sql.types":
            return self._NAMES[name]
        return super().find_class(module, name)


class CPickleSerializer:
    """``pyspark.serializers.CPickleSerializer``."""

    def dumps(self, value: Any) -> bytes:
        return pickle.dumps(value, pickle.HIGHEST_PROTOCOL)

    def loads(self, data: bytes) -> Any:
        return _Unpickler(io.BytesIO(data)).load()


def to_internal(data_type: T.DataType, value: Any) -> Any:
    """``data_type.toInternal(value)`` of PySpark: dates as days, timestamps as microseconds, structs as tuples."""
    convert = _to(data_type)
    return value if convert is None else convert(value)


def from_internal(data_type: T.DataType, value: Any) -> Any:
    """``data_type.fromInternal(value)`` of PySpark."""
    convert = _from(data_type)
    return value if convert is None else convert(value)


def _unsupported(data_type: T.DataType, method: str) -> _Convert:
    def convert(_value: Any) -> Any:
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED", messageParameters={"feature": f"{type(data_type).__name__}.{method}"}
        )

    return convert


def _nullable(convert: _Convert) -> _Convert:
    return lambda value: None if value is None else convert(value)


def _time_to(t: datetime.time) -> int:
    return ((t.hour * 60 + t.minute) * 60 + t.second) * 1_000_000_000 + t.microsecond * 1_000


def _time_from(nanos: int) -> datetime.time:
    seconds, rest = divmod(nanos, 1_000_000_000)
    return datetime.time(seconds // 3600, seconds // 60 % 60, seconds % 60, rest // 1_000)


def _timestamp_to(dt: datetime.datetime) -> int:
    try:
        seconds = calendar.timegm(dt.utctimetuple()) if dt.tzinfo else time.mktime(dt.timetuple())
    except OverflowError:  # Windows, before 1970
        seconds = calendar.timegm(_naive_to_utc(dt).timetuple())
    return int(seconds) * 1_000_000 + dt.microsecond


def _timestamp_from(micros: int) -> datetime.datetime:
    return _local_naive(_UTC_EPOCH + datetime.timedelta(microseconds=micros))


def _ntz_to(dt: datetime.datetime) -> int:
    return calendar.timegm(dt.timetuple()) * 1_000_000 + dt.microsecond


def _ntz_from(micros: int) -> datetime.datetime:
    return _UTC_EPOCH.replace(tzinfo=None) + datetime.timedelta(microseconds=micros)


def _interval_to(delta: datetime.timedelta) -> int:
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _variant_to(variant: Any) -> Any:
    assert isinstance(variant, VariantVal)
    return {"value": variant.value, "metadata": variant.metadata}


def _variant_from(value: Any) -> Any:
    return VariantVal(value["value"], value["metadata"]) if "value" in value and "metadata" in value else None


def _nested(data_type: T.DataType, of: Callable[[T.DataType], _Convert | None]) -> _Convert | None:
    """The conversion of an array or a map, None when none of its values needs one."""
    if isinstance(data_type, T.ArrayType):
        element = of(data_type.elementType)
        if element is None:
            return None
        convert: _Convert = element
        return lambda values: values and [convert(v) for v in values]
    assert isinstance(data_type, T.MapType)
    key, item = of(data_type.keyType), of(data_type.valueType)
    if key is None and item is None:
        return None
    return lambda values: values and {(key(k) if key else k): (item(v) if item else v) for k, v in values.items()}


def _to(data_type: T.DataType) -> _Convert | None:
    if isinstance(data_type, T.StructType):
        return _struct_to(data_type)
    if isinstance(data_type, (T.ArrayType, T.MapType)):
        return _nested(data_type, _to)
    if isinstance(data_type, T.DateType):
        return _nullable(lambda d: d.toordinal() - _EPOCH)
    if isinstance(data_type, T.TimestampNTZType):
        return _nullable(_ntz_to)
    if isinstance(data_type, T.TimestampType):
        return _nullable(_timestamp_to)
    if isinstance(data_type, T.TimeType):
        return _nullable(_time_to)
    if isinstance(data_type, T.DayTimeIntervalType):
        return _nullable(_interval_to)
    if isinstance(data_type, T.VariantType):
        return _nullable(_variant_to)
    if isinstance(data_type, (T.YearMonthIntervalType, T.CalendarIntervalType, T.SpatialType)):
        return _unsupported(data_type, "toInternal")
    return None


def _from(data_type: T.DataType) -> _Convert | None:
    if isinstance(data_type, T.StructType):
        return _struct_from(data_type)
    if isinstance(data_type, (T.ArrayType, T.MapType)):
        return _nested(data_type, _from)
    if isinstance(data_type, T.DateType):
        return _nullable(lambda days: datetime.date.fromordinal(days + _EPOCH))
    if isinstance(data_type, T.TimestampNTZType):
        return _nullable(_ntz_from)
    if isinstance(data_type, T.TimestampType):
        return _nullable(_timestamp_from)
    if isinstance(data_type, T.TimeType):
        return _nullable(_time_from)
    if isinstance(data_type, T.DayTimeIntervalType):
        return _nullable(lambda micros: datetime.timedelta(microseconds=micros))
    if isinstance(data_type, T.VariantType):
        return _nullable(_variant_from)
    if isinstance(data_type, (T.YearMonthIntervalType, T.CalendarIntervalType, T.SpatialType)):
        return _unsupported(data_type, "fromInternal")
    return None


def _struct_to(schema: T.StructType) -> _Convert:
    names = [field.name for field in schema.fields]
    converts = [_to(field.dataType) for field in schema.fields]
    plain = not any(converts)

    def convert(value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, VariantVal):
            raise PySparkValueError("Rows cannot be of type VariantVal")
        if isinstance(value, dict):
            value = [value.get(name) for name in names]
        elif not isinstance(value, (tuple, list)):
            if not hasattr(value, "__dict__"):
                raise PySparkValueError(
                    errorClass="UNEXPECTED_TUPLE_WITH_STRUCT", messageParameters={"tuple": str(value)}
                )
            value = [value.__dict__.get(name) for name in names]
        if plain:
            return tuple(value)
        # Not strict, as in PySpark: the engine refuses a row of the wrong length.
        return tuple(c(v) if c else v for c, v in zip(converts, value, strict=False))

    return convert


def _struct_from(schema: T.StructType) -> _Convert:
    names = [field.name for field in schema.fields]
    converts = [_from(field.dataType) for field in schema.fields]

    def convert(value: Any) -> Any:
        if value is None or isinstance(value, Row):
            return value
        return _create_row(names, [c(v) if c else v for c, v in zip(converts, value, strict=False)])

    return convert
