# SPDX-License-Identifier: Apache-2.0
"""The state messages and the pickled state rows of an embedded session (``krishiv/sql/streaming/_state_*.py``)."""

from __future__ import annotations

import datetime as dt
import importlib
import pickle
import re
import struct
from pathlib import Path
from typing import Any

import pytest

from krishiv.errors import PySparkNotImplementedError, PySparkValueError
from krishiv.sql import Row
from krishiv.sql import types as T
from krishiv.sql.streaming import _state_messages as messages
from krishiv.sql.streaming._state_io import (
    CPickleSerializer,
    StateChannel,
    from_internal,
    read_int,
    to_internal,
    write_int,
)
from krishiv.sql.variant import VariantVal

PROTO = Path(__file__).parents[2] / "proto/spark-state/4.2/StateMessage.proto"


def test_the_messages_are_those_of_the_proto_file() -> None:
    message = ""
    seen = 0
    for line in PROTO.read_text().splitlines():
        if start := re.match(r"\s*message (\w+)", line):
            message = start[1]
            getattr(messages, message)
        elif field := re.match(r"\s*(repeated |optional )?([\w.]+) (\w+) = (\d+);", line):
            if not message:
                continue
            ours = getattr(messages, message).FIELDS[field[3]]
            of = {"bytes": "bytes", "string": "text", "int32": "int", "int64": "int", "uint32": "int", "bool": "int"}
            kind = of.get(field[2], "int" if field[2] == "HandleState" else field[2])
            assert (ours.number, ours.of.__name__ if ours.of else ours.kind) == (int(field[4]), kind), line
            assert ours.repeated == ((field[1] or "").strip() == "repeated"), line
            seen += 1
    assert seen > 80


def test_a_message_is_written_and_read() -> None:
    command = messages.StateCallCommand(stateName="n", schema="a INT")
    command.ttl.durationMs = 300
    call = messages.StatefulProcessorCall(getValueState=command)
    data = messages.StateRequest(statefulProcessorCall=call).SerializeToString()
    assert data == b"\x12\x11\x12\x0f\x0a\x01n\x12\x05a INT\x22\x03\x08\xac\x02"
    read = messages.StateRequest()
    read.ParseFromString(data)
    assert read.statefulProcessorCall.getValueState.ttl.durationMs == 300
    assert read.statefulProcessorCall.getValueState.stateName == "n"


def test_an_empty_message_of_a_oneof_and_empty_list_items_are_written() -> None:
    assert messages.ValueStateCall(exists=messages.Exists()).SerializeToString() == b"\x12\x00"
    assert messages.AppendList(value=[b"", b"x"]).SerializeToString() == b"\x0a\x00\x0a\x01x"
    assert messages.StateResponse(statusCode=0, value=b"").SerializeToString() == b""


def test_negative_numbers_take_ten_bytes() -> None:
    data = messages.RegisterTimer(expiryTimestampMs=-1).SerializeToString()
    assert data == b"\x08" + b"\xff" * 9 + b"\x01"
    read = messages.RegisterTimer()
    read.ParseFromString(data)
    assert read.expiryTimestampMs == -1


def test_a_cut_message_is_refused() -> None:
    with pytest.raises(ValueError, match="cut short"):
        messages.StateResponse().ParseFromString(b"\x1a\x05ab")


def test_the_channel_hands_over_one_request_without_its_frame() -> None:
    asked: list[bytes] = []

    def ask(request: bytes) -> bytes:
        asked.append(request)
        return struct.pack("!i", 2) + b"ok"

    channel = StateChannel(ask)
    for request in (b"first", b""):
        write_int(0, channel)
        write_int(len(request), channel)
        channel.write(request)
        channel.flush()
        assert channel.read(read_int(channel)) == b"ok"
    assert asked == [b"first", b""]
    with pytest.raises(EOFError):
        read_int(channel)


VALUES: list[tuple[T.DataType, Any, Any]] = [
    (T.DateType(), dt.date(1969, 12, 31), -1),
    (T.TimestampType(), dt.datetime(1970, 1, 1, 0, 0, 1, 5), 1_000_005),
    (T.TimestampType(), dt.datetime(1969, 12, 31, 23, 59, 59, 5), -999_995),
    (T.TimestampNTZType(), dt.datetime(1969, 12, 31, 23, 59, 59, 5), -999_995),
    (T.TimeType(), dt.time(1, 2, 3, 4), 3_723_000_004_000),
    (T.DayTimeIntervalType(), dt.timedelta(days=-1, microseconds=1), -86_399_999_999),
    (T.VariantType(), VariantVal(b"\x0c\x01", b"\x01\x00\x00"), {"value": b"\x0c\x01", "metadata": b"\x01\x00\x00"}),
    (T.ArrayType(T.DateType()), [dt.date(1970, 1, 2), None], [1, None]),
    (T.MapType(T.DateType(), T.IntegerType()), {dt.date(1970, 1, 2): 3}, {1: 3}),
    (T.StructType().add("a", "int").add("d", T.DateType()), Row(a=1, d=dt.date(1970, 1, 2)), (1, 1)),
    (T.StringType(), "x", "x"),
]


@pytest.mark.parametrize(("data_type", "value", "internal"), VALUES, ids=lambda v: type(v).__name__)
def test_a_value_is_converted_and_back(data_type: T.DataType, value: Any, internal: Any) -> None:
    assert to_internal(data_type, value) == internal
    back = from_internal(data_type, internal)
    assert (back.value if isinstance(back, VariantVal) else back) == (
        value.value if isinstance(value, VariantVal) else value
    )
    assert to_internal(data_type, None) is None
    assert from_internal(data_type, None) is None


def test_an_aware_timestamp_is_its_instant() -> None:
    zone = dt.timezone(dt.timedelta(hours=2))
    assert to_internal(T.TimestampType(), dt.datetime(1970, 1, 1, 2, tzinfo=zone)) == 0


def test_a_struct_takes_dicts_lists_and_objects() -> None:
    schema = T.StructType().add("a", "int").add("b", "string")

    class Point:
        def __init__(self) -> None:
            self.a, self.b = 1, "x"

    for value in ({"b": "x", "a": 1}, [1, "x"], (1, "x"), Row(a=1, b="x"), Point()):
        assert to_internal(schema, value) == (1, "x")
        assert type(to_internal(schema, value)) is tuple
    with pytest.raises(PySparkValueError, match="UNEXPECTED_TUPLE_WITH_STRUCT"):
        to_internal(schema, 5)


def test_year_month_intervals_are_not_implemented() -> None:
    with pytest.raises(PySparkNotImplementedError, match=r"YearMonthIntervalType\.toInternal"):
        to_internal(T.YearMonthIntervalType(), 1)


def test_a_row_the_engine_wrote_is_a_krishiv_row() -> None:
    schema = T.StructType().add("a", "int").add("d", T.DateType())
    text = schema.json().encode()
    parse = b"cpyspark.sql.types\n_parse_datatype_json_string\nX" + struct.pack("<I", len(text)) + text + b"\x85R"
    data = b"\x80\x02cpyspark.sql.types\n_create_row_inbound_converter\n" + parse + b"\x85RK\x01K\x02\x86R."
    row = CPickleSerializer().loads(data)
    assert row == Row(a=1, d=dt.date(1970, 1, 3))
    assert isinstance(row, Row)
    assert row.d == dt.date(1970, 1, 3)


def test_pickled_rows_carry_no_class_of_this_package() -> None:
    schema = T.StructType().add("a", "int")
    data = CPickleSerializer().dumps(to_internal(schema, Row(a=1)))
    assert b"krishiv" not in data
    assert pickle.loads(data) == (1,)


def test_the_vendored_modules_name_no_pyspark_module() -> None:
    for name in (
        "state",
        "stateful_processor",
        "stateful_processor_api_client",
        "stateful_processor_util",
        "value_state_client",
        "list_state_client",
        "map_state_client",
    ):
        module = importlib.import_module(f"krishiv.sql.streaming.{name}")
        assert module.__file__ is not None
        assert not re.search(r"(from|import) pyspark", Path(module.__file__).read_text()), name
