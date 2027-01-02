# SPDX-License-Identifier: Apache-2.0
"""The messages of Spark's state protocol (``proto/spark-state/4.2/StateMessage.proto``) as plain classes: what
PySpark's generated ``StateMessage_pb2`` offers the state clients, without a protobuf dependency.

A message is made with its fields as keywords, its fields are attributes, and it has ``SerializeToString`` and
``ParseFromString``. A scalar left at its default is not written, as in proto3; a message field is present once it
is set, or once an attribute of it is (``command.ttl.durationMs = 5``).
"""

from __future__ import annotations

import operator
from typing import Any, ClassVar

INT32, INT64, BOOL, TEXT, BYTES, MESSAGE = "int32", "int64", "bool", "text", "bytes", "message"
_DEFAULTS: dict[str, Any] = {INT32: 0, INT64: 0, BOOL: 0, TEXT: "", BYTES: b""}
#: The bits of each number kind; an enum is an ``int32``.
_BITS = {INT32: 32, INT64: 64}


def _number(name: str, kind: str, value: Any) -> int:
    """``value`` as field ``name`` holds it; one outside the field's type is refused, as protobuf does."""
    if kind == BOOL:
        return int(bool(value))
    number = operator.index(value)
    limit = 1 << (_BITS[kind] - 1)
    if not -limit <= number < limit:
        raise ValueError(f"Value out of range: {number} does not fit field {name!r} ({kind})")
    return number


def _write_varint(out: bytearray, value: int) -> None:
    """A number of at most 64 bits; a negative one in two's complement."""
    value &= (1 << 64) - 1
    while value > 0x7F:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)


def _read_varint(data: bytes, at: int) -> tuple[int, int]:
    value = shift = 0
    while True:
        byte = data[at]
        at += 1
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            return value, at
        shift += 7


class Field:
    """One field of a message: its number, kind, and the class of a message field."""

    def __init__(self, number: int, kind: str, of: type[Message] | None = None, repeated: bool = False) -> None:
        self.number = number
        self.kind = kind
        self.of = of
        self.repeated = repeated


class Message:
    """The base of every message; ``FIELDS`` is its definition."""

    FIELDS: ClassVar[dict[str, Field]] = {}

    def __init__(self, **values: Any) -> None:
        for name, value in values.items():
            if name not in self.FIELDS:
                raise ValueError(f"{type(self).__name__} has no field {name!r}")
            setattr(self, name, list(value) if self.FIELDS[name].repeated else value)

    def __getattr__(self, name: str) -> Any:
        """A field that is not set: its default, and for a message field or a list one that is kept."""
        field = type(self).FIELDS.get(name)
        if field is None:
            raise AttributeError(name)
        if field.repeated:
            value: Any = []
        elif field.of is not None:
            value = field.of()
        else:
            return _DEFAULTS[field.kind]
        self.__dict__[name] = value
        return value

    def SerializeToString(self) -> bytes:
        out = bytearray()
        for name, field in self.FIELDS.items():
            if name not in self.__dict__:
                continue
            value = self.__dict__[name]
            for item in value if field.repeated else (value,):
                if field.kind in (INT32, INT64, BOOL):
                    if number := _number(name, field.kind, item):
                        _write_varint(out, field.number << 3)
                        _write_varint(out, number)
                    continue
                if field.kind == MESSAGE:
                    data = item.SerializeToString()
                elif field.kind == TEXT:
                    data = item.encode("utf-8")
                else:
                    data = bytes(item)
                if data or field.repeated or field.kind == MESSAGE:
                    _write_varint(out, field.number << 3 | 2)
                    _write_varint(out, len(data))
                    out += data
        return bytes(out)

    def ParseFromString(self, data: bytes) -> None:
        self.__dict__.clear()
        by_number = {field.number: (name, field) for name, field in self.FIELDS.items()}
        at = 0
        while at < len(data):
            tag, at = _read_varint(data, at)
            raw: Any
            if tag & 7 == 0:
                raw, at = _read_varint(data, at)
                raw = raw - (1 << 64) if raw >> 63 else raw
            elif tag & 7 == 2:
                size, at = _read_varint(data, at)
                if at + size > len(data):
                    raise ValueError("a state message is cut short")
                raw = bytes(data[at : at + size])
                at += size
            else:
                raise ValueError(f"a state message has a field of wire type {tag & 7}")
            value: Any = raw
            name, field = by_number.get(tag >> 3, (None, None))
            if name is None or field is None:
                continue
            if field.kind == TEXT:
                value = value.decode("utf-8")
            elif field.of is not None:
                message = field.of()
                message.ParseFromString(value)
                value = message
            if field.repeated:
                getattr(self, name).append(value)
            else:
                setattr(self, name, value)


def _message(name: str, **fields: Any) -> type[Message]:
    """A message class from its fields in number order; each is a kind, a message class, or a list of one."""
    made = {}
    for number, (field, kind) in enumerate(fields.items(), 1):
        repeated = isinstance(kind, list)
        kind = kind[0] if repeated else kind
        made[field] = (
            Field(number, kind, None, repeated) if isinstance(kind, str) else Field(number, MESSAGE, kind, repeated)
        )
    return type(name, (Message,), {"FIELDS": made, "__module__": __name__})


# enum HandleState
PRE_INIT, CREATED, INITIALIZED, DATA_PROCESSED, TIMER_PROCESSED, CLOSED = range(6)

Exists = _message("Exists")
Get = _message("Get")
Clear = _message("Clear")
GetProcessingTime = _message("GetProcessingTime")
GetWatermark = _message("GetWatermark")
RemoveImplicitKey = _message("RemoveImplicitKey")
SetImplicitKey = _message("SetImplicitKey", key=BYTES)
SetHandleState = _message("SetHandleState", state=INT32)
TTLConfig = _message("TTLConfig", durationMs=INT64)
RegisterTimer = _message("RegisterTimer", expiryTimestampMs=INT64)
DeleteTimer = _message("DeleteTimer", expiryTimestampMs=INT64)
ListTimers = _message("ListTimers", iteratorId=TEXT)
ValueStateUpdate = _message("ValueStateUpdate", value=BYTES)
ListStateGet = _message("ListStateGet", iteratorId=TEXT)
ListStatePut = _message("ListStatePut", value=[BYTES], fetchWithArrow=BOOL)
AppendValue = _message("AppendValue", value=BYTES)
AppendList = _message("AppendList", value=[BYTES], fetchWithArrow=BOOL)
GetValue = _message("GetValue", userKey=BYTES)
ContainsKey = _message("ContainsKey", userKey=BYTES)
UpdateValue = _message("UpdateValue", userKey=BYTES, value=BYTES)
Iterator = _message("Iterator", iteratorId=TEXT)
Keys = _message("Keys", iteratorId=TEXT)
Values = _message("Values", iteratorId=TEXT)
RemoveKey = _message("RemoveKey", userKey=BYTES)
ParseStringSchema = _message("ParseStringSchema", schema=TEXT)
ExpiryTimerRequest = _message("ExpiryTimerRequest", iteratorId=TEXT, expiryTimestampMs=INT64)
KeyAndValuePair = _message("KeyAndValuePair", key=BYTES, value=BYTES)
TimerInfo = _message("TimerInfo", key=BYTES, timestampMs=INT64)

StateCallCommand = _message("StateCallCommand", stateName=TEXT, schema=TEXT, mapStateValueSchema=TEXT, ttl=TTLConfig)
TimerStateCallCommand = _message("TimerStateCallCommand", register=RegisterTimer, delete=DeleteTimer, list=ListTimers)
ValueStateCall = _message(
    "ValueStateCall", stateName=TEXT, exists=Exists, get=Get, valueStateUpdate=ValueStateUpdate, clear=Clear
)
ListStateCall = _message(
    "ListStateCall",
    stateName=TEXT,
    exists=Exists,
    listStateGet=ListStateGet,
    listStatePut=ListStatePut,
    appendValue=AppendValue,
    appendList=AppendList,
    clear=Clear,
)
MapStateCall = _message(
    "MapStateCall",
    stateName=TEXT,
    exists=Exists,
    getValue=GetValue,
    containsKey=ContainsKey,
    updateValue=UpdateValue,
    iterator=Iterator,
    keys=Keys,
    values=Values,
    removeKey=RemoveKey,
    clear=Clear,
)
StatefulProcessorCall = _message(
    "StatefulProcessorCall",
    setHandleState=SetHandleState,
    getValueState=StateCallCommand,
    getListState=StateCallCommand,
    getMapState=StateCallCommand,
    timerStateCall=TimerStateCallCommand,
    deleteIfExists=StateCallCommand,
)
StateVariableRequest = _message(
    "StateVariableRequest", valueStateCall=ValueStateCall, listStateCall=ListStateCall, mapStateCall=MapStateCall
)
ImplicitGroupingKeyRequest = _message(
    "ImplicitGroupingKeyRequest", setImplicitKey=SetImplicitKey, removeImplicitKey=RemoveImplicitKey
)
TimerValueRequest = _message("TimerValueRequest", getProcessingTimer=GetProcessingTime, getWatermark=GetWatermark)
TimerRequest = _message("TimerRequest", timerValueRequest=TimerValueRequest, expiryTimerRequest=ExpiryTimerRequest)
UtilsRequest = _message("UtilsRequest", parseStringSchema=ParseStringSchema)
StateRequest = _message(
    "StateRequest",
    version=INT32,
    statefulProcessorCall=StatefulProcessorCall,
    stateVariableRequest=StateVariableRequest,
    implicitGroupingKeyRequest=ImplicitGroupingKeyRequest,
    timerRequest=TimerRequest,
    utilsRequest=UtilsRequest,
)

StateResponse = _message("StateResponse", statusCode=INT32, errorMessage=TEXT, value=BYTES)
StateResponseWithLongTypeVal = _message(
    "StateResponseWithLongTypeVal", statusCode=INT32, errorMessage=TEXT, value=INT64
)
StateResponseWithStringTypeVal = _message(
    "StateResponseWithStringTypeVal", statusCode=INT32, errorMessage=TEXT, value=TEXT
)
StateResponseWithListGet = _message(
    "StateResponseWithListGet", statusCode=INT32, errorMessage=TEXT, value=[BYTES], requireNextFetch=BOOL
)
StateResponseWithMapKeysOrValues = _message(
    "StateResponseWithMapKeysOrValues", statusCode=INT32, errorMessage=TEXT, value=[BYTES], requireNextFetch=BOOL
)
StateResponseWithMapIterator = _message(
    "StateResponseWithMapIterator", statusCode=INT32, errorMessage=TEXT, kvPair=[KeyAndValuePair], requireNextFetch=BOOL
)
StateResponseWithTimer = _message(
    "StateResponseWithTimer", statusCode=INT32, errorMessage=TEXT, timer=[TimerInfo], requireNextFetch=BOOL
)
