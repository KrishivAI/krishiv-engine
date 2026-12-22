# SPDX-License-Identifier: Apache-2.0
"""Arrow results as Python values, and the text of ``DataFrame.show``.

pyarrow is imported lazily: the package works without it, and the actions that need it say so.
"""

from __future__ import annotations

import html
import importlib
import math
import re
import struct
import unicodedata
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta, timezone, tzinfo
from decimal import Decimal
from typing import Any

from krishiv._udf._localtime import _local_naive, _naive_to_utc  # noqa: F401  (shared with the UDF worker package)
from krishiv.sql.row import Row, _create_row
from krishiv.sql.types import (
    ArrayType,
    CalendarIntervalType,
    DataType,
    Geography,
    GeographyType,
    Geometry,
    MapType,
    SpatialType,
    StructType,
    YearMonthIntervalType,
)


def require_pyarrow(action: str) -> Any:
    """The ``pyarrow`` module, or an ``ImportError`` saying what to install for ``action``."""
    try:
        import pyarrow
    except ImportError as e:
        raise ImportError(f"{action} needs pyarrow; install it with `pip install 'krishiv[pyarrow]'`") from e
    return pyarrow


def _leaves(t: DataType) -> Iterator[DataType]:
    """The leaf types of ``t``, depth first."""
    if isinstance(t, ArrayType):
        yield from _leaves(t.elementType)
    elif isinstance(t, MapType):
        yield from _leaves(t.keyType)
        yield from _leaves(t.valueType)
    elif isinstance(t, StructType):
        for f in t.fields:
            yield from _leaves(f.dataType)
    else:
        yield t


def not_collectable(t: DataType) -> DataType | None:
    """The first year-month or calendar interval in ``t``, which PySpark's Connect client won't bring back."""
    return next((x for x in _leaves(t) if isinstance(x, YearMonthIntervalType | CalendarIntervalType)), None)


def not_collectable_arrow(arrow_type: Any) -> str | None:
    """The name of the first year-month or calendar interval in an Arrow type."""
    import pyarrow as pa

    if pa.types.is_struct(arrow_type):
        children = [arrow_type.field(i).type for i in range(arrow_type.num_fields)]
    elif pa.types.is_map(arrow_type):
        children = [arrow_type.key_type, arrow_type.item_type]
    elif pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type) or pa.types.is_fixed_size_list(arrow_type):
        children = [arrow_type.value_type]
    else:
        name = str(arrow_type)
        return name if name in ("month_interval", "month_day_nano_interval") else None
    return next((n for n in map(not_collectable_arrow, children) if n is not None), None)


_HOLDS_INTERVAL = re.compile(r"\binterval\b(?!:)")


def holds_interval(simple_type: str) -> bool:
    """Whether a ``simpleString`` type is or holds an interval of any family (a field may be named ``interval``)."""
    return _HOLDS_INTERVAL.search(simple_type) is not None


def _plain_type(t: Any, pa: Any) -> Any:
    """``t`` with ``string_view`` as ``string`` and ``binary_view`` as ``binary``, at any depth. List views and
    dictionary values are not walked: the engine hands out neither."""

    def plain(f: Any) -> Any:
        return f.with_type(_plain_type(f.type, pa))

    if t == pa.string_view():
        return pa.string()
    if t == pa.binary_view():
        return pa.binary()
    if pa.types.is_struct(t):
        return pa.struct([plain(f) for f in t])
    if pa.types.is_map(t):
        return pa.map_(plain(t.key_field), plain(t.item_field), keys_sorted=t.keys_sorted)
    if pa.types.is_list(t):
        return pa.list_(plain(t.value_field))
    if pa.types.is_large_list(t):
        return pa.large_list(plain(t.value_field))
    if pa.types.is_fixed_size_list(t):
        return pa.list_(plain(t.value_field), t.list_size)
    return t


def without_views(table: Any) -> Any:
    """``table`` with no Arrow view types: Spark hands out ``string`` and ``binary``, while the engine may
    hold either as a view."""
    pa = require_pyarrow("toArrow")
    schema = pa.schema([f.with_type(_plain_type(f.type, pa)) for f in table.schema], metadata=table.schema.metadata)
    if schema.equals(table.schema):
        return table
    columns = []
    for column, field in zip(table.columns, schema, strict=True):
        try:
            columns.append(column.cast(field.type))
        except pa.ArrowNotImplementedError:
            # pyarrow before 18 has no cast from the view types (no CI job runs such a pyarrow).
            chunks = [pa.array(c.to_pylist(), field.type) for c in column.chunks]
            columns.append(pa.chunked_array(chunks, type=field.type))
    return pa.table(columns, schema=schema)


def rows_of(table: Any, schema: Callable[[], StructType] | None = None) -> list[Row]:
    """The rows of a pyarrow ``Table`` as ``Row``s, with Spark's Python types (structs as ``Row``, maps as ``dict``)."""
    names = list(table.schema.names)
    columns = [_column_values(table.column(i)) for i in range(table.num_columns)]
    for i, data_type in spatial_columns(table, schema):
        columns[i] = [spatial_value(v, data_type) for v in columns[i]]
    if not names:
        # No columns: one empty named Row per row, which prints as `Row()`, as PySpark's.
        return [_create_row([], []) for _ in range(table.num_rows)]
    # One field list for every row (as PySpark does) and `tuple.__new__` directly: this loop runs once per
    # result row, so a per-row copy and a call to `_create_row` were most of a `collect()`'s time (PY-071).
    new = tuple.__new__
    rows = [new(Row, values) for values in zip(*columns, strict=True)]
    for row in rows:
        row.__fields__ = names
    return rows


def _may_hold_spatial(arrow_type: Any) -> bool:
    """Whether ``arrow_type`` holds the shape of the engine's geometry carrier, a struct of ``srid``
    and ``wkb`` (which a user's struct can have too: only the result schema tells them apart)."""
    import pyarrow as pa

    t = arrow_type
    if pa.types.is_struct(t):
        fields = [t.field(i) for i in range(t.num_fields)]
        return [f.name for f in fields] == ["srid", "wkb"] or any(_may_hold_spatial(f.type) for f in fields)
    if pa.types.is_map(t):
        return _may_hold_spatial(t.item_type)
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        return _may_hold_spatial(t.value_type)
    return False


def _holds_spatial(data_type: DataType) -> bool:
    if isinstance(data_type, SpatialType):
        return True
    if isinstance(data_type, StructType):
        return any(_holds_spatial(f.dataType) for f in data_type.fields)
    if isinstance(data_type, MapType):
        return _holds_spatial(data_type.valueType)
    return isinstance(data_type, ArrayType) and _holds_spatial(data_type.elementType)


def spatial_columns(table: Any, schema: Callable[[], StructType] | None) -> list[tuple[int, DataType]]:
    """The positions and types of the columns that hold geometry or geography values. ``schema`` is
    only asked for when a column's Arrow type can hold one."""
    if schema is None or not any(_may_hold_spatial(f.type) for f in table.schema):
        return []
    return [(i, f.dataType) for i, f in enumerate(schema().fields) if _holds_spatial(f.dataType)]


def spatial_value(value: Any, data_type: DataType) -> Any:
    """``value`` with each geometry or geography carrier inside it as a ``Geometry``/``Geography``."""
    if value is None or not _holds_spatial(data_type):
        return value
    if isinstance(data_type, SpatialType):
        names = value.__fields__ if isinstance(value, Row) else value
        if not isinstance(value, (Row, dict)) or "wkb" not in names or "srid" not in names:
            return value  # not the engine's carrier: the schema read after the run describes other data
        cls = Geography if isinstance(data_type, GeographyType) else Geometry
        return cls(bytes(value["wkb"]), value["srid"])
    if isinstance(data_type, ArrayType):
        return [spatial_value(v, data_type.elementType) for v in value]
    if isinstance(data_type, MapType):
        entries = value.items() if isinstance(value, dict) else value
        pairs = [(k, spatial_value(v, data_type.valueType)) for k, v in entries]
        try:
            return dict(pairs)
        except TypeError:  # a struct or array key from ``to_pylist``: kept as pairs, which ``cell`` prints
            return pairs
    types = [f.dataType for f in data_type.fields]  # type: ignore[attr-defined]  # ty: ignore[unresolved-attribute]  # only a struct is left
    if isinstance(value, Row):
        return _create_row(value.__fields__, [spatial_value(v, t) for v, t in zip(value, types, strict=True)])
    return {k: spatial_value(v, t) for (k, v), t in zip(value.items(), types, strict=True)}


def to_pandas(table: Any, schema: Callable[[], StructType]) -> Any:
    """``table`` as a ``pandas.DataFrame``, geometry and geography values as Spark's classes."""
    frame = table.to_pandas()
    if spatial := spatial_columns(table, schema):
        pd = importlib.import_module("pandas")  # the caller checked it is installed

        for i, data_type in spatial:
            values = [spatial_value(v, data_type) for v in table.column(i).to_pylist()]
            frame.isetitem(i, pd.Series(values, index=frame.index, dtype=object))
    return frame


def _column_values(column: Any) -> list[Any]:
    if _has_duplicate_struct_fields(column.type):
        # ``to_pylist`` raises on a struct with duplicate field names: walk the arrays by position instead.
        return _by_position(column.combine_chunks() if hasattr(column, "combine_chunks") else column, column.type)
    values: list[Any] = column.to_pylist()
    if _is_plain(column.type):
        return values
    return [_value(v, column.type) for v in values]


def _is_plain(arrow_type: Any) -> bool:
    """True when ``to_pylist`` already gives PySpark's Python value for this type (no zone change,
    no nested ``Row``, ``dict`` or variant)."""
    import pyarrow as pa

    t = arrow_type
    if pa.types.is_timestamp(t):
        return t.tz is None
    return not (
        pa.types.is_struct(t)
        or pa.types.is_map(t)
        or pa.types.is_list(t)
        or pa.types.is_large_list(t)
        or pa.types.is_fixed_size_list(t)
    )


def _has_duplicate_struct_fields(arrow_type: Any) -> bool:
    import pyarrow as pa

    if pa.types.is_struct(arrow_type):
        names = [arrow_type.field(i).name for i in range(arrow_type.num_fields)]
        return len(set(names)) != len(names) or any(
            _has_duplicate_struct_fields(arrow_type.field(i).type) for i in range(arrow_type.num_fields)
        )
    if pa.types.is_map(arrow_type):
        return _has_duplicate_struct_fields(arrow_type.key_type) or _has_duplicate_struct_fields(arrow_type.item_type)
    if pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type) or pa.types.is_fixed_size_list(arrow_type):
        return _has_duplicate_struct_fields(arrow_type.value_type)
    return False


def _by_position(array: Any, arrow_type: Any) -> list[Any]:
    """``array`` as PySpark Python values, struct fields read by position (so duplicate names survive)."""
    import pyarrow as pa

    if not _has_duplicate_struct_fields(arrow_type):
        return [_value(v, arrow_type) for v in array.to_pylist()]
    if pa.types.is_struct(arrow_type):
        fields = [arrow_type.field(i) for i in range(arrow_type.num_fields)]
        children = [_by_position(array.field(i), f.type) for i, f in enumerate(fields)]
        names = [f.name for f in fields]
        valid = array.is_valid().to_pylist()
        return [_create_row(names, [c[j] for c in children]) if ok else None for j, ok in enumerate(valid)]
    if pa.types.is_map(arrow_type):
        out: list[Any] = []
        for scalar in array:
            if not scalar.is_valid:
                out.append(None)
                continue
            entries = scalar.values
            keys = _by_position(entries.field(0), arrow_type.key_type)
            vals = _by_position(entries.field(1), arrow_type.item_type)
            out.append(dict(zip(keys, vals, strict=True)))
        return out
    return [None if not scalar.is_valid else _by_position(scalar.values, arrow_type.value_type) for scalar in array]


def _value(value: Any, arrow_type: Any) -> Any:
    """``value`` (as pyarrow's ``to_pylist`` gives it) as PySpark gives it."""
    if value is None:
        return None
    import pyarrow as pa

    if pa.types.is_timestamp(arrow_type) and arrow_type.tz is not None:
        # An instant: PySpark returns it as a naive datetime in the client's local time zone.
        return _local_naive(value)
    from krishiv.sql.variant import VariantVal, is_variant_struct

    if is_variant_struct(arrow_type):
        return VariantVal(bytes(value["value"]), bytes(value["metadata"]))
    if pa.types.is_struct(arrow_type):
        fields = [arrow_type.field(i) for i in range(arrow_type.num_fields)]
        return _create_row([f.name for f in fields], [_value(value[f.name], f.type) for f in fields])
    if pa.types.is_map(arrow_type):
        return {_value(k, arrow_type.key_type): _value(v, arrow_type.item_type) for k, v in value}
    if pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type) or pa.types.is_fixed_size_list(arrow_type):
        return [_value(v, arrow_type.value_type) for v in value]
    return value


# -- show ---------------------------------------------------------------------------------------


_OFFSET = re.compile(r"(?:UTC|GMT|UT)?([+-])(\d{1,2})(?::?(\d{2}))?(?::?(\d{2}))?")


def session_zone(name: str) -> tzinfo:
    """The time zone named by ``spark.sql.session.timeZone``: a region ID, ``Z``/``UTC``/``GMT``/``UT``, or an
    offset (``+h``, ``+hh:mm``, ``+hhmmss``, optionally prefixed ``UTC``, ``GMT`` or ``UT``), as Java's ``ZoneId``."""
    if name in ("Z", "UTC", "GMT", "UT"):
        return UTC
    match = _OFFSET.fullmatch(name)
    if match:
        sign, hours, minutes, seconds = match.groups()
        offset = timedelta(hours=int(hours), minutes=int(minutes or 0), seconds=int(seconds or 0))
        return timezone(-offset if sign == "-" else offset)
    from zoneinfo import ZoneInfo

    return ZoneInfo(name)


def cell(value: Any, arrow_type: Any, zone: tzinfo = UTC) -> str:
    """One value (as pyarrow's ``to_pylist`` gives it, of ``arrow_type``) as ``Dataset.show`` prints it;
    instants (timestamps with a time zone) in ``zone``, the session time zone."""
    if value is None:
        return "NULL"
    import pyarrow as pa

    from krishiv.sql.variant import _json, _Metadata, is_variant_struct

    if isinstance(value, Geometry | Geography):
        return _java_object_string(value)
    if is_variant_struct(arrow_type):
        out: list[str] = []
        _json(bytes(value["value"]), _Metadata(bytes(value["metadata"])), 0, zone, out)
        return "".join(out)
    if pa.types.is_struct(arrow_type):
        fields = [arrow_type.field(i) for i in range(arrow_type.num_fields)]
        return "{" + ", ".join(cell(value[f.name], f.type, zone) for f in fields) + "}"
    if pa.types.is_map(arrow_type):
        items = value.items() if isinstance(value, dict) else value  # a dict once spatial values are converted
        pairs = (f"{cell(k, arrow_type.key_type, zone)} -> {cell(v, arrow_type.item_type, zone)}" for k, v in items)
        return "{" + ", ".join(pairs) + "}"
    if pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type) or pa.types.is_fixed_size_list(arrow_type):
        return "[" + ", ".join(cell(v, arrow_type.value_type, zone) for v in value) + "]"
    if pa.types.is_timestamp(arrow_type) and arrow_type.tz is not None:
        value = value.astimezone(zone)
    if pa.types.is_float32(arrow_type):
        return _java_double(value, single=True)
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return _java_double(value)
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        text = value.strftime("%Y-%m-%d %H:%M:%S")
        return text + f".{value.microsecond:06d}".rstrip("0") if value.microsecond else text
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bytes | bytearray):
        return "[" + " ".join(f"{b:02X}" for b in value) + "]"
    if isinstance(value, timedelta):
        return _day_time_cell(value)
    return str(value)


def _day_time_cell(value: timedelta) -> str:
    """A day-time interval as ``Dataset.show`` prints it, in its default fields (Arrow carries no others)."""
    micros = abs(value // timedelta(microseconds=1))
    sign = "-" if value < timedelta(0) else ""
    seconds, micros = divmod(micros, 1_000_000)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    days, hours = divmod(hours, 24)
    fraction = f".{micros:06d}".rstrip("0") if micros else ""
    return f"INTERVAL '{sign}{days} {hours:02d}:{minutes:02d}:{seconds:02d}{fraction}' DAY TO SECOND"


def _shortest_single(value: float) -> str:
    """The shortest decimal text that reads back as the same 32-bit float (Java's ``Float.toString`` digits)."""
    for digits in range(1, 10):
        text = f"{value:.{digits - 1}e}"
        if struct.unpack("f", struct.pack("f", float(text)))[0] == value:
            return text
    return f"{value:.8e}"


def _java_double(value: float, single: bool = False) -> str:
    """``java.lang.Double.toString``: plain for 1e-3 <= |v| < 1e7, else ``d.dddE±n``."""
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    if value == 0:
        return "-0.0" if math.copysign(1.0, value) < 0 else "0.0"
    if 1e-3 <= abs(value) < 1e7:
        plain = format(Decimal(_shortest_single(value) if single else repr(value)), "f")
        return plain if "." in plain else plain + ".0"
    text = _shortest_single(abs(value)) if single else repr(abs(value))
    _, digits, exp = Decimal(text).as_tuple()
    digits_text = "".join(map(str, digits)).rstrip("0") or "0"
    power = len(digits) + int(exp) - 1
    return f"{'-' if value < 0 else ''}{digits_text[0]}.{digits_text[1:] or '0'}E{power}"


def _width(text: str) -> int:
    """Display width: East Asian wide and fullwidth characters take two columns, as in Spark."""
    return sum(2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in text)


def _pad(text: str, width: int, right_align: bool) -> str:
    fill = " " * (width - _width(text))
    return fill + text if right_align else text + fill


def _truncate(text: str, limit: int) -> str:
    if limit <= 0 or len(text) <= limit:
        return text
    return text[:limit] if limit < 4 else text[: limit - 3] + "..."


def _java_object_string(value: Geometry | Geography) -> str:
    """What Spark's ``show`` prints for a geometry or geography value: the Java object string of the stored
    value, whose hash code is the SQL ``hash`` of its bytes (the SRID, little-endian, then the WKB):
    Murmur3 x86_32 with seed 42, each byte after the last whole word mixed on its own, sign-extended."""
    data = struct.pack("<i", value.srid) + value.wkb
    whole = len(data) - len(data) % 4
    words = [word for (word,) in struct.iter_unpack("<I", data[:whole])]
    words += [byte | 0xFFFFFF00 if byte > 127 else byte for byte in data[whole:]]
    h = 42
    for word in words:
        k = _rotate(word * 0xCC9E2D51 & 0xFFFFFFFF, 15) * 0x1B873593 & 0xFFFFFFFF
        h = (_rotate(h ^ k, 13) * 5 + 0xE6546B64) & 0xFFFFFFFF
    h ^= len(data)
    h = (h ^ h >> 16) * 0x85EBCA6B & 0xFFFFFFFF
    h = (h ^ h >> 13) * 0xC2B2AE35 & 0xFFFFFFFF
    return f"org.apache.spark.unsafe.types.BinaryView@{h ^ h >> 16:x}"


def _rotate(word: int, bits: int) -> int:
    return (word << bits | word >> (32 - bits)) & 0xFFFFFFFF


def table_cells(table: Any, zone: tzinfo = UTC, schema: Callable[[], StructType] | None = None) -> list[list[str]]:
    """The cells of a pyarrow ``Table``, as ``show`` prints them, one list per row. ``schema`` gives the
    result types, which alone tell a geometry or geography column from a struct."""
    values = [col.to_pylist() for col in table.columns]
    for i, data_type in spatial_columns(table, schema):
        values[i] = [spatial_value(v, data_type) for v in values[i]]
    columns = [[cell(v, col.type, zone) for v in vals] for vals, col in zip(values, table.columns, strict=True)]
    if not columns:
        return [[] for _ in range(table.num_rows)]
    return [list(row) for row in zip(*columns, strict=True)]


def show_string(names: list[str], rows: list[list[str]], n: int, truncate: bool | int, vertical: bool) -> str:
    """``Dataset.showString`` (``rows`` holds up to ``n + 1`` rows of cell text): a complete result ends in a
    newline, so ``print`` adds an empty line after it; the ``(0 rows)`` and ``only showing`` lines do not."""
    limit = 20 if truncate is True else 0 if truncate is False else int(truncate)
    shown = rows[:n]
    body = [[_truncate(v, limit) for v in row] for row in shown]
    lines: list[str] = []
    if vertical:
        name_width = max([3] + [_width(c) for c in names])
        value_width = max([3] + [_width(v) for row in body for v in row])
        for i, row in enumerate(body):
            lines.append(f"-RECORD {i}".ljust(name_width + value_width + 5, "-"))
            lines.extend(
                f" {_pad(c, name_width, False)} | {_pad(v, value_width, False)} "
                for c, v in zip(names, row, strict=True)
            )
    else:
        header = list(names)  # Spark truncates cells, never the header
        widths = [max([3, _width(h)] + [_width(r[i]) for r in body]) for i, h in enumerate(header)]
        rule = "+" + "+".join("-" * w for w in widths) + "+"
        right = limit > 0

        def line(items: list[str]) -> str:
            return "|" + "|".join(_pad(t, w, right) for t, w in zip(items, widths, strict=True)) + "|"

        lines = [rule, line(header), rule, *[line(r) for r in body], rule]
    if vertical and not body:
        return "(0 rows)"
    if len(rows) > n:
        return "\n".join([*lines, f"only showing top {n} row{'s' if n != 1 else ''}"])
    return "\n".join(lines) + "\n"


def repr_html_string(columns: list[tuple[str, str]], rows: list[list[str]]) -> str:
    """The HTML table ``DataFrame._repr_html_`` returns: one header row of column names, one of
    their types, then one row per preview row. Everything is HTML-escaped, so values cannot
    break the table (``rows`` holds the display text of each cell, as :func:`table_cells` gives)."""
    head = "".join(f"<th>{html.escape(name)}</th>" for name, _ in columns)
    types = "".join(f"<th>{html.escape(type_)}</th>" for _, type_ in columns)
    body = "".join("<tr>" + "".join(f"<td>{html.escape(value)}</td>" for value in row) + "</tr>" for row in rows)
    return (
        '<table border="1" class="dataframe">'
        f"<thead><tr>{head}</tr><tr>{types}</tr></thead>"
        f"<tbody>{body}</tbody>"
        "</table>"
    )


def _arrow_zone_name(zone: tzinfo) -> str:
    """``zone`` as a time zone name Arrow accepts: a region ID or a ``+hh:mm`` offset."""
    key = getattr(zone, "key", None)
    if isinstance(key, str):
        return key
    offset = zone.utcoffset(None)
    if offset is None or offset == timedelta(0):
        return "UTC"
    minutes = int(offset.total_seconds() // 60)
    sign = "-" if minutes < 0 else "+"
    return f"{sign}{abs(minutes) // 60:02d}:{abs(minutes) % 60:02d}"


def session_local(table: Any, zone: tzinfo) -> Any:
    """``table`` with its instants (timestamps with a time zone) as the wall-clock time of ``zone``, without a time
    zone: what Spark's ``toPandas`` returns. Timestamps without a time zone are unchanged."""
    import pyarrow as pa
    import pyarrow.compute as pc

    name = _arrow_zone_name(zone)
    columns = []
    for column in table.columns:
        if pa.types.is_timestamp(column.type) and column.type.tz is not None:
            column = pc.call_function("local_timestamp", [column.cast(pa.timestamp(column.type.unit, name))])
        columns.append(column)
    return pa.table(columns, names=table.schema.names)
