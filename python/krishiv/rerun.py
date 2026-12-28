# SPDX-License-Identifier: Apache-2.0
"""Write a result to a `Rerun <https://rerun.io>`_ recording (``.rrd``), to look at robot data in the viewer.

Needs ``pip install 'krishiv[rerun]'``. ``rerun-sdk`` has no build for free-threaded CPython.
"""

from __future__ import annotations

import importlib
import os
from typing import Any

__all__ = ["to_rrd"]

_QUATERNION = ["w", "x", "y", "z"]
_POINT = ["x", "y", "z"]


def _require(module: str, package: str) -> Any:
    try:
        return importlib.import_module(module)
    except ImportError as error:
        raise ImportError(f"to_rrd needs {package}; install it with: pip install 'krishiv[rerun]'") from error


def to_rrd(
    data: Any,
    path: str | os.PathLike[str],
    *,
    time: str | None = None,
    entity: str = "",
    by: str | None = None,
    application_id: str = "krishiv",
) -> int:
    """Write ``data`` to the Rerun recording ``path`` and return the number of rows written.

    ``data`` is anything with ``__arrow_c_stream__``: a Krishiv DataFrame, or a pyarrow ``Table`` or
    ``RecordBatchReader``. It is read one batch at a time.

    ``time`` names the column of each row's time: a timestamp, or an integer of nanoseconds since the epoch.
    It defaults to ``log_time`` if there is such a column, and otherwise rows are numbered on a ``row``
    timeline.

    ``by`` names a string column whose value is each row's entity path. It defaults to ``topic`` if there is
    such a column. ``entity`` is put in front of every path.

    Each other column is logged at ``<entity>/<column>``, by its type: numbers and booleans as ``Scalars``,
    strings as ``TextLog``, a struct of ``x, y, z`` as ``Points3D``, a struct of ``position`` and
    ``orientation`` as ``Transform3D``, a struct of ``format`` and ``data`` as ``EncodedImage``, a struct of
    ``latitude`` and ``longitude`` as ``GeoPoints``. The other fields of a struct are logged below it in the
    same way, and any other type as ``AnyValues``. A null is not logged.
    """
    rr = _require("rerun", "rerun-sdk")
    pa = _require("pyarrow", "pyarrow")
    reader = pa.RecordBatchReader.from_stream(data)
    names = reader.schema.names
    repeated = sorted({n for n in names if names.count(n) > 1})
    if repeated:
        raise ValueError(f"to_rrd needs distinct column names; repeated: {', '.join(repeated)}")
    time = time if time is not None else ("log_time" if "log_time" in names else None)
    by = by if by is not None else ("topic" if "topic" in names else None)
    for argument, column in (("time", time), ("by", by)):
        if column is not None and column not in names:
            raise ValueError(f"to_rrd: {argument} names no column {column!r}; the columns are {', '.join(names)}")

    writer = _Writer(rr, pa, _parts(entity))
    recording = rr.RecordingStream(application_id)
    recording.save(os.fspath(path))
    rows = 0
    try:
        for batch in reader:
            times = writer.times(batch, time, rows)
            rows += batch.num_rows
            columns = [(n, _plain(pa, batch.column(i))) for i, n in enumerate(names) if n not in (time, by)]
            for parts, mask in writer.split(batch, by):
                for name, column in columns:
                    values = column if mask is None else column.filter(mask)
                    stamps = times[1] if mask is None else times[1][mask.to_numpy(zero_copy_only=False)]
                    writer.log(recording, [*parts, name], (times[0], stamps), values)
        recording.flush()
    finally:
        recording.disconnect()
    return rows


def _parts(path: str) -> list[str]:
    return [part for part in path.split("/") if part]


def _plain(pa: Any, array: Any) -> Any:
    """``array`` without a view or dictionary encoding, which the engine may use and Rerun does not."""
    kind = str(array.type)
    if kind == "string_view":
        return array.cast(pa.string())
    if kind == "binary_view":
        return array.cast(pa.binary())
    if pa.types.is_dictionary(array.type):
        return _plain(pa, array.dictionary_decode())
    return array


def _is_number(pa: Any, kind: Any) -> bool:
    types = pa.types
    return bool(types.is_integer(kind) or types.is_floating(kind) or types.is_decimal(kind))


class _Writer:
    """Logs Arrow arrays to a recording; one per :func:`to_rrd` call."""

    def __init__(self, rr: Any, pa: Any, base: list[str]) -> None:
        self.rr = rr
        self.pa = pa
        self.base = base
        self.compute = _require("pyarrow.compute", "pyarrow")
        self.numpy = _require("numpy", "numpy")

    def times(self, batch: Any, column: str | None, first_row: int) -> tuple[str, Any]:
        """The timeline's name and its value for each row of ``batch``."""
        if column is None:
            return "row", self.numpy.arange(first_row, first_row + batch.num_rows)
        pa = self.pa
        array = batch.column(batch.schema.get_field_index(column))
        if array.null_count:
            raise ValueError(f"to_rrd: the time column {column!r} has a null")
        if pa.types.is_timestamp(array.type):
            array = array.cast(pa.timestamp("ns", array.type.tz))
        elif not pa.types.is_integer(array.type):
            raise TypeError(f"to_rrd: the time column {column!r} is {array.type}, not a timestamp or an integer")
        nanos = array.cast(pa.int64()).to_numpy(zero_copy_only=False)
        return column, nanos.astype("datetime64[ns]")

    def split(self, batch: Any, column: str | None) -> list[tuple[list[str], Any]]:
        """The entity path and row mask (``None``: every row) of each group of rows."""
        if column is None:
            return [(self.base, None)]
        keys = _plain(self.pa, batch.column(batch.schema.get_field_index(column)))
        if not (self.pa.types.is_string(keys.type) or self.pa.types.is_large_string(keys.type)):
            raise TypeError(f"to_rrd: the by column {column!r} is {keys.type}, not a string")
        groups = []
        for key in self.compute.unique(keys):
            mask = self.compute.fill_null(self.compute.equal(keys, key), False) if key.is_valid else keys.is_null()
            groups.append((self.base + _parts(key.as_py() or ""), mask))
        return groups

    def log(self, recording: Any, parts: list[str], times: tuple[str, Any], values: Any) -> None:
        """Log ``values`` at the entity ``parts``, leaving out the nulls."""
        if values.null_count:
            mask = values.is_valid()
            times = (times[0], times[1][mask.to_numpy(zero_copy_only=False)])
            values = values.filter(mask)
        if not len(values):
            return
        if self.pa.types.is_struct(values.type):
            self.struct(recording, parts, times, values)
            return
        rr, pa = self.rr, self.pa
        kind = values.type
        if _is_number(pa, kind) or pa.types.is_boolean(kind):
            floats = values.cast(pa.float64(), safe=False).to_numpy(zero_copy_only=False)
            self.send(recording, parts, times, rr.Scalars.columns(scalars=floats))
        elif pa.types.is_string(kind) or pa.types.is_large_string(kind):
            self.send(recording, parts, times, rr.TextLog.columns(text=values.to_pylist()))
        else:
            self.send(recording, parts, times, rr.AnyValues.columns(value=values))

    def struct(self, recording: Any, parts: list[str], times: tuple[str, Any], values: Any) -> None:
        """Log a struct with no null row: the shapes Rerun can draw, then its other fields."""
        names = [field.name for field in values.type]
        # `flatten` carries the struct's validity into the children, which `field` does not.
        children = {name: _plain(self.pa, child) for name, child in zip(names, values.flatten(), strict=True)}
        used = self.shape(recording, parts, times, children)
        for name, child in children.items():
            if name not in used:
                self.log(recording, [*parts, name], times, child)

    def shape(self, recording: Any, parts: list[str], times: tuple[str, Any], children: dict[str, Any]) -> set[str]:
        """Log the Rerun archetype that ``children`` describe, if any, and return the fields it used."""
        rr, pa = self.rr, self.pa
        if sorted(children) == _POINT:
            points = self.vectors(children, _POINT)
            if points is None:
                return set()
            self.send(recording, parts, _where(times, points[1]), rr.Points3D.columns(positions=points[0]))
            return set(_POINT)
        if "position" in children and "orientation" in children:
            position = self.vectors(self.members(children["position"]), _POINT)
            orientation = self.vectors(self.members(children["orientation"]), [*_QUATERNION[1:], "w"])
            if position is None or orientation is None:
                return set()
            valid = position[2] & orientation[2]
            columns = rr.Transform3D.columns(translation=position[3][valid], quaternion=orientation[3][valid])
            self.send(recording, parts, _where(times, valid), columns)
            return {"position", "orientation"}
        data, image_format = children.get("data"), children.get("format")
        if data is not None and image_format is not None and pa.types.is_binary(data.type):
            if not pa.types.is_string(image_format.type):
                return set()
            valid = self.all_valid(data, image_format)
            blobs = data.filter(pa.array(valid)).to_pylist()
            media = [_media_type(f) for f in image_format.filter(pa.array(valid)).to_pylist()]
            if blobs:
                columns = rr.EncodedImage.columns(blob=blobs, media_type=media)
                self.send(recording, parts, _where(times, valid), columns)
            return {"data", "format"}
        if "latitude" in children and "longitude" in children:
            position = self.vectors(children, ["latitude", "longitude"])
            if position is None:
                return set()
            self.send(recording, parts, _where(times, position[1]), rr.GeoPoints.columns(positions=position[0]))
            return {"latitude", "longitude"}
        return set()

    def members(self, array: Any) -> dict[str, Any]:
        if not self.pa.types.is_struct(array.type):
            return {}
        return {field.name: child for field, child in zip(array.type, array.flatten(), strict=True)}

    def all_valid(self, *arrays: Any) -> Any:
        valid = self.numpy.ones(len(arrays[0]), dtype=bool)
        for array in arrays:
            valid &= array.is_valid().to_numpy(zero_copy_only=False)
        return valid

    def vectors(self, children: dict[str, Any], names: list[str]) -> Any:
        """The numeric fields ``names`` as ``(rows without a null, mask, mask, every row)``; ``None`` if
        ``children`` lack one of them."""
        if any(n not in children or not _is_number(self.pa, children[n].type) for n in names):
            return None
        arrays = [children[n] for n in names]
        valid = self.all_valid(*arrays)
        every = self.numpy.column_stack(
            [a.cast(self.pa.float64(), safe=False).to_numpy(zero_copy_only=False) for a in arrays]
        )
        return every[valid], valid, valid, every

    def send(self, recording: Any, parts: list[str], times: tuple[str, Any], columns: Any) -> None:
        name, stamps = times
        if not len(stamps):
            return
        index = (
            self.rr.TimeColumn(name, sequence=stamps)
            if stamps.dtype.kind == "i"
            else self.rr.TimeColumn(name, timestamp=stamps)
        )
        recording.send_columns(self.rr.new_entity_path(parts), [index], columns, strict=True)


def _where(times: tuple[str, Any], valid: Any) -> tuple[str, Any]:
    return times[0], times[1][valid]


def _media_type(image_format: str) -> str:
    """``image/jpeg`` for ``jpeg``, ``jpg`` or ROS's ``rgb8; jpeg compressed bgr8``."""
    text = image_format.lower()
    if "png" in text:
        return "image/png"
    if "jpeg" in text or "jpg" in text:
        return "image/jpeg"
    return text if "/" in text else f"image/{text}"
