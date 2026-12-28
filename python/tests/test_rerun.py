# SPDX-License-Identifier: Apache-2.0
"""`krishiv.rerun.to_rrd` writes a Rerun recording from Arrow data."""

from __future__ import annotations

from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")
pytest.importorskip("rerun")
pytest.importorskip("numpy")

from krishiv.rerun import to_rrd  # noqa: E402  (after the optional imports)


def _robot_table() -> pa.Table:
    xyz = pa.struct([(name, pa.float64()) for name in "xyz"])
    quat = pa.struct([(name, pa.float64()) for name in "xyzw"])
    pose = pa.struct([("position", xyz), ("orientation", quat)])
    image = pa.struct([("format", pa.string()), ("data", pa.binary())])
    fix = pa.struct([("latitude", pa.float64()), ("longitude", pa.float64())])
    origin = {"x": 0.0, "y": 0.0, "z": 0.0}
    identity = {**origin, "w": 1.0}
    return pa.table(
        {
            "log_time": pa.array([1, 2], pa.timestamp("ns")),
            "topic": pa.array(["/a", "/b"]),
            "speed": pa.array([1.5, None], pa.float64()),
            "ok": pa.array([True, False]),
            "note": pa.array(["start", None]),
            "point": pa.array([origin, None], xyz),
            "pose": pa.array([{"position": origin, "orientation": identity}, None], pose),
            "camera": pa.array([{"format": "png", "data": b"\x89PNG"}, None], image),
            "gps": pa.array([{"latitude": 52.5, "longitude": 13.4}, None], fix),
            "ranges": pa.array([[1.0, 2.0], None], pa.list_(pa.float32())),
        }
    )


def test_writes_every_shape_and_counts_rows(tmp_path: Path) -> None:
    out = tmp_path / "out.rrd"
    assert to_rrd(_robot_table(), out, entity="robot") == 2
    assert out.stat().st_size > 0


def test_without_time_or_topic_columns(tmp_path: Path) -> None:
    out = tmp_path / "rows.rrd"
    assert to_rrd(pa.table({"v": [1, 2, 3]}), out) == 3
    assert out.stat().st_size > 0


@pytest.mark.parametrize(
    ("table", "options", "error", "message"),
    [
        (pa.table({"v": [1]}), {"time": "t"}, ValueError, "time names no column 't'"),
        (pa.table({"v": [1]}), {"by": "b"}, ValueError, "by names no column 'b'"),
        (
            pa.table([pa.array([1]), pa.array([2])], names=["v", "v"]),
            {},
            ValueError,
            "distinct column names",
        ),
        (
            pa.table({"t": pa.array([None], pa.int64())}),
            {"time": "t"},
            ValueError,
            "has a null",
        ),
        (pa.table({"t": ["x"]}), {"time": "t"}, TypeError, "not a timestamp or an integer"),
        (pa.table({"b": [1]}), {"by": "b"}, TypeError, "not a string"),
    ],
)
def test_refuses_bad_input(
    tmp_path: Path,
    table: pa.Table,
    options: dict[str, str],
    error: type[Exception],
    message: str,
) -> None:
    with pytest.raises(error, match=message):
        to_rrd(table, tmp_path / "bad.rrd", **options)
