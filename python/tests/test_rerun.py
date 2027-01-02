# SPDX-License-Identifier: Apache-2.0
"""`krishiv.rerun.to_rrd` writes a Rerun recording from Arrow data."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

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


def _chunks(path: Path) -> dict[str, str]:
    """Each entity of the recording with what ``rerun rrd print`` shows of it: components, times and values."""
    command = [sys.executable, "-m", "rerun", "rrd", "print", "-vvv", str(path)]
    text = subprocess.run(command, check=True, capture_output=True, text=True).stdout
    chunks: dict[str, str] = {}
    for chunk in re.split(r"^Chunk\(", text, flags=re.MULTILINE)[1:]:
        entity = re.search(r"entity_path: (\S+)", chunk)
        assert entity is not None
        if entity[1] != "/__properties":
            chunks[entity[1]] = chunks.get(entity[1], "") + chunk
    return chunks


def test_writes_every_shape_and_counts_rows(tmp_path: Path) -> None:
    out = tmp_path / "out.rrd"
    assert to_rrd(_robot_table(), out, entity="robot") == 2
    chunks = _chunks(out)
    shapes = {
        "speed": "Scalars:scalars",
        "ok": "Scalars:scalars",
        "note": "TextLog:text",
        "point": "Points3D:positions",
        "pose": "Transform3D:translation",
        "camera": "EncodedImage:blob",
        "gps": "GeoPoints:positions",
        "ranges": "robot/a/ranges: list<item: float>",
    }
    # Topic `/b` holds only nulls but for `ok`.
    assert sorted(chunks) == sorted([f"/robot/a/{name}" for name in shapes] + ["/robot/b/ok"])
    for name, component in shapes.items():
        assert component in chunks[f"/robot/a/{name}"]
    assert "1970-01-01T00:00:00.000000001" in chunks["/robot/a/speed"]
    assert "[1.5]" in chunks["/robot/a/speed"]
    assert "1970-01-01T00:00:00.000000002" in chunks["/robot/b/ok"]


def test_without_time_or_topic_columns(tmp_path: Path) -> None:
    out = tmp_path / "rows.rrd"
    assert to_rrd(pa.table({"v": [1, 2, 3]}), out) == 3
    chunks = _chunks(out)
    assert list(chunks) == ["/v"]
    assert "index_name: row" in chunks["/v"]
    assert "[3.0]" in chunks["/v"]


def test_rows_of_many_keys_keep_their_order(tmp_path: Path) -> None:
    keys = [None, "b", "a", "b", None, "a"]
    out = tmp_path / "keys.rrd"
    assert to_rrd(pa.table({"topic": keys, "v": [10, 11, 12, 13, 14, 15]}), out, entity="k") == 6
    chunks = _chunks(out)
    assert sorted(chunks) == ["/k/a/v", "/k/b/v", "/k/v"]
    for entity, values in {"/k/a/v": [12, 15], "/k/b/v": [11, 13], "/k/v": [10, 14]}.items():
        assert [float(v) for v in re.findall(r"\[(\d+\.0)\]", chunks[entity])] == values


def test_keeps_the_other_fields_of_a_pose_and_reads_large_types(tmp_path: Path) -> None:
    position = {"x": 1.0, "y": 2.0, "z": 3.0, "accuracy": 0.5}
    orientation = {"x": 0.0, "y": 0.0, "z": 0.0, "w": 1.0, "drift": 0.25}
    image = pa.struct([("format", pa.large_string()), ("data", pa.large_binary())])
    table = pa.table(
        {
            "pose": [{"position": position, "orientation": orientation}],
            "camera": pa.array([{"format": "png", "data": b"\x89PNG"}], image),
        }
    )
    out = tmp_path / "pose.rrd"
    to_rrd(table, out)
    chunks = _chunks(out)
    assert sorted(chunks) == ["/camera", "/pose", "/pose/orientation/drift", "/pose/position/accuracy"]
    assert "EncodedImage:blob" in chunks["/camera"]
    assert "[0.5]" in chunks["/pose/position/accuracy"]


def test_two_columns_of_different_types_without_a_shape(tmp_path: Path) -> None:
    table = pa.table({"raw": pa.array([b"ab"]), "ranges": pa.array([[1.0]], pa.list_(pa.float32()))})
    out = tmp_path / "any.rrd"
    to_rrd(table, out)
    chunks = _chunks(out)
    assert "raw: binary" in chunks["/raw"]
    assert "ranges: list<item: float>" in chunks["/ranges"]


def test_refuses_repeated_struct_fields(tmp_path: Path) -> None:
    repeated = pa.StructArray.from_arrays([pa.array([1]), pa.array([2])], names=["a", "a"])
    with pytest.raises(ValueError, match="distinct field names"):
        to_rrd(pa.table({"s": repeated}), tmp_path / "bad.rrd")


def test_a_failed_export_leaves_an_existing_recording(tmp_path: Path) -> None:
    out = tmp_path / "kept.rrd"
    out.write_bytes(b"an older recording")
    with pytest.raises(ValueError, match="has a null"):
        to_rrd(pa.table({"t": pa.array([None], pa.int64())}), out, time="t")
    assert out.read_bytes() == b"an older recording"
    assert list(tmp_path.iterdir()) == [out]


def test_an_image_without_a_format_is_typed_by_its_bytes(tmp_path: Path) -> None:
    image = pa.struct([("format", pa.string()), ("data", pa.binary())])
    rows = [{"format": None, "data": b"\x89PNG"}, {"format": None, "data": b"\xff\xd8"}]
    out = tmp_path / "image.rrd"
    to_rrd(pa.table({"camera": pa.array(rows, image)}), out)
    chunks = _chunks(out)
    assert list(chunks) == ["/camera"]
    assert "image/png" in chunks["/camera"]
    assert "image/jpeg" in chunks["/camera"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX permissions and symbolic links")
def test_replaces_the_file_a_plain_write_would(tmp_path: Path) -> None:
    real = tmp_path / "a" / "b"
    real.mkdir(parents=True)
    (tmp_path / "link").symlink_to(real)
    unrelated = tmp_path / "out.rrd"
    unrelated.write_bytes(b"unrelated")
    target = tmp_path / "a" / "out.rrd"
    target.write_bytes(b"private")
    to_rrd(pa.table({"v": [1]}), f"{tmp_path}/link/../out.rrd")
    assert unrelated.read_bytes() == b"unrelated"
    assert list(_chunks(target)) == ["/v"]


@pytest.mark.skipif(sys.platform == "win32", reason="symbolic links")
def test_refuses_to_write_through_a_symbolic_link(tmp_path: Path) -> None:
    victim = tmp_path / "victim"
    victim.write_bytes(b"not a recording")
    (tmp_path / "out.rrd").symlink_to(victim)
    with pytest.raises(ValueError, match="symbolic link"):
        to_rrd(pa.table({"v": [1]}), tmp_path / "out.rrd")
    assert victim.read_bytes() == b"not a recording"
    assert (tmp_path / "out.rrd").is_symlink()


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX permissions")
@pytest.mark.parametrize("existing", [None, "file", "fifo"])
def test_the_recording_is_private_to_its_owner(tmp_path: Path, existing: str | None) -> None:
    out = tmp_path / "out.rrd"
    if existing == "file":
        out.write_bytes(b"older")
        out.chmod(0o644)
    elif existing == "fifo":
        os.mkfifo(out, 0o600)
    to_rrd(pa.table({"v": [1]}), out)
    assert out.stat().st_mode & 0o777 == 0o600
    assert list(_chunks(out)) == ["/v"]


def test_keeps_the_recording_when_rerun_writes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    out = tmp_path / "out.rrd"
    out.write_bytes(b"an older recording")
    monkeypatch.setattr("rerun.RecordingStream.save", lambda *_, **__: None)
    monkeypatch.setattr("rerun.RecordingStream.log", lambda *_, **__: None)
    monkeypatch.setattr("rerun.RecordingStream.send_columns", lambda *_, **__: None)
    with pytest.raises(FileNotFoundError):
        to_rrd(pa.table({"v": pa.array([], pa.int64())}), out)
    assert out.read_bytes() == b"an older recording"
    assert list(tmp_path.iterdir()) == [out]


@pytest.mark.skipif(sys.platform == "win32", reason="symbolic links")
def test_does_not_follow_a_folder_swapped_for_a_link_during_the_export(tmp_path: Path) -> None:
    folder, other = tmp_path / "folder", tmp_path / "other"
    folder.mkdir()
    other.mkdir()
    (other / "out.rrd").write_bytes(b"unrelated")

    def batches() -> Iterator[Any]:
        folder.rename(tmp_path / "moved")
        folder.symlink_to(other)
        yield pa.record_batch({"v": [1]})

    reader = pa.RecordBatchReader.from_batches(pa.schema({"v": pa.int64()}), batches())
    with pytest.raises(FileNotFoundError):
        to_rrd(reader, folder / "out.rrd")
    assert (other / "out.rrd").read_bytes() == b"unrelated"
    assert list(other.iterdir()) == [other / "out.rrd"]
    assert [left.stat().st_size for left in (tmp_path / "moved").iterdir()] == [0]


@pytest.mark.skipif(sys.platform == "win32", reason="an open file cannot be replaced")
def test_a_replaced_staging_file_is_not_moved_into_place(tmp_path: Path) -> None:
    out = tmp_path / "out.rrd"
    out.write_bytes(b"an older recording")

    def batches() -> Iterator[Any]:
        (staged,) = tmp_path.glob(".to_rrd-*")
        other = tmp_path / "other"
        other.write_bytes(b"not the export")
        other.replace(staged)
        yield pa.record_batch({"v": [1]})

    reader = pa.RecordBatchReader.from_batches(pa.schema({"v": pa.int64()}), batches())
    with pytest.raises(OSError, match="was replaced"):
        to_rrd(reader, out)
    assert out.read_bytes() == b"an older recording"
    (left,) = tmp_path.glob(".to_rrd-*")
    assert left.read_bytes() == b"not the export"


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
