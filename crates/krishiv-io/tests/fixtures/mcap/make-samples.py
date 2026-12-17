# SPDX-License-Identifier: Apache-2.0
"""Writes the protobuf and JSON MCAP samples beside this script.

Uses the MCAP project's own Python writer (`mcap` 1.2.2) and protobuf's own
encoder (`protobuf` 5.29.5), so the samples do not come from the reader's code.
These exact versions, with `lz4` 4.4.5 and `zstandard` 0.26.0 for the chunk
compression, write the committed samples byte for byte. They need Python 3.11 or
newer (`zstandard` 0.26.0 installs on no older Python):

    python3.11 -m venv venv && venv/bin/pip install mcap==1.2.2 protobuf==5.29.5 \
        lz4==4.4.5 zstandard==0.26.0
    venv/bin/python make-samples.py
"""

import json
import os

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from mcap.writer import CompressionType, Writer

HERE = os.path.dirname(os.path.abspath(__file__))
T0 = 1_767_225_600_000_000_000  # 2026-01-01T00:00:00Z in nanoseconds


def descriptor_set() -> descriptor_pb2.FileDescriptorSet:
    f = descriptor_pb2.FileDescriptorProto(
        name="krishiv/sample.proto", package="krishiv.sample", syntax="proto3"
    )
    mode = f.enum_type.add(name="Mode")
    for i, n in enumerate(["MODE_UNKNOWN", "MODE_AUTO", "MODE_MANUAL"]):
        mode.value.add(name=n, number=i)
    F = descriptor_pb2.FieldDescriptorProto
    v = f.message_type.add(name="Vector3")
    for i, n in enumerate("xyz", start=1):
        v.field.add(name=n, number=i, type=F.TYPE_DOUBLE, label=F.LABEL_OPTIONAL)
    p = f.message_type.add(name="Pose")
    p.field.add(name="frame_id", number=1, type=F.TYPE_STRING, label=F.LABEL_OPTIONAL)
    p.field.add(name="stamp_ns", number=2, type=F.TYPE_INT64, label=F.LABEL_OPTIONAL)
    p.field.add(
        name="position",
        number=3,
        type=F.TYPE_MESSAGE,
        type_name=".krishiv.sample.Vector3",
        label=F.LABEL_OPTIONAL,
    )
    p.field.add(name="covariance", number=4, type=F.TYPE_DOUBLE, label=F.LABEL_REPEATED)
    p.field.add(
        name="mode",
        number=5,
        type=F.TYPE_ENUM,
        type_name=".krishiv.sample.Mode",
        label=F.LABEL_OPTIONAL,
    )
    return descriptor_pb2.FileDescriptorSet(file=[f])


def protobuf_sample(path: str) -> None:
    fds = descriptor_set()
    pool = descriptor_pool.DescriptorPool()
    for f in fds.file:
        pool.Add(f)
    Pose = message_factory.GetMessageClass(pool.FindMessageTypeByName("krishiv.sample.Pose"))
    with open(path, "wb") as out:
        w = Writer(out, compression=CompressionType.ZSTD, chunk_size=2048)
        w.start(profile="", library="krishiv make-samples.py")
        schema = w.register_schema(
            name="krishiv.sample.Pose", encoding="protobuf", data=fds.SerializeToString()
        )
        pose = w.register_channel(topic="/pose", message_encoding="protobuf", schema_id=schema)
        backup = w.register_channel(
            topic="/pose_backup", message_encoding="protobuf", schema_id=schema
        )
        diag_schema = w.register_schema(
            name="Diag",
            encoding="jsonschema",
            data=json.dumps(
                {"type": "object", "properties": {"level": {"type": "integer"}}}
            ).encode(),
        )
        diag = w.register_channel(topic="/diag", message_encoding="json", schema_id=diag_schema)
        for i in range(60):
            m = Pose(
                frame_id=f"base_{i % 3}",
                stamp_ns=T0 + i * 10_000_000,
                mode=i % 3,
            )
            if i % 5 != 4:
                m.position.x = i * 0.5
                m.position.y = -i * 0.25
                m.position.z = 1.0
            m.covariance.extend([float(i), float(i) / 2.0][: i % 3])
            t = T0 + i * 10_000_000
            w.add_message(pose if i < 50 else backup, t, m.SerializeToString(), t, sequence=i)
            if i % 10 == 0:
                w.add_message(diag, t, json.dumps({"level": i // 10}).encode(), t, sequence=i)
        w.finish()


def json_sample(path: str) -> None:
    schema = {
        "type": "object",
        "properties": {
            "battery": {"type": "number"},
            "charging": {"type": "boolean"},
            "label": {"type": "string"},
            "errors": {"type": "array", "items": {"type": "integer"}},
            "wheel": {
                "type": "object",
                "properties": {"left": {"type": "number"}, "right": {"type": "number"}},
            },
        },
    }
    with open(path, "wb") as out:
        w = Writer(out, compression=CompressionType.LZ4, chunk_size=1024)
        w.start(profile="", library="krishiv make-samples.py")
        sid = w.register_schema(name="Status", encoding="jsonschema", data=json.dumps(schema).encode())
        ch = w.register_channel(topic="/status", message_encoding="json", schema_id=sid)
        for i in range(40):
            doc = {
                "battery": 100 - i * 1.5,
                "charging": i % 4 == 0,
                "label": f"run-{i}",
                "errors": list(range(i % 3)),
                "wheel": {"left": i * 0.1, "right": i * 0.2},
            }
            if i == 7:
                del doc["label"]
            if i == 9:
                doc["extra"] = "ignored"
            t = T0 + i * 50_000_000
            w.add_message(ch, t, json.dumps(doc).encode(), t, sequence=i)
        w.finish()


if __name__ == "__main__":
    protobuf_sample(os.path.join(HERE, "sample-protobuf.mcap"))
    json_sample(os.path.join(HERE, "sample-json.mcap"))
