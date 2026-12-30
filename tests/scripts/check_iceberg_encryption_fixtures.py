# SPDX-License-Identifier: Apache-2.0
"""Opens the tables of gen_iceberg_encryption_fixtures.py without Iceberg, from the master keys and the spec alone.

    uv run --no-project --with cryptography python tests/scripts/check_iceberg_encryption_fixtures.py [WAREHOUSE]

For each table: master key -> key-encryption keys -> key of each manifest list -> every AGS1 file. Fails when a key, a
tag, a recorded length or a magic is not what ``EXPECTED.json`` and the metadata say. Parquet files are only checked for
their magic and length.
"""

import base64
import hashlib
import json
import struct
import sys
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

NONCE, TAG = 12, 16
DEFAULT = Path(__file__).parent.parent / "fixtures/iceberg-1.12.0/encryption/wh"


def check(ok: bool, what: str) -> None:
    if not ok:
        raise SystemExit(f"FAILED: {what}")


def gcm_open(key: bytes, sealed: bytes, aad: bytes) -> bytes:
    return AESGCM(key).decrypt(sealed[:NONCE], sealed[NONCE:], aad)


def ags1_open(data: bytes, key: bytes, prefix: bytes) -> bytes:
    """An AGS1 stream: magic, block size, then blocks whose additional data is the prefix and the block's number."""
    check(data[:4] == b"AGS1", "the magic of an encrypted stream")
    step = struct.unpack("<I", data[4:8])[0] + NONCE + TAG
    blocks = [data[at : at + step] for at in range(8, len(data), step)]
    return b"".join(gcm_open(key, b, prefix + struct.pack("<I", i)) for i, b in enumerate(blocks))


def key_metadata(data: bytes) -> tuple[bytes, bytes, int | None]:
    """Iceberg's standard key metadata, version 1: an Avro record of key, optional AAD prefix, optional file length."""
    check(data[0] == 1, "the version of the key metadata")
    at = 1

    def number() -> int:
        nonlocal at
        value = shift = 0
        while True:
            byte = data[at]
            at += 1
            value |= (byte & 127) << shift
            shift += 7
            if byte < 128:
                return (value >> 1) ^ -(value & 1)

    def binary() -> bytes:
        nonlocal at
        size = number()
        at += size
        return data[at - size : at]

    key = binary()
    prefix = binary() if number() else b""
    return key, prefix, number() if number() else None


def main() -> None:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT

    def read(location: str) -> bytes:
        return (root / location.removeprefix("file:").removeprefix("/wh/")).read_bytes()

    expected = json.loads((root / "EXPECTED.json").read_text())
    masters = {k: base64.b64decode(v) for k, v in expected["master_keys"].items()}
    opened = 0
    for name, table in expected["tables"].items():
        metadata = json.loads(read(table["metadata"]))
        master = metadata["properties"]["encryption.key-id"]
        entries = {k["key-id"]: k for k in metadata.get("encryption-keys", [])}
        wrapped = {i: base64.b64decode(k["encrypted-key-metadata"]) for i, k in entries.items()}
        keks = {
            i: gcm_open(masters[master], wrapped[i], master.encode())
            for i, k in entries.items()
            if k["encrypted-by-id"] == master
        }
        check(len(keks) == table["key_encryption_keys"], f"{name}: the number of key-encryption keys")
        for snapshot in metadata.get("snapshots", []):
            entry = entries[snapshot["key-id"]]
            kek = entry["encrypted-by-id"]
            timestamp = entries[kek]["properties"]["KEY_TIMESTAMP"].encode()
            key, prefix, length = key_metadata(gcm_open(keks[kek], wrapped[snapshot["key-id"]], timestamp))
            data = read(snapshot["manifest-list"])
            check(length == len(data), f"{name}: the length of a manifest list")
            check(ags1_open(data, key, prefix)[:4] == b"Obj\x01", f"{name}: a manifest list is Avro")
        for statistics in metadata.get("statistics", []):
            data = read(statistics["statistics-path"])
            check(data[:4] == b"PFA1" and data[-4:] == b"PFA1", f"{name}: a statistics file is plain Puffin")
            check(statistics["file-size-in-bytes"] == len(data), f"{name}: the length of a statistics file")
            opened += 1
        for path, file in table["files"].items():
            if file["key"] is None:
                continue  # a manifest list, opened above
            data = read(path)
            check(file["length"] == len(data), f"{path}: its length")
            if data[:4] != b"PARE":  # Parquet's magic of an encrypted footer
                ags1_open(data, bytes.fromhex(file["key"]), bytes.fromhex(file["aad_prefix"]))
        print(f"{name}: {len(metadata.get('snapshots', []))} snapshots, {len(table['files'])} files, {len(keks)} KEKs")
    check(opened > 0, "at least one table has a statistics file")
    for size, stream in expected["streams"].items():
        plain = ags1_open(read(f"ags1/{size}.bin"), bytes.fromhex(stream["key"]), bytes.fromhex(stream["aad_prefix"]))
        check(hashlib.sha256(plain).hexdigest() == stream["sha256"], f"the stream of {size} bytes")
    print("ok")


if __name__ == "__main__":
    main()
