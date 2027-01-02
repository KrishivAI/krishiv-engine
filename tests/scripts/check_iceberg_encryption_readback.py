# SPDX-License-Identifier: Apache-2.0
"""Spark 4.1.0 + Iceberg 1.12.0 reads the encrypted tables Krishiv wrote, and compares them with ``KRISHIV.json``.

Step 2 of ``iceberg_encryption_readback.sh``, which compiles the catalog (``KrishivEncryptedTables.java``) and the key
service (``IcebergTestKms.java``). For every table: the rows of every snapshot, the key and the recorded length Java
finds for every manifest, data file and deletion vector, that each key has the table's length and belongs to one file,
and that each of these files is an encrypted stream.
"""

import json
import sys
from collections import Counter
from pathlib import Path

from pyspark.sql import SparkSession


def check(ok: bool, what: str) -> None:
    if not ok:
        raise SystemExit(f"FAILED: {what}")


def main() -> None:
    out = Path(sys.argv[1])
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.catalog.k", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.k.catalog-impl", "org.apache.iceberg.encryption.KrishivEncryptedTables")
        .config("spark.sql.catalog.k.warehouse", f"{out}/wh")
        .config("spark.sql.catalog.k.cache-enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    jvm = spark.sparkContext._jvm
    catalog = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergCatalog(spark._jsparkSession, "k")
    tables = json.loads((out / "KRISHIV.json").read_text())
    check(len(tables) > 0, "no table was written")
    for name, ours in tables.items():
        identifier = jvm.org.apache.iceberg.catalog.TableIdentifier.parse(f"db.{name}")
        table = catalog.loadTable(identifier)
        check(str(table.currentSnapshot().snapshotId()) == ours["current"], f"{name}: the current snapshot")
        check(len(ours["snapshots"]) > 1, f"{name}: has several snapshots")
        for snapshot, rows in ours["snapshots"].items():
            read = spark.sql(f"SELECT id, x, name FROM k.db.{name} VERSION AS OF {snapshot}").collect()
            read = ["|".join("NULL" if v is None else str(v) for v in row) for row in read]
            differ = (
                list((Counter(read) - Counter(rows)).items())[:3],
                list((Counter(rows) - Counter(read)).items())[:3],
            )
            counts = f"{len(read)} read, {len(rows)} written, only read and only written: {differ}"
            check(sorted(read) == sorted(rows), f"{name}: the rows of snapshot {snapshot}: {counts}")
        kinds: dict[str, int] = {}
        keys: dict[str, str] = {}  # the file each data key belongs to: a manifest is listed once for every snapshot
        for line in jvm.org.apache.iceberg.encryption.IcebergTestKms.files(table):
            kind, location, key, prefix, length = line.split("|")
            data = Path(location.removeprefix("file://").removeprefix("file:")).read_bytes()
            check(data[:4] == b"AGS1", f"{name}: {location} is not encrypted")
            if kind != "manifest-list":  # its key is in the metadata, and Java just opened it
                check(key != "" and prefix != "", f"{name}: {location} has no key or AAD prefix")
                bits = f"{name}: {location} has a key of {len(key) * 4} bits"
                check(len(key) == 2 * ours["data_key_length"], f"{bits}, not {ours['data_key_length'] * 8}")
                check(keys.setdefault(key, location) == location, f"{name}: {location} shares a key with {keys[key]}")
                check(length in ("", str(len(data))), f"{name}: {location} has {len(data)} bytes, recorded {length}")
            kinds[kind] = kinds.get(kind, 0) + 1
        check(name == "rotated" or kinds.get("position_deletes", 0) > 0, f"{name}: has deletion vectors")
        check(ours["key_encryption_keys"] == (2 if name == "rotated" else 1), f"{name}: the number of KEKs")
        print(f"{name}: {len(ours['snapshots'])} snapshots agree, files {kinds}")
    print("ok")


if __name__ == "__main__":
    main()
