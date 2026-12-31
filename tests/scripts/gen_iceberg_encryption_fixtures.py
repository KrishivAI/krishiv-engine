# SPDX-License-Identifier: Apache-2.0
"""Encrypted Iceberg tables as Iceberg Java 1.12.0 writes them (row I6 ``ice-encrypt``).

Spark 4.1.0 + iceberg-spark-runtime-4.1_2.13 1.12.0 and a Hive catalog, the only one that sets table encryption up in
this release. The metastore is Hive 2.3.10 inside the Spark process, on Derby. ``run_iceberg_encryption_fixtures.sh``
compiles the key service (``IcebergTestKms.java``) and runs this file with the warehouse at ``/wh``.

``EXPECTED.json`` has the master keys (test keys, made from their names), and for each table the rows Spark reads, the
rows of every snapshot, the metadata file, the table's parameters in the metastore, and each file with its key, AAD
prefix and recorded length. A step Java refuses is recorded under ``refused`` with its error, never left out silently.
"""

import base64
import hashlib
import json
import os

from pyspark.sql import SparkSession

from gen_iceberg_fixtures import typed
from iceberg_golden_common import error_record

WAREHOUSE = "/wh"
DERBY = "jdbc:derby:;databaseName=/tmp/metastore;create=true"
MOR = "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read'"


def session() -> SparkSession:
    builder = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.h.type", "hive")
        .config("spark.sql.catalog.h.warehouse", WAREHOUSE)
        .config("spark.sql.catalog.h.cache-enabled", "false")
        .config("spark.sql.catalog.h.encryption.kms-impl", "org.apache.iceberg.encryption.IcebergTestKms")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
    )
    hive = {
        "javax.jdo.option.ConnectionURL": DERBY,
        "datanucleus.schema.autoCreateAll": "true",
        "datanucleus.connectionPoolingType": "HikariCP",
        "hive.metastore.schema.verification": "false",
        "hive.metastore.warehouse.dir": WAREHOUSE,
        # Hive refuses to drop a column before another one otherwise.
        "hive.metastore.disallow.incompatible.col.type.changes": "false",
        # One writer, and Derby has no lock tables until Hive's own schema tool makes them.
        "iceberg.engine.hive.lock-enabled": "false",
    }
    for key, value in hive.items():
        builder = builder.config(f"spark.hadoop.{key}", value)
    return builder.getOrCreate()


def main() -> None:
    spark = session()
    sql = spark.sql
    jvm = spark.sparkContext._jvm
    kms = jvm.org.apache.iceberg.encryption.IcebergTestKms
    catalog = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergCatalog(spark._jsparkSession, "h")
    metastore = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(
        jvm.org.apache.hadoop.hive.conf.HiveConf(
            spark.sparkContext._jsc.hadoopConfiguration(),
            jvm.java.lang.Class.forName("org.apache.hadoop.hive.conf.HiveConf"),
        )
    )
    refused: dict[str, dict] = {}
    names: list[str] = []

    def load(name):
        return catalog.loadTable(jvm.org.apache.iceberg.catalog.TableIdentifier.parse(f"db.{name}"))

    def attempt(step, action):
        try:
            action()
        except Exception as e:  # every refusal is data here
            refused[step] = error_record(e)
            return False
        return True

    def create(name, columns="id BIGINT, s STRING", key="k16", length=16, partitioning="", version=3, more=""):
        size = "" if length is None else f", 'encryption.data-key-length'='{length}'"
        made = attempt(
            f"create {name}",
            lambda: sql(
                f"CREATE TABLE h.db.{name} ({columns}) USING iceberg {partitioning} TBLPROPERTIES ("
                f"'format-version'='{version}', 'encryption.key-id'='{key}'{size}, {MOR}{more})"
            ),
        )
        if made:
            names.append(name)
        return made

    def insert(name, values):
        return attempt(f"insert {name}", lambda: sql(f"INSERT INTO h.db.{name} VALUES {values}"))

    sql("CREATE NAMESPACE IF NOT EXISTS h.db")

    # Two appends for each pair of key lengths; `default_length` has no `encryption.data-key-length`.
    for name, key, length in [
        ("append", "k16", 16),
        ("append_256", "k32", 32),
        ("append_192", "k32", 24),
        ("default_length", "k16", None),
    ]:
        if create(name, key=key, length=length):
            insert(name, "(1, 'one'), (2, NULL)")
            insert(name, "(3, 'three')")

    create("partitioned", partitioning="PARTITIONED BY (s)")
    insert("partitioned", "(1, 'a'), (2, 'b'), (3, 'a'), (4, NULL)")

    create("dvs")
    insert("dvs", "(1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
    sql("DELETE FROM h.db.dvs WHERE id = 2")
    sql("UPDATE h.db.dvs SET s = 'C' WHERE id = 3")

    create("eq_deletes")
    insert("eq_deletes", "(1, 'a'), (2, 'b'), (3, 'c')")
    attempt("equality delete", lambda: kms.equalityDelete(load("eq_deletes"), 2))

    create("evolved")
    insert("evolved", "(1, 'a')")
    sql("ALTER TABLE h.db.evolved ADD COLUMN n INT")
    sql("ALTER TABLE h.db.evolved RENAME COLUMN s TO t")
    insert("evolved", "(2, 'b', 20)")
    sql("ALTER TABLE h.db.evolved DROP COLUMN t")
    insert("evolved", "(3, 30)")

    # The third snapshot is made 731 days later by the encryption manager's clock: a second KEK.
    create("rotated")
    insert("rotated", "(1, 'a')")
    insert("rotated", "(2, 'b')")
    kms.deleteLater(load("rotated"), 1, 731)
    insert("rotated", "(3, 'c')")

    for fmt in ["avro", "orc"]:
        if create(fmt, more=f", 'write.format.default'='{fmt}'"):
            insert(fmt, "(1, 'one'), (2, NULL)")

    create("stats")
    insert("stats", "(1, 'one'), (2, 'two')")
    attempt("statistics", lambda: sql("CALL h.system.compute_table_stats(table => 'db.stats')").collect())

    # What Java refuses.
    create("v2", version=2)
    create("no_such_key", key="nope")
    if "no_such_key" in names:
        insert("no_such_key", "(1, 'one')")
        names.remove("no_such_key")
    create("pos_deletes")
    insert("pos_deletes", "(1, 'a'), (2, 'b')")
    path = sql("SELECT file_path FROM h.db.pos_deletes.files").first()[0]
    attempt("position delete", lambda: kms.positionDelete(load("pos_deletes"), path))
    attempt("unset key id", lambda: sql("ALTER TABLE h.db.append UNSET TBLPROPERTIES ('encryption.key-id')"))
    attempt("set key id", lambda: sql("ALTER TABLE h.db.append SET TBLPROPERTIES ('encryption.key-id'='k32')"))

    def rows(query):
        return [{k: typed(v) for k, v in r.asDict().items()} for r in sql(query).collect()]

    tables = {}
    for name in names:
        table = load(name)
        entry: dict = {}
        if not attempt(
            f"read {name}", lambda n=name, e=entry: e.update(rows=rows(f"SELECT * FROM h.db.{n} ORDER BY id"))
        ):
            continue
        files = {}
        for line in kms.files(table):
            kind, file, key, aad, length = line.split("|")
            files[file.removeprefix("file:")] = {
                "kind": kind,
                "key": key or None,
                "aad_prefix": aad or None,
                "length": int(length) if length else None,
                "size": os.path.getsize(file.removeprefix("file:")),
            }
        metadata = table.operations().current().metadataFileLocation().removeprefix("file:")
        with open(metadata) as f:
            document = json.load(f)
        wrapped = [k for k in document.get("encryption-keys", []) if k["encrypted-by-id"].startswith("k")]
        entry["key_encryption_keys"] = len(wrapped)
        if name == "rotated" and len(wrapped) != 2:
            raise RuntimeError(f"rotated has {len(wrapped)} key-encryption keys, not 2")
        entry["metadata"] = metadata
        entry["snapshots"] = {
            str(s["snapshot-id"]): rows(f"SELECT * FROM h.db.{name} VERSION AS OF {s['snapshot-id']} ORDER BY id")
            for s in document.get("snapshots", [])
        }
        entry["statistics"] = [s["statistics-path"].removeprefix("file:") for s in document.get("statistics", [])]
        entry["hive_parameters"] = dict(metastore.getTable("db", name).getParameters())
        entry["files"] = files
        tables[name] = entry

    # AGS1 streams; the bytes of the plaintext are i * 31 % 251.
    streams = {}
    os.makedirs(f"{WAREHOUSE}/ags1", exist_ok=True)
    for size in [0, 1, 1000]:
        plain = bytes(i * 31 % 251 for i in range(size))
        key, aad = bytes(range(16)), b"ags1-test-aad"
        with open(f"{WAREHOUSE}/ags1/{size}.bin", "wb") as f:
            f.write(bytes(kms.stream(plain, key, aad)))
        streams[str(size)] = {
            "key": key.hex(),
            "aad_prefix": aad.hex(),
            "sha256": hashlib.sha256(plain).hexdigest(),
        }

    expected = {
        "master_keys": {k: base64.b64encode(bytes(kms.master(k))).decode() for k in ["k16", "k32"]},
        "tables": tables,
        "streams": streams,
        "refused": refused,
    }
    with open(f"{WAREHOUSE}/EXPECTED.json", "w") as f:
        json.dump(expected, f, indent=1, sort_keys=True)
        f.write("\n")
    print("TABLES", sorted(tables), "REFUSED", json.dumps(refused, indent=1))
    spark.stop()


if __name__ == "__main__":
    main()
