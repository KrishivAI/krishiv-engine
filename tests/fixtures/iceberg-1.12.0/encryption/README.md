# Encrypted Iceberg tables, as Iceberg Java 1.12.0 writes them

Written by Spark 4.1.0 with `iceberg-spark-runtime-4.1_2.13:1.12.0` and a Hive catalog (`tests/scripts/gen_iceberg_encryption_fixtures.py`).
Every key here is a test key; the master keys `k16` and `k32` are their names padded with `0`.

- `wh/EXPECTED.json`: the master keys (base64), and for each table the rows, the rows of each snapshot, the metadata file, the
  table's parameters in the metastore, the number of key-encryption keys (KEKs), and each file with its key, AAD prefix and
  recorded length. `refused` has the error of each step Java refused.
- `wh/db.db/<table>`: the warehouse was `/wh`, so paths in the metadata start with `/wh` or `file:/wh`.
- `wh/ags1/<n>.bin`: AGS1 streams of `n` bytes, byte `i` being `i * 31 % 251`.

A master key wraps a KEK as `nonce || ciphertext || tag` of AES-GCM, with the master key's id as additional data
(`tests/scripts/IcebergTestKms.java`).

| Table | What it covers |
|---|---|
| `append`, `append_256`, `append_192`, `default_length` | two appends with data keys of 16, 32 and 24 bytes, and without `encryption.data-key-length` (16) |
| `partitioned`, `evolved` | identity partitions with NULL; add, rename and drop of a column between appends |
| `dvs`, `eq_deletes` | deletion vectors of `DELETE` and `UPDATE`; an equality delete file written with the Java API |
| `rotated` | a commit 731 days later by the key manager's clock: two KEKs, and snapshots under each |
| `avro` | Avro data files, encrypted as AGS1 streams |
| `stats` | `compute_table_stats`: the statistics file is **not** encrypted |
| `orc`, `pos_deletes` | tables whose next step Java refused; `orc` is empty |
| `no_such_key` | the insert was refused for its unknown master key: only what Java left behind, so it is under `refused` and not under `tables` |

`pos_deletes/data/00001-1-c57f5f09-f3dd-4b78-a82c-0bdae6507554-00001.parquet` is the delete file of its refused step. No
snapshot has it, and `EXPECTED.json` does not list it.

Java refuses `encryption.key-id` below format version 3, position delete files in version 3 (so an encrypted table has none),
ORC data files, and changing or removing the key id.

## Regenerating

    OUT=$(mktemp -d)
    tests/scripts/run_iceberg_encryption_fixtures.sh "$OUT" iceberg-spark-runtime-4.1_2.13-1.12.0.jar
    uv run --no-project --with cryptography python tests/scripts/check_iceberg_encryption_fixtures.py "$OUT"

then replace `wh/` with `$OUT`. The check opens the files from the master keys and the spec alone, without Iceberg.
