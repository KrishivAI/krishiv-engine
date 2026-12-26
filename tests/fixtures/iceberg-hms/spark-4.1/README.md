# Iceberg tables in a Hive metastore, as Spark 4.1 leaves them

Goldens of IF-2 step 0 (design `0.4-hms-glue.md` §8): what Spark 4.1.4 with
`iceberg-spark-runtime-4.1_2.13:1.12.0` writes into a Hive 2.3.10 metastore. Read by
`crates/krishiv-catalogs/src/declared/hive_commit_tests.rs`.

- `hms/<step>.json`: the metastore's view of a table after each step (`parameters`, `tableType`, the
  storage descriptor's `cols`, formats, serde, `numBuckets`), read back with Spark's own
  `HiveMetaStoreClient`. Steps: `01-create` (14 columns, partitioned by `days(ts)`), `02-append`,
  `03-overwrite`, `04-setprop`, `05`/`06` a table with `engine.hive.lock-enabled=false`, `07-ctas`,
  `12b` after two writers raced (Java rebased the property change; no error).
- `hms/<step>.txt`: the text Spark raised (`08` create over an existing table, `09` drop of a missing
  one, `10` an existing namespace, `11`/`15` `DROP NAMESPACE` of a non-empty one, with and without
  `CASCADE`: Iceberg's `HiveCatalog` refuses both), the first line of a Java trace only.
- `metadata/t-0000N.metadata.json`: Spark's metadata files of table `t` for steps 01 to 04, so a test
  replays each commit from the same base and compares the parameters.

Normalised: the warehouse root is `file:/warehouse`; nothing else was changed (uuids, snapshot ids,
timestamps and the app ids in snapshot summaries are Spark's).

## Regenerating

No Docker on the lane hosts, so the metastore is the standalone one inside Spark's own jars (Hive
2.3.10, Derby):

1. Create the lock tables once: `TxnDbUtil.setConfValues(conf); TxnDbUtil.prepDb(conf)` against the
   Derby URL (for example from `jshell` with Spark's `jars/*` on the class path). Running the server
   with `hive.in.test=true` instead creates them but also turns on a test-only check that refuses
   Iceberg's lock request (`operationType=UNSET`).
2. Start `org.apache.hadoop.hive.metastore.HiveMetaStore -p 19083` with Spark's `jars/*`, and
   `-Djavax.jdo.option.ConnectionURL=jdbc:derby:;databaseName=<dir>;create=true`
   `-Ddatanucleus.schema.autoCreateAll=true -Dhive.metastore.schema.verification=false`
   `-Ddatanucleus.connectionPoolingType=HikariCP` (Spark ships no BoneCP)
   `-Dhive.async.log.enabled=false` (no LMAX disruptor jar) `-Dhive.metastore.warehouse.dir=file:///<wh>`.
3. `spark-submit --master 'local[2]' --jars iceberg-spark-runtime-4.1_2.13-1.12.0.jar
   tests/scripts/gen_iceberg_hms_fixtures.py thrift://127.0.0.1:19083 file:///<wh> <out>`, then copy
   `<out>` and `<wh>/db1.db/t/metadata/*.metadata.json` here with the warehouse root replaced.

## Interop against a real metastore (run by hand)

`tests/scripts/iceberg_hms_interop.py ... create` (Spark makes `interop.k` with two rows), then
`KRISHIV_HMS_INTEROP_URI=thrift://127.0.0.1:19083 KRISHIV_HMS_INTEROP_WAREHOUSE=<warehouse dir> cargo nextest run -p
krishiv-catalogs --features hive-session --run-ignored only -E 'test(a_real_metastore_takes_an_append)'` (Krishiv appends `(7, krishiv)`
under the metastore's lock), then `... read`. Run 2026-12-10 against the standalone Hive 2.3.10 metastore above: Spark
read `[(1, a), (2, b), (7, krishiv)]`, 3 snapshots, and its own append after it landed.
