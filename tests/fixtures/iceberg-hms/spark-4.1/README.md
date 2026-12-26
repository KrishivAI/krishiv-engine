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

The metastore is the standalone one inside Spark's own jars (Hive 2.3.10, Derby). These goldens were made without
Docker, by the steps below; `tests/scripts/metastore_interop.sh` runs the same metastore in a container:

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

## Interop against a real metastore and a Glue emulator

The nightly job `metastore-interop` runs `tests/scripts/metastore_interop.sh all DIR`: all the steps below.

`tests/scripts/metastore_interop.sh start DIR` starts one container of the Spark 4.1 image with the standalone Hive
2.3.10 metastore above and moto's Glue server, lets Spark make the tables, and prints the `KRISHIV_*_INTEROP_*`
variables to export. The metastore holds `interop.r` (Iceberg), `interop.p` (`USING parquet`), `interop.s` (`STORED AS
PARQUET`) and `interop.k` (the append test's own); Glue holds `interop.r`. With the variables set:

```text
cargo nextest run -p krishiv-catalogs --features hive-session,glue-session \
  -E '(test(a_real_metastore) | test(a_glue_emulator)) - test(a_real_metastore_shows_what_spark_appended)'
tests/scripts/metastore_interop.sh append-check DIR   # Spark reads Krishiv's append, then appends itself
tests/scripts/metastore_interop.sh stop DIR
```

- `a_real_metastore_gives_sparks_rows_past_a_dead_uri`: the rows Spark reads, with a dead address in the `uri` list.
- `a_glue_emulator_gives_sparks_rows`: the same through Glue. moto does not check request signatures.
- `a_real_metastore_takes_an_append`: Krishiv appends `(7, krishiv)` under the metastore's lock. `append-check`
  then has Spark read `[(1, a), (2, b), (7, krishiv)]` from 3 snapshots and append a row of its own.

Last run by hand 2026-12-23: the three tests and `append-check` passed.

Tables that Krishiv makes, with the same variables set and in this order:

1. `cargo nextest run -p krishiv-catalogs --features hive-session -E 'test(a_real_metastore_takes_ddl)'`: Krishiv makes
   the schema `interop_ddl` and its tables, writes one from two sessions at once, renames one and drops one.
2. `tests/scripts/metastore_interop.sh ddl-check DIR`: Spark lists and reads them, and appends a row to each.
3. The same `cargo nextest run` with `-E 'test(a_real_metastore_shows_what_spark_appended)'`: Krishiv reads
   Spark's rows.

Not run yet.
