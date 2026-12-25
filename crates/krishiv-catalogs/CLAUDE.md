# krishiv-catalogs

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).
**Real code:** P3 (PR-16, T020b, PB-07).

## Purpose
External catalogs behind `krishiv_plan`'s `Catalog` trait: the embedded SQLite catalog (read-write), the Hive metastore, Iceberg REST, Unity Catalog and AWS Glue (read-only unless a declaration sets `option.write`). A catalog is
input, not a trusted party (design `P3-lakehouse.md` §5.6): everything it returns is checked before anything reads it.

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-catalogs/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Layout
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- `src/location.rs` the locations a catalog returns
- HMS egress: `HmsConfig::egress` makes `HmsClient` dial only the resolved addresses the rule allows for the declared host
- `src/hive/` the Hive metastore: `types.rs` the structs of `hive_metastore.thrift` by field id, `limits.rs` the budget of one call
- `src/iceberg_rest/` the Iceberg REST read client, wire forms from the spec and the Java client at `apache-iceberg-1.12.0`
- `src/iceberg_rest/metric_views.rs`, `src/declared/metric_views.rs` metric views kept by the platform (`option.metricViewsUrl`)
- `src/http/` and `src/auth/` the layer the REST catalogs share
- `src/iceberg_rest/client/views.rs` the REST client's view calls: list, load, create, commit, rename, drop
- `src/declared/rest_views.rs`, `src/declared/sql_views.rs` creating and changing the views of a declared REST or SQL catalog
- `src/iceberg_sql/` Iceberg's JDBC catalog on a SQLite file, the one PyIceberg's `SqlCatalog` and Java's `JdbcCatalog` read
- `src/iceberg_hadoop/` `HadoopWarehouse`, Iceberg's file-system ("Hadoop") catalog layout; `commit.rs` its commit
- `src/opened.rs` the file or directory that is open goes through the location policy (`check_opened`, `anchored`)
- `src/sqlite/` the embedded catalog: `mod.rs` `SqliteCatalog`, `store.rs` the schema, rows and their JSON columns, `mvs.rs` (feature `mv-store`) the materialized view store
- `src/unity/` the Unity Catalog client for the OSS UC REST API; a drop renames to a private name first, never deletes by the table's own; managed-table Delta API calls in `client/managed.rs` (an unknown commit answer may have landed)
- `src/sigv4.rs` AWS SigV4 signing for Glue and Iceberg REST
- `src/glue/` the AWS Glue Data Catalog read-only client
- `src/declared.rs` `IcebergRestFactory`, the session registry's `iceberg-rest` factory
- `src/declared/store_options.rs` the store options `allowConfigKeys` lets an Iceberg REST catalog set
- `src/declared/sql.rs` `IcebergSqlFactory`, the `sql` factory
- `src/declared/sql_commit.rs` `SqlPointerStore`, the connector's `PointerStore` over a SQL catalog's row
- `src/declared/sql_ddl.rs` the DDL of a `sql` catalog; `src/declared/iceberg_ddl.rs` what CREATE and REPLACE TABLE, plain and `AS SELECT`, share with Hive and Glue
- `src/declared/table/staged.rs` `StagedCommit`, the one commit of a CTAS or REPLACE on a REST catalog
- `src/declared/hadoop.rs` `IcebergHadoopFactory`, the `hadoop` factory
- `src/declared/hadoop_commit.rs` `HadoopPointerStore`, the connector's `PointerStore` over `HadoopWarehouse::commit`, and its procedures' tables
- `src/declared/local_iceberg.rs` what `sql.rs` and `hadoop.rs` share: `MetadataReader`, `loaded`
- `src/declared/path_tables.rs` `PathCatalog`, Iceberg tables opened by their path (`load(path)`), every file confined to the table's directory
- `src/declared/path_commit.rs` `PathPointerStore`, the connector's `PointerStore` for a table opened by its path
- `src/declared/path_objects.rs` tables opened by their path on an object store: find, probe for conditional puts, commit
- `src/declared/unity.rs` `UnityFactory`, the registry's `unity` factory
- `src/declared/hive_commit.rs` `HmsPointerStore`, the connector's `PointerStore` over `HiveCatalog`'s pool
- `src/declared/glue_commit.rs` `GluePointerStore`, the connector's `PointerStore` over `GlueCatalog`'s client
- `src/declared/unity_commit.rs` `ManagedCommitter`, the Delta connector's `CatalogCommitter` over Unity's Delta API
- `src/declared/hive.rs` / `glue.rs` `HiveFactory` and `GlueFactory`
- `src/declared/unity_iceberg.rs` the `ICEBERG` tables of a declared `unity` catalog
- `declared/unity.rs` DDL: with `option.write = true` the built catalog has a write half
- Not here yet: scans of declared Unity CSV and partitioned Parquet tables, distributed reads of declared tables, a fuzz target for the Unity Catalog response parsers (only the Iceberg REST one exists: `fuzz/fuzz_targets/iceberg_rest_response.rs`)

## Invariants
- A refusal of a catalog-supplied location is a catalog fault, never `KRISHIV_INSUFFICIENT_PERMISSIONS`.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0028, 0046

## Tests
`cargo nextest run -p krishiv-catalogs --no-tests=pass` · `cargo nextest run -p krishiv-catalogs --features glue` (the Glue fixtures; the default set does not compile them) · `cargo clippy -p krishiv-catalogs --all-targets -- -D warnings`
