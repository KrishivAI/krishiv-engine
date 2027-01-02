# krishiv-session

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).
**Real code since:** P2-T090 (session, configuration, catalog, DataFrame actions).

## Purpose
The session every API surface shares: configuration, the session catalog (temporary tables and views),
and the query pipeline (parse → analyze → optimize → physical plan → run). The Rust facade (`krishiv`, L7)
re-exports it; the Python facade and the Connect and Flight SQL servers (L6) wrap the same type.

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-session/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Key files
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- Paths are relative to this crate
- `src/lib.rs` public entry and re-exports; `public-api.txt` the reviewed public surface
- `src/session.rs` `Session` and the query pipeline entry; `session/run_query.rs` runs a planned query (admission, submit, the result stream)
- `src/pipelines.rs` declarative pipelines: `Session::pipelines`, `deploy`, `run` (`pipelines/run.rs`, the refresher `pipelines/refresh.rs`) and the lifecycle calls (`pipelines/lifecycle.rs`); `pipelines/writer.rs` `RunWriter`, the token, scope and request id of a run an orchestrator starts; `pipelines/marker.rs` the marker at a pipeline's storage
- `src/pipeline_graph.rs` the dataflow graph a Pipelines client defines before it runs: `PipelineGraphBuilder`
- `src/mv.rs` materialized views (design `0.4-M3-lake-mvs.md`): `mv/store.rs` `MvStore`, `MemoryMvStore`; `mv/refresher.rs` `MvRefresher`, the only way a view is refreshed; `mv/choose.rs` skip, incremental or full, and why; `mv/pending.rs` the root of a full refresh, and one a crash left; `mv/maintain.rs` refreshes from the sources' changes, on saved state; `mv/create.rs` `CREATE MATERIALIZED VIEW`; `mv/refresh.rs` full refresh into Delta; `mv/data_time.rs` up to when a view is complete; `mv/refresh/drift.rs` the drift check and repair; `mv/checks.rs` `system.materialized_view_checks`
- `src/delta/pins.rs` `Pins`: the Delta versions a piece of work must read
- `src/rows_reservation.rs` `RowsReservation`: the memory charge of the rows a refresh holds until its commit
- `tests/it.rs` the one integration-test binary
- `src/session_grant.rs`, `src/session_grant/schedule.rs` the platform's grant of a session: secret, slot, guard, renewal times
- `src/runtime.rs` `EngineRuntime`: what one process shares — executor, memory root, spill directory
- `src/call.rs` `CALL`: argument binding, the access checks before a procedure runs, the cache refresh after it
- `src/cancel.rs` `CancelReason` and its error, applied through `QueryContext::cancel_with`, and `Deadlines`, the runtime's one timer task
- Per-query limits a session cannot raise: `admission.rs` `QueryLimits` on the `Permit`
- `src/admin_groups.rs` the resource group side of the admin API
- `src/admin_view.rs` `SessionInfo` / `QueryInfo`, the rows of `system.sessions` / `system.queries` as plain data with their owner
- `src/action.rs` the cancellation of an action before its query exists
- `src/history.rs` the runtime-wide `system.queries` rows, the public `QueryId` and `QueryOptions`
- `src/events.rs` the query event stream: `QueryEvent` with a `UsageRecord` on the end events, `EventSink`, the runtime's `EventBus` and `JsonLinesSink`; `events/audit.rs` `AuditEvent`, the audit events; `events/uses.rs` `StatementUses`, what a statement read and wrote; `events/wrote.rs` the outcome of its writes; `events/openlineage.rs` the OpenLineage sink (`dataset.rs` names, `http.rs` transport); `catalog/identities.rs` which table version each scan reads
- `src/events/http.rs` (feature `events-http`) the HTTP sender of the event file (EN-B1, experimental)
- `src/partition_advice.rs` partition advice from the persisted history
- `src/profile_history.rs` the persisted query history
- `src/records/` the in-memory record store behind `system.query_history` and `system.usage`, fed by the event bus
- `src/sessions.rs` the runtime's session registry
- `src/streams.rs` the runtime's streaming query registry behind `system.streams` (S16: metrics, `freshness_ms`, `backfill_ratio`, `state_hint` from `streams/advisor.rs`) and `register_gauges`, the aggregate `krishiv.stream.*` scrape gauges
- `src/ingest_streams.rs` the runtime's push ingest calls behind `system.ingest_streams`
- `src/stream/mod.rs` (feature `streaming`) `StreamingQuery`, its status and progress, `Session::streams`
- `src/stream/registry.rs` the process's active streaming queries: admission, the query's thread, how a run ends
- `src/stream/manager.rs` `StreamingQueryManager`, the queries of one session
- `src/stream/run.rs` `start`: one query from its lowered plan to its handle, with a temporary checkpoint or the user's folder
- `src/stream/env.rs` the driver's `DriverEnv` over a query's handle
- `src/stream/rights.rs` `Rights`, a running query's rights checked again between epochs
- `src/work_clock.rs` `WorkClock`: the runtime's work and since when it has none (`idle_since_ms`)
- `src/information_schema.rs` `information_schema.catalogs|schemata|tables|columns|views|routines` of `spark_catalog`
- `src/conf.rs` configuration snapshot taken per query
- `src/spark_catalog.rs` `Session::catalog()`: `Database`/`Table`/`Column`/`Function` structs
- `src/catalog/declared.rs` the declared-catalog tables one query loads, by name, version and options
- `src/function_commands.rs` `DROP [TEMPORARY] FUNCTION` and `REFRESH FUNCTION` with Spark's refusals
- `src/streaming.rs`, `src/streaming/{reader,writer}.rs` (feature `streaming`, DS-2) `Session::read_stream` / `DataFrame::{is_streaming,write_stream}`: `DataStreamReader` and `DataStreamWriter` with Spark's refusals
- `src/stream/start.rs` `start`: from the writer's request to a running query, its source and its sink
- `src/stream_sources.rs` `StreamSourceFactory` and the stream sources registered on the runtime
- `src/catalog.rs` session catalog
- `src/read_files_call.rs` `read_files(path, format => 'excel')` rewritten into the file read
- `src/diagnostics.rs` what a query's diagnostic bundle reads, with no statement value in it
- `src/catalog/frozen_reads.rs` a DataFrame keeps the temporary views it was made from
- `src/catalog/pinning.rs` pins the temporary views a stored plan reads to the definitions they have now
- `src/delta.rs` Delta tables in the session: `spark.read.format("delta").load(p)`, `` delta.`p` ``; ALTER with column mapping (`tests/delta_schema_evolution.rs` against `SCHEMA-EVOLUTION.json`)
- `src/lance.rs` (feature `lance`, off by default) Lance tables read by path: `spark.read.format("lance").load(p)`; `lance/reads.rs` opens them before planning; `lance/vector_search.rs` rewrites `VECTOR_SEARCH(...)` into a read with a top-k, `lance/text_search.rs` `SEARCH(...)` and `HYBRID_SEARCH(...)` into scans that score by BM25
- `src/lance/declared.rs` a declared catalog's table marked `table_type=lance` (`LoadedDeclared::lance(meta, location)`): columns and rows from the dataset at the location, no writes; refused by name without the feature
- `src/table_commands/lance.rs` `CREATE TABLE .. USING lance LOCATION`, Lance temporary views and the refused Lance DDL; `located.rs` what it shares with `delta.rs`. A Lance table's columns come from its manifest (`QueryCatalog::manifest_meta`, `Session::with_manifest_columns`), never from the catalog's copy
- `src/table_commands/lance_index.rs` `SHOW INDEXES` and `ALTER TABLE .. CREATE | DROP | OPTIMIZE INDEX` on Lance tables, refused by name on every other table
- `src/table_root.rs` what the Delta and Lance reads share: the folder a read names, its query key and refusals
- `src/jdbc_read.rs` (feature `jdbc`) `spark.read.format("jdbc")`: the server is asked for the columns, the scan reads it
- `tests/jdbc_read_live.rs` (feature `jdbc`, ignored) that read from a running PostgreSQL server, `KRISHIV_TEST_POSTGRES_URL`
- `src/jdbc_write.rs` (feature `jdbc`) `df.write.format("jdbc")` and `DataFrameWriter::jdbc`: PostgreSQL, MySQL, SQL Server
- `tests/jdbc_write_live.rs` (feature `jdbc`, ignored) that write into a running PostgreSQL server, `KRISHIV_TEST_POSTGRES_URL`
- `tests/jdbc_write_secrets.rs` (feature `jdbc`) the password of a write is in no error, log, event or plan
- `src/carrier.rs` decimals and calendar intervals at the session's edges
- `src/dead_letters.rs` the `<target>__bad` table of a batch write (`onBadRecord=dead_letter`)
- `src/local_relation.rs` `Session::local_relation(ipc, user_schema)`
- `src/view_schema.rs` schema binding modes of permanent views
- `src/view_session_refs.rs` the objects of the session a permanent view may not reference
- `src/table_functions.rs` `Session::table_function`, a table-valued function called with columns (`spark.tvf`)
- `src/dataframe.rs` DataFrame transformations and async actions
- `src/functions/generated/` the generated builders, re-exported from `functions`
- `src/progress.rs` `progress` samples of running queries (`LiveProbe`, `LiveUsage`, the sampler thread)
- `src/query_fold.rs` the bookkeeping around one running query
- `src/admission.rs` the admission seam: `AdmissionController::admit(&QueryRequest) -> Permit` asked once per query in `run_on_query_logged`
- `src/store_catalog.rs` `StoreCatalog`: the in-memory `CatalogStore` as a `krishiv_plan` `Catalog` and `CatalogWrite`
- `src/resource_groups/` `ResourceGroups`, an `AdmissionController` over a Trino-shaped group file, selectors, and the tree with its dispatcher
- `src/dataframe/merge.rs` `DataFrame::merge_into` and `MergeIntoWriter`, run through the SQL merge
- `src/dataframe/keeping.rs` `DataFrame::keeping`: resources a frame owns (a Python data source's `SourceGuard`); `hold`: a frame takes over what another it reads owns
- `src/dataframe/metadata.rs` `DataFrame::schema_for_metadata` / `analyzed_for_metadata`
- `src/dataframe/input_files.rs` `DataFrame::input_files` (Spark's `inputFiles`)
- `src/dataframe/changes.rs` `DataFrameReader::changes`: the option checks and the refusal
- `src/dataframe/pairs.rs` nearest-by joins and `zip`
- `src/dataframe/subquery.rs` lateral joins and frames as subquery columns (`scalar`, `exists`, `Column::is_in_query`)
- `src/access.rs` `StatementInfo` / `Session::statement_info`, write/DDL checks, `Session::authorize_privilege`, the `krishiv::audit` denial record
- `src/egress.rs` the runtime's egress policy from `krishiv.io.egress.*`, the store clients' scope from the admin-set `fs.*` endpoints
- `src/catalog_decl.rs` `CatalogDeclarations::parse`
- `src/catalog_stores.rs` `CatalogStores`, the places a declared catalog may open as its root
- `src/catalog_registry.rs` `CatalogFactory`, `CatalogDeps`, `CatalogSetup`, `CatalogRegistry`, `DeclaredView`
- `src/secrets.rs` + `src/secrets/` the secret scopes behind `secret('<scope>', '<key>')`: declarations, providers, `SessionSecrets`, `check_server_secrets`
- `src/catalog_registry/views.rs` `CallerSqlViews`, the view half of a declared catalog
- `src/table_commands/declared_sql_views.rs` `CREATE VIEW` / `ALTER VIEW` of a declared catalog's view; `src/table_commands/view_query.rs` the query of any `CREATE VIEW`
- `src/catalog/expand/catalog_views.rs`, `src/session/expansion.rs` reads of views a declared catalog stores: loaded in rounds, each once per query
- `src/introspection/catalog_views.rs` SHOW / DESCRIBE of a catalog's view; `src/command/drop_view.rs` `DROP VIEW` of one
- `src/system_catalogs.rs` `system.catalogs`: visible catalogs only, never a URI or credential
- `src/analyze.rs` `Session::analyze` / `analyze_plan` and `Analysis::to_json`, the `krishiv.analyze.v1` document
- `src/check_statement.rs` `Session::check_statement`: what a run would ask the policy, without a run (ADR 0077)
- `src/auth/` server authentication: `Role`, `Credentials` / `Authenticated` / `AuthFailure`, `basic.rs` `basic_header`
- `src/auth/mcp*.rs` tokens for `/mcp` only: the `McpAuth` facade, token rules, the local ES256 issuer
- `src/auth/revocations.rs` the process's one list of revoked token ids and principals, for every surface
- `src/session/builtins_only.rs` a session that refuses user functions and Python data sources before their code runs
- `src/grants/` the `grants` provider: `Grants` and `GrantsPolicy`
- Read-only sessions: `Session::new_read_only_session_as_with_profile` / `new_read_only_session_with_profile` wrap the policy (`access.rs`, `tests/read_only_use.rs`, `tests/access_audit.rs`)
- `src/access/canonical_path_tests.rs`, `src/access/read_only_refusal_tests.rs` unit tests of `access.rs`
- `src/access/audit_records.rs` the `krishiv::audit` records
- `src/access/statement_context.rs` `StatementContext`
- `src/access/app.rs` app sessions (DP-E2): `AppPolicy`, `Session::refuse_app`; `src/auth/scope.rs` `ScopeGuard` (`krishiv.auth.oidc.scopeCheck`); `tests/app_sessions.rs`
- `src/access/analysis_stage.rs` `AnalysisStage`
- `src/access/intersection.rs` `IntersectionPolicy`
- `src/metric_view.rs` `parse_metric_view_yaml`, and `metric_view_outline` for the catalog crates
- `src/access/quiet_policy.rs` `QuietPolicy`
- `src/lerobot.rs` `format("lerobot")`: LeRobot datasets as tables, a plan rewrite after view expansion
- `src/table_commands/metric_view.rs` `exec_create_metric_view`
- `src/table_commands/declared_views.rs` metric view create, drop and refusals on a declared catalog; `src/catalog_registry/views.rs` `CallerViews`
- `src/catalog/expand/declared_views.rs`, `src/session/declared_views.rs` reads of a declared catalog's metric view: found in one analysis, inlined in the next
- `src/partition_keys.rs` the partition columns of `key=value` directories, for a `CREATE TABLE... LOCATION` without columns
- `src/partitions.rs` partitioned and bucketed tables; `partitions/paths.rs` partition directory names
- `src/column_stats.rs` `ANALYZE TABLE.. FOR COLUMNS`
- `src/table_commands/row_level.rs` copy-on-write `DELETE`/`UPDATE` on a table whose provider offers `TableProvider::row_level`
- `src/table_commands/row_level/hidden_columns.rs` the columns a row-level statement reads beside the table's: row lineage, file, position
- `src/table_commands/row_level/nested.rs` struct-field assignments of an `UPDATE` as one assignment per column
- `src/table_commands/write_helpers.rs` column type checks and writer helpers shared by the table writes
- `src/table_commands/delta_evolution.rs` schema evolution of `INSERT`, DataFrame writes and `MERGE` into Delta tables
- `src/table_commands/merge.rs` copy-on-write `MERGE INTO` over the same `RowLevelTable`, generic over the table
- `src/table_commands/delta_optimize.rs` (feature `delta`) `OPTIMIZE [FULL] [ZORDER BY]` and `REORG TABLE .. APPLY (PURGE)` on a Delta table; tests `tests/delta_optimize.rs`; `optimize_off.rs` refuses both without the feature
- `src/table_commands/ingest.rs` `Session::ingest`
- `src/table_commands/declared_writes.rs` writes into a declared catalog's table: `INSERT`, and the target of a row-level statement, a branch included
- `src/table_commands/push_ingest.rs` `Session::open_push` and `PushIngest`; `push_group.rs` the commits push ingest streams share
- `src/table_commands/files.rs` a managed table's directory
- `src/table_commands/alter_columns.rs` `ALTER`/`CHANGE COLUMN` on session-catalog tables, and the refusals of `ADD`/`DROP CONSTRAINT`
- `src/table_commands/declared_alter.rs` (+ `declared_alter/fields.rs`: `REPLACE COLUMNS`, partition fields, write order, identifier fields) `ALTER TABLE` columns and properties and `COMMENT ON TABLE` on a declared Iceberg catalog's table
- `src/table_commands/assign.rs` an `INSERT`'s column matching, `can_store` and `overflow_in_table_insert`
- `src/char_write.rs` the write side of `CHAR(n)` / `VARCHAR(n)` columns and `output_columns`
- `src/result_cache.rs` the result cache of an engine runtime
- `src/dataframe.rs` `DataFrameWriter` and `DataFrameWriterV2`
- `src/observation.rs` + `src/dataframe/observe.rs` `Observation` and `DataFrame::observe`
- `src/dataframe/trial.rs` `DataFrame::trial_analysis` and `trial_analysis_for_record`: an analysis whose read denials write no audit record.
- `src/dataframe/relist.rs` runs an action again when a listed file is gone before the first row
- `src/explain.rs` EXPLAIN and `DataFrame::estimate`
- `src/cache.rs` the session relation cache; `cache/tier.rs` where an entry lives and `CacheSpill`, the `relation_cache` consumer's `Spillable`
- `src/system.rs` the reserved `system` catalog
- `src/system/capabilities.rs` the rows of `system.capabilities`: build, stored formats, surfaces, cargo features
- `src/config_defaults.rs` `EngineRuntime::set_config_defaults` / `config_defaults` and `config_listing`
- `src/system_groups.rs` the `system.resource_groups` table
- `src/system_pipelines.rs` the `system.pipelines` and `system.pipeline_runs` tables
- `src/python_udfs.rs` the session's Python UDF registrations and the encoded name of an unregistered UDF's call
- `src/wasm_udfs.rs` `CREATE TEMPORARY FUNCTION ... LANGUAGE`: the session's WebAssembly functions
- `src/js_udfs.rs` `LANGUAGE JAVASCRIPT | TYPESCRIPT`: from the body to the setup of the JavaScript module
- `src/partitioned_source.rs` a registered source read partition by partition
- `src/python_sources.rs` the table of a Python data source's load
- `src/telemetry.rs` the `krishiv.query` span each action of a `Session::sql` frame runs
- `src/otlp.rs`: `OtlpTracing`, `encode_metrics` and `OtlpMetrics`
- `src/agent.rs` the `krishiv.agent-result` v1 formatter plus the shared Spark-style value renderer
- `tests/session.rs`, `tests/explain_analyze.rs`, `tests/spill.rs`, `tests/tpch_q1.rs` and `tests/window_goldens.rs`

## Writers (Spark 4.0 `DataFrameWriter` is the reference)
- `saveAsTable` modes: `errorifexists` fails on an existing table, `ignore` leaves it, `append` adds by column name (a view, another format (the writer's default is `spark.sql.sources.default`), another column count or names, partitioning or bucketing are Spark's `_LEGACY_ERROR_TEMP_1158`, `1159`, `1161`-`1164`, checked in that order; bucketing is compared as options, so no `bucketBy` into a bucketed table is 1164), `overwrite` drops and recreates. `insertInto` is by position: `append`, `ignore` and `errorifexists` all append, `overwrite` is `INSERT OVERWRITE`. The format defaults to `spark.sql.sources.default` when `format()` was not called.
- The file formats the engine writes are Parquet, CSV, JSON, Avro, XML (`read.xml`, `format("xml")`; `rowTag` required, `XML_ROW_TAG_MISSING` otherwise), ORC (`lzo` and `brotli` are `KRISHIV_UNSUPPORTED_FEATURE`), Excel, LibSVM and text (one string column).

## Extension points
- New DataFrame action: an async method in `src/dataframe.rs` running on the session executor; transformations only build IR.
- New config key: add it to the typed registry in `krishiv-common` (see that crate's map).

## Invariants
- One pipeline: no API surface plans or runs queries any other way.
- Nothing a config doc calls process-wide is built per session: it lives on `EngineRuntime` (the 50-session test in `tests/runtime.rs` checks it).
- Each query reads a snapshot of the configuration; a concurrent `conf().set` never changes a running query.
- Transformations only build IR; actions are `async` and run on the session's executor, so they work from
  any runtime. Dropping an action's future or result stream cancels its query.
- SQL-bodied temporary functions live in a per-session map (`sql_functions.rs`) replaced on every change (never edited); a
  query takes the map when it starts and reads one snapshot, and every change bumps the registry version.
- The IR is reachable only behind the `unstable-ir` feature (not covered by semver).
- A read of a permanent view analyzes the view's query once on its own (`Session::check_stored_views`) before the whole query, so its binding mode can check types and names (`INCOMPATIBLE_VIEW_SCHEMA_CHANGE`, `CANNOT_UP_CAST_DATATYPE`); `TYPE EVOLUTION`/`EVOLUTION` views store their new schema only after the whole query analyzed, with a compare-and-swap (a concurrent change wins). Difference from Spark (whose `ViewSyncSchemaToMetaStore` runs in every analysis, `.schema` too): a metadata analysis (`schema_for_metadata`, Connect `AnalyzePlan`, any role) returns the evolved schema but never stores it, since an `AnalyzePlan` must not write the catalog; the next ordinary query stores it (`views_schema_binding` `a_metadata_analysis_never_stores_the_evolved_schema`).
- Access control: one principal and one `AccessPolicy` per session, for life. Reads are checked in analysis; what a statement writes, creates or drops (`krishiv_sql::statement_targets`) is checked in `sql` before it is dispatched, and `df.write` paths before `DirectoryWrite::begin`, all through `krishiv_plan::analyzer::authorize` (fail closed, 42501, no reason, no existence oracle). Permanent views are inlined before binding, so `authorize_reads` asks the policy about every catalog-store lookup in plan order before any read (name as written and folded, then the view securable); a failure inside a stored view's text is raised only after that. The views read by the body of a SQL function a query calls are asked about after Bind (`authorize_body_reads`; the denial comes before the result or any failure in the view's text, but the tables inside the view are loaded first). Every denial logs one `krishiv::audit` record. A local path is asked of the policy, and named in the audit record, with its links resolved; the 42501 the caller sees names it as written, `..` folded from the text only (`access::Checked`), never anything read from the file system. Accepted: a path that cannot be resolved is denied without asking the policy, so with a remote policy it is answered faster than a missing one (a timing difference only; class and text are the same). Deny-all and inverse matrices: `tests/access_policy.rs` (merge-blocking).
- `#![forbid(unsafe_code)]`; no `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class
  and SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0003, 0005, 0026, 0027, 0037, 0038

## Tests
`cargo nextest run -p krishiv-session --all-features` · `cargo clippy -p krishiv-session --all-targets --all-features -- -D warnings`

## Split modules (T193)
Files split to stay under 2,000 lines; the parent file keeps the types and the entry points. `catalog/session_catalog.rs` holds `SessionCatalog`'s methods (temporary tables and views, current catalog, namespace, SQL path). `catalog/view_checks.rs` holds a new view's reference checks (`check_view_cycle`, `reads_temporary`, `session_view_name`).
- `session/` `env.rs` (`QueryEnv`, parser options), `spill.rs` (per-query spill scopes, `WriteTarget`), `writes.rs` (write helpers), `ops.rs` (more `impl Session`, `on_executor`, `AbortOnDrop`, the admission wait `admit` / `admit_query`), `planning.rs` (`physical`, `physical_inspected`, `physical_traced`: files, optimizer, physical plan), `cache_commands.rs` (`clear_cache`, `uncache_table`, `refresh_table`, `refresh_files`, `cache_reserved`), `plan_frames.rs` (feature `unstable-ir`: `plan_frame`, `plan_statement`, the `spark.sql` statement a `from_plan` frame lists its runs under), `definer.rs` (`authorize_definer`: a `SQL SECURITY DEFINER` view's query read as its definer, bound through `ViewCatalogs`, with the stored functions its text calls and what their bodies look up asked of the definer, those of nested definer views' texts left to their own definers (`QueryFunctions::definer_scope`, review r5 M7, r6 M8/m1), and each body's own lookups and calls asked of its function's owner too (r7 M9); `authorize_body_reads`: the reader's body lookups, without the bodies only definer texts reach, a definer view's text read in a body redacted as a definer failure; `definer_failure`: what its reader is told; `check_stored_views`: the schema binding of the stored views a query inlined; `prepare_function_bodies`: the same for the views read by the SQL function bodies the query can reach (`CalledNames`), whose outcome counts only when the function is called), `view_table.rs` (`record_views`: where each inlined view landed, the read report, the views' securables; `authorize_client_code`: `Usage` on `System("udf")` for a query that calls a Python or WebAssembly function or reads a client's data source, by name or through a view, asked in every analysis and always recorded, so a read-only session refuses it; a metadata analysis asks it for a data source only, since typing a function's call runs nothing, and `explain.rs` asks before it plans one (`authorize_planned_functions`); not for an embedder's `register_batch_source` or a memory sink (`catalog.rs` `SourceCode`)); `catalog/expand.rs` (view expansion; a stored view's bare scalar and table function calls are qualified through its frozen path or namespace, `StoredViews::qualify`/`qualify_table`, review r5 Z1, r6 R6-1; a stored function body's under the body rule, `StoredViews::stored_body`, r7 R7-1), `command/tests.rs`, `command/frames.rs` (`string_frame`, the command result frames); `dataframe/reader.rs` (`DataFrameReader`, with the user schema of `schema`/`schema_ddl`); `dataframe/boxed.rs` (`collect_boxed`, `schema_boxed`, `execute_stream_boxed`: the `async fn`s as boxed futures compiled once in this crate, for callers in other crates such as the console, with `Session::sql_boxed`); `dataframe/writer.rs` (`DataFrameWriter`, `DataFrameWriterV2`); `table_commands/` `owned_directory.rs` (`OwnedDirectory`), `create.rs` (create, drop, truncate, analyze, row-level changes), `writes.rs` (INSERT, saveAsTable, v2 writes), `write_types.rs` (the column types a write can bucket and sort by), `namespace_names.rs` (the namespace a command names: Spark's refusals per command, 4.3.0; `nested_namespace` / `Session::refuse_nested_name` refuse a table, schema or function name with too many namespace parts, 4.2.0 and 4.3.0).

## Vector carrier (P3-T075)
A column registered or read as `FixedSizeList<float|double, N>` runs as a vector carrier; callers, UDFs and `collect` see Spark `array<float>` (a plain list). Tests: `tests/vector_carrier.rs` (plain-list read, array functions, hash/equality, UDF edge, unions, Parquet path vs table).

## Metric views (P3 4.2-MV, design note `P3-metric-views.md` §3)
A metric view is a stored `ViewDef` with `kind: ViewKind::Metric` (`ViewDef::is_metric`): `sql`/`written` hold the
YAML, never a query. Rule: a site that parses `view.sql` as SQL or reads a SQL view's binding fields branches on
the kind; every other `.view` read treats it as a view. Branches (4.2.1/4.3.0 goldens, `tests/metric_views.rs`):
| Site | Metric view |
|---|---|
| `catalog/expand.rs` `inline_metric` | A `PlanNode::MetricViewRead`: the YAML read again under the captured parse options, the source with its filter lowered as `SELECT * FROM source [WHERE filter]` and expanded in the reader's context, which inside an ordinary view is that view's namespace and path (Spark 4.2.1 run: `a.v` over `a.mv` read from `b` gives `a.t`'s rows), each dimension and measure lowered alone with its stored name, type and nullability; never parsed as SQL. `session/planning.rs` `physical_with` calls `krishiv_plan::analyzer::refuse_unplannable` first. |
| `introspection.rs` `table_information` (DESCRIBE EXTENDED, SHOW TABLE EXTENDED) | `Type METRIC_VIEW`, `Comment`, `View Text` = YAML, `Language YAML`; no binding rows. |
| `introspection.rs` SHOW CREATE TABLE | `UNSUPPORTED_SHOW_CREATE_TABLE.ON_METRIC_VIEW`; `AS SERDE` Spark's internal error. |
| `introspection.rs` SHOW PARTITIONS | `EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE`. |
| `table_commands/create.rs` `drop_named_table` | `DROP TABLE` drops it. |
| `table_commands.rs` `drop_stored_view` | `DROP VIEW` drops it; on a table, requiredType `VIEW or METRIC_VIEW` from 4.2 (`VIEW` before). |
| `table_commands.rs` `exec_alter_view` | `RENAME TO` keeps kind and column metadata (`rename_table`); `AS query` keeps the kind. |
| `table_commands.rs` `altered_table` | Partition actions `EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE`; others `USE_ALTER_VIEW` with a bare `ALTER TABLE`. |
| `table_commands/writes.rs` `stored_table_for` | INSERT `UNSUPPORTED_INSERT.RDD_BASED`, ANALYZE `UNSUPPORTED_FEATURE.ANALYZE_VIEW`, TRUNCATE etc. `NO_ALTERNATIVE`. |
| `spark_catalog.rs` `table_of` | Table type `METRIC_VIEW`. |

A metric view of a declared catalog is not a `ViewDef`: the catalog keeps it (`CallerViews`), and
`table_commands/declared_views.rs` writes Spark's v2 answers (`tests/declared_metric_views.rs`).
A read is analyzed again once the catalog said a name is a metric view (`session/declared_views.rs`); not inside a
`SQL SECURITY DEFINER` view or a stored function body, where it reads as missing.

Unchanged, as a view: `access.rs`/`grants/` (`Securable::View`), `result_cache.rs`, `session/definer.rs`,
`store_catalog.rs` (v2 `TableKind::View`), `view_schema.rs` (never reached: the read is refused first),
`sql_functions.rs`, `catalog.rs` lookups.
