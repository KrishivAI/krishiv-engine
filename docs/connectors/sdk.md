---
description: "Write a batch source or sink in Rust against the Krishiv connector SDK: the traits, the gate, pushdown and writes. Experimental."
---

# Connector SDK

**Source: yes. Sink: yes.** Batch only, local execution. **Status:** experimental, behind `krishiv.experimental.connectorSdk`. The crate is `krishiv-connector-sdk` (re-exported as `krishiv::connector`), version line `0.0.x`; a trait change bumps it and there is no semver promise yet. This is the way to add a system in Rust that Krishiv has no connector for.

## The shape

A `Connector` has a name and opens a `Table` from options. A `Table` gives its Arrow schema, plans partitions (`plan_scan`), reads one partition as a stream of Arrow batches (`read`), and may take filters (`push_filters`) and writes (`begin_write`).

```rust
let session = Session::new()?;
session.conf().set("krishiv.experimental.connectorSdk", "true")?;
session.with_connector(Range)?;
let df = session.read().format("range").option("n", "10").load(Vec::<String>::new());
```

The complete connector is `crates/krishiv/examples/connector_range.rs`; run it with `cargo run -p krishiv --example connector_range`.

## What the engine does for you

- **Gate.** With the key off, reading a registered name fails. A name a built-in format already has is refused with `DATA_SOURCE_ALREADY_EXISTS`: a connector never shadows a built-in.
- **Paths of a read.** `read().format(name).load(paths)` hands them to `open` as `OpenRequest::paths`, as a write does (the `path` and `paths` options arrive there too, not among the options; naming the paths twice, as `option("path", x)` with `load(y)` or `save(y)`, is `KRISHIV_CONNECTOR_INVALID_OPTION`); two reads of different paths are different reads.
- **Partitions.** Each `Partition` is opaque bytes to the engine; every partition is read once, in parallel across drivers. A scan may have at most 1,048,576 partitions (the split ids a plan numbers for it); more is `KRISHIV_CONNECTOR_IO`. A query's partition ids are `u32`, so about 4,096 connector scans in one query use them up and the query fails with an internal error.
- **Projection and filters.** Filters stay above the scan unless the connector reports `FilterSupport::Exact` from `push_filters`, which runs once per plan, is not async and does no I/O (I/O belongs in `plan_scan`). `Inexact` and `Unsupported` filters are still applied by the engine. Only comparisons (`=`, `<`, `<=`, `>`, `>=`), `IN`, null tests and `AND`/`OR` over binary-collated strings and non-NULL plain literals reach the connector; `NOT`, `<>`, NULL literals and anything else stay above the scan.
- **What `Exact` promises.** The engine drops an exact filter, so the connector's answer is the query's result: return exactly the rows where the filter is TRUE under SQL three-valued logic (a comparison with a NULL column is unknown, and an unknown row is not returned), with Spark's floating point order (`NaN = NaN`, NaN above every number) and strings compared by UTF-8 bytes. `Filter::evaluate` is the reference implementation over an Arrow batch; answer `Inexact` when the store cannot keep these rules.
- **Writes.** `df.write().format(name).save(path)` appends (`Append`) or truncates and writes (`Overwrite`); a mode the table did not declare in `capabilities` is refused before anything is written. A non-empty `path` reaches `open` as `OpenRequest::paths`; `partitionBy` and `bucketBy` are refused. One writer task per driver, one commit with one message per partition, and exactly one job abort on any failure (a task's own failure or a cancel). A commit that returns `CommitError::StateUnknown` is not aborted, and a cancel that arrives while `commit` runs undoes nothing: the commit may have happened.
- **Schemas.** A batch a read returns is checked against the schema `Table::schema` declared (column count, names, types, and no null in a `NOT NULL` column); a batch that breaks it fails the query with `KRISHIV_CONNECTOR_IO` naming the connector. Only the top-level `NOT NULL` of a read and of a write is enforced; a null inside a nested field declared `NOT NULL` is not checked: nested field names and nullability (a list's `item`, a struct's inner fields) are the connector's choice, and a map is compared exactly, entry field names included. In 0.0.x a write takes exact schemas: the frame's columns are the table's, by name (case-insensitively) and in order, each of the table's logical type (the engine's `Utf8View` or `Decimal64` are not a difference); the connector gets the table's schema and arrays of its types. A frame of another column count (`INSERT_COLUMN_ARITY_MISMATCH`), a name the table lacks, in any order (`INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA`) or a type that differs (`INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`: cast the frame first) is refused before `begin_write`, and a null for a `NOT NULL` column fails the write (`NOT_NULL_ASSERT_VIOLATION`). Spark's by-name reordering and ANSI store assignment of a write are not done yet.
- **Access policy.** A session's access policy sees the statement (`read().format(name)`, `write().format(name)`), not what the connector reads or writes: a connector enforces its own authorization.
- **Memory.** A queued write batch is charged by `get_array_memory_size` of the batch as the connector receives it (after the conversion to the table's types), which counts the whole buffers behind a sliced batch; hand the engine compact batches when it matters.
- **Planning.** The driver asks a table once per query for `push_filters` and `plan_scan`, and deals the partitions to the tasks; a task gets its own partitions and never plans. Only partition and shared bytes cross to a task, so everything a read needs must be in them (or in the options `open` gets). A process runs a plan only with the connector registered in the same major version as the plan was made with, at the same minor version or a later one; otherwise the query fails with `KRISHIV_CONNECTOR_UNAVAILABLE`, which names both versions.
- **Snapshots.** When `Table::snapshot` returns a version, analysis stores it in the plan and the read opens the table with it (`OpenMode::Execute { snapshot, .. }`), so the query reads the version it was planned on.
- **Commits.** A write calls `begin_write` once, then `commit` or `abort` once. When `commit` returns `CommitError::StateUnknown`, the query fails with `KRISHIV_WRITE_COMMIT_STATE_UNKNOWN` and `abort` is not called: the data may be committed, so check the target before you write again.
- **Which options are hidden.** Every option value is hidden from plans, `EXPLAIN` and `system.queries` unless the connector declares the option in `Connector::options` without `sensitive`. A connector without an option table has all its values hidden, except the paths.
- **Errors and secrets.** A `ConnectorError` is reported by its kind: `KRISHIV_UNSUPPORTED_FEATURE`, `KRISHIV_CONNECTOR_INVALID_OPTION`, `KRISHIV_CONNECTOR_NOT_FOUND`, `KRISHIV_CONNECTOR_CANCELLED`, or `KRISHIV_CONNECTOR_IO` for `Io` and for an error with a class of the connector's own (its message is kept; its class and SQLSTATE are not). Every secret option value is removed from the message. A `Secret` has no `Display` and prints as `Secret(..)`.

## SQL: `USING name`

With the key on, a registered connector is also reached from SQL.

| Statement | What it does |
|---|---|
| `CREATE [OR REPLACE] TEMPORARY VIEW v [(cols)] USING name [OPTIONS (..)]` | reads the connector under the view's name |
| `CREATE TABLE [IF NOT EXISTS] t [(cols)] USING name [OPTIONS (..)]` | stores the name, the options and the schema in the catalog |
| `SELECT` from either | the same read as `read().format(name).load()` |
| `INSERT INTO t`, `INSERT OVERWRITE t`, `insertInto`, `writeTo(..).append()` | the usual resolution of an insert, then the connector's write |
| `DROP TABLE t` | removes the catalog entry; the connector is not called |

- A table keeps its options and passes them to `open` on every read and insert. Spark 4.2.0 passes a `CREATE TABLE` of a third-party source no options, only a temporary view; Krishiv differs on purpose.
- The schema is fixed when the table is created. A column list must be the connector's schema (names, order, types). Spark 4.2.0 accepts another list and may fail at the first read.
- `spark.sql.sources.default` does not name a connector: write `USING name`.
- **Secrets are refused** in `OPTIONS`, because the catalog stores them as plain text: `secret(...)`, a key that looks like a credential and a URL that carries one. A connector's other option values are stored unencrypted. To pass a secret, use `read().format(name).option(..)`. A store setting that only an administrator may change (an endpoint, a region, an account, a key file) is refused too.
- A connector's option values are all treated as sensitive: `DESCRIBE`, `SHOW CREATE TABLE`, `EXPLAIN` and the query history show `*********(redacted)` or the keys only.
- **Row filters and column masks** cannot be placed over a connector's table. A read by a principal whose `Select` the access policy answers with either is refused (`KRISHIV_INSUFFICIENT_PERMISSIONS`); column grants are asked for the whole table.
- Refused: `CREATE TABLE ... AS SELECT`, `REPLACE TABLE`, `saveAsTable`, `PARTITIONED BY`, `CLUSTER BY`, buckets, `LOCATION` (use `OPTIONS (path ..)`), a `CONSTRAINT`, `TRUNCATE TABLE`, `ANALYZE TABLE`, `DELETE`, `UPDATE`, `MERGE` and an `INSERT` into the temporary view.

## Manifest, test and discovery

A connector describes itself and can be tried out before a query uses it. All three are Rust calls on a session, need the key, and are not reachable from SQL or Python.

```rust
let limit = Duration::from_secs(30);
let manifest = session.connector_manifest("range")?;
let steps = session.test_connector("range", &[("n", "10")], limit).await?;
let tables = session.discover_connector("range", &[("n", "10")], &[], 100, limit).await?;
```

- **Manifest.** `connector_manifest` returns a versioned `Manifest`: the options (name, type, required, default, help, secret or not) and the `ConnectorProfile` the connector declares with `profile()` (status, authentication methods, network paths, read and write, the checks it has). It opens nothing.
- **Test.** `test_connector` checks the options (a required one that is missing, a value of the wrong type), then runs `check`. The result is one step per check: passed, failed or not run, with a message and, for a failure, a fix. A connector that declares no check is tested by opening it. A failed step is a result, not an error.
- **Discovery.** `discover_connector` lists at most the number of objects asked for, under a namespace or at the top level. A connector that does not implement `discover` answers with an error.
- **Limits.** Each call ends after the time limit given, and a secret option value is removed from every message, step and name it returns. A read-only session refuses a test and a discovery: both run the connector's code.

## Limits

No streaming, no distributed execution, no Python egress. See [Stability](../concepts/stability.md).
