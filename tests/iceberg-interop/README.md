# Iceberg interop: PyIceberg and Krishiv, both ways

F5-PYI step 1. PyIceberg creates tables and writes them to Apache's REST fixture (`apache/iceberg-rest-fixture`,
the digest `nightly.yml` pins, a host folder as the warehouse). The embedded Krishiv Python session reads them,
joins them with each other and with a Parquet table, aggregates, and the rows are compared with PyIceberg's own scan.
No UDFs: data and metadata checks only.

F5-PYI step 2 (`test_krishiv_writes.py`) goes the other way on the same REST fixture: PyIceberg creates the table,
a Krishiv session with `krishiv.catalog.lake.option.write=true` writes it, and PyIceberg reads it back, checking rows,
schema, partition spec, snapshot summary (operation, `added-records`, `total-records`) and the data files' partition
values. Covered: `INSERT INTO` (twice), a partitioned append, `writeTo().append()`, `INSERT OVERWRITE` (the old
snapshot stays readable), commits interleaved with PyIceberg's, a session without the write option (refused), and
`CREATE TABLE` (refused).

Covered: unpartitioned and partitioned tables, several snapshots, schema evolution (add and rename a column),
deletes and an overwrite, iceberg-iceberg and iceberg-Parquet joins, aggregates.

Known gaps, pinned by tests so a fix shows up as a failure to remove the marker:

- Krishiv's data files embed an Arrow schema whose string columns are `string_view`. pyarrow cannot filter one by a
  string literal, nor merge it with a `string` column of a file PyIceberg wrote, so a PyIceberg row filter on a string
  column and a scan over files of both writers fail (`test_string_filter_reads_krishiv_written_rows`,
  `test_pyiceberg_scan_over_files_of_both_writers`, strict `xfail`). Plain scans, partition pruning and the file
  metadata work.
- `CREATE TABLE` needs an `iceberg-rest` catalog with `option.write` (docs/connectors/iceberg.md). Most tests here have
  PyIceberg make the table; `test_pyiceberg_reads_a_table_krishiv_created` has Krishiv make it.
- A session temp view is not found when `krishiv.catalog.default` names a declared catalog, so the suite qualifies
  names as `lake.<namespace>.<table>` and sets no default.

Why embedded, not `krishiv server`: server mode refuses a `file://` location a remote catalog returns
(`KRISHIV_CATALOG_LOCATION_REFUSED`). The suite needs a local warehouse, so it uses the embedded session.
A session caches a table's metadata for 30 s and a declared catalog has no `REFRESH TABLE`: a commit made after the
first read needs a new session.

## Run

```text
cd tests/iceberg-interop
# a Krishiv wheel or a dev build in the same interpreter (cd python && maturin develop), then:
uv run pytest
# a fixture that is already running instead of starting a container:
KRISHIV_ICEBERG_REST_URL=http://127.0.0.1:8181 KRISHIV_ICEBERG_WAREHOUSE=file:///path/to/warehouse uv run pytest
```

`uv.lock` pins PyIceberg (the current release); CI also runs the previous minor and publishes the matrix in the job
summary (`.github/workflows/iceberg-interop.yml`). The container the suite starts is named
`krishiv-pyi-interop-<pid>` and is the only one it removes.

## SqlCatalog on one SQLite file (IF-2a)

PyIceberg's `SqlCatalog` and Krishiv's declared `sql` catalog open the same `catalog.db` (IF-2a PR 1).

- `test_a_*`: PyIceberg writes a partitioned table, Krishiv reads it (rows checked against PyIceberg's own scan), sees a
  later PyIceberg commit, and time-travels to the first snapshot with `VERSION AS OF`.
- `test_b_*`: with `option.write = true`, Krishiv appends to a table PyIceberg created, and creates, renames and drops
  tables and schemas that PyIceberg then loads, appends to or no longer finds.

PyIceberg is pinned in `uv.lock`. CI runs the suite on the abi3 wheel leg of `ci.yml` (`wheels`); locally:

```sh
uv sync --frozen --project tests/iceberg-interop
uv pip install --python tests/iceberg-interop/.venv/bin/python dist/krishiv-*.whl
tests/iceberg-interop/.venv/bin/pytest tests/iceberg-interop
```

## Apache Polaris (IW-6)

`test_polaris.py` runs `apache/polaris` (pinned digest, in-memory persistence, a FILE catalog on a host folder mounted at
the same path) and checks OAuth2 client credentials both ways: PyIceberg writes and Krishiv reads; Krishiv appends
(`option.write=true`) and PyIceberg reads (integer columns only, the `string_view` gap above); a wrong secret is refused.
Krishiv's side uses `auth = client-credentials` with `clientId`, `clientSecret` (`env:NAME`), `tokenEndpoint` and
`scope = PRINCIPAL_ROLE:ALL`; the token endpoint is `http://`, so `allowInsecure = true` (embedded session).
Polaris refuses to start with in-memory persistence and the FILE type unless `polaris.readiness.ignore-severe-issues=true`.
Marked `docker`.

## Lakekeeper (IW-6)

`test_lakekeeper.py` runs PostgreSQL, MinIO (`cgr.dev/chainguard/minio`) and Lakekeeper in Docker (Lakekeeper has no
local-file warehouse, only S3, ADLS and GCS). Lakekeeper is on the host network so the endpoint it vends is reachable from
the test process. Warehouse `kwh` has STS on (MinIO's), so PyIceberg and Krishiv get vended credentials; warehouse `swh`
has remote signing, which Krishiv refuses on read (`KRISHIV_UNSUPPORTED_FEATURE`). Findings:

- Krishiv ignores the `s3.endpoint` a catalog vends unless the declaration allows it. With `storage = vended`, a MinIO or
  other non-AWS store needs either `allowConfigKeys = s3.endpoint,s3.path-style-access,client.region` or the session's
  `fs.s3a.endpoint` (and `fs.s3a.path.style.access`); with neither, reads go to `s3.us-east-1.amazonaws.com`. The suite
  covers both ways.
- Same `string_view` limit as above: appends are integer columns only.

## Project Nessie (IW-6)

`test_nessie.py` runs Nessie (pinned digest, in-memory version store, no authentication) and MinIO in Docker and talks to
Nessie's Iceberg REST endpoint (`/iceberg`): PyIceberg writes and Krishiv reads; Krishiv appends (`option.write=true`) and
PyIceberg reads (integer columns only). The session declares `storage = allowed-prefixes` with static `fs.s3a.*` keys.
Nessie's table config names PyIceberg's `FsspecFileIO` even for a client that asks for another, so the test swaps in
`PyArrowFileIO` (s3fs is not a dependency here). Marked `docker`.

## Users without rights (Lakekeeper, OpenFGA, Keycloak)

`test_lakekeeper_permissions.py` starts a second Lakekeeper with OpenFGA rules, Keycloak for the sign-in and one
`krishiv server` with `auth = delegated`, `delegation = forward` and `storage = vended`. `peter` may read the schema
`tpch`; `anna` may not, and holds the same Krishiv role. The checks: reads by name, before and after peter's in the same
server; writes; the data and metadata files by path; listings, `EXPLAIN` and a view; and a right taken away while the
server runs, which ends within the 30 s for which Krishiv keeps a user's table metadata. Over Flight SQL the tests cover
the files by path and the shared cache only: Flight SQL does not hand the user's token to a delegated catalog yet, and
`test_flight_sql_reaches_no_delegated_catalog_yet` pins the error both users get for it.

It needs `KRISHIV_SERVER_BIN`, a `krishiv` built with `cloud,iceberg,connect,flight-sql,catalog-iceberg-rest`, and
`pyspark-client` and `adbc-driver-flightsql` in the Python environment. Without the variable the module is skipped. The
nightly job builds the binary and sets it; the merge queue does not run this module.
