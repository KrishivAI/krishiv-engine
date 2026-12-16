# Iceberg interop: PyIceberg writes, Krishiv reads

F5-PYI step 1. PyIceberg creates tables and writes them to Apache's REST fixture (`apache/iceberg-rest-fixture`,
the digest `nightly.yml` pins, a host folder as the warehouse). The embedded Krishiv Python session reads them,
joins them with each other and with a Parquet table, aggregates, and the rows are compared with PyIceberg's own scan.
No UDFs: data and metadata checks only.

Covered: unpartitioned and partitioned tables, several snapshots, schema evolution (add and rename a column),
deletes and an overwrite, iceberg-iceberg and iceberg-Parquet joins, aggregates.

Known gaps, pinned by tests so a fix shows up as a failure to remove the marker:

- Time travel (`VERSION AS OF`, `TIMESTAMP AS OF`) on an Iceberg table is refused in 0.3 (`docs/connectors/iceberg.md`);
  `test_time_travel_is_refused_not_ignored` pins the refusal, a strict `xfail` the intended result.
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
  later PyIceberg commit, and time-travels to the first snapshot (expected to fail until the session accepts
  `VERSION AS OF` on declared tables).
- `test_b_*`: Krishiv writes, PyIceberg reads. Skipped until Krishiv writes through declared catalogs; the skip reason
  names the PR it waits for.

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
Lakekeeper is the next leg. Marked `docker`.

## Lakekeeper (IW-6)

`test_lakekeeper.py` runs PostgreSQL, MinIO (`cgr.dev/chainguard/minio`) and Lakekeeper in Docker (Lakekeeper has no
local-file warehouse, only S3, ADLS and GCS). Lakekeeper is on the host network so the endpoint it vends is reachable from
the test process. Warehouse `kwh` has STS on (MinIO's), so PyIceberg and Krishiv get vended credentials; warehouse `swh`
has remote signing, which Krishiv refuses on read (`KRISHIV_UNSUPPORTED_FEATURE`). Findings:

- Krishiv ignores the `s3.endpoint` a catalog vends by design (`declared/table.rs`); with `storage = vended` a MinIO or
  other non-AWS store also needs the session's `fs.s3a.endpoint` (and `fs.s3a.path.style.access`), or reads go to
  `s3.us-east-1.amazonaws.com`. `docs/connectors/iceberg-rest-catalog.md` suggests `allowConfigKeys = s3.endpoint` applies
  the vended endpoint; here it did not (see the PR description).
- Same `string_view` limit as above: appends are integer columns only.
