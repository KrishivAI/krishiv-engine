# krishiv-catalogs: full map

Read on demand; not loaded with [`CLAUDE.md`](CLAUDE.md), which has one line per entry. Find an entry by file name.

## Layout
- `src/location.rs` the locations a catalog returns: `LocationPolicy`, `RemoteLocationPolicy` (object-store schemes only; no
  `file://`, no credentials in the URL, no `..`), `check_location` (raises `KRISHIV_CATALOG_LOCATION_REFUSED`, which names the
  catalog and the table and never the location, and logs a catalog fault on `krishiv::catalog`; it is not an authorization
  denial). `ServerLocations` (a server's declared `iceberg-rest` catalog with `storage = allowed-prefixes`) adds `file://`
  locations under `krishiv.io.local.allowedRoots` (whole components, no `..` or `%`, the longest existing part
  canonical and under a root too; no roots = refused as `RemoteLocationPolicy` does): a catalog whose tables lie on a
  local mount the server shares. Object-store `allowedPrefixes` and the egress policy join through the trait when
  they exist.
- HMS egress (P3-T067 §5.2 S10): `HmsConfig::egress` (an `EgressScope` of `krishiv-store`) makes `HmsClient` dial only the
  resolved addresses the rule allows for the declared host (exempt by name); `None` is no rule (embedded).
- `src/hive/` (feature `hive`; the plain `thrift` runtime, default features off) the Hive metastore: `types.rs` the structs of
  `hive_metastore.thrift` by field id (read-only; unknown or mistyped fields are skipped, a list or map of the wrong element
  type is refused), `limits.rs` the budget of one call (a deadline for the whole call, bytes read, decoded elements, longest
  string; `thrift` bounds none of these as a total), `client.rs` `HmsClient` (blocking, buffered binary; a guarded socket
  spends the deadline and the byte budget on every read, so a server that trickles bytes cannot hold a call; the type
  readers spend the element budget before they allocate; a missing table is `None`, `MetaException` an error; no SASL, no
  framed transport), `catalog.rs` `HiveCatalog` (a read-only `Catalog`: a table Spark wrote takes its schema from
  `spark.sql.sources.schema[.part.N]` and its partition columns from `numPartCols`/`partCol.N`, any other from the
  metastore's columns, partition columns last; a damaged Spark schema property is a catalog fault, never the placeholder
  columns; `sd.location` and the serde `path` go through `check_location`; a failure is `KRISHIV_CATALOG_FAILURE`, a limit
  `KRISHIV_CATALOG_LIMIT_EXCEEDED`, both naming the catalog and table with the detail in the log, cut short; the connection is
  dropped on a failure), `test_server.rs` a fake metastore over real Thrift binary (tests only). Writes (IF-2 PR 3, design
  `0.4-hms-glue.md` §4): `value.rs` `TValue`, a Thrift value of any shape read and written field for field (budgeted, depth
  bounded, strings as bytes) so an `alter_table` sends back every field it did not change; `write.rs` the write calls
  (`get_table_value`, `create_database`/`drop_database`, `create_table`/`drop_table`, `alter_table_with_environment_context`,
  `lock`/`check_lock`/`unlock`/`heartbeat`; ids identical in Hive 2.3.10, 3.1.3 and 4.0.0; a declared exception other than
  `MetaException` is `HmsError::Refused`), `fake_metastore.rs` a stateful fake (tests only: applies DDL and alters, Hive 4's
  `expected_parameter_*` check, scripted lock waits, lost answers, stale reads).
- `src/iceberg_rest/` (feature `iceberg-rest`; PR-17, decision 8: Krishiv's own client, not `iceberg-catalog-rest`, which follows a
  server's `uri` override with the caller's token) the Iceberg REST read client, wire forms from the spec and the Java client at
  `apache-iceberg-1.12.0`: `config.rs` the declaration (`RestConfig`: URI, warehouse, `RestAuth` none/static token/OAuth2 client
  credentials (`RestAuth` itself lives in `auth/tokens.rs`), `RestLimits`, the OneLake form, `http://` only when allowed, S3 Tables refused); the transport, `auth` and `delegated` are the crate-level `http/` and `auth/` below, re-exported here under their old names (`iceberg_rest::delegated` stays public). `auth/delegated.rs` (P3-T067 §3.3,
  PR-58b) `auth = delegated`: `RestCaller` (identity key, principal, `delegated_by`, `SubjectToken`) taken by the
  `*_as` client calls; `forward` sends the caller's token only when its validated `aud` names the catalog's audience
  and never a signed assertion; `exchange` is RFC 8693 (subject, actor = the catalog's client-credentials token or
  none, audience, scope), cached per (identity key, claims fingerprint) inside the catalog's own source (a token
  without `expires_in` lives no longer than its subject token, at most a day, and serves only a caller whose subject
  token is valid), a refused subject token remembered 30 s by its whole-token fingerprint, `maxExchangesPerMinute`
  per (principal, claims) and `maxDistinctExchangesPerMinute` per principal, the principal keyed without groups
  (`IdentityKey::limit_key`) and charged only for a request sent to the IdP (`KRISHIV_CATALOG_LIMIT_EXCEEDED`), one
  `krishiv::audit` record per attempt (a failed actor fetch included); no user token, an expired one or an IdP
  400/401/403 for the subject is `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE` (the OAuth `error` code only), never a
  fallback to the server identity; `invalid_client`/`unauthorized_client` or an actor that cannot be fetched is the
  catalog's failure, never remembered against the user, and a failed actor fetch is repeated from memory for 30 s;
  the actor token goes to the token endpoint only, never to the catalog; `/v1/config` is read with the catalog's own
  token in every other mode and kept per catalog, and on a delegated catalog with the caller's own delegated token,
  kept per (principal without groups, claims), least recently used out past 4,096; `delegated_tests.rs` with a scripted token endpoint, `encode.rs` RFC 3986 path segments, namespace separator,
  `prefix`/separator safety, `types.rs` the response bodies from `serde_json::Value` (catalog, table and credential
  `config` values become `SecretString`s; `read-restrictions` fail closed), `error.rs` `RestError` (`From<HttpError>`, variant for variant) -> `KRISHIV_CATALOG_FAILURE`/
  `KRISHIV_CATALOG_LIMIT_EXCEEDED` (server messages and `error_description` stay out of the error; the text says the kind: HTTP status, an `ErrorModel.type` only if it is a spec name, timeout, connection, a client that could not be built (no TLS roots named), an egress refusal (the request host or the resolver's)), `client.rs` `RestClient`
  (`/v1/config` once, fetched outside the lock, only `prefix` and `namespace-separator` taken, `uri` ignored; one deadline per
  call, a paged listing included; page/entry caps, a repeated or over-4-KiB token stops it; empty/`.`/`..` names and any path
  the URL parser rewrites refused; a 404 is "absent" only with a `NoSuch*` error model; credential prefixes as full URL,
  bucket or bare scheme; `load_table` checks every returned location and refuses read restrictions and server-side planning;
  `load_credentials` only when advertised; `load_table_snapshots_as` sends `snapshots=all|refs`; `commit_table_as` (PR-36c part 2) one JSON `POST .../tables/{t}` with the same token, egress client and `X-Iceberg-Access-Delegation` as `load_table`, resent once only after a 401 with a renewable token, never after a 5xx or a timeout, body capped at `max_response_bytes` before sending, a 200's locations checked (a refused one is a failure after sending), `CommitReply` (status, `Retry-After`, body) or `CommitFailure { sent }` from `transport.rs`'s `call_tracked` (unsent only for an egress refusal, a request never built or connected, no token); `commit_tests.rs`), `http_test_server.rs` (crate level, aliased as `test_server` here) a fake HTTP/1.1 server (tests only).
- `src/iceberg_rest/client/views.rs` (P4 ice-views) the view calls of `RestClient`: `list_views_as`, `load_view_as`, `drop_view_as`, `create_view_as`, `commit_view_as`, `rename_view_as` (the three writes answer `ViewWrite`: done, conflict, missing or unknown, and are never sent again here: `declared/rest_views.rs` decides). An endpoint is used only
  when `/v1/config` lists it in `endpoints`, or, with no list, says `view-endpoints-supported=true`: no listing endpoint is an empty list, no load
  endpoint "no such view", no drop endpoint `KRISHIV_UNSUPPORTED_FEATURE`. A drop is sent once (again only after a 401 with a renewable token). The
  view's location and metadata location pass `check_location`; the answer's `config` is never kept (`types.rs` `LoadedView`). `view_tests.rs`; the
  declared catalog's half is `impl CallerViews for RestCatalog` in `declared/table.rs` (no metadata cache for views), tested in `declared/view_tests.rs`.
- `src/declared/rest_views.rs` (P4 ice-views) create, replace, alter and rename on a declared REST catalog. The server writes the metadata file; a change sends the view's
  uuid as its requirement. A 409 on a change loads the view again and applies the change to it, a bounded number of times; a 409 on a create says the name is taken.
  An unknown outcome is settled by a load; what the load cannot settle is `KRISHIV_ICEBERG_VIEW_COMMIT_STATE_UNKNOWN`, and no later failure says "nothing was changed".
  Tests: `declared/view_write_tests.rs` (a server with faults) and, over the Spark goldens, `declared/view_write_session_tests.rs`.
- `src/declared/sql_views.rs` (P4 ice-views) the same on a declared SQL catalog, as Java's `JdbcCatalog`: write the new metadata file, then move the row if it still names the
  file the change was made from. The location policy checks the view's location and the exact file before anything is written. A file is deleted only when no row can name it.
- `src/http/` and `src/auth/` (features `iceberg-rest` or `unity`; design `0.4-unity.md` §3.1) the layer the REST catalogs share:
  `http/transport.rs` async `reqwest` on a thread of its own (named by the catalog) with a current-thread runtime (the caller blocks on a `std`
  channel with the exact deadline, so dropping or calling inside a runtime never panics; no redirects, no ambient proxy,
  `Accept-Encoding: identity` and any other encoding refused, body capped while read; GET or POST with a form or JSON body; `call_tracked`
  says whether a failed request may have been sent), `http/body.rs` Java `URLEncoder` form bodies, the JSON depth pre-scan and
  `parse_limited`, `http/error.rs` `HttpError` (what the layer fails with; each catalog converts it, a status answer stays a response);
  `auth/tokens.rs` `RestAuth` and `Tokens`, the token source per request (static, or client-credentials reused until a tenth of its
  lifetime is left, the lifetime capped at a day, a 401 dropping only the token it refused; the default endpoint and scope come from the
  catalog), `auth/delegated.rs` (described under `iceberg_rest`), `auth/oauth.rs` the token response and the OAuth `error` code.
- `src/iceberg_sql/` (feature `sqlite`; IF-2a PR 1; no new dependency, the `rusqlite` of `sqlite`) Iceberg's JDBC ("SQL") catalog on a SQLite file, the one
  PyIceberg's `SqlCatalog` and Java's `JdbcCatalog` read: `views.rs` its views (rows with `iceberg_type = 'VIEW'`, V1 files only; a version 0 file has none): list, load (the row's metadata location, never the document) and drop, apart from tables, and `register_view`, `commit_view` (the row moves only when it still names the file the change was made from) and `rename_view`; `mod.rs` `IcebergSqlCatalog` (`open` / `open_read_only` / `open_in_memory`; namespaces as levels
  joined with `.`, a level with `.` refused, existence by a property row or a table at or below it, matched in Rust and never with `LIKE`; the reserved
  `exists` property written on create and hidden; tables create / register / load / list / drop / rename; `commit` the compare-and-swap `UPDATE` of
  `metadata_location`, zero rows a `KRISHIV_ICEBERG_COMMIT_CONFLICT`; one `BEGIN IMMEDIATE` transaction per change, reads in one transaction, journal
  mode left as the file has it), `schema.rs` the two tables (made as Java's V0 when missing, checked otherwise, never altered; a V1 file's `iceberg_type`
  skips views and is written `TABLE`; both sources cited), `uri.rs` `sqlite_path` (SQLAlchemy's `sqlite:///path`; memory, drivers, query, fragment and
  `%` refused), `tests.rs` (a PyIceberg-made file, two writers and eight racing threads, odd names, missing and read-only files).
- `src/iceberg_hadoop/` (feature `session`; IF-2a PR 2, design `0.4-hms-glue.md` §6) `HadoopWarehouse`, Iceberg's
  file-system ("Hadoop") catalog layout as Spark's `HadoopCatalog` leaves it: a namespace a directory per level, a table a directory whose `metadata` directory
  holds a `*.metadata.json`; the current version from `version-hint.text`, else the highest `v<N>.metadata.json`, then any later `v<N+1>` followed
  (`HadoopTableOperations`). `commit.rs`: `HadoopWarehouse::commit` hard links a staged file to `v<N+1>.metadata.json`, then raises the hint, never lowers it. A local warehouse only: an object-store one is refused with `KRISHIV_UNSUPPORTED_FEATURE` naming the `sql` and
  `iceberg-rest` catalogs. Every directory and file is opened once and checked as what was opened (`opened.rs`), entries below an open directory
  reached through its descriptor on Linux. `tests.rs` (listings, hints, links out of the roots, a FIFO), `commit_tests.rs`.
- `src/opened.rs` (feature `session`; #1324) `check_opened` (the file or directory that is open goes through the location policy: on Linux its
  real path from `/proc/self/fd`, on Apple's systems from `F_GETPATH`, on another Unix it is refused), `list` and `has_file` (entries through the open
  directory's descriptor) and `anchored` (`/proc/self/fd/<fd>` on Linux).
- `src/sqlite/` (feature `sqlite`; PB-07, ADR 0014 item 6, ADR 0037 `per_query`; `rusqlite` with the bundled C amalgamation, default features off) the embedded catalog:
  `mvs.rs` (feature `mv-store`) `MvStore` for `SqliteCatalog`: view entries, refresh history and drift checks and a revision that two writers check.
  `mod.rs` `SqliteCatalog` (`Catalog` + `CatalogWrite`, `open` / `open_in_memory`, `table_details`, `list_namespaces`, `list_tables`; one connection behind a
  mutex, WAL, `synchronous=FULL`, a 10 s busy timeout; one `BEGIN IMMEDIATE` transaction per change, which bumps the epoch only when it changes
  something, so a killed process leaves the catalog as it was and two processes take turns; `epoch()` reads the file, so another process's change moves
  it; one-part namespaces, `default` exists and is not droppable, names `[A-Za-z0-9_]+` stored folded; a table's version is the epoch of the change
  that made it what it is, no history, so `time_travel` is off and a load at another version finds nothing; no staging, R1 is open), `store.rs` the
  schema (`PRAGMA user_version` = format version 3; when opened, a version 1 file gains `python_functions` and a version 1 or 2 file gains `mv_revision`, `mv_entries`, `mv_history` and `mv_checks`; a newer file is refused), rows and their JSON columns (types as Spark catalog strings read back by
  `parse_data_type`), `functions.rs` Python UDFs per tenant (P3-T072c: `put_python_function` / `drop_python_function` / `python_function` / `python_functions`, payload capped at 8 MiB, 256 functions and 64 MiB of payload per tenant (checked in the write transaction), one row per (tenant, folded name), `StoredPythonFunction`, no payload in `Debug`), `write.rs` the write half (the shared `apply_changes` for `alter_table`, same error classes as `StoreCatalog`), `tests.rs` the shared
  contract suite (`krishiv_plan::analyzer::contract`, in memory and on a file) plus a restart, two connections, threads, two processes and a `kill -9`
  mid-DDL (the test binary re-run as the child). One folding rule, stored in the file (`settings` table; opening it with the other `case_sensitive` is refused; the query's `NameForm` is ignored); `table_details(id, policy)` checks the stored location; `single_part_namespace()` is true; `epoch()` never goes backwards or repeats, also after a read fault. ADR 0028 numbers of `--features sqlite`: 4 new runtime crates (rusqlite 0.43, libsqlite3-sys 0.40 with the bundled SQLite C amalgamation, fallible-iterator, fallible-streaming-iterator; vcpkg is a build-script dependency of libsqlite3-sys), none in the default build; clean build of rusqlite + libsqlite3-sys alone (dev profile, 4 jobs) 29.5 s wall, 24.6 s user, which is the added clean-build time (measured in a scratch crate, not the whole workspace; the release-profile number is not measured). It never touches a table's files: `drop_table` removes the row, `purge` has nothing to purge.
- `src/iceberg_rest/metric_views.rs` (feature `session`; MV-E1, `design/0.4-MV-E1-metric-view-ddl.md`) the platform's
  metric view routes under `RestConfig::metric_views`: `put_metric_view`, `load_metric_view`, `delete_metric_view` with
  the catalog's own credentials (one renewed token after a 401). A create is sent once more, with the same body and
  so the same statement id, after a transport failure or 502 to 504. A load answers `Unreadable` for 403 and
  `Missing` for 404; an answer without a valid field is a protocol fault that names the field. Schemas of one level only.
  `src/declared/metric_views.rs` is `CallerViews` over it: the request body, the load answer as `MetricViewContent`,
  Spark's errors for a missing source and a taken name. `option.metricViewsUrl` is checked in `src/declared.rs`; its
  value and the token never appear in an error.
- `src/unity/` (feature `unity`; PR-16, design `P3-lakehouse.md` §3; no new external dependency: `reqwest`/`serde_json`/`url` and `krishiv-store` as `iceberg_rest`, `getrandom` for the private name of a drop; it shares `http/` with it, and either feature builds alone) the Unity Catalog read-only client for the OSS UC REST API (v0.7.0, `/api/2.1/unity-catalog`): `config.rs` `UnityConfig` (server URI, one UC catalog, `auth` the shared `RestAuth` (UC-5, `0.4-unity.md` §2: none, static token, client-credentials with the scope `all-apis` by default and a required token endpoint (the refusal names Spark's `auth.oauth.uri`), delegated with the exchange at the server's own control-plane `/api/1.0/unity-control/auth/tokens` unless `tokenEndpoint` is set; only that own exchange (`UnityConfig::own_exchange`) speaks Unity Catalog's form (`ExchangeForm::UnityControl`: `requested_token_type` and `subject_token_type` access token, no `audience`, no actor; an `actorToken` is refused at declaration), a declared `tokenEndpoint` gets RFC 8693's form and may take an actor (review 58e797d8d F3)), `http://` only when allowed (token endpoints too), `egress` the policy connector, `None` = no rule) and `UnityLimits` (timeout, bytes, depth, listing entries/pages, columns), requests on the shared `http/` client (thread `krishiv-unity`), `error.rs` `UnityError` (`From<HttpError>`; token refusals and delegation as Iceberg REST's: `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`, an exchange limit `KRISHIV_CATALOG_LIMIT_EXCEEDED`) -> `KRISHIV_CATALOG_FAILURE`/`KRISHIV_CATALOG_LIMIT_EXCEEDED` (server messages never in the error text; a client that could not be built (no TLS roots named) and an egress refusal, the request host's or the resolver's, are told as such, as in `iceberg_rest`; Glue's `GlueError` the same), `credentials.rs` (UC-3, `0.4-unity.md` §4.1) the `temporary-table-credentials` body (`table_id`, `UcOperation` READ/READ_WRITE) and answer (`UcTemporaryCredentials`: one of AWS/Azure SAS/GCP token as `SecretString`s moved out of the parsed body, no secret in `Debug`; all kinds empty = `UcCredential::None`, the `file:` answer; two kinds a protocol fault; `parse_delta` the Delta REST API's `DeltaCredentialsResponse` into the same answer: exactly one `storage-credentials` entry for the asked operation), `client.rs` `UnityClient` (`catalogs`, `schemas`, paged `tables`, `tables/{full_name}` (its `table_id` kept on `UcTable`), `temporary_table_credentials_as` (POST JSON, an unusable `table_id` refused before any request, the body wiped once parsed), `delta_table_credentials_as` (`GET /delta/v1/catalogs/{c}/schemas/{s}/tables/{t}/credentials?operation=`, unusable names refused before any request), with `*_as(RestCaller)` forms for a delegated catalog; the bearer from the shared `Tokens` per request, a 401 to a renewable token dropping it and resending once; one deadline per call; repeated or over-4-KiB page token, page and entry caps; names that would reshape a URL are refused or absent; a 404 is "absent" only for the exact v0.7.0 codes `TABLE_NOT_FOUND`/`SCHEMA_NOT_FOUND`; `CATALOG_NOT_FOUND`, bare `NOT_FOUND`, `ENDPOINT_NOT_FOUND` and the rest are failures; `rename_table_as` (`POST /delta/v1/.../rename`, a 204; the Delta API's `error.type` is read where `error_code` is missing) and `renames_tables_as` (the server's `delta/v1/config` endpoint list, since a missing route and a missing table are both a 404)), `catalog.rs` `UnityCatalog` (a read-only `Catalog`: no write half, so `capabilities().writes` is false and the capability check raises `UNSUPPORTED_FEATURE.CATALOG_OPERATION`; only `MANAGED`/`EXTERNAL` tables are read (a view or other type is `UNSUPPORTED_FEATURE.TABLE_OPERATION`, before the location check); `DELTA`/`PARQUET`/`CSV` give `UnityFormat` + a location through `check_location`, every other format, Iceberg included, is `UNSUPPORTED_FEATURE.TABLE_OPERATION`; columns from `type_text` by `position`, partitions by `partition_index`, width counted with nested fields), `drop_table_as` and the cascade of `drop_schema_as` rename the entry to `__krishiv_drop_<random>` first, delete only that name and only when it holds the same `table_id` and is `EXTERNAL`, else rename it back; never delete by the table's own name on a server that has the rename route (`drop_tests.rs`: a fake server that changes between two calls), `tests.rs` recorded-shape responses from a fake server (`src/http_test_server.rs`, shared with `iceberg_rest` tests) incl. the read half of the shared contract suite, `auth_tests.rs` client-credentials, the 401 retry and the delegated exchange against a scripted token endpoint. Unity's Iceberg REST endpoint (`/api/2.1/unity-catalog/iceberg`, always registered at v0.7.0: `server.iceberg-table.enabled` gates only native Iceberg table writes) is read by declared catalogs only (`declared/unity_iceberg.rs`); the 404 codes against a live server are unverified until the acceptance has run: `fixture_tests.rs` (only when `KRISHIV_UNITY_URL` is set), started by `tests/scripts/unity_catalog_fixture.sh` (digest-pinned OSS UC v0.7.0, nightly job `unity-catalog-fixture`). `client/managed.rs` the Delta API calls of a managed table (design `0.4-unity.md` §6; no caller yet, so managed tables are still refused): load with the unpublished commits, staging table and its credentials, create, commit, backfilled version. Rules: a server-sent commit file name is taken only as a bare name; `UcCommitAnswer::Unknown` (a lost or unreadable answer) means the commit may have landed, so its staged file is never deleted; `VersionExists` is never rebased here; locations are returned as sent, for the caller's location policy. Tests: `managed_tests.rs`.
- `src/sigv4.rs` (features `glue`, `iceberg-rest`) AWS Signature Version 4 over the method, path, query and headers,
  with `sha2` and its own HMAC; no AWS SDK.
- `src/glue/` (feature `glue`; PR-17 leftover, design `P3-lakehouse.md` §2.3; no AWS SDK: `reqwest`/`serde_json`/`url`/`sha2` and `krishiv-store`, only the signer `src/sigv4.rs` is shared, with the Iceberg REST client) the AWS Glue Data Catalog read-only client: `config.rs` `GlueConfig` (region, endpoint override (path-less), `GlueCredentials`: static keys, or `krishiv-store`'s `AwsCredentialChain`, whose keys the transport thread fetches before each request; optional catalog id, `http://` only when allowed, `egress`) and `GlueLimits`, `../sigv4.rs` Signature Version 4 for one JSON POST on `sha2` + a small HMAC (checked against RFC 4231 and AWS's `get-vanilla` vector; signed headers `content-type;host;x-amz-date;[x-amz-security-token;]x-amz-target`), `transport.rs` the Unity transport shape but POST with sensitive auth headers, `error.rs` `GlueError` (server text never in an error), `client.rs` `GlueClient` (`GetDatabases`, paged `GetTables`, `GetTable`, JSON 1.1 `X-Amz-Target: AWSGlue.*`; absence is only `EntityNotFoundException` on `GetTable`), `catalog.rs` `GlueCatalog` (read-only `Catalog`, names folded to lower case; format from `Parameters`: `table_type=ICEBERG` (location = `metadata_location`), `spark.sql.sources.provider` delta/parquet/csv, else Hive input format/serde parquet or OpenCSV; views and anything else `UNSUPPORTED_FEATURE.TABLE_OPERATION`; partition keys last), `tests.rs` a fake server replaying Glue-shaped answers (the labelled recorded-fixture path: LocalStack serves Glue only in its paid tier; the read against a Glue emulator (moto) is `declared/glue_tests.rs`, nightly with `tests/scripts/metastore_interop.sh`).
- `src/declared.rs` (feature `session`, P3-T067 §2.3, PR-58b) `IcebergRestFactory`, the session registry's `iceberg-rest` factory: a
  `RestClient` per declared catalog (auth none/token/client-credentials with `audience`, or delegated; a `token =
  file:` is a `RestAuth::Reread` source read again for every request, one retry after a 401; `option.actAsUser`
  (auth = token only) sends `x-krishiv-act-as-user` with the caller's `IdentityKey::name`, refuses a call with no end
  user before sending, and keys the metadata cache per user as a delegated catalog does; the built
  `CallerCatalog` maps each call's `CatalogCaller` to a `RestCaller`; `option.signingName` with `region`, `accessKeyId`, `secretAccessKey` and `sessionToken` signs each
  request with SigV4 (`src/sigv4.rs`) and is refused beside another auth setting), its
  requests on a `PolicyConnector` scoped to the catalog's declared hosts with no redirects. `transport.rs` builds no
  `reqwest::Client` of its own: `PolicyConnector::catalog_client` (krishiv-store) and a host check before every request.
  `declared/table.rs` `RestCatalog` (`load_table` / `load_declared`: the `metadata` of the `loadTable` answer parsed by
  `krishiv-connectors-iceberg` (`IcebergMetadata`), its schema the columns (Iceberg `doc` the comment), the snapshot read the
  version; the answer is cached 30 s per table and identity key (the caller's on a `delegated` catalog, the catalog's
  otherwise; `refresh` drops every identity's entry and moves `epoch`); `list_namespaces`/`list_tables` with the caller's
  token; `RestTable::open` (`DeclaredTable`) opens the scan through `IcebergTable::from_metadata` and
  `IcebergTableProvider::open` on a blocking thread, with the query's I/O and paths (the session confines them in server
  mode, ADR 0046 §3a); a response asking for remote signing is refused at open; table `config`
  refresh-endpoint keys are dropped, never followed or sent anywhere; a signer URL is followed only on the catalog's own origin, to read a remote-signing table (`iceberg_rest/signer.rs`); writes to such a table are refused; its `token` is kept only with a vended
  answer, and also authenticates that table's signing requests;
  `RestProcedureTables::register` (`CALL register_table`) is one `POST …/register`, resent only once after a 401 when the token can be renewed: 409 is
  `TABLE_OR_VIEW_ALREADY_EXISTS`, a missing namespace `SCHEMA_NOT_FOUND`, and a 5xx or a lost answer
  `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN`, as the table may exist by then); `declared/vended.rs` (§4.1, §4.3,
  §4.4, unit 3) `storage = vended`: `VendedCache` (per process, per catalog instance, identity key and table, `krishiv.catalog.vended.maxEntries`
  LRU, only credential keys kept; an entry is dropped at its answer's expiry (earliest credential expiry, else
  fetched + `vendedDefaultTtl`) in `get` and `put`; a `RestCatalog` drops its instance's entries when dropped and the
  instance is remembered as dead, so nothing is kept for it later and two runtimes declaring one
  name never share an answer; a `loadTable` answer replaces the held one only when fetched later, under one lock; the
  table `token` of a `loadTable` answer is kept with it and is the bearer of that table's `loadCredentials` and reload
  only, a 401 or 419 falling back to the caller's token), `VendedSource` (the cached credential while it outlives the refresh
  skew, else `loadCredentials` with the same caller or a table reload (endpoint not advertised, or a 404); a second
  fetch while the cache still holds the answer it served means the store refused it, so it refreshes; a refreshed answer that narrows the prefix below the scope's root serves the scope with the one credential of the prefixes inside it, refused when they differ), one store scope per vended prefix through `ScanInputs::stores`,
  `VendedPaths` (a location outside every scope, or no credential, is `KRISHIV_CATALOG_LOCATION_REFUSED` before any
  request: no ambient fallback), the §4.4 block-cache scope; the cache key carries the operation (`VendedOp`: an answer for a read never serves a write; an Iceberg procedure asks `ReadWrite` through `loadCredentials` with `X-Krishiv-Access: write` before it opens a file, `declared/vended_write_tests.rs`; a scan is `Read`); `declared/unity_vended.rs` (features `session` + `unity`, design `0.4-unity.md` §4.2) `UnityRefetch`, the `VendedFetch` of a Unity table (an `EXTERNAL` table: `temporary-table-credentials` for its `table_id` and operation, no `table_id` sends nothing and is refused; a `MANAGED` table (type compared ignoring case): the Delta REST API's table `credentials` by name, which a delta-api-only server serves too, `0.4-unity.md` §0.4, §4.3 v3; a 400 on either is the generic failure), one answer mapped to one credential whose prefix is the answer's `url` under the Iceberg keys (`s3.*`, `adls.sas-token.<host of the url>`, `gcs.oauth2.token`, `expiration_time` as each kind's expiry key); a `url` that is not the table location or a prefix of it, or no credential on anything but `file:`, is `KRISHIV_CATALOG_LOCATION_REFUSED`; no credential on `file:` is the empty answer (the session's own paths read it); a held answer serves only the location it was fetched for (`VendedFetch::serves`: a name created again fetches anew) and `REFRESH TABLE` drops a Unity table's answers (both spellings of the name); `VendedRead::paths` (vended.rs) is the one path builder both catalogs use; tests `declared/unity_vended_tests.rs` (fake UC server, refresh by `VendedClock`), `declared/unity_vended_read_tests.rs` (Parquet and Delta on the S3 stand-in read through a session, every request signed with the vended key, no credential call at load, no `expiration_time` refetched after `vendedDefaultTtl`, a managed table read through the Delta API credential on a delta-api-only server, no `table_id`, `file:`); `iceberg_rest/vended.rs` prefix forms (full URL on
  segments, bucket, scheme family), the Iceberg 1.12.0 credential keys and their expiries; `EmbeddedLocations` (embedded use
  also accepts absolute `file:` locations). Writes (PR-36c part 2): `option.write = true` (default `false`, read-only; anything but true/false refused at startup) gives a table loaded at its current version a `RestCommitter` (the connector's `RestCommitTransport` over `commit_table_as` and an uncached `snapshots=all|refs` load, for the caller that loaded it, on the blocking pool), so its provider writes; the session routes `INSERT`, the DataFrame appends and `DELETE`/`UPDATE` to it (W1 steps 2-3; `MERGE INTO` an Iceberg table is refused until it is built). Tests: `declared/tests.rs` (names, auth), `declared/read_tests.rs` (a table the
  connector's `testing::write_table` wrote, served by the fake REST server), `declared/write_tests.rs` (appends over loopback HTTP into a fake catalog applying requests: committed and read back by SQL, a lost 200 probed, a 409 rebased, read-only by default), `declared/dml_tests.rs` (`DELETE`/`UPDATE` through SQL: a metadata-only `delete` commit, copy-on-write rewrites, the `MERGE` and read-only refusals), `declared/pipeline_tests.rs` (a declarative pipeline's run writes one Iceberg dataset, the next replaces it; a read-only catalog is refused), `declared/conflict_tests.rs` (`DELETE`/`UPDATE` in both modes against a commit that lands during the statement: which appends and schema changes conflict); `declared/commit_events_tests.rs` (each write statement sends one commit per table, with the snapshot id its query event's `writes` names; a no-op write and a refused one send none); `declared/vended_read_tests.rs`: a table
  `testing::write_table_with` wrote to `s3://bucket/wh` with a writer key on `src/s3_test_server.rs` (a loopback S3 stand-in, tests only:
  PUT/GET range/ListObjectsV2 (one page)/HEAD/DELETE in memory, `put` without a request, records each request's SigV4 key id, `deny` (403 `AccessDenied`) and `expire`
  (403 `ExpiredToken`; a bare 403 on HEAD, as real S3) per key id), read by a session with no S3 key:
  every request signed with the vended key, a credential inside the refresh skew replaced through `loadCredentials`
  (with the table token) or a table reload, a key storage refuses as expired mid-read refreshed and never served
  again, a path read never signed with the vended key (`vended_prefix_does_not_open_path_reads`), remote signing
  refused, `vended_secrets_never_shown`; time moves by the cache's `VendedClock` (`VendedCache::with_clock`, the test factory `ClockedFactory`), never by sleeping). Feature `testing` exports the stand-in and `write_s3_table` for other crates' tests
  (krishiv-connect-server `tests/delegated_catalog.rs`: `vended_blocks_not_shared_across_delegated_users`, `catalog_mode_matrix`).
- `src/declared/store_options.rs` `allowConfigKeys` of a declared Iceberg REST catalog with vended storage: `STORE_KEYS` maps the
  three keys (`s3.endpoint`, `s3.path-style-access`, `client.region`) one by one onto `fs.s3a.*` read options, never a generic
  pass-through; `check_allowed` refuses any other key at startup. `StoreOptions` is built per `loadTable` answer; highest first:
  the config of the longest matching credential prefix, the table `config`, `/v1/config` `overrides`, the session's
  `fs.s3a.*` (`StoreOptions::under`), the `/v1/config` `defaults`; an option given for the read wins over all. `loadCredentials` and refresh answers change none of it. `/v1/config` is
  asked for only when keys are allowed. The egress rule still decides whether the endpoint may be dialled, and only
  `VendedPaths` applies the options, so no other credential reaches a catalog's endpoint. Tests:
  `declared/store_options_tests.rs`, the procedure in `declared/vended_write_tests.rs`
- `src/declared/sql.rs` (features `session` + `sqlite`; IF-2a PR 1) `IcebergSqlFactory`, the `sql` factory (`CatalogType::Sqlite`, also
  spelled `sqlite`, Spark's `type = jdbc`): `uri` `sqlite:///path` or `jdbc:sqlite:path` (`iceberg_sql::sqlite_path`), in server mode
  absolute and under `allowedRoots`; `option.catalogName` (default the declared name); no `auth`, no vended storage. The file opens
  on the first call (retried after a failure), each call reads it afresh (no metadata cache, so another writer's commit is seen next
  query); the metadata file is read from local disk (a bare absolute path or `file:`) or, inside a query, from an object
  store with the query's I/O (`load_declared_with`; outside one `KRISHIV_UNSUPPORTED_FEATURE`), through the location policy (`EmbeddedLocations` / `ServerLocations`) and capped at
  `max_response_bytes`; scans open through `table.rs`'s shared `open_iceberg`; `option.write` gives the current version a committer. `sql_tests.rs`, `sql_write_tests.rs`. Views (P4 ice-views): `CallerViewCatalog` for `SqlCatalog`; the
  document is read with the session's `ScanInputs`, so a load without them is `KRISHIV_UNSUPPORTED_FEATURE`; a drop removes the row, not the file, and
  moves `epoch`. `view_tests.rs`. `option.write` also allows the view statements (`writes_views`).
- `src/declared/sql_commit.rs` (features `session` + `sqlite`) `SqlPointerStore`, the connector's `PointerStore` over the table's row: a failed
  COMMIT is `Unknown` (the row may have moved), anything before it `Failed`, another base `Conflict`.
  Also a new table (`TableCreator`): the row is read back after a failed COMMIT.
- `src/declared/sql_ddl.rs` (features `session` + `sqlite`) the session DDL of a `sql` catalog with `option.write = true`, after Iceberg's
  `JdbcCatalog`: names keep their case, namespaces nest, a table goes to `<warehouse>/<levels>/<table>`, `DROP TABLE` keeps the files, `PURGE`
  refused, `RENAME TO` one transaction. `sql_ddl_tests.rs`; `tests/scripts/sql_catalog_interop.sh` (PyIceberg and Spark on the same file).
- `src/declared/iceberg_ddl.rs` (features `hive-session`, `glue-session` or `sqlite`) what CREATE and REPLACE TABLE of `sql_ddl.rs`
  and `metastore_ddl.rs` share: `table_properties` and `TableStatement`, which the catalog fills with what it found under the name
  (`NameState`). `run` makes the plain statement (the connector's `create_table`, or `StagedBase::replace` and one swap of the pointer);
  `stage` gives the table a CTAS or RTAS writes into, committed once by the insert. A REPLACE of a missing table is
  `TABLE_OR_VIEW_NOT_FOUND` before anything is written; the connector calls run on the I/O runtime (`on_io`).
- `src/declared/table/staged.rs` (feature `session`) the REST side of the same: `RestCatalog::staged_table` gives the table of a staged create or a
  `Replacement`, and `StagedCommit::body` puts its requirements and updates into the one request that also adds the snapshot. A replace is
  sent once: a conflict is final, as in Iceberg's Java client. `replace_tests.rs` (against `tests/fixtures/iceberg-1.12.0/rest-replace.json`).
- `src/declared/sql_merge_tests.rs` MERGE and UPDATE on the tables of a `sql` catalog, against the Spark goldens of `dml_tests.rs`.
- `src/declared/hadoop.rs` (feature `session`; IF-2a PR 2) `IcebergHadoopFactory`, the `hadoop` factory (`CatalogType::Hadoop`, Spark's
  `type = hadoop`; `krishiv-cli`/`krishiv-python` register it with `catalog-iceberg-rest` or `catalog-sql`): `warehouse` an absolute path,
  `file:/` or `file:///` (in server mode under `allowedRoots`), an object store refused at startup (`KRISHIV_UNSUPPORTED_FEATURE`, pointing to
  `sql`/`iceberg-rest`); `option.write` (default `false`) is the only option; no `uri`, `auth` or vended storage. Each call walks the warehouse afresh through `iceberg_hadoop`; the metadata
  file is read as the SQL catalog reads it; without the option writes are
  refused as `UNSUPPORTED_FEATURE.TABLE_OPERATION`; with it a table loaded at its current version gets a `HadoopPointerStore`. `hadoop_tests.rs`.
- `src/declared/hadoop_commit.rs` (feature `session`) `HadoopPointerStore`, the connector's `PointerStore` over `HadoopWarehouse::commit`, and
  `HadoopProcedureTables`, the tables of `CALL cat.system.*`. The swap runs in `spawn_blocking` and moves the catalog's epoch inside that task, so
  a dropped swap future cannot leave a stale plan. Refused before anything changes: a moved table location, `write.metadata.path`, a
  `.gz.metadata.json` staged file. The commit point is one hard link to `v<N+1>.metadata.json` (`iceberg_hadoop/commit.rs`): never a rename, which
  would replace another writer's version. Limit: Spark commits by a rename, which on a local file system can replace a version made here.
  `hadoop_commit_tests.rs`, `hadoop_spark_tests.rs` (steps of `iceberg_hadoop_catalog.sh`), `iceberg_hadoop/commit_tests.rs`.
- `src/declared/local_iceberg.rs` (feature `session`) what `sql.rs` and `hadoop.rs` share: `MetadataReader` (a local metadata file through the
  policy, then `check_opened`, capped at `max_response_bytes` as stored and as decompressed; object stores
  `KRISHIV_UNSUPPORTED_FEATURE`; `parse` is its half for bytes already read, gzip or not, which `path_objects.rs` uses),
  `read_remote` (the `sql` catalog's metadata file on an object store, through the connector), `loaded` (the
  `LoadedDeclared` of a found table) and its `DeclaredTable` (`open_iceberg` at the loaded version).
- `src/declared/path_tables.rs` (feature `session`) `PathCatalog`, the internal catalog of Iceberg tables opened by their path
  (`IcebergHadoopFactory::build_paths`); the relation is the qualified path (`file:/a/b`). An object store's URL goes to
  `path_objects.rs`. The server's location policy is asked about the path before the directory is touched. Rule: every file the
  table's metadata names must lie in the directory that was asked for and authorized, not in the metadata's `location`: `TableRoot` compares whole
  path segments and the resolved path, `RootedPolicy` applies it to the metadata file, `RootedPaths` to the `PathLocator` of the scan (on top of
  the server's `ConfinedPaths`). A refusal names the table, never the outside path. Tests: `path_tables_tests.rs`.
- `src/declared/path_commit.rs` (feature `session`) `PathPointerStore`: a commit to a table opened by its path, on when the cluster sets
  `krishiv.iceberg.pathTables.writes` (startup only). The commit is `HadoopWarehouse::commit_at_root`: a hard link to `v<N+1>.metadata.json`, so one of
  two writers wins and the other retries. Refused before the first byte (`LocalTable::check_path_write`): a `location` that is not the directory asked
  for, a data path property outside it, `write.metadata.path`, compressed metadata, and `write.metadata.delete-after-commit.enabled` (a limit: the
  clean-up does not run here). Tests: `path_commit_tests.rs`.
- `src/declared/path_objects.rs` (feature `session`) the same tables on an object store. `find`: the policy is asked before any request; the hint is
  read only up to 64 bytes, else the `metadata/` listing decides; later versions than the hint's are followed; the size is checked before the read.
  `try_swap`: a conditional put of `v<N+1>.metadata.json`, after `prove`: two creates of one new `metadata/_krishiv-probe-<random>`, of which the
  second must answer that it exists. The proof is kept per store in the process; a failed one is not. Rules: no probe for a read, `EXPLAIN`, a
  denied caller or with the writes key off; never fall back to a plain put. After an error the object is read back: same bytes is a commit, others a
  conflict, none is unknown and keeps the staged file. Tests: `path_objects_tests.rs`, on `s3_test_server.rs`, whose `on_create` makes a create
  ignore or reject the condition, fail, lose its answer or lose a race.
- `src/declared/unity.rs` (features `session` + `unity`, together `unity-session`; design `0.4-unity.md` §2, §3, UC-1) `UnityFactory`, the
  registry's `unity` factory (`krishiv-cli` feature `catalog-unity`): the UC catalog is the declared name, `warehouse` is ignored (as Spark), `storage = vended` (UC-3) builds a
  `VendedRead` per loaded table (keyed as Iceberg REST's, with the catalog's `Instance`) whose first answer is fetched at the first open, auth as `iceberg-rest` (`rest_auth`), `load_table` and the schema/table listings per caller with
  no cache, time travel refused by name. `declared/unity_scan.rs` `UnityScan` (the `DeclaredTable`): `DELTA` through
  `krishiv-connectors-delta` at the latest version (no snapshot cache; log columns other than UC's are refused; a `MANAGED` table is opened
  with the commits `ManagedRead` asks UC's Delta API for, on every open and before the log is read, and a failing answer fails the query;
  a catalog-managed log under any other table type is refused by the connector's gate), unpartitioned `PARQUET` as a `FileTable`; CSV, partitioned Parquet and locations with glob characters are
  `UNSUPPORTED_FEATURE.TABLE_OPERATION`. Locations are placed by the query's (confined) paths, or with `storage = vended` by the vended paths (kept on the scan while the query holds it: they own the query's store registry). A scan's provider is read-only (`unity_scan.rs` `ReadOnly`: a `READ` answer never serves a write). Writes (UC-6,
  `0.4-unity.md` §5): `option.write = true` (default `false`; anything but true/false refused at startup) and
  `DeclaredTable::open_for_write` (krishiv-session; Iceberg procedures open their tables with it, the DML write path not yet, IS-0) open an
  `EXTERNAL` Delta table with a `READ_WRITE` answer (`storage = vended`; its own cache key) or the query's paths, written
  and committed to `_delta_log` by `krishiv-connectors-delta` (UC tracks an external table by location only; a
  catalog-managed protocol is the connector's refusal); managed tables (UC-7), tables without a `table_type`, Parquet and
  CSV are `UNSUPPORTED_FEATURE.TABLE_OPERATION` by name before any credential call; without `option.write` a write target
  opens as a scan, so the write is refused for the missing capability. `declared/unity_tests.rs` against the fake
  server, `declared/unity_read_tests.rs` end to end through a session, `declared/unity_write_tests.rs` (writes at the
  provider: the vended write key on every request of the write, `READ` then `READ_WRITE` asked, read back by a session;
  `allowed-prefixes` on a local table; the refusals; read-only without the option).
- `src/declared/hive_commit.rs` (feature `hive-session`, IF-2 PR 3) `HmsPointerStore`, the connector's `PointerStore` over
  `HiveCatalog`'s pool, from Iceberg 1.12.0's `HiveTableOperations`/`MetastoreLock`/`HMSTablePropertyHelper`: lock mode
  (`lock` EXCLUSIVE TABLE, `check_lock` backoff, pointer check, heartbeat past its interval, alter with `DO_NOT_UPDATE_STATS`,
  `unlock` always) or no-lock mode (Hive 4 `expected_parameter_*`), chosen by the base's `engine.hive.lock-enabled`, else
  `option.lock-enabled`, else lock; Hive 4's "has been modified" refusal is `Conflict`, any other answer after the alter
  was sent `Unknown`, anything before it `Failed`; the table sent back is the one read with `sd` and `parameters` replaced
  as Java sets them (Hive types per `HiveSchemaUtil` with a Hive 2.3 client, JSON values in Java's key order, a snapshot
  summary's keys sorted); a landed or unknown swap drops the declared catalog's cached answer. Tests
  `declared/hive_commit_tests.rs` (Spark 4.1 goldens `tests/fixtures/iceberg-hms/spark-4.1/`, both modes, every answer) and
  `declared/hive_write_tests.rs` (appends end to end through a declared catalog over the stateful fake),
  `declared/merge_tests.rs` (`MERGE` and `UPDATE` through SQL on both Hive and Glue, against the REST catalog's Spark goldens). Also a new
  table (`TableCreator`) and `rename_blocking`; no `show_locks` lookup of a lost `lock` answer.
- `src/declared/metastore_ddl.rs` the session DDL of declared Hive and Glue catalogs (`option.write = true`): trait `MetastoreDdl`
  (what each store does: `hive_ddl.rs`, `glue_ddl.rs`) and the one `CallerWrite` of both, after Iceberg 1.12.0's
  `HiveCatalog`/`GlueCatalog`: `CREATE`/`DROP SCHEMA` (one level; `CASCADE` ignored, a schema with tables is `SCHEMA_NOT_EMPTY`),
  `CREATE TABLE` (the first metadata file through the connector's `create_table`, then the entry; no CTAS or REPLACE),
  `DROP TABLE` (the entry only; `PURGE` refused), `RENAME TO`; tables that are not Iceberg refused. Tests
  `declared/hive_ddl_tests.rs`, `declared/glue_ddl_tests.rs` (SQL through sessions over stateful fakes: races, lost answers).
- `src/declared/unity_commit.rs` (feature `unity-session`, unity-writes step 3) `ManagedCommitter`, the Delta connector's
  `CatalogCommitter` for one opened `MANAGED` table over `ManagedRead::call` (`unity_scan.rs`; off the runtime's workers, runs
  to its end when dropped). An `add` that broke off is `Unknown`, never refused; a number UC cannot hold is refused unsent.
  `unpublished` is an error when the table is gone or has another id (dropped and created again). It never sends again:
  the connector's `CatalogLog` does. The commit loop does not use it yet. Tests `declared/unity_commit_tests.rs`.
- `src/declared/glue_commit.rs` (feature `glue-session`, IF-2 PR 4) `GluePointerStore`, the connector's `PointerStore` over
  `GlueCatalog`'s client (`glue/write.rs`: `GetTable` with every field, `UpdateTable`, `CreateTable`/`DeleteTable`,
  `CreateDatabase`/`DeleteDatabase`), from Iceberg 1.12.0's `GlueTableOperations`/`IcebergToGlueConverter`: `GetTable`,
  pointer check, `UpdateTable` at the table's `VersionId` with `SkipArchive`; `ConcurrentModificationException` is
  `Conflict`, another 4xx or an unsent request `Failed`, anything else after sending `Unknown`; the `TableInput` is Java's
  (existing parameters plus the pointer keys, `Description` from `comment`, columns of the current then the older schemas
  with `iceberg.field.*` parameters and kept comments, `AdditionalLocations` sorted). Tests `declared/glue_commit_tests.rs`
  (the stateful `FakeGlue`, versioned) and `declared/glue_write_tests.rs` (appends end to end), `declared/merge_tests.rs` (see Hive). Also `TableCreator` and `rename_blocking` (create, re-read, delete).
- `src/declared/hive.rs` / `glue.rs` (features `hive-session` / `glue-session`; design `0.4-hms-glue.md` §2, IF-2 PR 1; `krishiv-cli` features `catalog-hive` / `catalog-glue`) `HiveFactory` (`uri` one or more `thrift://host:port`, comma-separated, port required, tried in random order per connection as Hive does; `option.requestTimeout`; the `HmsConfig` egress scope of the declared host) and `GlueFactory` (`option.region` required, `option.endpoint`, `option.catalogId`, `option.accessKeyId` plain or a reference, `option.secretAccessKey` / `option.sessionToken` references only; none of the three = the credentials of the process, some of them = refused); both: `auth` other than `none` refused at startup; Hive: `option.write = true` gives its Iceberg tables an
  `HmsPointerStore` (`option.lock-enabled`, `option.engine.hive.enabled`, true/false); Glue: `option.write = true` gives its Iceberg tables a `GluePointerStore` (`option.glue.skip-archive`, true/false, default true). `declared/metastore.rs` `MetastoreDeclared<M: Metastore>`, the one `CallerCatalog` of both (every caller is the server: one answer per table kept `METADATA_TTL`, an answer fetched across a `REFRESH` not kept, `refresh` drops both spellings (Unicode lower case, as the keys are folded) and moves the epoch; a client's `UNSUPPORTED_FEATURE.TABLE_OPERATION` / `KRISHIV_UNSUPPORTED_FEATURE` at load becomes `KRISHIV_CATALOG_TABLE_UNSUPPORTED`, the class the analyzer shows) and `MetastoreScan`. A load inside a query (`CallerCatalog::load_declared_with`, the query's confined `ScanInputs`) reads the table's own schema on the I/O runtime's blocking pool, as Spark does: an Iceberg table's metadata file (`IcebergTable::load_with_config` from the `metadata_location`; Hive: checked by the location rules here; Glue: by its client), whose current schema is the analyzer's columns (names as written, Iceberg types, `doc` as comment; the loaded table kept and opened at the scan), and a Delta table's log (`open_delta` at load; the provider kept), whose schema is the columns; the metastore's answer stays cached, the file is read per load. A load with no query (a listing) gives the metastore's columns, and a scan opened from it re-reads the Iceberg schema and refuses one that differs. Parquet and ORC, partitioned or not, through `declared/file_scan.rs`, and so Hive text tables (`declared/text_table.rs`: which serdes, the options of `krishiv_io::HiveTextFormat`, all-string columns for OpenCSVSerde, each partition's options: its parameters over its serde's over the table's; an OpenCSVSerde partition of a table with other columns than STRING refused); Spark `csv` and ACID tables refused. A partitioned table (design `0.4-hive-tables.md`): the scan asks for every partition (`Metastore::partitions`: `hive/catalog/partitions.rs` names first, then batches of at most 500; `glue/catalog/partitions.rs` pages; both give `partition.rs` `CatalogPartition`), checks each location by the location rules, and refuses more than `krishiv.catalog.maxPartitions`; the values are the metastore's, typed by krishiv-exec's `partition_values.rs`, never read from the paths. Glue leaves out the columns of earlier Iceberg schemas (`iceberg.field.current = false`). A Glue `http://` `option.endpoint` needs `allowInsecure` in server mode (the declaration parse refuses it first; the factory again). Hive maps a Spark data source table at the serde `path` (`HiveTable::data_path`), as Spark's `restoreDataSourceTable`. `declared/file_scan.rs` the Delta, Parquet and ORC opens Unity, Hive and Glue share (`source` names the catalog in a refusal). Tests `declared/hive_tests.rs` (a fake thrift metastore: Iceberg by its metadata file, an evolved schema (camelCase, `timestamp` NTZ, a required struct field) read with the file's columns, a Spark-registered Delta table at its serde `path`, the cache and `REFRESH`, Parquet, the refusals), `declared/hive_partition_tests.rs` (every case of `tests/fixtures/spark-4.2.0/hive-partitions` against the fake metastore, and the partition limit), `declared/hive_text_partition_tests.rs` (every case of `hive-text-partitions.json`, 4.2.0 and 3.5.9, with the known differences listed), `hive/catalog/view_tests.rs` (the views of `hive-views.json` as `view.rs` `MetastoreView` takes them: Spark's expanded text, stored namespace, query column names and settings; `HiveCatalog::load_view`), `declared/hive_view_tests.rs` (the same views read by a session, against Spark's answers; `CallerViews for MetastoreDeclared`: one metastore call answers a name as a view or a table; no listing, no drop), `declared/glue_tests.rs` (a fake Glue server, signed requests, the evolved schema beside a non-current column, the `http://` endpoint rule, refusals), `declared/metastore_test_tables.rs` and `declared/delta_test_tables.rs` (the shared test tables).
- `src/declared/unity_iceberg.rs` (UC-4, `0.4-unity.md` §0.2) the `ICEBERG` tables of a declared `unity` catalog: UC is asked what the table
  is, then a read-only `RestCatalog` over `<uri>/api/2.1/unity-catalog/iceberg` (warehouse = the UC catalog; same auth, egress and storage mode;
  `RestClient::for_unity` gives Unity's token-exchange form and scope) loads it, with its 30 s metadata cache, vended credentials and time travel
  by snapshot id; `invalidate`/`refresh`/`epoch` of the declared catalog are that cache's. The two clients each fetch and cache their own tokens, so
  delegated exchange limits apply to each (the doubling is in the config reference of those keys). Iceberg metadata tables (`cat.s.t.files`) are refused by name with `KRISHIV_CATALOG_TABLE_UNSUPPORTED` when UC says the parent is an Iceberg table (any other parent: not found). Tests `declared/unity_iceberg_tests.rs`.
- `declared/unity.rs` DDL (UC-8, `design/0.4-unity-uc8-ddl.md`): with `option.write = true` the built catalog has a write half (`CallerCatalog::as_write` -> `CallerWrite`, which `DeclaredCatalog` in krishiv-session exposes as `Catalog::as_write` with `capabilities().namespaces/writes`): `CREATE SCHEMA` (comment only; a location, properties or a nested name refused), `DROP SCHEMA` (without CASCADE a schema with tables is `SCHEMA_NOT_EMPTY`, checked by listing; CASCADE sends `force=true`), `CREATE TABLE` of an `EXTERNAL` table (a LOCATION through `check_location`; no location = managed = refused by name (UC-7); partitions, table properties and formats other than Parquet/CSV refused by name (`USING delta`, written or taken from `spark.sql.sources.default`, is refused by the session: no `_delta_log` is written); `IF NOT EXISTS` is `false` on a 409; a DDL future dropped while its request runs drops the table's cached answers and moves the epoch anyway, since the request may still complete), `DROP TABLE` (EXTERNAL only: the table is read first and a managed one refused without deleting; a missing one is `false`); `alter_*` and `rename_table` are refused by name. Each write is one request (`UnityClient::*_as`, never resent after a 5xx or timeout); the declared catalog's epoch moves only after a change that happened, and a table change drops its vended answers. Tests `declared/unity_ddl_tests.rs` (fake server). The server's write error codes and column `type_json` are unverified against a live server until step G's goldens exist.
- Not here yet: scans of declared Unity CSV and partitioned Parquet tables (wait for Spark goldens), distributed reads of declared tables (refused by the session), a fuzz
  target for the Unity Catalog response parsers (§5.6; the REST one is `fuzz/fuzz_targets/iceberg_rest_response.rs` over `iceberg_rest/fuzz_entry.rs`, seeds `fuzz/seeds/iceberg_rest_response/`), the T021 decision on `MANAGED` Delta tables of a UC server (they may be catalog-managed: UC-ratified commits not yet in `_delta_log`, so a by-path read can be stale; `UnityTable` says so), CTAS and REPLACE on declared Hive and Glue catalogs, a first run of the nightly job against a real metastore (`metastore-interop`), a first run of the Unity Catalog one
  (the default port, transport and SASL are settings and unverified until then; the Hive write path was run against a standalone Hive 2.3.10 metastore only, for the goldens).
