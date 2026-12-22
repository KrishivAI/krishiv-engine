# krishiv-connect-server

**Layer:** L6 (may depend only on crates in L6 or lower; `cargo xtask layering`).
**Real code since:** P3-T001 (design `../krishiv-internal/design/P3-T001-server.md`, approved 2026-11-12).

## Purpose
The Spark Connect gRPC server: the tonic service, the authentication of every RPC, the session manager keyed by
(authenticated caller, session id), the limits applied before admission, and graceful shutdown. Decoding and translation stay in `krishiv-connect`;
the admin HTTP server (`/healthz`, `/readyz`, `/metrics`, UI) is `krishiv-server`; the process around both is
`krishiv server` in `krishiv-cli`, which runs Krishiv single-node (deployment modes: embedded, single-node,
distributed; clients connect over Spark Connect).

## Key files
Paths are relative to this crate.
- `src/service/v4_3.pb.rs` **generated** by `tools/connect-protogen` (do not edit): the `SparkConnectService` trait
  (one method per RPC, requests arrive as `krishiv_connect::wire::Decoded<_>`) and the tonic router
- `src/service.rs` `ConnectService`, Krishiv's implementation: `ExecutePlan`, `ReattachExecute` / `ReleaseExecute`
  (design P3-T011a §3.8: resume after `last_response_id`, `release_until` trims, `release_all` closes; the server's
  `ResponseBudget`), `ReleaseSession`, `AnalyzePlan`, `Config`,
  `Interrupt`, `AddArtifacts`, `ArtifactStatus`, `FetchErrorDetails`, `CloneSession`, `GetStatus` (all twelve RPCs;
  each looks the session up and `observe`s the request: `client_type`, user and the Connect transport go to `system.sessions`; `ExecutePlan` also passes the request's tags (`QueryOptions::tags`: they reach `system.queries`, resource-group `clientTags` selectors and cancel by tag) and its `traceparent`/`baggage` metadata (`QueryOptions::inbound_trace`, per request, baggage included via the statement's `Session::baggage`: concurrent requests of one session keep their own trace, a malformed header means no trace and never fails the request, P3-T068; the T068 acceptance, a client span and the engine span sharing one trace id in an OTLP collector, is not tested yet));
  `AddArtifacts` applies its class itself (`caller_checked`, then `auth::enforce` on the session before any artifact is staged);
  `ExecutePlan` (until its encoder starts), `AnalyzePlan` and `Config` hold the session's statement gate shared; a
  draining server refuses new work with `KRISHIV_SERVER_DRAINING` (held work finishes until the drain deadline); an error after the
  session is known goes through `entry.errors().status` (it gets an `errorId`), one before it through `status_of`
- `src/artifacts.rs` `AddArtifacts` / `ArtifactStatus` (design §3.9): the chunk protocol and CRC-32 (`crc32`), names
  from `krishiv_connect::artifact` checked before any file (who may add any artifact, `cache/` included, is the RPC's
  class: client code, `Usage` on `System("udf")`), the
  per-session quota (`krishiv.connect.artifacts.maxBytes`, `maxArtifactBytes`, `ARTIFACT_OVERHEAD` per name segment)
  and the server-wide one (`maxTotalBytes`, checked `>= maxArtifactBytes` at startup)
  counted before each write, `Transfer` (runs on the blocking pool; dropping it removes what it staged and returns its
  quota), `SessionArtifacts` (per session: directory, `cache/<hash>` blobs in the pool as `connect_artifacts`,
  `cached(hash)` for T012; a blob's pool reservation covers its whole capacity; the installed files are indexed, and
  `snapshot` / `copy_from` copy them to a clone, counted against its quota and `maxTotalBytes` first; `python_artifacts`: the installed `pyfiles/` and `archives/` files as absolute paths (each archive with its `#fragment`, `PythonArchive`), which `SessionPython::sync_artifacts` hands to the session's UDF runtime, the whole set when it changed, after every transfer (a failed one too: it may have installed some) and after a clone's copy, never after the session's release; `tests/artifacts.rs` `python_artifacts_reach_the_sessions_udf_runtime_and_its_clones`, `a_transfer_that_fails_still_hands_over_what_it_installed`), `ArtifactStore` (the server's root,
  created on first use, removed by the awaited `shutdown` that `serve` calls after closing the sessions); `src/artifacts/dir.rs` the
  private root and session directories, `O_EXCL | O_NOFOLLOW` staging, `linkat` install (never replaces), every name
  resolved per segment from a directory descriptor without following links; removal on the blocking pool
- `src/errors.rs` `SessionErrors` (design §3.10): `errorId` on every status sent on a session unless
  `spark.sql.connect.enrichError.enabled=false`, the per-session cache (20, 60 s after last access, given out once),
  `details` (cause chain ≤ 5, each error in its client-safe form, query contexts, no stack trace)
- `src/analyze.rs` `AnalyzePlan` (design §3.5): every arm over the translated, analyzed plan (never run);
  `same_semantics`/`semantic_hash` from `krishiv_plan::semantic_plan_hash` (names and subquery aliases erased) of
  the analyzed plan; `persist`, `unpersist` and `get_storage_level` are the frame's own (`src/cache.rs` converts the protocol's `StorageLevel` both ways); access (ADR 0046 §3b): `schema`, `tree_string`, `is_local`, `is_streaming`, `semantic_hash`, `same_semantics` analyze for metadata (`Browse` on catalog tables and views; reads by path keep `Select`, inference reads file contents), `input_files` keeps `Select`; `explain` is `DataFrame::explain_for_metadata` (P3 PR-14d: the ordinary text when the `Select` check passes, else the plan with statistics withheld; `cost` keeps `Select`; `tests/analyze_access.rs`); `src/analyze/types.rs` ports of `StructType.treeString`, `toDDL` and the planner's
  `parseDatatypeString`
- `src/config.rs` `Config` (design §3.6) over `RuntimeConf`: the seven operations, `silent` (a failed pair's warning
  shows a redacted value as `Some(*********(redacted))`, `failed_to_set`; Spark echoes it), Spark's per-key
  warnings, redaction for both profiles (Spark's pattern plus `krishiv_common::secret`'s classifier and URL
  credentials), who may `set`/`unset` a key (a `Startup` key is `CANNOT_MODIFY_STATIC_CONFIG` for everyone, `check_static`; any other key asks the session's policy as SQL `SET` does, `Session::authorize_set_key`: admin keys and server-scoped store keys need `Manage`, refusals audited and counted; no listener-local role check, ADR 0046)
- `src/interrupt.rs` `Interrupt` (design §3.7): `ALL` and `OPERATION_ID` through the session's operations and
  `Session::cancel` per reported id; an interrupted operation stays registered (Spark keeps the `ExecuteHolder`), so a
  reattach gets `OPERATION_CANCELED`; `TAG` is `UNSUPPORTED_FEATURE.INTERRUPT_TYPE` until T064
- `src/auth.rs` (P3-T002, design `design/P3-T002-authentication.md` §3.1/§3.6, ADR 0046 §2/§3b/§5) `ConnectAuth`;
  `src/auth/layer.rs` `AuthLayer`, the tower layer in front of the router: every RPC (the unimplemented ones too)
  authenticates from its headers before the body is decoded, through the server's one `Authenticator`
  (`ServerAuth`, shared with the admin listener): the `authorization` header (two entries or a non-`Bearer` scheme
  are malformed; on `Surface::FlightSql` only, `Basic` is decoded by `ConnectAuth::authenticate` in `src/auth.rs`:
  the password as the bearer, the user name bound to the principal, P3-T101 note §3.1) and the peer address; failures `UNAUTHENTICATED` with Spark's messages, throttled or unavailable
  `UNAVAILABLE`, no peer address refused, a caller with no role `PERMISSION_DENIED` (42501, audited) before any
  session; the result rides in the request extensions (`ConnectAuth::caller` fails closed without it); auth off =
  the local user. The layer takes the request's `Surface` from its path (`surface_of_path`: `/arrow.flight.protocol.FlightService/` is
  `FlightSql`, anything else `Connect`; P3-T101 §2 H2) and passes it to `ConnectAuth::authenticate` (credentials and failure counter,
  no-role record and denial, act-as records) and into the extensions (`request_surface`, read by `caller`'s refusal log);
  `tests/flight_surface.rs` checks each site per surface. `role_sessions` is the production session factory (`PathPrefixPolicy(RolePolicy(role))`; each session counts its denials into the server's `DeniedCounts` under its transport's surface (`connect`, `flight-sql`, or `ui` for the UI editor's sessions, which `krishiv-cli` builds with `Transport::Ui`; they counted under `connect` before P3-T101), as does the no-role refusal with `ConnectAuth::with_denials`). `SessionOwner` (method, kind, tenant, name,
  `delegated_by`, actor and token id; no groups, except an impersonated principal's, which pin its act-as identity) is the session key
  (`cap_key` drops the actor and the token id).
  `src/auth/read_only.rs` (ON-E1, `plans/platform-engine-needs.md`): `x-krishiv-read-only: true` (`Asked`), read per RPC
  by `ConnectAuth::authenticate`, so for Flight SQL too (the shared `AuthLayer`; `krishiv-flight-sql`
  `tests/service/read_only.rs`) (any other value or a repeat is refused, `KRISHIV_MCP_STATEMENT_NOT_ALLOWED`, never read as
  writable), sets `Authenticated::read_only`; `SessionOwner` keys on it (a read-only and a writable session of one caller
  never share an id; `cap_key` drops it); both factories build a read-only session
  (`Session::new_read_only_session_as_with_profile` / `new_read_only_session_with_profile`); `read_only::allows`, first
  in `enforce`, refuses every `Check` but `Plan`, `OwnSession` and `Unsupported` with the same class (writes, side
  effects, client code, privilege checks); the session refuses non-read SQL (but for a top-level `USE`, also what
  `SetCurrentCatalog` and `SetCurrentDatabase` run), `Config` set/unset and temporary views
  itself; `AuthLayer` stamps `x-krishiv-read-only: applied` (`read_only::APPLIED`) on every response to a request whose
  header was applied (stream, reply and refusal), the client's fail-closed confirmation (an engine without ON-E1 ignores
  the header); `tests/read_only.rs` (`a_read_only_response_confirms_the_header_was_applied`, and the Flight SQL one);
  guide `docs/guides/access-control.md` "Read-only sessions".
  `src/auth/act_as.rs` (P3-T061 I2/I3, note amendment A12) trusted impersonation, per RPC in the layer: only
  `x-krishiv-act-as-user` (+ `-groups`, `-tenant`, URL-encoded) or `x-krishiv-act-as-token` asks, never
  `UserContext.user_id`; decided by `ServerAuth::impersonate` / `impersonate_signed` from the connection's own peer
  (`ConnectAuth::with_impersonation`; without it, or with authentication off, act-as is refused); unreadable metadata,
  or plain metadata that disagrees with the assertion beside it, is refused through `refuse_impersonation`; every
  refusal `KRISHIV_AUTH_IMPERSONATION_DENIED`, `PERMISSION_DENIED`; a confirmed program's certificate (`krishiv.auth.program.confirmedRoles`,
  MCP-E3 F4, `named`) must send `x-krishiv-act-as-user`, `x-krishiv-act-as-actor` and `x-krishiv-token-id` and none of `-groups`, `-tenant`,
  `-token`; any other connection that sends the actor or the token id is refused; the statement API refuses a confirmed program; `tests/impersonation.rs` (its `signed` module, feature `oidc`: assertions against a loopback JWK set, metadata beside them that disagrees refused). `check_rpc` / `check_command`: the §3b class of every RPC and `Command` arm,
  no wildcard arm (a new proto arm fails to compile); `enforce` asks the session's policy for a
  `Check::Privilege` (`Session::authorize_privilege`, one `krishiv::audit` record per denial); `tests/auth.rs`
- `src/auth/session_open.rs` (MCP-E3 PRs 1 and 2, SES-E1a; design `design/0.3.3-MCP-E3-certificate-session-open.md` r-next §2-§3)
  the platform's session-open check: `SessionOpenCheck` (the call to `platformd`'s `access:check`; the HTTP client is
  `krishiv-server`'s `access_check`, injected by `krishiv server`) and `SessionOpenGate` (token case: allowed answers kept
  `CACHE_TTL` 30 s per `CheckSubject` (name, tenant, method, `delegated_by`), at most `CACHE_CAPACITY` 10,000, soonest-to-expire evicted, a denial never kept;
  program case (`CheckKind::Program`): every new session asks, nothing is kept, and the answer (principal, tenant, groups, role, actor) is the
  session's identity; another principal or actor than the one named is a denial; a synchronous create refuses a program even without a gate;
  `platformd` away refuses an uncached subject; an answer naming another principal is a denial; `KRISHIV_COMPUTE_RUN_REQUIRED`
  42501 `PERMISSION_DENIED`, `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE` 08004 `UNAVAILABLE`; the reason only in a
  `krishiv::audit` record). `SessionManager::with_open_gate`; `open_declared` / `open_with` (async) ask it before a new
  session is built (Connect `ExecutePlan`/`AnalyzePlan`/`Config`/..., Flight SQL's `create`, the statement API's
  `open_session`; `clone_session` asks it for the target, review of r-next finding 2; the statement API answers its refusals `403` / `503`, `routes.rs` `session_refusal`); an id live for the caller's role, released, or malformed is not asked; a synchronous
  `get_or_create*` that would create with a gate set is refused (fail closed). Tests: `src/auth/session_open_tests.rs`
  (paused clock), `src/manager/tests.rs` `open_gate` (clone included), `tests/session_open.rs` (Connect end to end),
  `tests/session_open_program.rs` (a program certificate over mutual TLS, also through a byte-copying proxy)
- `src/cors.rs` (HQ-E3, ADR 0067 §1, review `review-p2-t8-router-edb10bd04` finding 1) `AllowedOrigins` (the list of
  `krishiv.statement.allowedOriginsFile`, one origin per line, shared by clones; `reload` swaps it whole and keeps the
  last good list on a bad file; `krishiv-cli` reads it at start and on SIGHUP) and `CorsLayer`, the tower layer the
  statement router is wrapped in, keyed by a path prefix (`STATEMENT_PREFIX`, `/api/sql/v1/`): a listed origin's
  preflight is answered `204` here without a token; another response names a listed origin only when the request
  carries `Authorization`; never `Allow-Credentials`; `Vary: Origin` on every response under the prefix; nothing
  outside it (Connect, Flight SQL) gets a cross-origin header; `src/cors_tests.rs`
- `src/operation.rs` `Operation` (one per `ExecutePlan`: id, plan digest, tags, reattachable, its `Replay`, one
  atomic state: running, then finished, failed or cancelled by compare-and-swap, plus `ended` once its encoder
  stopped; `state()` for GetStatus: cancelled and not ended is `Terminating`; `close` = Spark's `ExecuteHolder.close`)
  and `Operations`, the per-session map in `SessionEntry` (an operation that leaves it is remembered with its final
  state: LRU, `ENDED_OPERATIONS_KEPT` 1,000, `ENDED_OPERATION_WINDOW` 30 min after the last lookup; recorded under the
  live lock, so a lookup always finds it in one of the two) (`krishiv.connect.maxOperationsPerSession`,
  `KRISHIV_OPERATION_LIMIT`; the same plan under a live id is `Admitted::Existing`); `ExecuteLimits` (`aheadBytes`,
  plan and batch sizes, retry buffer, sender caps, detach timeout, maintenance interval, `maxResponseBytes`); tag
  checks (`KRISHIV_INVALID_OPERATION_TAG`)
- `src/operation/replay.rs` `Replay` (Spark's `ExecuteResponseObserver`): responses numbered from 1, the retry-buffer
  eviction, `release_until`, every response id kept (index lookups), attach generations, the attached sender and its
  deadline (`expire_sender`), detach time; a response holds its ahead permit until consumed and its pool reservation
  until it leaves the buffer; the operation's admission (its share of `maxResponseBytes`) is held until `close`, cut at `finish` to the bytes still buffered (unreleased finished results must not block new operations);
  permits and reservations are dropped outside its mutex
- `src/sender.rs` `attach` (Spark's `ExecuteGrpcResponseSender`): one response stream from an index; a newer sender
  or `close` ends it with `INVALID_CURSOR.DISCONNECTED`; reattachable streams end OK without `ResultComplete` at
  `senderMaxStreamSize` / `senderMaxStreamDuration`; dropping it detaches (a non-reattachable operation is closed);
  maintenance detaches a sender past its deadline even if hyper never polls its stream again (a stalled client)
- `src/execute.rs` `ExecutePlan` for ROOT relations: compressed plans (bounded ZSTD), translation, the encoder task
  admitted once against the server's `ResponseBudget` (`krishiv.connect.maxResponseBytes`: its worst case,
  `aheadBytes` + retry buffer, reserved before the first response, cut to the buffered bytes once finished, held until close), then pushing into the
  operation's `Replay` under the ahead budget (`krishiv.connect.execute.aheadBytes`) and memory consumer
  `connect_responses` (the Arrow payload is `Bytes`, shared with the copy sent), the
  response order (schema, batches, metrics, `ResultComplete` when reattachable); `sql_command` (`spark.sql()`) runs as a command (tags and trace carried), `register_function` with a Python UDF and `register_table_function` with a Python UDTF run (no response but the end), `checkpoint_command` (`src/execute/cache_command.rs`: `DataFrame::checkpoint` / `local_checkpoint`, the result held under a UUID in `SessionEntry`'s map and answered as `checkpoint_command_result`) and `remove_cached_remote_relation_command` (drops the id, an unknown one is fine) run; a `cached_remote_relation` is looked up at translation (`Requested::bind`, `CONNECT_INVALID_PLAN.DATAFRAME_NOT_FOUND` when absent) and spliced in by `Session::from_plan_over` (the new frame owns what the held frames own; a read inside a subquery expression is not replaced; a lazy checkpoint's rows are taken by the first analysis that reads it, `AnalyzePlan` included, a recorded difference from Spark pinned by `tests/cache.rs`); `persist`, `unpersist` and `checkpoint_command` need the operator floor (`Check::SideEffect`: `Operate` on `System("cache")`, `tests/auth.rs`); `write_operation` and `write_operation_v2` (`src/execute/write_command.rs`, PR-24: the session's `write_to_with` / `write_table_with` / `write_to_table_with`, the same calls the Python facade makes; `save()` without a path takes the `path` option, else `_LEGACY_ERROR_TEMP_2050`; the writers' own checks apply; `tests/write.rs`) run; `SessionEntry::close` drops the held frames; other commands are 56K00 until T012;
  `request_plan` (shared with `AnalyzePlan`) translates twice when the plan holds local relations: the first pass records
  them, `Session::local_relation` builds them (a cached one is read from the requesting session's own `cache/<hash>`
  artifact, never from the relation store; `CANNOT_FIND_CACHED_LOCAL_RELATION` without one), the second pass resolves them (`krishiv-connect` CLAUDE.md); `clean_cache` (PySpark's exit cleanup) and a `register_function` that ran end
  through `Work::NoResult` (only `ResultComplete`); a drop guard (`Unsettled`) settles an operation whose encoder
  task unwinds (`INTERNAL_ERROR`, or `OPERATION_CANCELED` after an interrupt), so no stream waits on an orphan;
  `src/execute/hooks.rs` (cfg(test) only) injects an encoder panic or a held preparation per operation id, used by
  `src/execute/fault_tests.rs`;
  `src/execute/catalog_call.rs` (PR-46) the `Catalog` relation: the `CatalogCall` the translator recorded runs on `Session::catalog()` while the plan is prepared (`build_local_relation`), its rows (Spark's `Database`, `Table`, `Column`, `Function`, `CatalogMetadata`, `TablePartition`, a `value` string or boolean, or the empty relation of a call that returns nothing; names and nullability as Spark's encoders) held as a local relation; `cache_table`, `uncache_table` and `clear_cache` need the operator floor (`Check::SideEffect`); `tests/catalog.rs`;
  `src/execute/arrow.rs` Spark's Arrow shapes, batch limits, IPC streams, codecs and chunks;
  `src/execute/statistics.rs` (`describe`, `summary`, `crosstab`: the aggregates run while the plan is prepared and answer a local relation, as `pivot_values.rs` collects a pivot's values; `AnalyzePlan` `schema` and `tree_string` (`request_schema_plan`) leave `describe` and `summary` empty, as Spark builds them lazily (not inside a pivot without explicit values: its value collection clears `schema_only` before it translates its input, so a `describe()` under one is computed); a `crosstab` is eager there too and is capped in cells and columns); `sql_command` binds `args` into the text it runs (`Session::bind_sql_args`), answers a query's relation with its arguments (each later analysis binds them again), and analyzes a `WithRelations` input (`spark.sql(.., t=df)`) before answering a query's; a command's arguments are temporary views while it runs (`execute/sql_command.rs` `with_references`, as Spark 4.2.0); a query's reference aliases drop a client view of the same name (`drop_reference_views`);
  `src/execute/schema.rs` the `schema` response (`DataTypeProtoConverter.toConnectProtoType`)
- `src/udf.rs` (P3-T014, PR-26d part 1) Python UDFs: `UdfHost` (the server's one pool, `krishiv_udf_pool::Pool` on
  Linux, set with `SessionManager::with_udf_host`; `krishiv server` builds it from its config) and `SessionPython`, each
  session's UDFs: its runtime (`SessionUdfs`, owner = principal and server-side id) is installed on the session only at
  the first passed `Usage` check on `System("udf")` (`register_function`'s command class; a plan with an inline UDF
  checked in `execute::execution_plan` after translation, before anything is registered), released with the session;
  `InlineUdfs` is the translator's host (inline UDFs as the session's encoded unregistered-UDF names, one version per
  distinct definition by digest; `AnalyzePlan` types them, registers nothing, needs no privilege; the UDFs of
  `mapInPandas`/`applyInPandas`/cogroup relations (PR-26d part 2, `relation_python_udf`) take a version the same way
  under the same check and run on the session's workers (the pool's `prepare_relation`); `tests/udf.rs`
  `a_relation_udf_is_client_code_and_is_typed_without_a_privilege`, `admin_runs_map_in_pandas_on_the_pool`,
  `admin_runs_map_in_arrow`, `admin_runs_each_grouped_map_kind_per_group`, `admin_runs_each_cogrouped_map_kind`); Python UDTFs (PR-26c-4, the Connect side): `register_table_function` runs `SessionPython::register_udtf` (`Session::register_python_udtf`, then the payload under the lower-case name and the library's version); an inline UDTF (relation 38, `inline_python_udtf`) is called by the session's encoded name of an unregistered UDTF (`krishiv_session::python_udtf_call_name`, opus-B's S-1: no entry in the session's UDTF library), its top-bit version allocated as an inline UDF's (one per distinct definition by digest), its payload registered under the lower-case name by `InlineUdfs::grant` after the same `Usage` check; `AnalyzePlan` (`execute::analysis_udtfs`) writes nothing for a typed one (no check, no code runs), and for one without a return type checks `Usage` before installing the runtime and registering the payload (`prepare_analysis`; the session asks `Usage` again when `analyze` runs, S-2); `tests/udf.rs` `a_udtf_is_client_code_and_a_viewer_starts_no_worker`, `admin_registers_and_calls_a_udtf_of_each_eval_type`, `a_udtf_with_analyze_and_no_return_type`, `the_dataframe_udtf_goldens_that_relation_38_runs`, `a_table_argument_is_refused`, `a_clone_runs_the_sources_inline_udtf`, `a_typed_analyze_plan_of_an_inline_udtf_leaves_no_udtf_behind`, `the_lateral_join_udtf_goldens` (relation 44 `lateralJoin` over an inline UDTF, the `rows/udtf*/dataframe_lateral` goldens); `copy_for` gives a
  `CloneSession` clone a runtime of its own (`manager/clone.rs`); `SessionUdfRuntime::set_artifacts` takes the session's Python artifacts (default: ignored; `SessionUdfs` forwards them to the pool, an archive's `#fragment` as its alias; `tests/udf.rs` `a_udf_imports_a_pyfile_added_to_its_session`, `a_udf_imports_from_an_archive_under_its_fragment`); `tests/udf.rs` (real workers with
  `KRISHIV_TEST_UDF_PYTHON`)
- `src/codec.rs` `WireCodec`: requests decode only through `wire::decode_request` (bounded size, count, depth, fields)
- `src/status.rs` `status_of`: a `KrishivError` as Spark's gRPC status (`INTERNAL`, `google.rpc.ErrorInfo` with
  `classes`, `sqlState`, `errorClass`, `messageParameters`; `ErrorUtils.buildStatusFromThrowable`, v4.3.0;
  `KRISHIV_INSUFFICIENT_PERMISSIONS` is `PERMISSION_DENIED`, ADR 0046 §8; `PYTHON_EXCEPTION` carries Spark's `PythonException` classes, `KRISHIV_PYTHON_WORKER_EXITED` `SparkException`);
  `exception_classes` picks the Java class list PySpark's `convert_exception` reads (Spark's own for the Connect
  classes, else the Python facade's class/SQLSTATE rules); `KRISHIV_SESSION_LIMIT`, `KRISHIV_OPERATION_LIMIT`, `KRISHIV_ARTIFACT_LIMIT`
  are `RESOURCE_EXHAUSTED`
- `src/manager.rs` `SessionManager` (Spark's `SparkConnectSessionManager`; its factory gets the `Authenticated`
  caller, the `Transport` and an `Option<SparkProfile>`: `ProfileChoice` (`with_profile_choice`; `Auto` maps the
  client's `client_type` version, `Pinned` one release, `Base` the base session's; `krishiv.connect.sparkProfile`) picks
  it when a session is made, S4M-3); a new session records transport `connect` (`get_or_create_with` / `get_with` take the
  transport / surface for Flight SQL, P3-T101 §2 H3: `system.sessions`, the factory's denial surface, the foreign-id
  record), `is_live` / `release_owned` (H5: owner-keyed, no access stamp, no foreign-id record, abandoned tombstones only
  for reattachable operations), `SessionOwner::cap_key` public (H6), the client's `user_id` (unverified, ADR 0046 §5) and its
  server-side id for `system.sessions`): get-or-create / lookup / release, tombstones
  (LRU, no expiry), abandoned-operation tombstones and `abandon_detached` (Spark's execution maintenance),
  `SESSION_CHANGED` on a changed server-side id, a `krishiv::audit` record (not counted) for a
  session or operation id another owner holds (ADR 0046 §3b; `audit_foreign_operation`, `tests/foreign_handles_audit.rs`), the idle sweep (skips a session running a query or
  holding a live operation; `busy()` is what shutdown waits for), `krishiv.connect.maxSessions` /
  `maxSessionsPerPrincipal`
- `src/manager/clone.rs` `SessionManager::clone_session` (design §3.11): target checks (`INVALID_CLONE_SESSION_REQUEST.*`,
  42K04, sent as `SparkSQLException`; another principal's id `SESSION_NOT_FOUND`; the session caps), the source's
  gate held exclusively around `Session::clone_session` and the artifact snapshot, the artifact copy on the blocking
  pool without the gate, the clone published only when complete (`Unpublished` closes it otherwise);
  with a gate, an answer whose identity differs from the source session's is refused (`answer_changed`)
- `src/get_status.rs` `GetStatus` (design §3.12): absent → none, empty → live ∪ ended, ids deduplicated in order,
  unknown → `UNKNOWN`; extensions ignored
- `src/server.rs` `ConnectServer::serve`: HTTP/2 limits, connection cap, sweeper and abandon tasks, shutdown order; `with_routes` (P3-T101 §2 H1) adds further tonic services (Flight SQL, composed by `krishiv-cli`; Connect never depends on Flight) under the same builder limits, TLS, `AuthLayer` and shutdown; `with_http1` (ADR 0067 §1, HQ-E7: `krishiv server` sets it with the statement API) also accepts HTTP/1.1 and offers ALPN `http/1.1` after `h2` (`tests/tls.rs` `http1_is_offered_after_h2_only_when_asked_for`); `with_tls` (P3-T002 §3.5): the TLS handshake (ALPN `h2`) on the connection's own task within `handshakeTimeout`, `PeerInfo` (address and verified client leaf) as the connection's `ConnectInfo`, which `AuthLayer` passes to the authenticator; `tests/tls.rs`
- `src/statement.rs` (+ `src/statement/`, ADR 0067, engine rows HQ-E1/HQ-E2) the SQL statement API v1: `StatementApi::new(manager, auth, draining, StatementConfig)` (opens the result store; `StatementConfig` is `#[non_exhaustive]`, built by `from_config`), `router()` (axum routes under `/api/sql/v1/`: `POST statements`, `GET statements/{id}`, `GET statements/{id}/result?chunk=N`, `POST statements/{id}/cancel`; any other path under the prefix `404` and any other method `405`, both with the error envelope; every request authenticates itself through `ConnectAuth::authenticate_refusal` with `Surface::Statement`, never trusting an `Authenticated` extension (`AuthLayer` passes `/api/sql/` through and strips one); `auth.rs` `Refusal` keeps a refusal's kind: `401` only for failed credentials, `503` when they cannot be checked, `403` for a `42501` (no role, act-as: refused on `Surface::Statement`, design HQ17), `400` otherwise (a bad read-only header); `x-krishiv-read-only: applied` is echoed), `sweep`/`spawn_sweeper` (results past `krishiv.statement.resultTtl` removed, statements forgotten a day after they finished), `cancel_all`, `shutdown(grace)` (cancels, waits, removes every kept result: `krishiv server` calls it after `serve` returns).
  - `src/statement/model.rs` request parsing (unknown and reserved fields `session_id`/`server_side_session_id` are 400; `parameters` is parsed by `params.rs`; tags under Connect's tag rules, `operation::validate_tags`) and the statement object
  - `src/statement/params.rs` (HQ-E4, HQ10) `parse_parameters`: `parameters` (an array fills `?`, an object `:name`; a scalar or `{value, type}`; DATE, TIMESTAMP and TIMESTAMP_NTZ become the engine's own typed literals so the session time zone applies) to `SqlArgs`, bound by `Session::bind_sql_args` as values, never as SQL text
  - `src/statement/registry.rs` records (`admit_keyed`, HQ-E5/HQ12: an `Idempotency-Key` is scoped to `SessionOwner::cap_key`, kept 24 h from its first use (`IDEMPOTENCY_TTL`) even when its record is forgotten sooner (a matching retry then answers `410` and never runs the statement again), a replay answers with the first statement and `Idempotent-Replayed: true`, a different body is 422) (32-hex ids, owner = `SessionOwner::cap_key`, one 403 `KRISHIV_STATEMENT_ACCESS_DENIED` for unknown and foreign ids, per-caller `maxActivePerCaller`, at most `FINISHED_KEPT_PER_CALLER` (1,000) finished records per caller, oldest forgotten with its result; `Record::close_result` the only `succeeded` -> `closed` change, so a result's bytes are released once; the cancel flag is a `watch`, `Record::cancelled`)
  - `src/statement/run.rs` one statement in a fresh session of the caller (`Transport::Statement`; opened in the `POST` before admission, so a Connect session limit is `429 KRISHIV_SESSION_LIMIT`; released with no tombstone), every await through `guarded` (a cancel, and for a stream a dropped body, ends it at once and drops the query), batches in `execute::arrow::spark_batch` shapes into the store (kept) or onto the response, a batch whose layout is not the analyzed schema's ends the statement `failed` (`shaped_batch`; stream: the schema message first; the body ends in an error unless the end-of-stream message was sent, `StreamBody`); a task that ends without an outcome finishes `failed` (`Finisher`)
  - `src/statement/store.rs` chunk files (`chunk-<n>.arrows`, complete IPC streams cut at `chunkBytes`, every byte reserved against `maxStoreBytes` before the next batch, and the result against `krishiv.statement.maxResultBytes` (HQ-E6, `check_result_size`, also on the streamed bytes); a dropped writer removes its files; open and `remove_all` remove only 32-hex statement directories)
  - `src/statement/json.rs` JSON rows of results up to 10,000 rows / 10 MiB, built from the chunk files on every answer (never cached), each column's Spark type from the manifest (bigint and decimal as strings, NaN as strings, shortest `float`, ISO dates and timestamps with Spark's `+10000` / `-0001` years, base64 binary, intervals and `time` as Spark's string cast, a `variant` column as Spark's string cast and a nested one as its JSON text (`krishiv_connect::arrow::variant_text`), `geometry`/`geography` as `{srid, wkb}` with base64 WKB, a struct with repeated field names as an array)
  - `src/statement/reads.rs` at most `StatementConfig::max_reads_per_caller` (8) chunk or JSON result reads in progress per caller (`SessionOwner::cap_key`); one more is `429 KRISHIV_STATEMENT_TOO_MANY_READS`; a chunk is sent in 64 KiB pieces from the open file
  - `tests/statement_api.rs` the API end to end over the axum router (states, results, streams, cancel, limits, auth refusals)
- `src/local.rs` `LocalServer` (P3-T016, `krishiv.start_local()`; no failure throttle: every local client is peer 127.0.0.1, so wrong tokens from another process would lock the owner out): a Connect server on `127.0.0.1:0` and `[::1]` (same port; skipped without IPv6: `localhost` may mean `::1`, which no other process may hold) on a thread of its own (current-thread runtime), authenticated by a token made for each start (`spark.connect.authenticate.token`, 64 hex digits, SHA-256 digest compared in constant time by `ServerAuth`), sessions from the base session (`SessionManager::from_base`, no path confinement: the embedded API's rights); `connection_string()` is `sc://localhost:<port>/;token=<token>` (`localhost`, not the IP: pyspark-client sends a token over a plain channel only to that host name); `stop()`/`Drop` drain, join the thread and drop the engine runtime (its compute/I/O pool threads leave just after, `shutdown_background`); `tests/local.rs`
- `tests/server.rs`, `tests/execute.rs`, `tests/rpcs.rs` (AnalyzePlan, Config, Interrupt), `tests/analyze_access.rs` (AnalyzePlan under `RolePolicy` viewer/operator), `tests/reattach.rs`
  (replay, reattach, caps, detach, races), `tests/auth.rs`, `tests/tls.rs`, `tests/artifacts.rs` (AddArtifacts,
  ArtifactStatus, FetchErrorDetails, quotas, links, client drops, T-C8), `tests/clone_status.rs` (CloneSession,
  GetStatus, the clone vs concurrent statements race) end to end over a raw tonic client; `src/execute/fault_tests.rs`
  the same with the test-only fault points (encoder panic, cancel or release during plan preparation)

## Invariants
- **Sessions are keyed by the authenticated caller's `SessionOwner`**, never by `UserContext.user_id` (ADR 0046
  §5, threat model T-A8); a session id another owner holds is `INVALID_HANDLE.SESSION_NOT_FOUND`, the same answer
  as unknown. Groups are not in the key; the method is (a token and an OIDC subject of one name are two owners).
  An impersonated principal's key also holds its delegator and its groups (P3-T061 A4, rule 5): alice through a
  front end, alice herself and alice through another front end are three owners, and a changed act-as identity
  finds no session.
- **A session's policy is its caller's role at creation, for life**: a caller whose role differs never gets that
  session; it is closed without a tombstone and the lookup goes on as for a free id (a create builds a new one,
  a client that saw the old id gets `INVALID_HANDLE.SESSION_CHANGED`, an RPC that creates nothing
  `SESSION_NOT_FOUND`). `ReleaseSession` ends it whatever the role. A confirmed program has no role of its own: its
  session's role is the one the platform answered when it opened.
- **Every RPC authenticates before its body is decoded** (`AuthLayer`), once per RPC (tokens expire, connections
  outlive them); a class `check_rpc` gives that needs more than the session lookup or the analyzer is refused
  until its RPC applies it (fail closed).
- **No lock across an `await`**, and none while a session is built or closed: the manager's mutex guards map
  lookups and inserts only. Lock order: the manager's, then a session's `Operations` (never the reverse). A racing create of the same key keeps the first and closes the loser. The one exception
  is each session's statement gate (`SessionEntry::shared`, a tokio `RwLock`): an RPC holds only its own session's
  gate and takes no other lock while waiting for it; `CloneSession` holds the source's exclusively only around the
  synchronous copy (never across the artifact copy or a stream), so it cannot deadlock and never waits on a client.
  The gate is fair (write-preferring): a clone queued behind a slow `ExecutePlan` setup (`df.schema()` listing many
  files) holds back every later `Config`, `AnalyzePlan` and `ExecutePlan` of that session until that setup ends:
  head-of-line blocking, not a deadlock. Commands (T012) that change session state must run under the shared gate,
  and their side effects must not run in the encoder (after the gate is dropped).
- **Cached artifact blobs copied to a clone are reserved twice in the pool** while both sessions hold them (the
  `Bytes` are shared): deliberate, conservative accounting (review L4); a tight pool can refuse such a clone.
- **GetStatus and the operation states follow design §3.12, not Spark's handler** (unverified, not in the vendored
  sources): a setup failure is `FAILED`, a setup whose RPC was dropped is `CANCELLED`, an interrupt whose encoder still
  runs is `TERMINATING`. An operation's final state is decided (interrupted) before it is recorded; one known window
  remains: a release that records `SUCCEEDED` between a failed last response and `fail_finished` (the record says
  `SUCCEEDED`, the removed operation `FAILED`; needs a pool refusal on the last response).
- **Decode only through `wire`** (`#![deny(clippy::disallowed_methods)]`): the codec is the one decode path.
- Shutdown: draining flag (new work `KRISHIV_SERVER_DRAINING`, `/readyz` 503), stop accepting, queries get
  `krishiv.server.shutdownTimeout`, then every session is closed (queries cancelled); the connections then get the rest of
  that grace period (at least `CLOSE_WAIT`) to flush a slow reader's buffered responses (`server.rs` `close_by`; `tests/server.rs`
  `a_slow_reader_gets_its_whole_result_after_the_drain`). Every connection closes lingeringly (`CappedStream`'s `Drop`:
  shut down for writing, then read and discard until the client closes, at most `LINGER`, keeping its permit), so a
  client still sending `WINDOW_UPDATE`s for the last frames gets a FIN, not a reset that would drop the trailers it had
  received (`src/server/linger_tests.rs`); `serve` waits for those closes within the same deadline. The engine runtime is dropped
  by the caller after `serve` returns, which removes the spill directory.
- tonic refuses a message over `spark.connect.grpc.maxInboundMessageSize` with `OUT_OF_RANGE` from its length
  prefix (grpc-java answers `RESOURCE_EXHAUSTED`): a recorded difference.
- **Operations live in their session**: an operation id is looked up only in the caller's session (another
  principal's id is `OPERATION_NOT_FOUND`); a released or swept session cancels its operations first.
- **The result is never held in full**: the encoder waits for `aheadBytes` of unread responses, attached or not. Only a
  new operation waits on the server's `maxResponseBytes` (admission); a running one never does. `serve` refuses a cap
  below one operation's worst case (`ExecuteLimits::validate`). Dropping a non-reattachable operation's stream (seen at once) cancels its
  query and removes it; a reattachable one detaches and stays until `release_all`, its session's release, or
  `detachedTimeout` (then tombstoned: `OPERATION_ABANDONED`). Live operations, detached or finished but unreleased,
  keep a session from the idle sweep; shutdown waits only for operations still running or read by an attached
  client (`Operation::is_active`).
- **Artifacts never leave their session's directory**: names are validated before any file exists, every path is
  resolved segment by segment from a directory descriptor with `O_NOFOLLOW`, installs use `linkat` (no replace), and
  every byte is counted against the quota before it is written. A released, swept or shut-down session removes its
  directory; the root goes with the service.
- **Client code runs only after its `Usage` check on `System("udf")`** (ADR 0046 §3b, N1): a session that never
  passed one has no Python UDF runtime, so no plan of it starts a worker.
- `#![forbid(unsafe_code)]`; no `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0003, 0026, 0046, 0067

## Tests
`cargo nextest run -p krishiv-connect-server` · `cargo clippy -p krishiv-connect-server --all-targets -- -D warnings` · feature `oidc` (signed act-as assertions): `--features oidc`
· the generated stub: `cargo run --locked --manifest-path tools/connect-protogen/Cargo.toml -- --check`

## Access providers (ADR 0049)
`auth.rs` `provider_sessions(base, config, denials, Option<ExtraProvider>)`: `role_sessions` with another provider, each caller's policy `PathPrefixPolicy(IntersectionPolicy[role matrix, extra])`; `ExtraProvider::roles_decide_data` false wraps the role matrix in `SystemOnlyPolicy`. `krishiv-cli` passes the `external` provider here.

## Persisted Python UDFs (P3-T072c)
`udf.rs` `FunctionStore` (list/put/owner/remove, `StoreChange`, keyed by `SessionPython::store_key`: `t:<tenant>`, else `p:<principal>` on an authenticated server, else the empty key of the auth-off local principal; blocking, run on `spawn_blocking`), `SessionPython::{with_store, load_pending, load_persisted, persist, skip_load}`; `function_store.rs` (feature `function-catalog`) `SqliteFunctionStore` over `krishiv-catalogs` `python_functions` (a payload that fails its stored SHA-256 digest is skipped). The `krishiv.v1.PersistPythonFunction` command extension (class `client_code()`, as `register_function`) stores the session's registered UDF or, with `drop`, removes the stored one; replacing or dropping a function another principal stored needs `Manage` on `System("cluster")` (audited refusal; the store checks the owner inside the write transaction: `put`/`remove` take `override_owner` and answer `StoreChange::OwnedByOther`, then `persist` checks `Manage` and retries with the override). A session loads its functions once, at its first `ExecutePlan` or `AnalyzePlan` (`execute.rs` `load_persisted_udfs`; every concurrent first request waits for the one load, `SessionPython::loading`), only if the principal passes the `Usage` on `System("udf")` check (one check per session, so about one audit record for a principal without it: concurrent first requests may each check; a catalog read failure is retried at the next request); a name the session registered itself is kept; a row this build cannot convert is skipped. Tests: `udf/tests.rs` (fake store: tenants, owner, untenanted keys, concurrent load), `tests/udf.rs` `a_persisted_udf_survives_a_restart_and_is_typed_by_the_first_analysis` (`--features function-catalog`, Connect service, real catalog file, fake host; another principal of the same file does not see it; a tenant needs act-as, covered only by the unit tests). SQL (P3-T072d): `CREATE [OR REPLACE] FUNCTION [IF NOT EXISTS] f AS 'python' USING PYTHON 'registered'` (`Statement::CreatePersistedFunction`; a Krishiv extension, stored under the registered name) and `DROP FUNCTION [IF EXISTS] f` reach this catalog through `krishiv_session::PersistedFunctions`, which `SqlPersist` implements over `SessionPython` (installed on each session by `new_entry`; same `Usage` on `System("udf")` check and owner rule as the command; a name that is no stored function is `ROUTINE_NOT_FOUND`; test `sql_creates_and_drops_a_persisted_udf`). Not done: a test with real workers; `DROP FUNCTION` takes the loaded copy out of the dropping session only (another session that loaded the function keeps running it until it ends; the worker runtime also keeps the dropped registration); the capability `persistpythonfunction` is advertised whether or not a store is configured (a use without one is refused).
