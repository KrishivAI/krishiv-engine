# krishiv-connect-server: full map

Read on demand; not loaded with [`CLAUDE.md`](CLAUDE.md), which has one line per entry. Find an entry by file name.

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
  guide `docs/deploy/access-control.md` "Read-only sessions".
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
  A pipeline `StartRun` is its own class (`Check::PipelineRun`): a read-only session refuses it like any side effect, a no-paths session does not (grants decide its writes; the pipeline's SQL keeps the no-path rule). Its storage is still checked as a path (`tests/no_paths.rs`).
- `src/auth/app.rs` (DP-E2) `CommandCheck` (taken from a command before it is run, enforced on the session) and
  `allows_catalog_call`: allow lists, so a new command or catalog call is refused until it is listed. SQL text is not
  judged here: `krishiv_sql::app_limits` does that in the session. Tests: `src/auth/app_tests.rs`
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
- `src/auth/session_grant.rs` (`design/engine-for-platform-0.4.md` §4) `Grants`: one task per admitted session renews its
  grant on `GrantSchedule`'s times and closes it once when the session's `GrantGuard` is dropped, the open is abandoned or
  refused, or the server stops (`SessionOpenGate::close_grants`, bounded). The platform gets a random session id, never the
  client's. A grant for another person, actor or delegator is closed, not kept; an allowed
  answer that would not admit the session (`AllowedAnswer::admits`) counts as no answer. Audit event `session_grant` without the
  grant. Tests: `src/auth/session_grant_tests.rs` (a fake platform that counts live grants, paused clock)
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
- `src/execute.rs` `ExecutePlan` for ROOT relations: compressed plans (`src/execute/compressed.rs`, bounded ZSTD), translation, the encoder task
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
  `src/execute/arrow.rs` Spark's Arrow shapes, batch limits, IPC streams, codecs and chunks, and `check_time_gate` (a `TIME` result needs `spark.sql.timeType.enabled`);
  `src/execute/statistics.rs` (`describe`, `summary`, `crosstab`: the aggregates run while the plan is prepared and answer a local relation, as `pivot_values.rs` collects a pivot's values; `AnalyzePlan` `schema` and `tree_string` (`request_schema_plan`) leave `describe` and `summary` empty, as Spark builds them lazily (not inside a pivot without explicit values: its value collection clears `schema_only` before it translates its input, so a `describe()` under one is computed); a `crosstab` is eager there too and is capped in cells and columns); `sql_command` binds `args` into the text it runs (`Session::bind_sql_args`), answers a query's relation with its arguments (each later analysis binds them again), and analyzes a `WithRelations` input (`spark.sql(.., t=df)`) before answering a query's; a command's arguments are temporary views while it runs (`execute/sql_command.rs` `with_references`, as Spark 4.2.0); a query's reference aliases drop a client view of the same name (`drop_reference_views`);
  `src/execute/schema.rs` the `schema` response (`DataTypeProtoConverter.toConnectProtoType`)
- `src/execute/pipeline_command.rs` (P4-T044) `pipeline_command`: creates and drops dataflow graphs, defines outputs,
  flows and SQL files. An Auto CDC flow becomes the same `AutoCdcSpec` as SQL's; its start is refused until something
  applies the changes. The graphs live in `SessionEntry` (`add_pipeline`, `pipeline`, `remove_pipeline`; cleared on
  close), so another session cannot see one. `spark.sql` inside a query function (a `PipelineAnalysisContext`
  extension) is answered without analysis. `auth.rs` classes these commands `Check::OwnSession` and `start_run`
  `Check::SideEffect`; the others stay `Check::Unsupported` (56K00). `start_run` is checked under the statement gate
  (`PipelineStart`, then `HeldGraph::start`: a graph starts once until it is dropped, a dry run included; only a start
  that names the same `RunWriter` as the first passes again, and the pipeline answers it with the first run, or refuses
  it when it may have forgotten the request: `HeldGraph::first_sent`); the deploy
  and the run are the encoder's work (`Answer::Run`), like a query's, so events stream and an interrupt drops them.
  They change tables, not session state. End to end: `tests/pipelines.rs`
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
- `src/data_source.rs` Python data sources (`spark.dataSource.register`): `register_data_source` keeps the pickled class in
  the session's `SessionPython` under its lower-case name (a clone gets a copy; a built-in name, `BUILTIN`, is
  `DATA_SOURCE_ALREADY_EXISTS`); a `Read.data_source` that names one is recorded by the translator
  (`LocalRequest::DataSource`) and `load` constructs it on the UDF pool while the plan is prepared, after the `Usage` check
  on `System("udf")` (`AnalyzePlan` too: it runs client code), and puts it on the session as a source provider; the frame
  holds the source's guard (`DataFrame::keeping`), and `SessionEntry::keep_source` the guards of the newest 5 loads with a
  plan id, so `partitions()` runs once per DataFrame as in Spark (fixture `python-datasource-partitions`), not once per
  action; an older DataFrame plans again. A view keeps the source after its frame is gone; reading it asks for `Usage`
  again (`krishiv-session` `session/view_table.rs`). A cancelled query stops the worker that plans or reads for it.
  A clone's views run on the clone's workers with its files (`SessionPython::adopt_sources`, in `manager/clone.rs`
  once the files are copied); a global temporary view keeps those of the session that made it.
  A password, token or credential URL the client wrote in an option reaches the class (`option_text`); a secret
  reference is refused. `SourceSecrets` (`src/data_source/secrets.rs`) masks those values (as written, percent-decoded, as `repr`, `ascii` and JSON
  show them; also those inside a JSON value such as `paths`, with every string and number below a sensitive name) in every
  error of the class: load, plan, open and each batch. It keeps at most 1,000 secrets and 1 MiB of their forms per load, found in
  one pass without building the JSON; options with more, with more than four JSON texts one inside the other, or with a secret number
  Python writes otherwise (`1.2e7`) leave no message (`KrishivError::with_message_withheld`).
  Code can write a secret in a form nobody masks, so once any option or field has a sensitive name an error is also its client's only
  (`KrishivError::for_its_client_only`): `system.queries.error_message` gets its class, the source's name and a note. `tests/udf/data_source.rs` (goldens `tests/fixtures/spark-4.2.0/python-datasource-registration`)
- `src/codec.rs` `WireCodec`: requests decode only through `wire::decode_request` (bounded size, count, depth, fields)
- `src/trace_errors.rs` `TraceErrorLayer` (OB4), outermost on the listener (Flight SQL too): a failed call of a
  request with a valid `traceparent` carries `x-krishiv-trace-id` next to `grpc-status`, and `traceId` in a
  Connect error's `ErrorInfo` metadata. No `traceparent`, no change.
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
  record), `get_kept` (NB-E3: the statement API's lookup with an observed server-side id; never creates, an unknown id is `SESSION_CHANGED`) and `StatementUse` (`SessionEntry::statements`: no idle sweep while a statement runs), `is_live` / `release_owned` (H5: owner-keyed, no access stamp, no foreign-id record, abandoned tombstones only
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
- `src/auth.rs` `owner_sessions`: sessions for a principal known by name only (the owner of a view whose scheduled refresh runs), under the policy `provider_sessions` gives it. `None` when the role matrix decides data: a role comes with a token, so such a server runs no schedule
- `src/server.rs` `ConnectServer::serve`: HTTP/2 limits, connection cap, sweeper and abandon tasks, shutdown order; `with_routes` (P3-T101 §2 H1) adds further tonic services (Flight SQL, composed by `krishiv-cli`; Connect never depends on Flight) under the same builder limits, TLS, `AuthLayer` and shutdown; `with_http1` (ADR 0067 §1, HQ-E7: `krishiv server` sets it with the statement API) also accepts HTTP/1.1 and offers ALPN `http/1.1` after `h2` (`tests/tls.rs` `http1_is_offered_after_h2_only_when_asked_for`); `with_tls` (P3-T002 §3.5): the TLS handshake (ALPN `h2`) on the connection's own task within `handshakeTimeout`, `PeerInfo` (address and verified client leaf) as the connection's `ConnectInfo`, which `AuthLayer` passes to the authenticator; `tests/tls.rs`
- `src/statement.rs` (+ `src/statement/`, ADR 0067, engine rows HQ-E1/HQ-E2) the SQL statement API v1: `StatementApi::new(manager, auth, draining, StatementConfig)` (opens the result store; `StatementConfig` is `#[non_exhaustive]`, built by `from_config`), `router()` (axum routes under `/api/sql/v1/`: `POST statements`, `GET statements/{id}`, `GET statements/{id}/result?chunk=N`, `POST statements/{id}/cancel`, `DELETE sessions/{session_id}` (NB-E1: body `server_side_session_id`, same owner; releases and tombstones, 204); any other path under the prefix `404` and any other method `405`, both with the error envelope; every request authenticates itself through `ConnectAuth::authenticate_refusal` with `Surface::Statement`, never trusting an `Authenticated` extension (`AuthLayer` passes `/api/sql/` through and strips one); `auth.rs` `Refusal` keeps a refusal's kind: `401` only for failed credentials, `503` when they cannot be checked, `403` for a `42501` (no role, act-as: refused on `Surface::Statement`, design HQ17), `400` otherwise (a bad read-only header); `x-krishiv-read-only: applied` is echoed), `sweep`/`spawn_sweeper` (results past `krishiv.statement.resultTtl` removed, statements forgotten a day after they finished), `cancel_all`, `shutdown(grace)` (cancels, waits, removes every kept result: `krishiv server` calls it after `serve` returns).
  - `src/statement/model.rs` request parsing (unknown fields are 400; NB-E1: `session_id` (UUID) and `server_side_session_id` name a kept session, the second needs the first, and `catalog`/`schema`/`settings` are refused with it; `parameters` is parsed by `params.rs`; tags under Connect's tag rules, `operation::validate_tags`) and the statement object
  - `src/statement/params.rs` (HQ-E4, HQ10) `parse_parameters`: `parameters` (an array fills `?`, an object `:name`; a scalar or `{value, type}`; DATE, TIMESTAMP and TIMESTAMP_NTZ become the engine's own typed literals so the session time zone applies) to `SqlArgs`, bound by `Session::bind_sql_args` as values, never as SQL text
  - `src/statement/registry.rs` records (`admit_keyed`, HQ-E5/HQ12: an `Idempotency-Key` is scoped to `SessionOwner::cap_key`, kept 24 h from its first use (`IDEMPOTENCY_TTL`) even when its record is forgotten sooner (a matching retry then answers `410` and never runs the statement again), a replay answers with the first statement and `Idempotent-Replayed: true`, a different body is 422) (32-hex ids, owner = `SessionOwner::cap_key`, one 403 `KRISHIV_STATEMENT_ACCESS_DENIED` for unknown and foreign ids, per-caller `maxActivePerCaller`, at most `FINISHED_KEPT_PER_CALLER` (1,000) finished records per caller, oldest forgotten with its result (a result restored from the object store counts as the newest); `Record::close_result` the only `succeeded` -> `closed` change, so a result's bytes are released once; the cancel flag is a `watch`, `Record::cancelled`)
  - `src/statement/run.rs` one statement (with the request's own user token for the delegated catalogs) in a fresh session of the caller, or in the kept one the request names (NB-E1/E3: opened under the caller's id with `Transport::Statement`; a request with the observed `server_side_session_id` looks up only (`SessionManager::get_kept`) and never creates; never released when the statement ends; a cancel stops the statement's operation id only; a `StatementUse` keeps the idle sweep off it; NB-E4: `statement_kind`) (`Transport::Statement`; opened in the `POST` before admission, so a Connect session limit is `429 KRISHIV_SESSION_LIMIT`; released with no tombstone), every await through `guarded` (a cancel, and for a stream a dropped body, ends it at once and drops the query), batches in `execute::arrow::spark_batch` shapes into the store (kept) or onto the response, a batch whose layout is not the analyzed schema's ends the statement `failed` (`shaped_batch`; stream: the schema message first; the body ends in an error unless the end-of-stream message was sent, `StreamBody`); a task that ends without an outcome finishes `failed` (`Finisher`)
  - `src/statement/store.rs` chunk files (`chunk-<n>.arrows`, complete IPC streams cut at `chunkBytes`, every byte reserved against `maxStoreBytes` before the next batch, and the result against `krishiv.statement.maxResultBytes` (HQ-E6, `check_result_size`, also on the streamed bytes); a dropped writer removes its files; open and `remove_all` remove only 32-hex statement directories)
  - `src/statement/json.rs` JSON rows of results up to 10,000 rows / 10 MiB, built from the chunk files on every answer (never cached), each column's Spark type from the manifest (bigint and decimal as strings, NaN as strings, shortest `float`, ISO dates and timestamps with Spark's `+10000` / `-0001` years, base64 binary, intervals and `time` as Spark's string cast, a `variant` column as Spark's string cast and a nested one as its JSON text (`krishiv_connect::arrow::variant_text`), `geometry`/`geography` as `{srid, wkb}` with base64 WKB, a struct with repeated field names as an array)
  - `src/statement/reads.rs` at most `StatementConfig::max_reads_per_caller` (8) chunk or JSON result reads in progress per caller (`SessionOwner::cap_key`); one more is `429 KRISHIV_STATEMENT_TOO_MANY_READS`; a chunk is sent in 64 KiB pieces from the open file
  - `tests/statement_api.rs` the API end to end over the axum router (states, results, streams, cancel, limits, auth refusals)
- `src/local.rs` `LocalServer` (P3-T016, `krishiv.start_local()`; no failure throttle: every local client is peer 127.0.0.1, so wrong tokens from another process would lock the owner out): a Connect server on `127.0.0.1:0` and `[::1]` (same port; skipped without IPv6: `localhost` may mean `::1`, which no other process may hold) on a thread of its own (current-thread runtime), authenticated by a token made for each start (`spark.connect.authenticate.token`, 64 hex digits, SHA-256 digest compared in constant time by `ServerAuth`), sessions from the base session (`SessionManager::from_base`, no path confinement: the embedded API's rights); `connection_string()` is `sc://localhost:<port>/;token=<token>` (`localhost`, not the IP: pyspark-client sends a token over a plain channel only to that host name); `stop()`/`Drop` drain, join the thread and drop the engine runtime (its compute/I/O pool threads leave just after, `shutdown_background`); `tests/local.rs`
- `src/loopback.rs` `Loopback`: what serves the requests a `foreachBatch` function sends back while its batch runs (Linux, feature `streaming`). They come over the pool worker's control socket, not the network, and run as the session and admission limits of the request that started the query. It holds the session weakly (the session holds the query). The batch is a cached relation of the session for the length of the call. Neither it nor `execute/streaming.rs` `run_batch` takes the session's statement gate: a queued `CloneSession` would deadlock the batch. An answer is held whole, so one over a quarter of the response budget (`BUDGET_SHARE`) is refused with `RESOURCE_EXHAUSTED` and its operation stopped; it never waits for the budget, which its own operation holds a part of. The stream limits of a reattachable client (`senderMaxStreamDuration`, `senderMaxStreamSize`) are off here, because nothing reattaches to an answer; and only an operation this call started is closed (`execute::start_plan`), not one it attached to
- `tests/server.rs`, `tests/execute.rs`, `tests/rpcs.rs` (AnalyzePlan, Config, Interrupt), `tests/analyze_access.rs` (AnalyzePlan under `RolePolicy` viewer/operator), `tests/reattach.rs`
  (replay, reattach, caps, detach, races), `tests/auth.rs`, `tests/tls.rs`, `tests/artifacts.rs` (AddArtifacts,
  ArtifactStatus, FetchErrorDetails, quotas, links, client drops, T-C8), `tests/clone_status.rs` (CloneSession,
  GetStatus, the clone vs concurrent statements race) end to end over a raw tonic client; `src/execute/fault_tests.rs`
  the same with the test-only fault points (encoder panic, cancel or release during plan preparation)
