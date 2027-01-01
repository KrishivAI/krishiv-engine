# krishiv-flight-sql

**Layer:** L6 (may depend only on crates in L6 or lower; `cargo xtask layering`).
**Real code since:** P3-T101 (design `../krishiv-internal/design/P3-T101-flight-sql.md`, v5, design-3; IP PR-65).

## Purpose
Arrow Flight SQL, single endpoint (P3): a second gRPC service on the Spark Connect listener, on Connect's session
manager, auth layer, operations and drain flag (it depends on `krishiv-connect-server`; Connect never depends on it).
Multi-endpoint tickets and stored results are P5 (P5-T030, P5-T047).

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-flight-sql/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Key files
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- Paths are relative to this crate
- `src/cookies.rs` `session_cookie` / `set_session_cookie`
- `src/encode.rs` `encode_results`: the `DoGet` pull stream, arrow-flight `FlightDataEncoder` over the query's batches
- `src/handles.rs` `Handles<K, P>`: 128-bit random `HandleId`s bound to an owner and a session, no rows held
- `src/sessions.rs` `Sessions<O>`: Flight's session table, minted id -> owner, `Provisional{changed}`/`Cookie`, calls in flight, end of the last call
- `src/metrics.rs` `Requests`: `krishiv_flight_sql_requests_total{command, outcome}`
- `src/server.rs` `FlightSqlServer`: built from the Connect listener's `SessionManager`, `ConnectAuth`, drain flag and `ResponseBudget`
- `src/call.rs` the session of one call: the cookie's, else created once
- `src/statement.rs` `GetFlightInfo(CommandStatementQuery)`, `DoGet(TicketStatementQuery)`, `described`, `CancelFlightInfo`
- `src/update.rs` `DoPut(CommandStatementUpdate)`
- `src/ingest.rs` `DoPut(CommandStatementIngest)`, bulk loads
- `src/push_ingest.rs` `DoPut(krishiv.ingest.v1.OpenStream)`, push streams; `src/ingest_proto.rs` its messages
- `src/ingest_client.rs` (feature `client`) `IngestStream`, the Rust client of a push stream
- `src/prepared.rs` prepared statements: `CreatePreparedStatement` classifies with `sql_query_with`
- `src/metadata.rs` catalog metadata: `GetCatalogs`, `GetDbSchemas`, `GetTables`, `GetTableTypes` and the key commands
- `src/gate.rs` `FlightGate`: the tonic `FlightService` in front of the arrow-rs dispatch
- `src/service.rs` the arrow-rs `FlightSqlService` impl
- Read-only sessions: Connect's `AuthLayer` reads `x-krishiv-read-only: true` for Flight SQL too, and the flag is part of `SessionOwner` (`tests/service/read_only.rs`, `tests/access_audit.rs`, `tests/read_only.rs`)
- Data-only sessions a service opens for a user (`impersonationDataOnly`): `tests/service/data_only.rs`
- `tests/service.rs` end to end over a Connect listener with token auth
- `src/session_options.rs` Flight's session options
- `src/xdbc_info.rs` `xdbc_type_info_data()`: the `GetXdbcTypeInfo` table, built once in `Inner`, one row per Spark type a column can have
- `src/sql_info.rs` `sql_info_data(&ServerInfo)` / `sql_info_data_for(&ServerInfo, read_only)`
- `src/status.rs` `flight_status` / `code_of`: a `KrishivError` as the Flight SQL gRPC status, from its client-safe form

## Invariants
- Versioned public surface (ADR 0026, ADR 0005).
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0005, 0026, 0046

## Test
`cargo nextest run -p krishiv-flight-sql --no-tests=pass` · `cargo clippy -p krishiv-flight-sql --all-targets -- -D warnings`
