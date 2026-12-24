# krishiv-assistant

**Layer:** L6 (may depend only on crates in L6 or lower; `cargo xtask layering`), beside `krishiv-mcp`.  
**Status:** the read tools and the cost question; the adapter to the harness (Sarathi, from git until 0.1 is on crates.io); no feature wiring yet.

## Purpose
The Krishiv side of the data assistant: data tools over the session, the cost-gate and `AccessPolicy` adapter, and the
event mapping to the server. The agent loop, the providers and the session log belong to the agent harness, not here.

## Key files
Paths are relative to this crate.
- `src/lib.rs` the rules the crate keeps (module doc)
- `src/read_tools.rs` `ReadTools`: the tool list, the calls, the time limit, the cost gate
- `src/approval.rs` `CostApproval`, `CostQuestion`: the question about a query at or above the gate
- `src/harness.rs` `HarnessTools`: `ReadTools` as the harness calls them; the cost question goes to its `PermissionHost`
- `src/read_check.rs` one statement of a kind on the fixed list, a read by its parsed form and by its analysis
- `src/args.rs` a call's arguments and their JSON schema
- `tests/read_tools.rs` answers, limits, refusals, the gate; `tests/audit.rs` one audit record per refused statement
- `tests/harness.rs` the adapter: what the host is asked, and what the model gets back

## Invariants
- `ReadTools` holds a `Session::clone_read_only` copy, never the user's session. Make one per turn.
- Statement kinds are a fixed list (`read_check.rs`): a query, `SHOW`, `DESCRIBE`, `EXPLAIN` of these. A new kind is
  refused until it is added there. No kind that lists settings may be added (ADR 0071).
- Statements that print table or namespace properties are refused, and `describe_table` leaves that row out: a value
  under a plain key can be a secret, and the redaction goes by the key's name.
- Every refused statement leaves one audit record (`Session::refuse_read_only`); a text that does not parse leaves none.
- Statements and names are parsed with the session's options (`Session::parser_options`), never the defaults.
- One call has one deadline, and there is always one.
- Every query runs under `ReadLimits::max_scan_bytes` (`krishiv.query.maxScanBytes` on the copy, only ever lowered) and
  `max_seconds`. An estimate above the scan limit is not run and not asked about.
- No function may call a service outside the process (ADR 0071). None exists today; `tests/read_tools.rs` fails when an
  `ai_*` one appears in the registry: add the refusal to `read_check.rs` then.
- `EXECUTE IMMEDIATE` and scripts are refused: `estimate_sql` has no estimate for them, so they would pass the gate.
- No agent loop and no model provider in this crate.
- Only this crate and the language bindings use Sarathi (`deny.toml`). While it comes from git, no crate or artifact we
  ship may link it: this crate stays `publish = false`, and `cargo xtask source-guard` fails when an artifact links a
  git crate, or when a crate for crates.io depends on this one, even optionally.
- Tools call `krishiv-session` in-process, never through an MCP round trip. The facade (`krishiv`, L7) is out of reach
  from L6.
- Read-only by default, decided on the parsed statement (ADR 0025); same identity and policy path as every other
  adapter (ADR 0036).
- A scan estimate at or above `krishiv.agent.gateBytes` is shown and approved before the query runs (ADR 0041).
  One yes covers one call with exactly the SQL shown; without a `CostApproval` the query does not run.
- Tests spend no model money: a scripted provider or recorded cassettes only.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0025, 0036, 0041, 0071, 0072

## Test
`cargo nextest run -p krishiv-assistant` · `cargo clippy -p krishiv-assistant --all-targets -- -D warnings`
