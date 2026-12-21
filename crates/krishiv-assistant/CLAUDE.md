# krishiv-assistant

**Layer:** L6 (may depend only on crates in L6 or lower; `cargo xtask layering`), beside `krishiv-mcp`.  
**Status:** skeleton; no tool, no dependency and no feature wiring yet.

## Purpose
The Krishiv side of the data assistant: data tools over the session, the cost-gate and `AccessPolicy` adapter, and the
event mapping to the server. The agent loop, the providers and the session log belong to the agent harness, not here.

## Key files
Paths are relative to this crate.
- `src/lib.rs` the rules the crate keeps (module doc); no items yet

## Invariants
- No agent loop and no model provider in this crate.
- Tools call `krishiv-session` in-process, never through an MCP round trip. The facade (`krishiv`, L7) is out of reach
  from L6.
- Read-only by default, decided on the parsed statement (ADR 0025); same identity and policy path as every other
  adapter (ADR 0036).
- A scan estimate at or above `krishiv.agent.gateBytes` is shown and approved before the query runs (ADR 0041).
- Tests spend no model money: a scripted provider or recorded cassettes only.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0025, 0036, 0041

## Test
`cargo nextest run -p krishiv-assistant --no-tests=pass` · `cargo clippy -p krishiv-assistant --all-targets -- -D warnings`
