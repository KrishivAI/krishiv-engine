# krishiv-assistant

**Layer:** L6 (may depend only on crates in L6 or lower; `cargo xtask layering`), beside `krishiv-mcp`.  
**Status:** the read tools and the cost question; the adapter to the harness (Sarathi, from git until 0.1 is on crates.io); the Business agent and the Ops agent as Rust APIs; no feature wiring yet.

## Purpose
The Krishiv side of the data assistant: data tools over the session, the cost-gate and `AccessPolicy` adapter, and the
event mapping to the server. The agent loop, the providers and the session log belong to the agent harness, not here.

## Key files
Paths are relative to this crate.
- `src/lib.rs` the rules the crate keeps (module doc)
- `src/read_tools.rs` `ReadTools`: the tool list, the calls, the time limit, the cost gate
- `src/approval.rs` `CostApproval`, `CostQuestion`: the question about a query at or above the gate
- `src/harness.rs` `HarnessTools`: `ReadTools` as the harness calls them; the cost question goes to its `GateHost`
- `src/session_store.rs` `SessionStore`: sessions in memory or in a private directory; notes, listing, removal
- `src/read_check.rs` one statement of a kind on the fixed list, a read by its parsed form and by its analysis
- `src/agent.rs` `BusinessAgent`: a question to its answer, the limits per question, closing a question that was cut short
- `src/business_prompt.md` the instructions of the Business agent
- `src/ops_agent.rs` `OpsAgent`: a query's `Diagnosis` to an explanation; its two tools, and when a report is accepted
- `src/ops_prompt.md` the instructions of the Ops agent
- `src/question.rs` `Question`: the SQL that gave results, the reason to decline, whether the model may finish
- `src/table_scope.rs` `TableScope`: the tables an agent may name, checked on the parsed query; tests in `table_scope/`
- `src/args.rs` a call's arguments and their JSON schema
- `tests/read_tools.rs` answers, limits, refusals, the gate; `tests/audit.rs` one audit record per refused statement
- `tests/harness.rs` the adapter: what the host is asked, and what the model gets back
- `tests/business_agent.rs` a scripted model: outcomes, each limit, resume, the provider's key in no log or error
- `tests/ops_agent/` the 19 example questions with their keys (`cases.rs`), the check of an answer (`judge.rs`), and what
  the agent refuses (`main.rs`); no model is called
- `examples/business_agent.rs` one question to a real provider, over the data of `tests/evaluation/`
- `tests/evaluation.rs` + `tests/evaluation/`: the example questions, their data, and the judge of an answer; no model is called
- `tests/session_store.rs` who may use the directory, notes, a cut-off or newer log, removal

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
- The Business agent reads metric views and the tables its user named, nothing else (ADR 0071). The list is closed: a
  relation `table_scope.rs` does not know is refused. A view that is allowed may read what it likes underneath.
  Names are checked before the query is analyzed: an analysis error would tell which tables exist and list their columns.
- An answer of the Business agent rests on a query that gave a result in the same question, and comes with its SQL. A
  model that has neither a result nor a reason to decline is sent back, then stopped.
- The Ops agent has no session, runs nothing and changes nothing. The caller makes the diagnosis (`diagnose` in
  `krishiv-exec`); only what `query_diagnosis` renders of it reaches the model, never the plan's literals, the principal
  or the tags.
- A report of the Ops agent is accepted only when its causes are the diagnosis' findings, in order, and only in an answer
  the model wrote after it had the diagnosis. Its numbers, its fixes
  and the `about` of a cause are not checked in the product, only in `tests/ops_agent/`.
- The keys in `tests/ops_agent/cases.rs` are written by hand. When a rule of the diagnosis changes, decide the key; do not
  copy the new output.
- Each limit that stops a question is named in the answer.
- A provider's key is in no log, answer, error or `Debug` text. The harness removes it from the provider's own words;
  `tests/business_agent.rs` checks that with a provider that repeats the key.
- No agent loop and no model provider in this crate.
- Only this crate and the language bindings use Sarathi (`deny.toml`). While it comes from git, no crate or artifact we
  ship may link it: this crate stays `publish = false`, and `cargo xtask packaging --check` fails on a git crate.
- Tools call `krishiv-session` in-process, never through an MCP round trip. The facade (`krishiv`, L7) is out of reach
  from L6.
- A session log is never edited (ADR 0074). Krishiv's facts are `note` entries with `"krishiv": 1`, added between runs.
  Logs go to disk only in a directory no other user can write to; nothing is removed unless asked.
- Read-only by default, decided on the parsed statement (ADR 0025); same identity and policy path as every other
  adapter (ADR 0036).
- A scan estimate at or above `krishiv.agent.gateBytes` is shown and approved before the query runs (ADR 0041).
  One yes covers one call with exactly the SQL shown; without a `CostApproval` the query does not run.
- Tests spend no model money: a scripted provider or recorded cassettes only.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0025, 0036, 0041, 0071, 0072, 0074

## Test
`cargo nextest run -p krishiv-assistant` · `cargo clippy -p krishiv-assistant --all-targets -- -D warnings`
