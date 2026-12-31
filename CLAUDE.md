# CLAUDE.md — krishiv-engine

Krishiv: a Spark-compatible batch + streaming engine in Rust (no DataFusion, no JVM). This repo holds code, tests,
benchmarks and the Claude Code setup. **Decisions, plans and status live in `../krishiv-internal`** (ADRs are there,
not here). Start sessions here with `claude --add-dir ../krishiv-internal`.

## Read first (every session — skill `krishiv-handoff`)
1. This file, then `crates/<crate>/CLAUDE.md` for each crate you touch. Large crates keep one line per file there and
   the full entries (rules, limits, reasons) in `crates/<crate>/MAP.md`: read the entries of the files you change.
2. `../krishiv-internal/CLAUDE.md` once, then `../krishiv-internal/STATUS.md` → the active plan it links
   (`plans/P<n>-*.md`) → newest `handoffs/*.md`. The SessionStart hook prints the paths of STATUS.md and of your newest handoff.
3. Only the ADRs your task lists: `../krishiv-internal/adr/NNNN-*.md`. Spec chapters in `../krishiv-internal/spec/`
   only when an ADR or the task points there. Read by path; never paste docs into prompts.
4. `git status`, `git log --oneline -10`, `git worktree list`, `gh pr list` before changing anything.
5. [`ARCHITECTURE.md`](ARCHITECTURE.md): the path of a query through the crates, the layer table and a "where does X live" index.

Navigate code with the LSP tool (go-to-definition, find-references) before grepping or reading whole files.

From a worktree, the docs repo is `$(git rev-parse --path-format=absolute --git-common-dir)/../../krishiv-internal`
(or set `KRISHIV_INTERNAL`).

## Commands
```text
cargo build --workspace                          # toolchain pinned: rust-toolchain.toml (1.99.1); MSRV 1.97
cargo nextest run --workspace --all-features --locked --no-tests=pass   # CI form (empty crates have no tests yet)
cargo nextest run -p <crate> --no-tests=pass     # one crate (krishiv-python is test=false)
cargo xtask test-changed [--base REF] [--list] [-- NEXTEST_ARGS]   # the tests PR CI selects: changed crates (uncommitted too) + their dependents
cargo test --workspace --doc --locked            # doctests
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings   # incl. missing_docs + pedantic subset
cargo deny check                                 # licenses, bans, advisories, duplicate versions
cargo machete                                    # unused deps
cargo hakari generate [--diff]                   # crates/krishiv-workspace-hack: rerun after any dependency or feature change (`cargo install cargo-hakari --locked`)
cargo hack check --each-feature --workspace --locked   # features stay additive
cargo xtask layering                             # L0–L7 layer rule (xtask/layers.toml)
cargo xtask quarantine [--list|--flaky LOG]     # --flaky: fail on nextest FLAKY tests (passed only on retry) not in the registry; flaky-test registry tests/quarantine.toml vs .config/nextest.toml; a test is quarantined at most 3 days (owner, issue, deadline), then fixed or removed
cargo xtask release-check [VERSION]              # read-only release preflight (version, publish list order, changelog, workflows, tag); RELEASING.md "Release checklist"
cargo xtask ci-time [--file F | --compare BEFORE AFTER]   # PR-gate wall time (median, p90) from gh run list; save lists before/after a CI change and compare
cargo xtask connect-coverage [--check]          # docs/reference/connect/coverage.md + tests/connect/coverage.json from crates/krishiv-connect/src/coverage.rs
cargo xtask docs-config | docs-errors [--check]   # regenerate the config page / docs/reference/errors/ (committed)
cargo xtask package-pages [--check]               # "What's new in X.Y" in PYPI.md and the krishiv / krishiv-cli READMEs, from the newest docs/releases/*.md Highlights (RELEASING.md step 3a)
cargo xtask docs-sql | docs-python | docs-rust [--check]   # docs/reference/{sql/functions,python,rust}/ (docs-rust needs nightly rustdoc + `cargo install rustdoc-md --version 0.2.0 --locked`; the docs-reference nightly job diffs them); docs-config docs/reference/config/index.md
cargo xtask docs-mv-reasons [--check]              # the reason and operator tables of docs/guides/incremental-views.md, from krishiv-plan's ivm::reason
cargo xtask docs-io [--check]                       # docs/io/<format>.md option tables from each registered format's OptionSchema; fails when a format has no page or an option table is stale
cargo xtask packaging [--check]                     # docs/reference/packaging.md + tests/packaging/matrix.json: which features each artifact (wheel, CLI, image, crate, npm) links, from their real feature lists via cargo tree; source-guard runs --check
cargo xtask budgets [--build-time] [--write-baseline]   # crate-count (the CLI and every packaging-matrix artifact) / build-time / size budgets; PRs are gated against CI's measurement of main, `budgets.json` is only a reference record / fallback
cargo xtask artifact-sizes --measure-only OUT KEY=PATH... | --compare DIR [--baseline DIR]   # bytes of cli-release/docker per platform (binaries.yml, docker.yml `sizes` jobs: measured and reported only, no job passes `--baseline` yet; KEY `<column>:<platform>`); with `--baseline`: 5% or `budget-approved`
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace   # docs gate
(cd bench && uv run pytest)                      # bench harness tests
(cd python && uv run ruff check && uv run ruff format --check && uv run ty check)   # python-quality gate (also bench/, tests/scripts/, .github/scripts/)
cargo xtask setup [--install]                    # install .githooks; print (or run) user-level fixes for missing tools
cargo xtask doctor                               # toolchain/uv/Python/Docker/disk checks, a named fix per failure
cargo xtask stack up|down|status [--kafka]       # bench/baselines compose project krishiv-bench only
cargo xtask coverage [--no-branch] [--all-features] [--html] [--keep-build]   # cargo-llvm-cov -> target/coverage (branch needs nightly); deletes target/llvm-cov-target after the run (outside CI) unless --keep-build
cargo xtask coverage-summary | diff-coverage --base <ref>      # per-crate %; coverage of added lines (report only)
cargo xtask spdx | source-guard | workflow-lint  # SPDX headers; no ParquetObject{Reader,Writer}, no HTTP server or client between nodes outside `krishiv-shuffle/src/node_http`; no pull_request_target
cargo xtask file-size [--write-baseline]         # (updates only the lines of files your branch changed; never other files) no src/ file grows past 2,000 lines; xtask/file-size-baseline/<crate>.txt lists the files already over (they may shrink, never grow)
cargo xtask map <crate> | maps-check [--report]   # per-file module doc, line count and public items; missing //! lines, stale CLAUDE.md layout names, files over 2,000 lines (report-only in precheck)
cargo xtask qerror [--data DIR] [--scale N] [--suite tpch|tpcds]... [--ndv exact|theta]  # q-error (estimated vs actual rows per join/aggregate) over TPC-H/TPC-DS: median, p95; generated data by default
cargo xtask sim [--scenario tpch|generated] [--seeds N] [--seed N] [--case FILE] [--shrink STEPS]   # simulated cluster under message, host and store faults: lost or doubled rows, hangs; every failure repeats from its seed (crates/krishiv-sim/CLAUDE.md)
cargo xtask dco|changes --base <ref>             # DCO sign-off, Rust-job path filter (no PR size cap)
taplo fmt --check; typos                         # TOML format, spelling (markdownlint-cli2 for *.md)
```
**Every commit needs a DCO sign-off: `git commit -s`** (ADR 0033; CI fails otherwise). Source files start with
`SPDX-License-Identifier: Apache-2.0`. Lint exceptions are `#[expect(lint, reason = "...")]`, never bare `#[allow]`.
Pre-push hook refuses pushes to `main` and force pushes unless `KRISHIV_ALLOW_MAIN_PUSH=1` (`cargo xtask setup`); it also runs `workflow-lint` (when `.github` changed), then fmt, clippy and nextest for the crates changed since the branch left `origin/main` or the nearest `origin/release/*`, without their dependents (`cargo xtask hook-scope`; dependents run in CI and the merge queue; documentation, scripts and workflows run none; a change of `Cargo.lock`, `deny.toml` or only `[workspace.dependencies]` runs `cargo build` and `cargo deny check`; `KRISHIV_HOOKS_FULL=1` runs the workspace, `KRISHIV_SKIP_TESTS=1` skips the tests, `SKIP_CLIPPY=1` clippy; CI runs everything). All hook builds share one folder without debug info (`KRISHIV_HOOK_TARGET_DIR`; its build is deleted past `KRISHIV_HOOK_TARGET_MAX_GB`, default 70). It skips these
scoped checks when there is no comparison base (no merge base with `origin/main` or a release branch, for example not fetched or an orphan branch, and the branch is new on the remote) or the pushed commit is not checked out, and
runs no tests when the selected scope is empty or `cargo-nextest` is missing. Run the tests yourself in those cases.
CI has three tiers (CONTRIBUTING.md "CI tiers"): a PR tests its changed crates and their dependents, the merge queue the workspace and the two main wheels, `main` pushes and nightly the rest (coverage, images, binaries, npm). PR gates use default features; `--all-features`, coverage, mutation and fuzz run nightly on GitHub-hosted
runners (`.github/workflows/nightly.yml`; coverage of main: `coverage-main.yml`); self-hosted runners are banned by `workflow-lint`. Never `pull_request_target`.
macOS jobs run on a pull request only with the `ci:macos` label (add it before the run starts, or push after adding
it); nightly, release and manual runs always build them.
Pre-commit hook (fmt and clippy for the touched crates only, and `cargo fmt --all` when a staged `.rs` file belongs to
none of them; the whole workspace after a change to the root `Cargo.toml`/`Cargo.lock`, `rust-toolchain.toml`,
`deny.toml`, `clippy.toml`, `rustfmt.toml` or `.cargo/`; deny when a Cargo.toml changed; skips clippy/deny for docs-only commits or with `SKIP_CLIPPY=1`; `KRISHIV_HOOKS_FULL=1` for the workspace). Git config is
not versioned, so enable it once per fresh clone (repo-local, never `--global`): `git config core.hooksPath .githooks`.

`.claude/settings.json` permission rules use mid-pattern `*` globs (e.g. `Bash(git push * --force*)`).
After editing the rules, verify with a fresh session. The denies are a backstop; the hard
stops below apply regardless. Refspec pushes (`git push origin HEAD:p0/x`) are not covered by the narrow allow, so
they need user approval; pushes use `git push -u origin p<n>/<branch>`.

## Layout
- `crates/` — the workspace (layers below). `xtask/` — repo tooling. `.github/workflows/` — ci, nightly, nightly-bench.
- `deny.toml`, `budgets.json`, `renovate.json` — dependency and size gates. `budgets.json` is a reference record (and the fallback when main has no measurement); the authoritative baseline is the measurement CI makes every night on main (`main-measure.yml`, 23:00 UTC, on demand, or after a merge labelled `budget-approved` or `unsafe-reviewed`: `budgets-main`, `wheel-sizes-main` artifacts), picked by `.github/scripts/main-baseline.sh`. A PR's own `budgets.json` is never read by the gate.
- `bench/` (uv harness; baselines in `bench/baselines/`, see `bench/README.md`), `tests/` (`spark-golden/` vendored
  Spark goldens + Krishiv-authored goldens, `fixtures/spark-<ver>/` hash fixtures, `sqllogictest/`, `scripts/`,
  `cluster/`: containers with limits and faults, `python3 tests/cluster/selftest.py`),
  `python/` (maturin package), `ui/` (Svelte source; built assets are committed in `crates/krishiv-ui-assets`).
- `.claude/agents/` (implementer, spark-semantics, reviewer, perf-analyst), `.claude/skills/krishiv-*`,
  `.claude/settings.json` + `.claude/hooks/` (SessionStart/Stop), `.githooks/pre-commit`.

## Layering (ADR 0026; enforced by `cargo xtask layering`)
A crate depends only on crates in the same or a lower layer.
- L0 common
- L1 types, memory; SDKs udf-sdk, connector-sdk (L1: depend on L0–L1 only)
- L2 kernels, functions, io, aws
- L3 sql, plan, optimizer
- L4 exec, plan-codec, state, stream, sql-wasm
- L5 metadata, shuffle, scheduler, connectors-{kafka,kinesis,pulsar,nats,redis,iceberg,delta,cdc}
- L6 connect, flight-sql, mcp, server, python, ui-assets
- L7 krishiv (facade), krishiv-cli (binary `krishiv`), krishiv-cluster-operator (Kubernetes operator, own binary); test
  infrastructure krishiv-testkit (conformance harness) and krishiv-sim (deterministic simulation), both
  `publish = false` and never depended on by product crates
- no layer: krishiv-workspace-hack (generated by cargo-hakari), a dev-dependency of every crate, so `-p` test builds
  pick the features of the workspace build

New crate → add it to `xtask/layers.toml` and root `Cargo.toml`, add the `krishiv-workspace-hack` dev-dependency, and write its `CLAUDE.md`.

## Hard rules
- **No DataFusion, RocksDB or OpenSSL** (ADR 0002, 0019, 0028); full ban list in `deny.toml`. Arrow sub-crates at the
  workspace-pinned major; all deps in `[workspace.dependencies]`, `default-features = false` (skill `krishiv-dependency`).
- **Spark-observable behaviour matches Spark exactly**, keyed by Spark version 3.5/4.0/4.1/4.2 (ADR 0008, 0010).
  Ground truth comes from apache/spark source at tags + a real Spark run (spark-semantics agent), never memory.
  Divergence is explicit and opt-in per expression; no global allowIncompatible switch. Observable hashing is
  Murmur3 seed 42.
- **Flaky tests:** a test that fails and passes on a retry (nextest `FLAKY`) is a bug, not noise. The nightly run on main
  fails on one that is not in `tests/quarantine.toml` (the tests `.config/nextest.toml` retries on purpose are exempt;
  `cargo xtask quarantine --flaky LOG` prints the stanza to add:
  owner, issue, deadline within 3 days). Quarantine is a stop-gap; fix the test or the code, then remove the entry. Never
  loosen an assertion or raise a limit to hide a flake.
- **Cargo features are additive only**; behaviour flags are runtime config `krishiv.*` / `krishiv.experimental.*`
  (ADR 0027).
- **`unsafe` only** in krishiv-memory, krishiv-kernels, krishiv-alloc and FFI crates (krishiv-python, krishiv-sql-wasm, SDK bridges, the temporary
  krishiv-arrow-bridge), each block with `// SAFETY:`; everything else `#![forbid(unsafe_code)]` (ADR 0029).
- No `unwrap`/`expect`/`panic` in library code; `thiserror` errors with a Spark error class + SQLSTATE from
  the generated registry (`crates/krishiv-common/vendored/`, the union of Spark 4.2.1 and 4.3.0); no `anyhow` in libraries.
- On-disk formats carry a version; N reads N−1 (ADR 0026). Public surfaces change only via ADR.
- Identifiers are `krishiv` / `krishiv-*` (ADR 0030). Decisions change only through an ADR (skill `krishiv-adr`).
- Never commit secrets. Commit identity: a human author only (`gopal tathe` or `techysneha14`, noreply). **No AI
  attribution anywhere**: no AI `Co-Authored-By` trailers, `Claude-Session` lines or "Generated with" lines in commits or PR bodies, even
  when a session suggests one (`.github/scripts/check-ai-attribution.sh` fails the PR).

## Hard stops — always ask the user first
- Publishing to crates.io, PyPI, npm or any registry (skill `krishiv-release` is dry-run only).
- Pushing to `main` directly; force-pushing anything.
- Deleting data, volumes or containers the session did not create (never touch `bench-minio`).
- Touching other projects on this machine, or global `~/.claude` settings.
- Starting a new phase without the user's gate approval.

## Process (ADR 0031, `../krishiv-internal/plans/README.md`)
- One task = one git worktree (`.worktrees/<task>`) = one branch (`p<n>/<task>-<slug>`) = one small PR.
  Parallelism only along crate boundaries; never two agents in one crate; at most 2–3 implementers at once.
- Per task: spark-semantics goldens first (if Spark-observable) → implementer with TDD → reviewer (stage 1
  spec/ADR compliance, stage 2 quality/unsafe/concurrency) → fix → merge via PR and
  the merge queue, after review of the exact head.
- Skills: `krishiv-handoff`, `krishiv-spark-function`, `krishiv-operator`, `krishiv-adr`, `krishiv-dependency`,
  `krishiv-benchmark`, `krishiv-experiment`, `krishiv-release`; recipes `krishiv-add-type`, `krishiv-add-config`,
  `krishiv-add-error-class`, `krishiv-codec-feature`, `krishiv-golden-category`, `krishiv-bench-suite`;
  plus the superpowers workflow skills.
- Session end: tick the plan, update STATUS.md, push branch / draft PR, write a handoff. The Stop hook reminds you.

## Token efficiency
- **Briefs and reports are files.** Dispatch with a brief file path; subagents write full reports to a file and
  reply in < 15 lines (status, commits, verification, concerns, path). Never paste ADRs/spec into prompts — cite paths.
- **Model per role** (ADR 0031): Opus for planning, review, ADRs and hard subsystems (scheduler, arbitrator, hash
  tables, unsafe kernels, IVM, krishiv-state, checkpoints, exactly-once, distributed failure) or any task with open
  design questions; Sonnet for specified work ("make these tests pass"); Haiku for mechanical chores.
- **Batch same-shape work** (e.g. a family of functions) into one brief and one agent, not many tiny dispatches.
- **Review scaled to risk**: light for docs/mechanical/golden-backed bulk work, deep for unsafe, concurrency,
  formats and public API.
- **CI gates are the police**: fmt, clippy, deny, machete, hack, layering, budgets, tests, python-quality (ruff, ty). Run them instead of
  re-reading code to check rules; don't hand-verify what a gate already enforces.
- Read only what the task needs: the task entry, its ADRs, the crate CLAUDE.md files, then the code.
- **Test depth** (owner 2026-12-22, `../krishiv-internal/ops/rules/lanes.md`): run the changed crate's tests once per
  change; the pre-push hook (changed crates) and CI (workspace) do the rest; no benchmarks unless the task asks; extra runs (repeat, fuzz,
  soak, every Spark version) only for formats, migrations, commit/checkpoint protocols, `unsafe` and concurrency.
- **Think independently**: check another agent's or reviewer's claim in the code, CI log or cited source before acting
  on it. Assignments from the owner, coordinator or lead still stand.
