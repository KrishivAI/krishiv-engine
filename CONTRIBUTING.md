# Contributing to Krishiv

Thank you for your interest. Krishiv is a Rust-native, Spark-compatible batch, streaming and incremental
materialized-view engine. It is **pre-alpha** and under active construction, so expect churn. Please read the
[Code of Conduct](CODE_OF_CONDUCT.md) first; report security issues as described in [SECURITY.md](SECURITY.md).

## Quick start (target: green `cargo nextest run` in under 15 minutes)

```text
git clone https://github.com/KrishivAI/krishiv-engine && cd krishiv-engine
cargo xtask doctor           # checks toolchain, uv/Python, Docker, disk (and C++/libclang for `vortex`); names a fix for anything missing
cargo xtask setup --install  # installs git hooks, then runs the user-level fixes (rustup, cargo install, uv)
cargo nextest run --workspace --locked --no-tests=pass
```

Default builds need no C++ compiler. The Vortex format crate is behind its `vortex` feature, off by default; on Linux
a build with it (`--features krishiv-format-vortex/vortex`, or `--all-features`) also needs a C++17 compiler and libclang,
because Vortex's `vortex-io` depends on `custom-labels`, which compiles C++ and runs bindgen. On Debian or Ubuntu:
`sudo apt install g++ libclang-dev`; elsewhere set `LIBCLANG_PATH` to the directory that holds `libclang.so`. CI's
`vortex` job builds and tests that feature.

`cargo xtask setup` without `--install` only prints the fixes. xtask never runs `sudo`; commands that need it
(for example `sysctl kernel.perf_event_paranoid=1` for benchmark counters) are printed for you to run. Running
several worktrees: give each its own `CARGO_TARGET_DIR` on a large disk (doctor reminds you).
A [dev container](.devcontainer/devcontainer.json) provides the same setup for VS Code and Codespaces.
Measured on a 12-core Linux workstation (2026-10-17, tools already installed), a fresh clone with a cold target
directory reached a green `cargo nextest run` in 23 s; compiling the cargo tools from source with `setup --install`
adds a few minutes.

The baseline stack (Spark Connect 4.2 + MinIO, optionally Kafka) is `cargo xtask stack up|down|status [--kafka]`.
It addresses only the `krishiv-bench` compose project and `down` keeps its volumes.

## Build and test

The toolchain is pinned in `rust-toolchain.toml`.

```text
cargo build --workspace
cargo nextest run --workspace --locked --no-tests=pass
cargo xtask test-changed                                                # only the crates you changed and their dependents
cargo test --workspace --doc --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
taplo fmt --check; typos                                                # TOML format and spelling
```

Markdown is checked with markdownlint-cli2 (config in `.markdownlint-cli2.yaml`). `CLAUDE.md` lists the full set of
checks CI runs, including `cargo deny`, `cargo xtask layering` and the size budgets.

## License policy

Rust crates may use only the licenses in `deny.toml` (`[licenses] allow`, enforced by `cargo deny check`). The
dependency-review check (`security.yml`) applies the same list plus `CC0-1.0`, which it needs for Python dependencies:
numpy's compound license (BSD-3-Clause AND 0BSD AND MIT AND Zlib AND CC0-1.0) is permissive, but CC0-1.0 carries no
patent grant, so it is kept out of the Rust allow list to keep such code out of the engine binary. A policy test in
`xtask/tests/policy.rs` fails if the two lists differ in anything but `CC0-1.0`. GitHub Actions used only in CI
(for example the LGPL-3.0 `Swatinem/rust-cache`) are excepted by name in `security.yml`: they run on the build runner and
are never distributed or linked, and the same test requires each such exception to be a real workflow dependency.

## Coverage

Pull requests must cover at least 90% of the executable lines they add (`diff-coverage` is a required
check); performance regressions fail the required CodSpeed check. Locally:

```text
cargo xtask coverage --all-features --html   # cargo-llvm-cov line+branch (branch needs `rustup toolchain install nightly -c llvm-tools-preview`)
cargo xtask coverage-summary                 # per-crate line/branch %
cargo xtask diff-coverage --base origin/main --fail-under 90 # the merge gate, on your branch
```

Pull requests get a diff-coverage report in the job summary; the daily run of main (`coverage-main.yml`) publishes
the full HTML and JSON report as an artifact. Both upload to [Codecov](https://about.codecov.io/), which is informational only and never blocks a merge.

## Changelog

Each pull request adds a fragment, `changelog.d/<pr>.<type>.md`, written for a user: what they can now do, in one or
two lines, with no internal function names, internal plans or competitor names. CI (`cargo xtask changelog check`)
requires a fragment, or the `no-changelog` label for a CI-only or docs-only change. Release assembles the
fragments into `CHANGELOG.md` (`changelog.d/README.md` lists the types).

## Dependency features and debug info

- After you add, remove or upgrade a dependency, or change its features, run `cargo hakari generate` (once:
  `cargo install cargo-hakari --locked`) and commit the result. It rewrites `crates/krishiv-workspace-hack`, a
  dev-dependency that gives `cargo nextest run -p <crate>` the third-party features of the workspace build, so the two
  share compiled packages. The `layering` job fails when the file is stale. No shipped binary or wheel depends on it.
- Dev and test builds keep line tables only: backtraces and panics name file and line, but a debugger shows no
  variables. To inspect variables, build with `CARGO_PROFILE_DEV_DEBUG=2`.
- Dev and test builds compile the dependencies at `opt-level = 1` and the workspace's crates unoptimized: tests run
  faster, and the first build in an empty target folder takes longer.

## Fuzzing and mutation testing

Nightly CI fuzzes every target of `fuzz/` for an hour and the kernels differential fuzzer for ten minutes; a weekly
run gives each 4.5 hours (`fuzz.yml`, `fuzz-weekly.yml`). The corpus lives only in the CI cache, never in the
repository. A failing run replays its inputs through `tests/scripts/fuzz_triage.py`, which shrinks each reproducer
into `fuzz/regressions/<target>/` and uploads it as the `fuzz-regression-<target>` artifact. To close a finding:

```text
gh run download <run> -n fuzz-regression-<target> -D /tmp/fz    # or reproduce locally with cargo fuzz
mkdir -p fuzz/regressions
cp -r /tmp/fz/regressions/<target> fuzz/regressions/            # commit these with the fix
python3 tests/scripts/fuzz_triage.py replay <target>            # every run replays this directory first
```

`cargo-mutants` runs nightly (`mutants.yml`, one seventh of the mutants per night, the full set weekly) on the kernels, the hash functions, the SQL parser and the spill-file
format. The score is `caught / (caught + missed + timeout)` per area, reported in the run summary and the
`mutation-score` artifact; the floors are in `tests/mutation-floors.json`. To try it on one file:
`cargo mutants --package krishiv-kernels --file crates/krishiv-kernels/src/hash/murmur3.rs --test-tool nextest`.

## Precheck before you push

`cargo xtask precheck` runs what the required PR checks run, scoped to what your branch changed against the base, and
prints one table of pass, fail or skipped (with the reason) per check. It exits non-zero on any failure, so a PR
should pass CI on its first run.

```text
cargo xtask precheck [--base origin/main] [--fast] [--full] [--allow-stale] [--coverage-dependents] [--memory-cap 12G]
```

The default is the full gate. `--fast` is the quick loop (no coverage, budgets or Python wheel tests).

- `base-fresh`: fails when your branch lacks the newest commits of the base. CI tests the merge of the PR with
  `main`, so a stale branch can pass locally and fail there (registry coverage, `ty`, Python tests). Merge the base
  and re-run; `--allow-stale` skips the check.
- Rust checks run on the touched crates (tests also on their dependents); a change to `Cargo.toml`, `Cargo.lock`, the
  toolchain or lint config runs the whole workspace.
- `diff-coverage` runs `cargo llvm-cov nextest` on the touched crates only, in a dedicated target directory
  (`$CARGO_TARGET_DIR-precheck-cov`, or `target/precheck-cov`) that precheck deletes afterwards, then applies CI's
  90% gate to the changed lines. Tests in dependent crates also cover lines in CI: if only those cover your lines, add
  `--coverage-dependents` (slower), or better, a test in the crate itself.
- `policy` runs everything CI's policy job runs: SPDX, source guard, registry coverage, large files, DCO, the
  AI-attribution ban (your commits; the PR title and body are checked in CI), plus `workflow-lint`.
- Python: `python-quality` (ruff check, ruff format, ty) and `python-tests` (bench) run when their directories change;
  `python-wheel-tests` builds the extension with `maturin develop` into a throwaway venv and runs `python/tests` when
  `python/` changed or `krishiv-python` depends on a touched crate (needs `uv` and network).
- `codeql-proxy` is a cheap stand-in for the one CodeQL query that has failed PRs (`rust/cleartext-logging`: a
  variable named `secret`, `password`, ... in a log, print, panic or assert message, also across lines and in untracked files). **CodeQL itself stays CI-only.**
- `--memory-cap SIZE` puts the heavy steps (clippy, doc, tests, coverage, budgets, wheel tests) under a `systemd-run`
  memory cap. Putting the whole command under `systemd-run --user --scope -p MemoryMax=...` works too.
- Budgets run only when a manifest changed, or with `--full`.
- A tool that is not installed (`cargo-nextest`, `cargo-llvm-cov`, `zizmor`, `typos`, `taplo`, `uv`, ...) is reported as
  `not installed`, never skipped silently. Full logs are in `target/precheck/<check>.log`.
- Checks CI runs elsewhere (`hack`, `msrv`, the wheel matrix, `wheel-sizes`, `dependency-review`, CodeQL, CodSpeed,
  OSV) are not run locally.

The mapping from each required CI check to a precheck step is in `xtask/src/precheck.rs`; a policy test in
`xtask/tests/precheck.rs` fails when a required check has no mapping. When branch protection gains a required check,
add it to `REQUIRED_CI_CHECKS` and map it.

## Generated files

`cargo xtask regen` rewrites every committed file that a generator in this repository owns: the reference pages
(configuration, metrics, errors, SQL, Python, Rust, I/O, Connect, packaging), the parity and compatibility pages, and
`public-api.txt` for the crates your branch changed. Run it after a merge with `main` that conflicts in one of them,
and never merge such a file by hand.

```text
cargo xtask regen                    # rewrite them all
cargo xtask regen --check            # change nothing; fail on the files that differ, and name the command that fixes each
cargo xtask regen --only config      # one generator (repeatable); --skip NAME leaves one out
cargo xtask regen --list             # the generators and the files each one writes
```

`rust` and `public-api` need the pinned nightly toolchain, `rustdoc-md` and `cargo-public-api`; the error message names
the install command. CI runs the check on a pull request (`docs-site.yml`, and `docs-rust` in `ci.yml` for those two)
and every night.

## Profiling a query

`cargo xtask profile` builds the release CLI with line tables, records the query profile as JSON, and samples
a second run for a flamegraph:

```text
cargo xtask profile <QUERY | -f FILE> [--table NAME=PATH]... [--conf KEY=VALUE]... [--tool auto|perf|samply] [--out DIR] [--no-flamegraph]
```

`<QUERY>` is SQL text, or a file with `-f`. `--table` registers a Parquet file or directory as a temp view
(repeatable); `--conf` sets a session entry (repeatable). Pass a single statement: the CLI prints one JSON
line per statement and the summary reads one document. The out directory defaults to
`target/xtask-profile/<UTC milliseconds>` and is never overwritten; pass `--out DIR` to choose it.

The sampler is chosen by `--tool` (`auto` by default): `perf` runs
`perf record -F 999 -g --call-graph dwarf` and pipes `perf script` through `inferno-collapse-perf` and
`inferno-flamegraph`; `samply` runs `samply record --save-only`. `auto` prefers `perf` when `perf` and both
inferno binaries are on `PATH`, and otherwise uses `samply` when it is installed (when neither combination
is available the command reports the profile JSON as done and then fails with the install hints). Install
what is missing with the
distribution's `linux-tools` package (for `perf`), `cargo install inferno` (for the two inferno binaries) or
`cargo install samply`. When no sampler is installed the command reports the profile JSON as done and then
fails with the install hints.

Output files are `<out>/profile.json` (the query profile, one JSON line, as printed by
`krishiv sql --explain-analyze --json`) and, with `samply`, `<out>/profile.json.gz` in samply's own format
alongside it; with `perf`, `<out>/perf.data` with `<out>/flamegraph.svg`. `--no-flamegraph` skips the
sampling run. The sampling run re-runs the same `krishiv sql --explain-analyze --json` command, so the
flamegraph profiles the instrumented query (profiling overhead included), not a plain run; that is
intended, keeping one command line for both artifacts.
The command ends with a summary: the output paths, the query wall time and the three slowest operators by
compute time.

The profile JSON (`format` `krishiv.query-profile`, version 1) holds the query wall time, per-pipeline driver
counts and the per-operator counters (rows in and out, compute time, blocked time, spills, peak memory);
the schema is `docs/reference/query-profile-v1.schema.json`. The SVG shows where the sampled run spent time;
wide boxes are the functions to look at first.

`perf record` needs the kernel to allow unprivileged profiling. When it refuses, the command prints the
`perf_event_paranoid` note: a privileged user lowers the setting (for example
`sysctl kernel.perf_event_paranoid=1`). xtask never changes the setting and never runs `sudo`.

## Python quality

All Python (`python/`, `bench/`, `tests/scripts/`) is checked with the Astral toolchain: ruff (lint and format) and
ty (types). Versions are pinned in each `uv.lock`; configuration lives in each `pyproject.toml`. The required CI job
`python-quality` runs, per directory:

```text
uv run --frozen ruff check
uv run --frozen ruff format --check
uv run --frozen ty check
```

Any `ignore` or `noqa` needs a reason comment. Python line coverage (`pytest --cov=krishiv`, Codecov flag `python`)
is reported from the `wheels` job; a nightly job also reports the Rust code reached through the Python API (flag
`rust-from-python`). Both are informational. On a pull request labelled `run-full-ci` that changes
`python/krishiv`, the `wheels` job also gates the added lines at 90%.

## Python versions

Krishiv supports CPython 3.11 and newer (`requires-python = ">=3.11"`). The default wheel is a single abi3 wheel
(`abi3-py311`) that runs on every CPython from 3.11 on; the free-threaded build (`cp314t`) cannot use abi3 and is
built separately. When a new CPython is released it is added to the CI matrix; support for the oldest one is dropped
no earlier than its end of life. See [python/README.md](python/README.md).

CI runs only on GitHub-hosted runners; self-hosted runners are not used (`cargo xtask workflow-lint` enforces this).

## Developer Certificate of Origin

Contributions are accepted under the Apache-2.0 license and the Developer Certificate of Origin (DCO). Every
commit must carry a sign-off:

```text
git commit -s
```

CI fails on commits without a `Signed-off-by` line (`cargo xtask dco`).

## Pull requests

- There is no PR size cap and no size label. Group related work into one PR with one commit per task.
- Use [Conventional Commits](https://www.conventionalcommits.org/) for commit messages (`feat:`, `fix:`, `chore:`).
- Fill in the [pull request template](.github/pull_request_template.md), including the tests you ran.
- Source files start with an `SPDX-License-Identifier: Apache-2.0` header (`cargo xtask spdx`).
- Lint exceptions use `#[expect(lint, reason = "...")]`, never a bare `#[allow]`.
- Every `unsafe` block needs a `// SAFETY:` comment. Write tests first; update docs in the same PR.
- Distributed execution readiness: every execution change must also work when the plan runs on several
  worker processes. Physical plans stay serializable data (no service handles, locks, atomics or closures in
  plan nodes; resources are resolved when a worker instantiates the plan); operator state is partition-local
  and combined by explicit merges, never shared in-process state; partitioning uses a named, stable hash,
  never a per-process seed; a task's output does not depend on its attempt number. Reviewers ask: does this
  assume one process?

## CI tiers

CI runs in four tiers, so a pull request gets its answer in about 25 minutes:

- **Pull request:** the fast gates (format, clippy, lint, deny, machete, layering, protos, policy, docs, Python
  quality, which also lints the workflow helpers in `.github/scripts/`) and the tests of the crates you changed plus
  every crate that depends on them (`cargo xtask coverage-scope --tests`), with diff coverage of the added lines. A
  change that can affect every crate (the root `Cargo.toml` or `Cargo.lock`, toolchain or lint configuration,
  `.cargo/`, protos, `.config/`, shared test data, `ci.yml`, the actions under `.github/actions/` and the test-stage
  helpers `.github/scripts/stage-args.py` and `shard-filter.py`, any file under `bench/queries/`) runs the whole workspace, beside a crate's
  own change too, and a change under `bench/src/` runs the `krishiv-cli` tests (`check_compat` reads the harness);
  other `bench/` paths run no Rust job. The Miri jobs run on a change under `crates/krishiv-kernels/`,
  `crates/krishiv-python/` or `crates/krishiv-arrow-bridge/`, or to `crates/krishiv-common/src/cpu.rs` or
  `rust-toolchain.toml` (the AVX2 UTF-8 job: `crates/krishiv-kernels/` or the toolchain file); the fuzz build needs
  such a change too, and `miri-bridges` also runs on one under
  `crates/krishiv-sql-wasm/`. No other crate has a Miri job, so a pull request elsewhere gets no Miri run even if it changes
  `unsafe` code. No wheel is built on a pull request (except for Python diff coverage, below), and the dbt, Prefect and Iceberg interop suites and the release
  dry run do not run there; a pull request labelled `perf` runs CodSpeed on the benchmarked paths. The UI job runs only for `ui/` and
  the committed UI assets, the proto checks only for the protos, their generators and the crates holding the
  generated code, the npm package's job only for `js/` or a Rust change that reaches `crates/krishiv-node`, and the
  WebAssembly parser's job (`sql-wasm`) only for a Rust change that reaches `crates/krishiv-sql-wasm`.
  The feature-gated test runs and doctests (`test-extra`) run in the merge queue, not on the pull request: there the
  required `test` check covers the shards only. Diff coverage and the build-time and size budgets run only on a pull
  request labelled `run-full-ci` (add the label and re-run CI); otherwise `diff-coverage` and `budgets` pass at once,
  and they are skipped in the merge queue. With that label, a pull request that changes `python/krishiv` also builds
  the abi3 wheel and gates Python diff coverage. Wheel sizes are measured on `main` every night. The image (`docker.yml`),
  the binaries (`binaries.yml`) and the npm packages (`publish-js.yml`) are built on a pull request only when their own
  paths change.
- **Merge queue:** the whole workspace test suite with `test-extra` (which also tests the CLI with the release
  features of `binaries.yml`), the two main wheels (abi3 and free-threaded 3.14t)
  when the wheels can change, the dbt, Prefect and Iceberg interop suites when their paths change, clippy, docs and
  layering, so `main` stays green; `deny` only when the group changes a lock file or `deny.toml`. A failing gate takes
  the pull request out of the queue.
- **Each push to `main`:** CodeQL for every language (`codeql.yml`), CodSpeed, full coverage (`coverage-main.yml`:
  one push run at a time and only the newest push waits, so commits in between get none),
  the full wheel matrix, the binaries, the image, the npm packages and the publish dry run (`main-push.yml`).
- **Nightly and release branches:** each feature checked on its own (`hack`, `cargo hack check --each-feature`),
  MSRV, all Miri jobs, fuzz builds, every wheel target, `--all-features`, the golden profiles, the PySpark suites,
  compatibility runs, the binaries, the image, the npm packages and the release dry run; the Security and OSV scans
  run daily. A failed nightly opens an issue and is fixed first the next morning, in one `ci/nightly-fixes-<date>` pull
  request, and a release needs a green nightly on its branch.

**Development branches (`dev/*`).** A pull request into one runs the same pull-request tier, and CodSpeed without the
label; a push to the branch runs CodSpeed too, as the baseline of those pull requests. The branch has no merge queue,
so `dev-branch-daily.yml` runs on it daily: `ci.yml` in full (as a manual run), the dbt, Prefect and Iceberg interop
suites and the all-features tests and doctests. The next day's run of that workflow fails when the last full `ci.yml`
run or all-features run of a branch did not succeed.

The test shards are dealt by time: `.github/test-timings.tsv` lists the tests of 10 s and more with their past
durations, `.github/scripts/shard-filter.py` shares them out, and nextest's hash partition splits the rest. A stale
list only makes the shards less even; refresh it from a run's `test-shard` logs
(`shard-filter.py timings LOG... > .github/test-timings.tsv`).

The light jobs of `ci.yml` (`text-lint`, `fmt`, `machete`, `layering`, `deny` and the result jobs `test`, `hack`,
`wheels-ok` and `gates-ready`) run on a Celesto CI runner on pull requests from a branch of this repository and in the
merge queue (a trial). Pull requests from a fork, nightly and release runs keep GitHub-hosted runners. To switch these
jobs back, for example when the Celesto credit is used up, set the repository variable `KRISHIV_CELESTO` to `off`
(Settings > Secrets and variables > Actions > Variables) and re-run CI; there is no automatic fallback, so without
credit these jobs, several of them required, stay queued. Delete the variable to use Celesto again.

Full coverage with the Codecov upload runs on `main` only (`coverage-main.yml`: pushes, daily, or a manual
dispatch); release branches do not get it.

## Design records

Design documents (ADRs and the specification) are maintained in a private repository for now and are referenced by
number, for example "ADR 0034". If you need context for a referenced record, ask in the issue or PR and a
maintainer will summarize it.

## Spark compatibility wording

Say "Spark-compatible" to describe behavior. Apache Spark is a trademark of the Apache Software Foundation (ASF);
Krishiv is an independent project and is not affiliated with or endorsed by the ASF. Spark-observable
expectations must come from executing Spark, never from transcription.
