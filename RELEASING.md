# Releasing

**Publishing is a hard stop (ADR 0031).** No agent, script or CI job may
publish anything: no `cargo publish` (other than `--dry-run`), `maturin publish`,
`uv publish`, `twine upload`, `pnpm publish`, no `release-plz release` (not even
`--dry-run`, without the user's explicit approval), no tags or GitHub releases.
Only the maintainer (gopal) decides to publish, explicitly, and only after the
steps below.

## What happens on merge or on a tag: nothing

- No workflow publishes on push, merge, tag or schedule. The only workflow that
  can upload a package is `publish-testpypi.yml`, and it runs on
  `workflow_dispatch` alone (see "TestPyPI" below).
- Every crate has `publish = false`, so even a hand-typed `cargo publish`
  refuses.
- `release-plz.toml` disables release, publish, git release and git tags for
  the whole workspace, and no workflow runs release-plz.
- The unit test `release_publishing_is_manual_and_gated` in
  `xtask/tests/policy.rs` fails CI if any of that changes: a publish trigger
  other than `workflow_dispatch`, a publish step outside the TestPyPI
  workflow, a missing `environment:` gate, a switch turned on in
  `release-plz.toml`, or a crate without `publish = false`.

Enabling a release is therefore always a reviewed change that edits those
guards, made by the maintainer.

## Current state: `0.3.0`

- The version is `[workspace.package] version = "0.3.0"` in `Cargo.toml`,
  inherited by every crate. Python gets the same version from
  maturin.
- `CHANGELOG.md` holds the notes. Later entries come from
  `release-plz update` (Conventional Commits; edits a local checkout only) and
  are edited by hand.
- The first release has not been published anywhere.
- One crate has its own version: the experimental `krishiv-connector-sdk` (`0.0.x`, no semver promise). The release
  workflow reads each crate's version from `cargo metadata`. A change under `crates/krishiv-connector-sdk/src` raises
  its version and the `=` pins in `krishiv-exec`, `krishiv-session` and the other dependents (`release-check` fails on
  a pin that names another version), or the next release builds them against the old crates.io copy.

## Dry runs (safe, run in CI)

- **`cargo publish --dry-run` for `krishiv`**: the `publish-dry-run` job of
  `ci.yml` runs `.github/scripts/publish-dry-run.sh`. Because the repository
  forbids publishing, the script works on a scratch copy of the tracked files
  in which the `krishiv` dependency closure has `publish = false` dropped and
  versions added to its path dependencies (the same edit that enabling a real
  release needs), then packages every crate, builds each from its packaged
  files and stops before any upload. The repository is not modified.
  `--package-only` runs `cargo package` instead, for machines whose policy
  refuses the word `publish`.
- **Wheels**: `wheels.yml` builds and tests every wheel in a clean venv.
- **Quickstart**: the `wheels` job of `ci.yml` runs
  `.github/scripts/quickstart-test.sh`, which executes every block of the
  README's Quickstart from a clean venv against the freshly built wheel. A
  change to the README example that does not run fails CI.

## Lost runners

If every failed job of a `Release artifacts` or `Nightly (heavy)` run lost its runner or hit a GitHub service error,
`rerun-lost-runners.yml` re-runs those jobs once. A test, build or timeout failure is never re-run, and neither is a
second attempt.

## TestPyPI (manual, owner's go required)

`publish-testpypi.yml` runs every job of `ci.yml` on the ref being published (a `ci` job calls the reusable
workflow, as `nightly.yml` does; the wheel matrix is part of it) and uploads those wheels to TestPyPI once that run
is green. `publish-pypi.yml` and `publish-crates.yml` have the same `ci` job: a publish never relies on an earlier
scheduled nightly, so dispatch on the exact tag (or, for the other two, `main` commit) and expect the full CI time before the approval
prompt. The `ci` job holds `id-token: write` (ci.yml's jobs declare it), so the trusted publishers on pypi.org
(`krishiv`, `krishiv-compat`) and test.pypi.org must name the `pypi` / `testpypi` environment: the environment is
what keeps a build step from minting an upload token. The upload is gated twice:

1. It runs only when dispatched by hand, on a release-candidate tag (`vX.Y.Z-rcN` or `-rc.N`). Any other ref fails
   in its first job. The candidate's wheels are versioned `X.Y.ZrcN` (`.github/scripts/rc-version.sh`; the crates, and
   so `krishiv.__version__`, stay `X.Y.Z`): TestPyPI never accepts a file name twice, and the final version is only
   ever uploaded by `publish-pypi.yml`. Never run "Publish to PyPI" on a candidate tag: it would upload `X.Y.ZrcN` to PyPI.
2. Its upload job targets the `testpypi` GitHub environment. The maintainer
   creates that environment with **required reviewers** (Settings, Environments),
   restricts its deployment branches/tags to `main` and `v*`, and registers
   the workflow as a **trusted publisher** on test.pypi.org (project `krishiv`
   and, for the older-CPU wheel, `krishiv-compat`; workflow
   `publish-testpypi.yml`, environment `testpypi`). Until the environment
   exists with reviewers, nobody can approve the run, and no token exists in
   the repository: upload uses OIDC trusted publishing.

To publish after the owner's go: confirm `CHANGELOG.md` and the version, then
Actions, "Publish to TestPyPI", "Run workflow" on the candidate tag, and
approve the `testpypi` deployment. Verify the install from TestPyPI in a clean
venv: `pip install --index-url https://test.pypi.org/simple/ --extra-index-url
https://pypi.org/simple/ "krishiv[pyarrow]==0.2.1rc1"`.

## Release artifacts (manual, publishes nothing)

`release.yml` (dispatch on `main` or a `v*` tag) builds the wheels, the Linux and macOS arm64 CLI binaries,
`SHA256SUMS`, a CycloneDX SBOM and build-provenance attestations from one commit, and keeps them as the
`release-bundle` workflow artifact. It has no publish step, tag or GitHub Release; the gated publish jobs are a
later change by the maintainer.

## Release channels for 0.2.0 (owner decision 2026-11-07)

0.2.0 goes to three channels. Docker and Helm are **not** part of it; they move to P3 with the server and Spark
Connect work. Every channel stays a hard stop: tag and publish only on the owner's explicit go.

| Channel | What ships | Dry run today |
|---|---|---|
| PyPI `krishiv` | abi3 (cp311+) and free-threaded cp314t wheels: manylinux x86_64/aarch64, musllinux, macOS arm64 | `wheels.yml` builds and tests every wheel; `publish-testpypi.yml` (manual) uploads them to TestPyPI |
| crates.io `krishiv` | the facade plus the internal crates at the same version (ADR 0026) | `publish-dry-run` job of `ci.yml` (`.github/scripts/publish-dry-run.sh`) |
| GitHub Release `v0.2.0` | changelog, quickstart, `krishiv` CLI binaries for Linux x86_64, Linux aarch64 and macOS arm64, SBOM, checksums, build attestations | `binaries.yml` builds and smoke-tests the three binaries (and the `krishiv-compat` x86-64 baseline); `release.yml` (manual, inert) bundles wheels, binaries, `SHA256SUMS` and CycloneDX SBOMs and attests every file; the GitHub Release upload itself is **not wired yet** |

Not wired yet (each is a reviewed change by the maintainer, because it edits the guards in
`release_publishing_is_manual_and_gated`):

- dropping `publish = false` and adding versions to the path dependencies of the crates that ship (what
  `publish-dry-run.sh` simulates), and the PyPI and crates.io credentials (a PyPI trusted publisher over OIDC and a
  scoped crates.io token) behind `environment:` gates with required reviewers;
- drafting the GitHub Release and uploading the `release.yml` bundle to it (signing included). The workflow's
  dry-run mode must stop before any upload or tag.

Owner actions before the gate are listed in `ops/needs-owner.md` ("Release 0.2.0 channels and pre-publish setup"):
crates.io keywords and description (drop `datafusion`), the PyPI classifier, the credentials, and the go/no-go.

## Docker image (manual, owner's go required)

`publish-docker.yml` pushes `ghcr.io/krishivai/krishiv:<version>`, `:<major.minor>` and `:latest` (a pre-release tag
pushes only `:<version>`) as one linux/amd64 + linux/arm64 manifest built from `docker/Dockerfile`, with a BuildKit SBOM,
max-mode provenance and a GitHub build-provenance attestation. Dispatch it from the `v*` tag (Actions tab, "Run workflow",
choose the tag) after the tag exists; it refuses any other ref, runs `ci.yml` on the tag first and waits for the `ghcr`
environment's approval (create the environment with required reviewers and `v*` tags only before the first run). After the
first push, make the package public in its settings on GitHub. Verify:
`gh attestation verify oci://ghcr.io/krishivai/krishiv:<version> --repo KrishivAI/krishiv-engine`.

## Kubernetes operator (manual, owner's go required)

`publish-operator.yml` pushes the operator's image `ghcr.io/krishivai/krishiv-cluster-operator` (same tags, platforms, SBOM
and provenance as the server's image) and then the charts `krishiv-crds` and `krishiv-cluster-operator` to
`oci://ghcr.io/krishivai/charts`, all at the tag's version. The version in each `Chart.yaml` stays `0.1.0-dev`; the
workflow sets the released one, and the chart's default `image.tag` follows it. Dispatch it from the `v*` tag after
`publish-docker.yml`, because the clusters the operator makes run the server's image. The gates are the same: `ci.yml` on
the tag, then the `ghcr` environment's approval. After the first push, make the three packages public. Verify with
`gh attestation verify oci://ghcr.io/krishivai/krishiv-cluster-operator:<version> --repo KrishivAI/krishiv-engine`, and
the same for `oci://ghcr.io/krishivai/charts/<chart>:<version>`.

## CLI binaries on the GitHub Release (manual, owner's go required)

0.2.0's release had no assets. After the tag exists and the owner has created the GitHub Release for it, dispatch
`publish-release-assets.yml` from the `v*` tag (it refuses any other ref, runs `ci.yml` on the tag, then builds the binaries
through `binaries.yml`, waits for the `release` environment's approval: create it with required reviewers and `v*` tags
only). It attaches `krishiv-linux-x86_64`, `krishiv-compat-linux-x86_64`, `krishiv-linux-aarch64`, `krishiv-macos-arm64`
(plus `krishiv-macos-x86_64` and `krishiv-windows-x86_64.exe` when their jobs passed), one `.sha256` per binary,
`SHA256SUMS`, the CycloneDX SBOMs and the two installers `install.sh` and `install.ps1` (krishiv.ai/install.sh redirects to
`releases/latest/download/install.sh`; `install-release.yml` runs the uploaded copy), and checks the build-provenance attestation of every file before uploading
(`gh attestation verify <file> --repo KrishivAI/krishiv-engine`, with the signer `scripts/install.sh` demands: its `SIGNER_ID` regex, or the older `SIGNER` workflow, read from the installer itself). musl CLI binaries are not built yet.

**Rehearsal (T-3, checklist step 3c):** `gh workflow run publish-release-assets.yml --ref vX.Y.Z-rcN -f rehearsal=true`. It builds, attests and verifies as above, then uploads to a *draft* release (created if missing; refused when the release is already public) and skips the public install test. Afterwards delete the draft: `gh release delete vX.Y.Z-rcN --yes` (never `--cleanup-tag`). A real dispatch refuses a draft release and names that command. Extra assets on the release (attached by hand, or by an earlier run) are listed as a warning; a missing one fails the job.

## Release integrity

- **Provenance:** every file in the `release-bundle` artifact (wheels, binaries, SBOMs) has a GitHub build-provenance
  attestation, and `release.yml` verifies each one with `gh attestation verify` before it keeps the bundle. Anyone can
  check a downloaded file: `gh attestation verify <file> --repo KrishivAI/krishiv-engine`.
- **SBOMs:** one CycloneDX file per shipped package (facade, CLI, Python extension) sits in the bundle; attach them to
  the GitHub Release with the binaries and `SHA256SUMS`.
- **Third-party notices:** every artifact that links third-party crates carries their license and notice texts,
  written by `.github/scripts/third_party_notices.py` from `cargo metadata` for the artifact's package, features and
  targets: each wheel holds `krishiv/THIRD-PARTY-NOTICES.txt` (the `notices` job in `wheels.yml`), each CLI binary
  ships beside `<binary>.THIRD-PARTY-NOTICES.txt` (`binaries.yml`), each npm engine package
  `@krishivai/engine-<platform>` holds `THIRD-PARTY-NOTICES.txt` beside `krishiv.node` (`node-addon-build.sh`; the pack
  script refuses a package without it), and the image has
  `/usr/share/doc/krishiv/{LICENSE,NOTICE,THIRD-PARTY-NOTICES.txt}`. A project that publishes its crates without a
  license file gets its own license file vendored in `.github/notices/` (napi-rs). The bundle step of `release.yml` fails without
  them, and `cargo xtask release-check` checks that each workflow writes them. Attach the binaries' notices to the
  GitHub Release with the binaries.
- **PyPI:** trusted publishing over OIDC, no token (`publish-pypi.yml`, `publish-testpypi.yml`).
- **crates.io:** trusted publishing from 0.4 (owner decision 2026-12-14): `publish-crates.yml` trades its OIDC token for a
  30-minute crates.io token (`rust-lang/crates-io-auth-action`); the owner registers the workflow and the `crates-io`
  environment as trusted publisher on every crate first. The `crates-io` secret `CARGO_REGISTRY_TOKEN` stays only as the
  fallback for a new crate's first publish and is deleted after 0.4 publishes this way. After a new crate's first upload, the owner registers the workflow and the `crates-io` environment as its trusted publisher before the next release; until then the next run's OIDC token is refused for that crate and the job stops. A run that outlasts the token
  stops; dispatch it again and it resumes.
- **Signed tags:** the owner creates the release tag signed, `git tag -s v0.2.0 -m "krishiv 0.2.0"`, and checks it with
  `git verify-tag v0.2.0` before pushing it. Agents never tag.

## The 0.2.1 release, step by step (owner only)

Each step is a hard stop for agents; the maintainer runs it and approves its environment.

1. **Merge** the release PR on a green main, after the P2b gate is approved. Then tag `v0.2.1` on that commit and push the tag.
2. **TestPyPI:** in Actions, run "Publish to TestPyPI" on a candidate tag of the same commit (`v0.2.1-rc1`). Approve the `testpypi` environment, then install from TestPyPI in a clean virtualenv: `pip install -i https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple/ krishiv==0.2.1rc1` (dependencies such as pyarrow come from PyPI) (and `krishiv-compat`), and run the quickstart.
3. **PyPI:** run "Publish to PyPI" (`publish-pypi.yml`) on the tag and approve the `pypi` environment. Check <https://pypi.org/p/krishiv> and `pip install krishiv==0.2.1`.
4. **crates.io:** run "Publish to crates.io" (`publish-crates.yml`) on the tag and approve the `crates-io` environment. It publishes the 25 crates of `.github/scripts/publish-crates.txt` in that order. A crate already at 0.2.1 is skipped, so a failed run can be dispatched again. Check `cargo add krishiv@0.2.1` in a scratch project.
5. **Yank the old 0.1 releases** once 0.2.1 is verified: PyPI `krishiv` 0.1.0; crates.io `krishiv` 0.1.0-nightly.202607030148 and `krishiv-common` 0.1.0 (`cargo yank --version <v> <crate>`). See below.
6. **GitHub Release** for `v0.2.1`, with the CHANGELOG 0.2.1 section as its notes.

## Publish tag (a `.github`-only fix after tagging)

A release commit sometimes needs a fix under `.github/` only (a workflow, a script) after it is tagged. **Never move
or delete the release tag** (`v0.2.0`): a published tag is permanent.

1. Make one commit that changes only files under `.github/`, on the release commit (not on `main`). The script accepts any parent that the green run covers, and counts the old
   name of a renamed file as a path outside `.github/`.
2. Tag it `vX.Y.Z-publishN` (for 0.2.0: `v0.2.0-publish`, `-publish2`, `-publish3`) and push the tag.
3. Dispatch the publish workflows (`publish-pypi.yml`, `publish-crates.yml`) on that tag. `.github/scripts/require-green-nightly.sh` (called by `release.yml` and `binaries.yml`, the
   artifact workflows; `publish-crates.yml` runs `ci.yml` on the ref instead and does not call it) decides in this order
   (only the `ci /` jobs of a Nightly (heavy) run count):
   1. The newest completed run on exactly the commit, scheduled or dispatched (a release branch has no schedule). A red
      run blocks only while it is the newest completed run on the commit (a later green run on the same commit
      accepts it); a green run of other commits never outvotes it.
   2. Parent coverage, only for a publish tag: the tag commit is exactly one commit that changes only `.github` files
      (at most 299 files; a second commit, a commit touching other paths, or a longer file list gets no parent
      coverage). Then the newest completed run on its parent decides the same way.
   3. Without a run on either: a green scheduled run on main at or after the commit, or, for a publish tag, at or after
      its parent. A run dispatched by hand never counts unless it ran on exactly the commit (or the parent of a
      publish tag).

Two things learned from 0.2.0:

- **crates.io rate-limits new crate names** (HTTP 429, "try again after <date>"). `publish-crates.yml` waits until
  the stated time and retries each crate (up to 40 attempts, a 330-minute job limit); a crate already published is
  skipped, so a failed run can also be dispatched again.
- **0.2.0's bare `pip install krishiv` had no pyarrow**, and `collect()` needs it. From 0.2.1 pyarrow is a
  required dependency; `krishiv[pyarrow]` stays as an alias.

## Yanking a bad release (owner only)

Every step is a hard stop for agents; the maintainer runs them. Yanking hides a version from new resolves and
deletes nothing, so exact pins keep working.

1. **PyPI**: project `krishiv` (and `krishiv-compat`), Manage, Releases, the version, Options, Yank, with a reason.
   There is no token in the repository, so the web UI is the way.
2. **crates.io**: `cargo yank --version 0.2.0 <crate>` for every published crate (the facade and the internal
   crates at that version, ADR 0026). `cargo yank --undo` reverses it.
3. **GitHub Release**: mark `v0.2.0` as a pre-release and say in its notes that it is yanked. Keep the tag; never
   delete or move a published tag.
4. **Record it**: retitle the CHANGELOG entry `## 0.2.0 (yanked)` with the reason and the fixed version.
5. **Fix forward**: land the fix on `main`, bump the patch version and release `0.2.1` through the same gates.
   A yanked version number is never reused.

## Release train

Owner decision 2026-11-07 (default adopted): a minor release every **6 weeks**.

- **Cut:** one week before the release date, branch `release/X.Y.0` from `main`. That starts the one-week
  **RC freeze**: only fixes for regressions, doc corrections and version bumps go onto the branch (cherry-picked
  from `main`, or fixed there and merged back). `main` stays open for the next minor.
- **RC:** tag `vX.Y.0-rc.N` from the branch; it publishes nowhere until the owner says go (see above).
- **Release:** on the date, tag `vX.Y.0` from `release/X.Y.0`. Patch releases (`X.Y.Z`) are cut from the same branch.
- **Merge back:** right after the tag, merge the release branch into `main` with one PR (`git merge --no-ff origin/release/X.Y.0`;
  conflicts in workflows, the changelog and baselines resolve to `main`'s later form, and a changelog fragment already assembled
  into the release section is deleted). Without it a patch cut from `main` carries the old version and no release changelog entry.
  Check with `git merge-base --is-ancestor vX.Y.0 origin/main`.
  Support covers the latest minor only while the major is 0.
- **Dates:** every date is 6 weeks (42 days) after the previous minor's release date. 0.3 is planned as
  *0.2 release date + 42 days*, its branch cut 7 days before that; the 0.2 date is set by the owner's publish go, so
  record the 0.3 dates in `STATUS.md` the day 0.2 ships. A slipped release does not move the next one: the train
  keeps its dates and the next minor takes what is ready.
- Breaking changes (docs/concepts/stability.md) go into a minor only, with the changelog "Breaking" heading.

## Daily gates (from the cut to the tag)

From the cut, a release branch `release/X.Y.Z` runs the coverage floors and cargo-deny every day, as main does, until
its tag `vX.Y.Z` exists (an RC tag does not end this). `.github/scripts/open-release-branches.sh` picks the branches,
so nothing is set by hand at the cut.

- **Coverage floors**: `coverage-main.yml` (20:47 UTC) runs main, then each open release branch, each against its own
  `tests/coverage-floors.json` and its own previous run (artifact `coverage-report` for main,
  `coverage-report-release-X.Y.Z` for a release branch). Only main uploads to Codecov.
- **cargo-deny**: `release-branch-daily.yml` (05:17 UTC) runs `cargo deny check` on each open release branch. Main's
  deny runs in the nightly.
- **Code-scanning gate and digest**: the same workflow runs `.github/scripts/code-scanning-gate.sh` on the
  repository's open code-scanning alerts and comments the digest (each alert, its level, its waiver) on the issue
  `code-scanning digest: <newest open release branch>`, for the release captain. It fails on any open high or
  critical alert, and on a medium one without an entry (alert number, reason, review date) in
  `.github/code-scanning-mediums.json`; an entry past its review date counts as missing. High and critical alerts
  are fixed, or dismissed on GitHub with a written reason; they are never waived in the file. The gate reads the
  default branch's alerts (the call has no `ref`; OSV-Scanner and Scorecard upload for main only), so an alert
  fixed on main closes while the release branch may still carry the vulnerable lock or workflow: a fix must be
  merged back or cherry-picked into each open release branch, and at T-3 the release captain checks that it is
  (`git log release/X.Y.Z` for the fix's commit). Only RustSec advisories are checked on the branch itself (its
  daily `cargo deny`); npm, uv and workflow findings are not. **At T-3** the gate
  must pass (part of the T-3 rehearsal): dispatch `release-branch-daily.yml` on main, or run it locally:
  ```text
  gh api --paginate "repos/KrishivAI/krishiv-engine/code-scanning/alerts?state=open" --jq '.[]' |
    bash .github/scripts/code-scanning-gate.sh
  ```
- **Failures** of a scheduled run open (or comment on) one issue per branch: `coverage floors failed on <branch>`
  or `cargo deny failed on <branch>`. The body says whether a floor fell or the run broke first. A floor that fell
  gets a test row the same day. Add tests; never lower the floor. A deny failure on a release branch is fixed by
  the lock file refresh below, at once rather than waiting for T-1. Close the issue when the next scheduled run
  is green.
- **T-1, security-only lock file refresh**: one PR into `release/X.Y.Z`. It changes only `Cargo.lock`, only for crates
  with an advisory:
  ```text
  git fetch origin && git switch -c fix/release-X.Y.Z-lock origin/release/X.Y.Z
  cargo deny check advisories              # lists each advisory with the crate and its patched versions
  cargo update -p <crate> --precise <ver>  # one per advisory: the lowest patched version semver allows
  cargo deny check && cargo build --workspace --locked
  ```
  The PR title names the advisories. No other dependency moves, and no feature or version bump goes in. The same
  update goes to `main` too if main's lock still has the crate. With no advisory at T-1 there is no PR; record
  "deny clean at T-1" in the release checklist. A `cargo update -p` that pulls in other crates is not
  security-only. Choose a `--precise` that does not pull them in, or ask the release captain.

## Docs (every minor release)

Owner decision 2026-11-14: the live docs of each minor version are read from a branch `docs/0.X`, not from a tag, so a
docs fix for a released version needs no new release. After the tag `v0.X.0` is pushed and the release is verified:

1. **Cut the branch** `docs/0.X` from the tag `v0.X.0` and protect it like `main` (PRs only, docs CI runs on it).
   Docs-only fixes for that version are PRs to `docs/0.X`; patch releases (`v0.X.Z`) are merged into it.
2. **Register the version** in krishiv-internal `site/docs-plugin.json`: add
   `engine/0.X = Krishiv Engine 0.X | docs @ docs/0.X`, mark it latest, and leave `engine/next` on `main` (staging only).
3. **Deploy** with `site/deploy.sh`.
4. **Check** the version switcher lists the new version as latest and that the previous version still serves its own
   pages.

## Release checklist

Run `cargo xtask release-check [VERSION]` first. It is read-only and prints `ok` or `FAIL` per line: the version, that
every crate inherits it, that the release workflows and `docs/concepts/stability.md` exist, that
`.github/scripts/publish-crates.txt` has no duplicates, names real crates and lists each after its dependencies,
that the changelog has the section (or `changelog.d` has fragments for `cargo xtask changelog assemble`), and that
the tag is free in the local checkout (fetch tags first: `git fetch --tags`; the remote is not queried). To measure
a CI change, save `gh run list --workflow ci.yml --event pull_request --status success --limit 50 --json
databaseId,startedAt,updatedAt,conclusion > before.json` before it merges and the same command with
`> after.json` afterwards, then run `cargo xtask ci-time --compare before.json after.json` (median and p90 of the
PR gate). Compatibility pages (`docs/concepts/compatibility.md`, `known-differences.md`, `compatibility.toml`): before the tag,
run each "not yet" and "yes" row against the release candidate and correct any row that no longer matches; the
figures in `compatibility.toml` are typed by hand and must match the summary of `tests/scripts/gen_parity_matrix.py --out DIR`; then
`cargo xtask docs-compat` regenerates the page. A row that starts to work must change in the same release.

Then, in order (each step after the check is the owner's):

1. `cargo xtask release-bump X.Y.Z` moves the workspace version and every exact internal pin (`--check` writes nothing and fails when the root version or any internal path pin is not at X.Y.Z; a re-run repairs a half-done bump), then `cargo update --workspace` refreshes the lockfile. `cargo xtask release-check X.Y.Z` is all `ok`.
   Release PR: `KRISHIV_WRITE_RELEASED_NAMES=X.Y.Z cargo test -p krishiv-functions released_names` rewrites `crates/krishiv-functions/src/surfaces/released-names.json`; `release-check` fails when it differs from the generated builders.
2. After step 1, with its changes committed (the version and the lockfile are part of every crate id the profile is keyed by, so a profile trained before them applies to nothing; training on an uncommitted tree records the previous commit with `+dirty`, which does not name the source trained), on an x86-64 Linux machine with `rustup component add llvm-tools`, `zstd` and the bench harness (`uv`), regenerate the PGO profile: `cargo xtask pgo train` (SF1 TPC-H and TPC-DS and ClickBench from `$KRISHIV_DATA/clickbench/`, under the three kernel targets; it refuses unless every query ran) and commit `pgo/krishiv-x86_64.profdata.zst` and `pgo/krishiv-x86_64.provenance.toml` in the release PR. Training builds `krishiv-cli` (with the release features) and the bench runner in one cargo invocation for `--target x86_64-unknown-linux-gnu`, so the CLI's crates get the ids of the CLI built alone that way. The x86-64-v3 and compat CLI binaries in `binaries.yml` and the amd64 image in `docker/Dockerfile` build that way with the flags `cargo xtask pgo use` prints (`-Cprofile-use=` and `-C llvm-args=-pgso=false`) and then fail unless their crate ids are the profile's (`cargo xtask pgo check-ids`; a mismatched build would get no profile data and no warning; a pull request that does not touch `pgo/` or `xtask/src/pgo.rs` only warns); the bench runner builds with `cargo xtask pgo runner`. An old profile of the same version only costs speed (rustc builds the changed functions unprofiled). The wheels, aarch64 and macOS builds have no profile yet (maturin builds `krishiv-python`, whose crates have other ids; none is trained for the other targets). No dependency, version or feature change may merge between training and the "Release artifacts" run (step 4): it changes crate ids, and the profiled builds then fail at `check-ids`.
3. `cargo xtask changelog assemble X.Y.Z`, review the section, merge the release PR.
3-1. Compatibility pages: `cargo xtask docs-compat --versions` renders `docs/concepts/spark-<line>.md` from the committed measurements; commit the changes in the release PR (between releases `--check` only fails a page that claims more than is measured).
3a. Package pages (at T-3, before the tag): `cargo xtask package-pages` writes "What's new in X.Y" from the release's Highlights (`docs/releases/X.Y.Z.md`) into `python/PYPI.md`, `crates/krishiv/README.md` and `crates/krishiv-cli/README.md`; commit it and merge it into `main` through a PR. `cargo xtask package-pages --check` and `source-guard` fail on a stale page or on "Spark alternative". Check the PyPI, crates.io, npm and GHCR pages read right.
3b. A green nightly run must cover the final commit, the one step 4 builds, which is `main` with step 3a merged: dispatch one on it (`gh workflow run nightly.yml --ref main`) and continue only when the run has completed (the gate reads completed runs only) and its `ci /` jobs are green. Merge nothing between this run and step 4, and check that both runs show the same commit SHA. `.github/scripts/require-green-nightly.sh` accepts that dispatched run (v0.3.0's binaries run failed because only the scheduled run on `main` counted).
3c. **Rehearsal, three days before the date (T-3), with the real workflows**, so a broken publish path is found while
there is time to fix it. On the release branch: dispatch "Release artifacts" (`release.yml`; it publishes nothing);
the owner tags `vX.Y.Z-rc1` and runs "Publish to TestPyPI" on it, then installs `X.Y.Zrc1` in a clean venv; run
`.github/scripts/publish-dry-run.sh` (the crates.io `--dry-run`); dispatch `publish-js.yml` (it builds and
smoke-tests the npm tarballs); dispatch `publish-release-assets.yml` on the rc tag with `-f rehearsal=true` (draft release, signer
checked against `install.sh`; delete the draft afterwards); deploy the site to staging. Anything that fails is fixed before the day before the
release (T-1). A later candidate takes the next number.

4. Run "Release artifacts" (`release.yml`) on main; check `SHA256SUMS` and `gh attestation verify <file> --repo KrishivAI/krishiv-engine`. Before the tag, also dispatch "RC wheel check" with the id of the `ci.yml` run on the release candidate commit, whose `wheels-*` artifacts it installs on an arm64 machine and on an emulated x86-64 CPU without AVX2 (`gh workflow run rc-wheel-check.yml -f run_id=<id>`); it must be green. On the same commit, dispatch `docker.yml` (`gh workflow run docker.yml --ref main`): a dispatched run checks the PGO profile strictly, and its amd64 image must pass with no `is not the PGO profile's` line, since `publish-docker.yml` (also strict) runs only after the tag is pushed.
5. Sign and push the tag (`git tag -s`, `git verify-tag`).
6. PyPI, crates.io (TestPyPI was rehearsed on a candidate tag, step 3c), then the GitHub Release (see the step-by-step above).
7. `cargo-semver-checks` (nightly job `semver-checks`) is blocking against the last release tag. For a minor release
   it runs as a major one and lists the breaks in the job summary: copy them, each with a migration line, into the
   changelog's "Breaking" section (fragment type `breaking`); a patch release must show none. While a `*.breaking.md` fragment is pending the job checks as a minor
   and cannot fail on a break, so after `changelog assemble` (the fragment is gone) run the nightly workflow on the
   release commit (`gh workflow run nightly.yml --ref <branch>`) and tag only when `semver-checks` is green there.

## Before any release

- `ui/scripts/sync-assets.sh` refreshes the committed UI assets
  (`crates/krishiv-ui-assets/assets/`).
- The exit-gate checks of the phase plan are green and the maintainer has
  approved the gate review.
- The README says "Spark-compatible" only as a goal and API shape, never as a
  certification, and carries the trademark notice.
