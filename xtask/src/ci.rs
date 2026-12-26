// SPDX-License-Identifier: Apache-2.0
//! CI policy logic (P2-T145, P2-T111): the generated-file allowlist, path filters, DCO.
//!
//! Everything here is pure (strings in, verdicts out) so that it can be
//! tested without a git checkout; `main` does the I/O.

/// Files that are generated, vendored or data (not hand-written code): goldens, fixtures,
/// vendored and generated files (P2-T145). The allowlist is deliberately
/// short and lives here so that widening it is itself a reviewed change. The
/// coverage gate uses it; there is no PR size cap.
const EXCLUDED_NAMES: &[&str] = &[
    "Cargo.lock",
    "budgets.json",
    "pnpm-lock.yaml",
    "package-lock.json",
    "uv.lock",
    "LICENSE",
];
const EXCLUDED_PREFIXES: &[&str] = &[
    "tests/spark-golden/",
    "tests/fixtures/",
    // Upstream Spark Connect protos, verbatim (ADR 0003). Krishiv's own protos
    // under `proto/` count.
    "proto/spark-connect/",
    "vendor/",
    "third_party/",
    "crates/krishiv-ui-assets/assets/",
    ".github/ci-fixtures/",
    // The Python wrappers generated from the function registry (`.py` and `.pyi`).
    "python/krishiv/sql/_generated_functions.",
    // The JS/TS builders generated from the same registry (`@generated` header; a surfaces test diffs them).
    "js/src/functions/generated/",
    // PySpark 4.2.0's conversion modules, vendored unchanged but for their imports (P2-T059 unit
    // 2c, NOTICE; ruff and ty skip them too). Krishiv's own `_udf` modules (`worker.py`,
    // `types.py`, `__init__.py`) count.
    "python/krishiv/_udf/conversion.py",
    "python/krishiv/_udf/loose_version.py",
    "python/krishiv/_udf/pandas_types.py",
    "python/krishiv/_udf/pandas_utils.py",
    "python/krishiv/_udf/typehints.py",
    // PySpark 4.2.1's `DataFrame.plot`, ported (NOTICE; ruff format and ty skip it too).
    "python/krishiv/sql/plot/",
    // The reference pages written by `cargo xtask docs-sql | docs-python | docs-rust | docs-errors` and
    // the configuration page of `docs-config`; a CI job diffs them against the generators.
    "docs/reference/sql/",
    "docs/reference/python/",
    "docs/reference/rust/",
    "docs/reference/config/index.md",
    "docs/reference/errors/",
    // The LLVM profile `cargo xtask pgo train` writes (N1); every release PR regenerates it. The large-file
    // check (`.github/large-files-allow.txt`) still sees it.
    "pgo/krishiv-",
];
/// Suffixes of machine-written files. Kept specific: a loose suffix such as
/// `.out` or `.map` would also exclude hand-written files.
const EXCLUDED_SUFFIXES: &[&str] = &[".lock", ".snap", ".pb.rs", ".min.js", ".js.map"];
/// Data directories directly under a crate (`crates/<name>/<dir>/`). They are
/// matched at that position only, so a `generated/` or `fixtures/` directory
/// inside `src/` still counts.
const CRATE_DATA_DIRS: &[&str] = &["vendored/", "tests/fixtures/", "tests/goldens/"];

/// Whether `path` is on the generated-file allowlist.
#[must_use]
pub fn is_size_excluded(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    EXCLUDED_NAMES.contains(&name)
        || EXCLUDED_PREFIXES.iter().any(|p| path.starts_with(p))
        || EXCLUDED_SUFFIXES.iter().any(|s| path.ends_with(s))
        || path
            .strip_prefix("crates/")
            .and_then(|rest| rest.split_once('/'))
            .is_some_and(|(_, inner)| CRATE_DATA_DIRS.iter().any(|d| inner.starts_with(d)))
}

/// Whether a PR touching `paths` needs the Rust jobs. Docs-, bench- and
/// plan-only PRs skip them (P2-T145), except the bench files Rust tests read
/// (`coverage::is_shared_test_input`: `bench/queries/`, `bench/src/`). CI
/// config, agent config and hooks are policy-tested by xtask, so they always
/// run the Rust jobs. The root `README.md` runs them too: CI executes its
/// Quickstart (P2-T147).
#[must_use]
pub fn rust_relevant<'a>(paths: impl IntoIterator<Item = &'a str>) -> bool {
    paths.into_iter().any(|p| {
        let p = p.trim();
        if p.is_empty() {
            return false;
        }
        if p == "README.md" || crate::coverage::is_shared_test_input(p) {
            return true;
        }
        if [".github/", ".claude/", ".githooks/"]
            .iter()
            .any(|d| p.starts_with(d))
        {
            return true;
        }
        // Markdown under `crates/` or `xtask/` can be compiled into rustdoc
        // (`include_str!`), so only Markdown elsewhere is docs-only.
        let skipped = ["docs/", "bench/", ".superpowers/"]
            .iter()
            .any(|d| p.starts_with(d))
            || (p.ends_with(".md") && !p.starts_with("crates/") && !p.starts_with("xtask/"));
        !skipped
    })
}

/// Bot identities exempt from the sign-off requirement (exact email suffixes).
const BOT_EMAILS: &[&str] = &[
    "renovate[bot]@users.noreply.github.com",
    "github-actions[bot]@users.noreply.github.com",
];

/// GitHub's web-flow committer, used when a bot's change is applied via the API.
const WEB_FLOW_EMAIL: &str = "noreply@github.com";

fn is_bot(email: &str) -> bool {
    BOT_EMAILS
        .iter()
        .any(|b| email == *b || email.ends_with(&format!("+{b}")))
}

/// Commits that lack a `Signed-off-by: Name <email>` trailer (ADR 0033).
///
/// `log` is `git log --format=%H%x1f%ae%x1f%ce%x1f%B%x1e`. A commit is exempt
/// only when its author is an allowlisted bot (Renovate, github-actions) and
/// its committer is the same kind of bot or GitHub's web-flow.
#[must_use]
pub fn commits_missing_signoff(log: &str) -> Vec<String> {
    log.split('\u{1e}')
        .map(|r| r.trim_start_matches('\n'))
        .filter(|r| !r.trim().is_empty())
        .filter_map(|record| {
            let mut fields = record.splitn(4, '\u{1f}');
            let (sha, author, committer, body) = (
                fields.next()?,
                fields.next()?,
                fields.next()?,
                fields.next()?,
            );
            let signed = body.lines().any(is_signoff_line);
            let exempt = is_bot(author) && (is_bot(committer) || committer == WEB_FLOW_EMAIL);
            (!signed && !exempt).then(|| sha.trim().to_owned())
        })
        .collect()
}

fn is_signoff_line(line: &str) -> bool {
    line.strip_prefix("Signed-off-by: ")
        .is_some_and(|rest| rest.contains(" <") && rest.ends_with('>') && !rest.starts_with('<'))
}
