// SPDX-License-Identifier: Apache-2.0
//! Tests for the generated-file allowlist, path filters and DCO check.

use xtask::ci::{commits_missing_signoff, is_size_excluded, rust_relevant};

#[test]
fn allowlist_matches_expected_paths() {
    assert!(is_size_excluded("tests/sqllogictest/x.snap"));
    assert!(is_size_excluded("ui/pnpm-lock.yaml"));
    assert!(!is_size_excluded("crates/krishiv-sql/src/parser.rs"));
    // Generated reference pages; the hand-written ones beside them count.
    assert!(is_size_excluded("docs/reference/errors/d.md"));
    assert!(!is_size_excluded("docs/reference/index.md"));
    assert!(!is_size_excluded("xtask/src/ci.rs"));
    // The generated PGO profile; the xtask code that writes it counts.
    assert!(is_size_excluded("pgo/krishiv-x86_64.profdata.zst"));
    assert!(!is_size_excluded("xtask/src/pgo.rs"));
    // Data directories count only at their fixed place under a crate.
    assert!(is_size_excluded("crates/krishiv-common/vendored/x.json"));
    assert!(is_size_excluded(
        "proto/spark-connect/4.2/spark/connect/base.proto"
    ));
    assert!(!is_size_excluded("proto/krishiv/v1/plan.proto"));
    assert!(is_size_excluded(
        "crates/krishiv-io/tests/fixtures/a.parquet"
    ));
    assert!(is_size_excluded(
        "python/krishiv/sql/_generated_functions.py"
    ));
    // PySpark's vendored conversion modules are excluded; Krishiv's own `_udf` modules count.
    assert!(is_size_excluded("python/krishiv/_udf/conversion.py"));
    assert!(is_size_excluded("python/krishiv/_udf/typehints.py"));
    assert!(is_size_excluded("python/krishiv/sql/plot/core.py"));
    assert!(!is_size_excluded("python/krishiv/_udf/worker.py"));
    assert!(!is_size_excluded("python/krishiv/_udf/types.py"));
    assert!(is_size_excluded(
        "python/krishiv/sql/_generated_functions.pyi"
    ));
    assert!(!is_size_excluded("python/krishiv/sql/_function_support.py"));
    assert!(!is_size_excluded("python/krishiv/sql/functions.py"));
    assert!(!is_size_excluded("crates/x/src/generated/ids.rs"));
    assert!(!is_size_excluded("crates/x/src/fixtures/helpers.rs"));
    assert!(!is_size_excluded("docs/notes.out"));
    assert!(!is_size_excluded("crates/x/src/source.map"));
    assert!(is_size_excluded(
        "crates/krishiv-ui-assets/assets/app.js.map"
    ));
}

#[test]
fn docs_bench_and_plan_only_changes_skip_rust_jobs() {
    assert!(!rust_relevant(["docs/guide/intro.md", "docs/img/a.png"]));
    // Rust tests read the queries and the harness (`coverage::is_shared_test_input`); the rest of bench/ is skipped.
    assert!(rust_relevant(["bench/src/krishiv_bench/cli.py"]));
    assert!(rust_relevant(["bench/queries/tpch/q01.sql"]));
    assert!(!rust_relevant(["bench/README.md"]));
    assert!(!rust_relevant(["bench/baselines/compose.yaml"]));
    assert!(!rust_relevant([
        "CHANGELOG.md",
        ".superpowers/sdd/x/report.md"
    ]));
    assert!(!rust_relevant(Vec::<&str>::new()));
    assert!(rust_relevant([
        "docs/a.md",
        "crates/krishiv-common/src/lib.rs"
    ]));
    assert!(rust_relevant(["Cargo.toml"]));
    // The README's Quickstart is run by CI, so editing it runs the wheel jobs.
    assert!(rust_relevant(["README.md"]));
    assert!(!rust_relevant([
        "CHANGELOG.md",
        "RELEASING.md",
        "docs/README.md"
    ]));
    assert!(rust_relevant([".github/workflows/ci.yml"]));
    assert!(rust_relevant([".github/pull_request_template.md"]));
    assert!(rust_relevant([".claude/agents/reviewer.md"]));
    // Crate Markdown can be included into rustdoc.
    assert!(rust_relevant(["crates/krishiv-sql/README.md"]));
    assert!(rust_relevant(["xtask/README.md"]));
    assert!(!rust_relevant(["CONTRIBUTING.md", "docs/README.md"]));
}

const GOOD: &str = "aaa\u{1f}dev@example.com\u{1f}dev@example.com\u{1f}feat: x\n\nSigned-off-by: Dev One <dev@example.com>\nCo-Authored-By: X <x@y>\n\u{1e}\n";
const BAD: &str =
    "bbb\u{1f}dev@example.com\u{1f}dev@example.com\u{1f}fix: y\n\nno trailer here\n\u{1e}\n";
const BOT: &str = "ccc\u{1f}1+renovate[bot]@users.noreply.github.com\u{1f}noreply@github.com\u{1f}chore(deps): bump\n\u{1e}\n";
const FAKE_BOT: &str = "eee\u{1f}evil[bot]@example.com\u{1f}evil[bot]@example.com\u{1f}x\n\u{1e}\n";
const BOT_AUTHOR_HUMAN_COMMITTER: &str =
    "fff\u{1f}renovate[bot]@users.noreply.github.com\u{1f}dev@example.com\u{1f}x\n\u{1e}\n";

#[test]
fn dco_flags_unsigned_commits_only() {
    assert!(commits_missing_signoff(GOOD).is_empty());
    assert_eq!(commits_missing_signoff(&format!("{GOOD}{BAD}")), ["bbb"]);
    assert!(commits_missing_signoff(BOT).is_empty());
    let malformed = "ddd\u{1f}a@b.c\u{1f}a@b.c\u{1f}x\n\nSigned-off-by: nobody\n\u{1e}\n";
    assert_eq!(commits_missing_signoff(malformed), ["ddd"]);
}

#[test]
fn dco_bot_exemption_is_an_explicit_allowlist_and_checks_committer() {
    assert_eq!(commits_missing_signoff(FAKE_BOT), ["eee"]);
    assert_eq!(commits_missing_signoff(BOT_AUTHOR_HUMAN_COMMITTER), ["fff"]);
}

#[test]
fn license_is_on_the_generated_file_allowlist() {
    assert!(is_size_excluded("LICENSE"));
    assert!(!is_size_excluded("NOTICE"));
}
