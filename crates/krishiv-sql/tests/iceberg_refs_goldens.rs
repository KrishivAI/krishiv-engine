// SPDX-License-Identifier: Apache-2.0
//! The Iceberg branches/tags goldens (0.4 PR-I0, `tests/fixtures/iceberg-1.12.0/refs-spark-*.json`,
//! from `tests/scripts/gen_iceberg_refs_goldens.py`), checked at the parser: a statement Spark parsed
//! must parse, one Spark refused as a syntax error must be refused. The statements Krishiv cannot
//! parse yet are [`PENDING`], which may only shrink (a listed statement that parses fails the test).
//! Execution of the cases joins in I1 (reads) and I2 (ref DDL, procedures).
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers sit outside #[test] fns"
)]

use std::collections::BTreeSet;
use std::path::PathBuf;

use krishiv_sql::{ParserOptions, parse_statement};
use serde_json::Value;

const PROFILES: [&str; 3] = ["4.1.0", "4.0.0", "3.5.7"];

/// Statements (by case id, Spark 4.1 profile) Spark parses and Krishiv does not yet: the
/// `ALTER TABLE .. CREATE|REPLACE|DROP BRANCH|TAG` grammar of I2.
const PENDING: &[&str] = &[
    "create-branch",
    "create-branch.again",
    "create-branch.age-zero",
    "create-branch.if-not-exists",
    "create-branch.keep-zero",
    "create-branch.main",
    "create-branch.missing-table",
    "create-branch.name-of-tag",
    "create-branch.retain-zero",
    "create-branch.snapshot-age-only",
    "create-branch.snapshot-retention-only",
    "create-branch.unknown-version",
    "create-branch.upper-case",
    "create-or-replace-branch.of-tag",
    "create-or-replace-branch.retention",
    "create-or-replace-tag",
    "create-or-replace-tag.of-branch",
    "create-tag",
    "create-tag.again",
    "create-tag.current",
    "create-tag.if-not-exists",
    "create-tag.name-of-branch",
    "drop-branch",
    "drop-branch.if-exists",
    "drop-branch.main",
    "drop-branch.missing",
    "drop-branch.of-tag",
    "drop-tag",
    "drop-tag.if-exists",
    "drop-tag.missing",
    "drop-tag.of-branch",
    "empty.create-branch",
    "empty.create-branch-as-of",
    "empty.create-tag",
    "non-iceberg.create-branch",
    "non-iceberg.create-tag",
    "non-iceberg.drop-branch",
    "replace-branch.keeps-retention",
    "replace-branch.main",
    "replace-branch.missing",
    "replace-branch.new-retention",
    "replace-branch.of-tag",
    "replace-tag.missing",
    "replace-tag.of-branch",
];

fn fixture(version: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/iceberg-1.12.0")
        .join(format!("refs-spark-{version}.json"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_json::from_str(&text).unwrap()
}

fn cases(f: &Value) -> impl Iterator<Item = &Value> {
    f["groups"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|g| g["cases"].as_array().unwrap())
}

/// The placeholders filled with values of the right shape: `{Sn}` a snapshot id, `{Tn}` epoch
/// milliseconds; `{TSn}` is recorded already filled.
fn filled(sql: &str) -> String {
    let mut out = sql.to_owned();
    for n in (1..=40).rev() {
        out = out
            .replace(
                &format!("{{S{n}}}"),
                &format!("{}", 4_000_000_000_000_000_000_i64 + n),
            )
            .replace(
                &format!("{{T{n}}}"),
                &format!("{}", 1_764_000_000_000_i64 + n),
            );
    }
    out
}

/// Spark refused the text before analysis: its parser's message carries the `== SQL ==` excerpt.
fn spark_parse_error(case: &Value) -> bool {
    case["error"]["message"]
        .as_str()
        .is_some_and(|m| m.contains("== SQL =="))
}

#[test]
fn every_profile_records_an_outcome_for_the_same_cases() {
    let ids = |f: &Value| {
        cases(f)
            .map(|c| c["id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let first = fixture(PROFILES[0]);
    for version in PROFILES {
        let f = fixture(version);
        assert_eq!(f["format_version"], 1, "{version}");
        assert_eq!(f["iceberg"], "1.12.0", "{version}");
        assert_eq!(f["spark"], version, "{version}");
        assert_eq!(ids(&f), ids(&first), "{version}: case ids differ");
        let mut seen = BTreeSet::new();
        for c in cases(&f) {
            let id = c["id"].as_str().unwrap();
            assert!(seen.insert(id.to_owned()), "{version}: {id} repeated");
            assert!(
                c.get("result").is_some() != c.get("error").is_some(),
                "{version}: {id} needs exactly one of result and error"
            );
        }
    }
}

#[test]
fn the_parser_agrees_with_spark_on_every_statement() {
    let f = fixture("4.1.0");
    let mut mismatched = BTreeSet::new();
    let mut statements = 0;
    for c in cases(&f) {
        let Some(sql) = c["sql"].as_str() else {
            continue;
        };
        statements += 1;
        let parsed = parse_statement(&filled(sql), &ParserOptions::default()).is_ok();
        if parsed == spark_parse_error(c) {
            mismatched.insert(c["id"].as_str().unwrap().to_owned());
        }
    }
    assert!(statements > 200, "{statements} statements");
    let pending: BTreeSet<String> = PENDING.iter().map(|s| (*s).to_owned()).collect();
    assert_eq!(
        mismatched, pending,
        "statements where Krishiv's parser and Spark's disagree must equal PENDING"
    );
}
