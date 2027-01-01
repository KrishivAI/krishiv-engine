// SPDX-License-Identifier: Apache-2.0
//! The built-in function registry against the Spark function matrix
//! (P2-T153): every matrix case of a registered function is analyzed with
//! the production registry, in both ANSI modes. A case passes when the
//! analyzer gives Spark's result type and nullability, or fails with
//! Spark's analysis error class; a case Spark fails only at run time must
//! analyze (to Spark's type, when Spark reported one). The cases that do
//! not pass are listed, each with a reason, in
//! `tests/fixtures/analysis/registry-matrix/`, one file per function name;
//! the listed failures must match exactly, so a fix shrinks them and a
//! regression fails. Totals are computed from the run, never stored.
//!
//! `KRISHIV_UPDATE_MANIFEST=1` rewrites only the per-function files whose
//! content changed and deletes the files of functions with no failures left.
#![expect(clippy::unwrap_used, reason = "test helpers sit outside #[test] fns")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use krishiv_functions::registry::{Lookup, builtins};
use krishiv_functions::signature::SparkProfile;
use krishiv_testkit::fn_matrix::FnMatrix;
use krishiv_testkit::manifest_dir::{
    decode_file_name, encode_file_name, read_json_dir, sync_json_dir,
};
use serde_json::{Value, json};

mod analyze_case;

use analyze_case::verdict;

/// One file per function name under `tests/fixtures/analysis/`.
const MANIFEST_DIR: &str = "fixtures/analysis/registry-matrix";

/// Manifest file format version this test reads and writes.
const FORMAT_VERSION: u64 = 1;

/// The listed failures (`id -> reason`) across the per-function files.
/// Each file holds `{"format_version", "function", "entries": [{id, reason}]}`;
/// the file name is the [`encode_file_name`] encoding of the function.
fn load_listed(dir: &Path) -> BTreeMap<String, String> {
    let mut listed = BTreeMap::new();
    for (rel, text) in read_json_dir(dir).unwrap() {
        let stem = rel
            .to_str()
            .unwrap()
            .strip_suffix(".json")
            .unwrap_or_default();
        let file: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            file["format_version"].as_u64(),
            Some(FORMAT_VERSION),
            "{}: bad format_version",
            rel.display()
        );
        let function = file["function"].as_str().unwrap().to_owned();
        assert_eq!(
            decode_file_name(stem).as_deref(),
            Some(function.as_str()),
            "{}: file name does not match its function",
            rel.display()
        );
        for e in file["entries"].as_array().unwrap() {
            let id = e["id"].as_str().unwrap().to_owned();
            let reason = e["reason"].as_str().unwrap().to_owned();
            assert!(
                listed.insert(id.clone(), reason).is_none(),
                "case {id} is listed twice"
            );
        }
    }
    listed
}

#[test]
fn registered_functions_analyze_as_spark_does() {
    let matrix = FnMatrix::load_default().unwrap();
    let registry = builtins();
    let registered = |f: &str| matches!(registry.lookup(f, SparkProfile::V4_2), Lookup::Found(_));
    let mut failures: BTreeMap<String, String> = BTreeMap::new();
    let mut per_function: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    for case in matrix.cases.iter().filter(|c| registered(&c.function)) {
        let tally = per_function.entry(&case.function).or_default();
        tally.0 += 1;
        // The matrix is Spark 4.2.0's, so its cases are analyzed as 4.2 (the default is 4.3).
        match verdict(case, SparkProfile::V4_2, false) {
            None => tally.1 += 1,
            Some(why) => {
                failures.insert(case.id.clone(), format!("{} | {why}", case.sql));
            }
        }
    }
    // Every registered function has matrix cases: in the 4.2 matrix, or, for a function Spark added
    // in 4.3, in the 4.3.0 matrix, which the 4.3 ratchet owns.
    let since_4_3 =
        FnMatrix::load(krishiv_testkit::tests_dir().join("fixtures/spark-4.3.0/function-matrix"))
            .unwrap();
    let missing: Vec<&str> = registry
        .functions()
        .iter()
        .map(|d| d.name)
        .filter(|n| {
            !per_function.contains_key(n)
                && !since_4_3.cases.iter().any(|c| c.function == *n)
                && !krishiv_functions::registry::is_grammar_only(n)
                && !krishiv_functions::registry::is_krishiv_only(n)
        })
        .collect();
    assert!(missing.is_empty(), "no matrix cases for {missing:?}");
    let (total, passed) = per_function
        .values()
        .fold((0, 0), |(t, p), (ct, cp)| (t + ct, p + cp));
    // The tally walks the same registered cases it counts, and every case
    // lands in exactly one of the two buckets; totals are computed here,
    // never stored.
    assert_eq!(
        total,
        matrix
            .cases
            .iter()
            .filter(|c| registered(&c.function))
            .count(),
        "the tally slipped a case"
    );
    assert_eq!(
        passed + failures.len(),
        total,
        "a case passed and failed, or neither"
    );
    let dir = krishiv_testkit::tests_dir().join(MANIFEST_DIR);
    if std::env::var_os("KRISHIV_UPDATE_MANIFEST").is_some() {
        let mut by_function: BTreeMap<&str, Vec<(String, String)>> = BTreeMap::new();
        for case in matrix.cases.iter().filter(|c| registered(&c.function)) {
            if let Some(why) = failures.get(&case.id) {
                by_function
                    .entry(case.function.as_str())
                    .or_default()
                    .push((case.id.clone(), why.clone()));
            }
        }
        let mut wanted: BTreeMap<PathBuf, String> = BTreeMap::new();
        for (function, rows) in &by_function {
            let entries: Vec<Value> = rows
                .iter()
                .map(|(id, reason)| json!({"id": id, "reason": reason}))
                .collect();
            let doc = json!({
                "format_version": FORMAT_VERSION,
                "function": function,
                "entries": entries,
            });
            wanted.insert(
                PathBuf::from(format!("{}.json", encode_file_name(function))),
                serde_json::to_string_pretty(&doc).unwrap() + "\n",
            );
        }
        sync_json_dir(&dir, &wanted).unwrap();
    }
    let listed = load_listed(&dir);
    let differ: Vec<_> = failures
        .iter()
        .filter(|(id, why)| listed.get(*id) != Some(*why))
        .chain(listed.iter().filter(|(id, _)| !failures.contains_key(*id)))
        .take(20)
        .collect();
    assert!(differ.is_empty(), "manifest differs: {differ:#?}");
}
