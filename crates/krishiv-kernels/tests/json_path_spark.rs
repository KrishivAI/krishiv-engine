// SPDX-License-Identifier: Apache-2.0
//! `get_json_object`, `json_array_length` and `json_object_keys` against a
//! real Spark 4.3.0 run: `tests/fixtures/spark-4.3.0/json-path-goldens.json`
//! (generator `tests/scripts/gen_json_path_goldens.py`).

// Reads the fixture file, which Miri's isolation refuses.
#![cfg(not(miri))]
#![expect(
    clippy::unwrap_used,
    reason = "test helpers outside #[test] fns fail loudly"
)]

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, StringArray};
use krishiv_kernels::json::{get_json_object, json_array_length, json_object_keys};
use serde_json::{Value, json};

/// The cases of one function in the fixture.
fn cases(function: &str) -> Vec<Vec<Value>> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/spark-4.3.0/json-path-goldens.json");
    let text = std::fs::read_to_string(path).unwrap();
    let mut fixture: Value = serde_json::from_str(&text).unwrap();
    serde_json::from_value(fixture[function].take()).unwrap()
}

fn one(text: &Value) -> StringArray {
    StringArray::from(vec![text.as_str()])
}

fn get(doc: &str, path: &str) -> Option<String> {
    let out = get_json_object(
        &StringArray::from(vec![doc]),
        &StringArray::from(vec![path]),
    )
    .unwrap();
    let out = out.as_string::<i32>();
    out.is_valid(0).then(|| out.value(0).to_owned())
}

#[test]
fn get_json_object_matches_spark() {
    let cases = cases("get_json_object");
    assert!(cases.len() > 200, "{} cases", cases.len());
    let mut wrong = Vec::new();
    for case in cases {
        let out = get_json_object(&one(&case[0]), &one(&case[1])).unwrap();
        let out = out.as_string::<i32>();
        let got = out.is_valid(0).then(|| out.value(0));
        if got != case[2].as_str() {
            wrong.push(format!(
                "{} {}: {got:?}, Spark {}",
                case[0], case[1], case[2]
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn json_array_length_matches_spark() {
    let mut wrong = Vec::new();
    for case in cases("json_array_length") {
        let out = json_array_length(&one(&case[0])).unwrap();
        let out = out.as_primitive::<Int32Type>();
        let got = json!(out.is_valid(0).then(|| out.value(0)));
        if got != case[1] {
            wrong.push(format!("{}: {got}, Spark {}", case[0], case[1]));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn json_object_keys_matches_spark() {
    let mut wrong = Vec::new();
    for case in cases("json_object_keys") {
        let out = json_object_keys(&one(&case[0])).unwrap();
        let out = out.as_list::<i32>();
        let got = out.is_valid(0).then(|| {
            let keys = out.value(0);
            keys.as_string_view()
                .iter()
                .map(|key| key.map(str::to_owned))
                .collect::<Vec<_>>()
        });
        let got = json!(got);
        if got != case[1] {
            wrong.push(format!("{}: {got}, Spark {}", case[0], case[1]));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `levels` nested arrays around `1`.
fn nested(levels: usize) -> String {
    format!("{}1{}", "[".repeat(levels), "]".repeat(levels))
}

#[test]
fn documents_nest_to_jacksons_limit_and_no_further() {
    // Every walk over the document, on the 2 MiB stack of a test thread:
    // the verbatim copy (`$`), the flattening below `[*][*]`, an index and a
    // buffered wildcard per level, and the values a path skips.
    let deepest = nested(1000);
    assert_eq!(get(&deepest, "$"), Some(deepest.clone()));
    assert_eq!(get(&deepest, "$[*][*]"), Some("[1]".to_owned()));
    assert_eq!(
        get(&deepest, &format!("${}", "[0]".repeat(1000))),
        Some("1".to_owned())
    );
    // Spark 4.2.0 (`spark-shell`): `n` wildcards over `n` levels give `1`, `[1]`, `[1]`, `[[1]]`,
    // ..., that is `n / 2` levels (`n` even) or `(n - 1) / 2` (`n` odd, 3 and up).
    assert_eq!(
        get(&deepest, &format!("${}", "[*]".repeat(1000))),
        Some(nested(500))
    );
    let skipped = format!("{{\"a\":{},\"b\":2}}", nested(999));
    assert_eq!(get(&skipped, "$.b"), Some("2".to_owned()));
    let past = nested(1100);
    for path in ["$", "$[*][*]", "$[1]"] {
        assert_eq!(get(&past, path), None, "{path}");
    }
    assert_eq!(get(&past, &format!("${}", "[0]".repeat(1100))), None);
    let objects = format!("{}1{}", "{\"a\":".repeat(100_000), "}".repeat(100_000));
    assert_eq!(get(&objects, &format!("${}", ".a".repeat(100_000))), None);
}

/// The walks hop to a stack of their own every 32 levels, so a document as deep as Jackson allows
/// needs only those levels of the caller's stack: here a 1 MiB thread, which 1000 levels of debug
/// or sanitizer frames overflowed (nightly `asan-kernels`, 2 MiB test thread, 2026-12-05).
#[test]
fn deep_documents_fit_a_small_stack() {
    std::thread::Builder::new()
        .stack_size(1 << 20)
        .spawn(|| {
            let deepest = nested(1000);
            assert_eq!(get(&deepest, "$"), Some(deepest.clone()));
            assert_eq!(get(&deepest, "$[*][*]"), Some("[1]".to_owned()));
            assert_eq!(
                get(&deepest, &format!("${}", "[0]".repeat(1000))),
                Some("1".to_owned())
            );
            assert_eq!(
                get(&deepest, &format!("${}", "[*]".repeat(1000))),
                Some(nested(500))
            );
            let skipped = format!("{{\"a\":{},\"b\":2}}", nested(999));
            assert_eq!(get(&skipped, "$.b"), Some("2".to_owned()));
            let lengths = json_array_length(&StringArray::from(vec![deepest.as_str()])).unwrap();
            assert_eq!(lengths.as_primitive::<Int32Type>().value(0), 1);
            let keys = json_object_keys(&StringArray::from(vec![skipped.as_str()])).unwrap();
            let keys = keys.as_list::<i32>().value(0);
            let keys: Vec<&str> = keys.as_string_view().iter().flatten().collect();
            assert_eq!(keys, ["a", "b"]);
        })
        .unwrap()
        .join()
        .unwrap();
}
