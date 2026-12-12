// SPDX-License-Identifier: Apache-2.0
//! `xpath*` against the goldens of a real Spark 4.2.1 and 4.3.0 run
//! (`tests/fixtures/spark-<ver>/xpath-goldens.jsonl`, `tests/scripts/gen_xpath_goldens.py`): every case's value,
//! or its failure. A case Krishiv answers differently on purpose is listed in [`EXCLUDED`] with the reason.

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef};
use krishiv_common::error::ErrorClass;
use serde_json::Value;

use super::{BindOptions, bind_scalar, col, strs};

/// Cases Krishiv answers differently from Spark: (xml, path, reason).
const EXCLUDED: &[(&str, &str, &str)] = &[];

fn fixture(version: &str) -> Vec<Value> {
    let path = format!(
        "{}/../../tests/fixtures/spark-{version}/xpath-goldens.jsonl",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .skip(1)
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// The bound function.
fn bound(function: &str) -> std::sync::Arc<dyn super::ScalarFunction> {
    let t: arrow_schema::DataType = arrow_schema::DataType::Utf8;
    bind_scalar(function, &[t.clone().into(), t.into()], &BindOptions::new()).unwrap()
}

/// Runs one function over one row, `Err` when it fails.
fn run_case(function: &str, xml: Option<&str>, path: &str) -> Result<ArrayRef, ErrorClass> {
    let x = strs(&[xml]);
    let p = strs(&[Some(path)]);
    bound(function)
        .invoke(&[col(&x), col(&p)], 1)
        .map_err(|e| e.error_class())
}

/// Compares one result with the golden `value`.
fn same(function: &str, got: &ArrayRef, want: &Value) -> bool {
    if got.is_null(0) {
        return want.is_null();
    }
    let Some(w) = (match want {
        Value::String(s) => Some(s.as_str()),
        _ => None,
    }) else {
        // `xpath`: a JSON array of strings or nulls.
        let list = got.as_list::<i32>().value(0);
        let items: Vec<Option<String>> = list
            .as_string_view()
            .iter()
            .map(|s| s.map(str::to_owned))
            .collect();
        let expect: Vec<Option<String>> = want
            .as_array()
            .map(|a| a.iter().map(|v| v.as_str().map(str::to_owned)).collect())
            .unwrap_or_default();
        return items == expect;
    };
    let java_f64 = |s: &str| -> f64 {
        match s {
            "NaN" => f64::NAN,
            "Infinity" => f64::INFINITY,
            "-Infinity" => f64::NEG_INFINITY,
            _ => s.parse().unwrap(),
        }
    };
    let eq = |a: f64, b: f64| (a.is_nan() && b.is_nan()) || a.to_bits() == b.to_bits() || a == b;
    match function {
        "xpath_boolean" => got.as_boolean().value(0).to_string() == w,
        "xpath_string" => got.as_string::<i32>().value(0) == w,
        "xpath_short" => got.as_primitive::<Int16Type>().value(0).to_string() == w,
        "xpath_int" => got.as_primitive::<Int32Type>().value(0).to_string() == w,
        "xpath_long" => got.as_primitive::<Int64Type>().value(0).to_string() == w,
        "xpath_float" => {
            let g = f64::from(got.as_primitive::<Float32Type>().value(0));
            #[expect(
                clippy::cast_possible_truncation,
                reason = "the float result of Java's floatValue"
            )]
            let want32 = java_f64(w) as f32;
            eq(g, f64::from(want32))
        }
        _ => eq(got.as_primitive::<Float64Type>().value(0), java_f64(w)),
    }
}

fn check(version: &str) {
    let mut bad: Vec<String> = Vec::new();
    for case in fixture(version) {
        let function = case["function"].as_str().unwrap();
        let xml = case["xml"].as_str();
        let path = case["path"].as_str().unwrap();
        if EXCLUDED
            .iter()
            .any(|(x, p, _)| Some(*x) == xml && *p == path)
        {
            continue;
        }
        let ok = match run_case(function, xml, path) {
            Err(_) => case.get("error").is_some(),
            Ok(got) => case.get("value").is_some_and(|v| same(function, &got, v)),
        };
        if !ok {
            bad.push(format!("{function} {xml:?} {path:?}: want {case}"));
        }
    }
    assert!(
        bad.is_empty(),
        "{} of the cases differ from Spark {version}:\n{}",
        bad.len(),
        bad.iter().take(60).cloned().collect::<Vec<_>>().join("\n")
    );
}

#[test]
fn goldens_spark_4_2_1() {
    check("4.2.1");
}

#[test]
fn goldens_spark_4_3_0() {
    check("4.3.0");
}

/// A small deterministic generator (no panic, no overflow on arbitrary text).
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        usize::try_from(self.0 >> 33).unwrap() % n
    }
}

#[test]
fn arbitrary_documents_and_paths_never_panic() {
    const DOC: &[&str] = &[
        "<",
        ">",
        "/",
        "a",
        "b",
        "x:",
        "=",
        "\"",
        "'",
        "&",
        ";",
        "#",
        "!",
        "?",
        "[",
        "]",
        "-",
        "--",
        "<!--",
        "-->",
        "<![CDATA[",
        "]]>",
        "<?",
        "?>",
        "<!DOCTYPE a [",
        "<!ENTITY e \"",
        "<!ATTLIST a d CDATA \"",
        "&e;",
        "&#x41;",
        "&#0;",
        " ",
        "\r\n",
        "xmlns:x=\"u\"",
        "\u{0}",
        "é",
        "𝄞",
    ];
    const PATH: &[&str] = &[
        "/",
        "//",
        "a",
        "b",
        "*",
        "@",
        "::",
        "(",
        ")",
        "[",
        "]",
        ",",
        "|",
        "..",
        ".",
        "1",
        "0.5",
        "'s'",
        "\"t\"",
        "and",
        "or",
        "div",
        "mod",
        "=",
        "!=",
        "<",
        ">=",
        "-",
        "+",
        "count",
        "position()",
        "last()",
        "ancestor",
        "following",
        "preceding",
        "namespace",
        "node()",
        "text()",
        "$",
        ":",
        "x:",
        "substring(",
        "é",
    ];
    let mut g = Lcg(42);
    for _ in 0..20_000 {
        let doc: String = (0..g.next(14)).map(|_| DOC[g.next(DOC.len())]).collect();
        let path: String = (0..g.next(10)).map(|_| PATH[g.next(PATH.len())]).collect();
        for f in ["xpath", "xpath_string"] {
            let _ = run_case(f, Some(&doc), &path);
        }
    }
}

#[test]
fn a_document_nested_past_the_bound_is_an_error() {
    let deep = format!("{}{}", "<a>".repeat(1500), "</a>".repeat(1500));
    assert!(run_case("xpath_string", Some(&deep), "a").is_err());
    let ok = format!("{}{}", "<a>".repeat(900), "</a>".repeat(900));
    assert!(run_case("xpath_boolean", Some(&ok), "//a").is_ok());
}

#[test]
fn an_expression_nested_past_the_bound_is_an_error() {
    let path = format!("{}1{}", "(".repeat(5000), ")".repeat(5000));
    assert!(run_case("xpath_double", Some("<a/>"), &path).is_err());
    let negs = format!("{}1", "-".repeat(5000));
    assert!(run_case("xpath_double", Some("<a/>"), &negs).is_err());
}

#[test]
fn entity_expansion_is_bounded() {
    // A billion-laughs document: past the expansion bound is an error, not a huge string.
    let mut dtd = String::from("<!DOCTYPE a [<!ENTITY e0 \"lol\">");
    for i in 1..10 {
        let prev = format!("&e{};", i - 1).repeat(10);
        dtd.push_str(&format!("<!ENTITY e{i} \"{prev}\">"));
    }
    dtd.push_str("]><a>&e9;</a>");
    assert!(run_case("xpath_string", Some(&dtd), "string(a)").is_err());
}

#[test]
fn an_external_dtd_and_entity_read_no_file() {
    assert!(
        run_case(
            "xpath_string",
            Some("<!DOCTYPE a SYSTEM \"file:///etc/passwd\"><a/>"),
            "a"
        )
        .is_err()
    );
    let out = run_case(
        "xpath_string",
        Some("<!DOCTYPE a [<!ENTITY e SYSTEM \"file:///etc/hostname\">]><a>&e;</a>"),
        "string(a)",
    )
    .unwrap();
    assert_eq!(out.as_string::<i32>().value(0), "");
}

#[test]
fn a_bad_document_or_path_is_krishiv_xpath_failed() {
    let bad_doc = run_case("xpath_string", Some("<a>"), "a").unwrap_err();
    assert_eq!(bad_doc, ErrorClass::KrishivXpathFailed);
    let bad_path = run_case("xpath_string", Some("<a/>"), "r[").unwrap_err();
    assert_eq!(bad_path, ErrorClass::KrishivXpathFailed);
    // `xpath` of a value that is not a node-set.
    let not_nodes = run_case("xpath", Some("<a/>"), "count(a)").unwrap_err();
    assert_eq!(not_nodes, ErrorClass::KrishivXpathFailed);
}
