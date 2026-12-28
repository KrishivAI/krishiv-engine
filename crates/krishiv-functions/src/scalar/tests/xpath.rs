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
            // Every failure Spark records here is a document or a path it refuses.
            Err(class) => {
                if case.get("error").is_some() && class != ErrorClass::KrishivXpathFailed {
                    bad.push(format!(
                        "{function} {xml:?} {path:?}: failed with {class:?}"
                    ));
                    continue;
                }
                case.get("error").is_some()
            }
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

/// One `xpath_string` call, `Ok` with the text or `Err` with the failure.
fn text_of(xml: &str, path: &str) -> Result<String, ErrorClass> {
    run_case("xpath_string", Some(xml), path).map(|a| a.as_string::<i32>().value(0).to_owned())
}

#[test]
fn an_operator_chain_past_the_bound_is_an_error() {
    for (op, ok_path) in [
        ("+", "1"),
        (" or ", "1"),
        ("=", "1"),
        ("|", "/a"),
        (" div ", "1"),
    ] {
        let long = vec![ok_path; 400].join(op);
        assert!(
            run_case("xpath_boolean", Some("<a/>"), &long).is_err(),
            "{op:?}"
        );
        let short = vec![ok_path; 100].join(op);
        // Under the bound the chain compiles (a node-set and a number may not mix in a union).
        assert!(
            run_case("xpath_boolean", Some("<a/>"), &short).is_ok(),
            "{op:?}"
        );
    }
}

#[test]
fn default_attributes_are_charged_to_the_expansion_budget() {
    let big = "v".repeat(1 << 20);
    let doc = |n: usize| {
        format!(
            "<!DOCTYPE r [<!ATTLIST a x CDATA \"{big}\">]><r>{}</r>",
            "<a/>".repeat(n)
        )
    };
    assert!(text_of(&doc(8), "string-length(/r/a[1]/@x)").is_ok());
    assert!(text_of(&doc(24), "string-length(/r/a[1]/@x)").is_err());
}

#[test]
fn namespace_nodes_are_charged_to_a_budget() {
    let big = "u".repeat(1 << 20);
    let doc = |n: usize| format!("<r xmlns:p=\"{big}\">{}</r>", "<a/>".repeat(n));
    assert!(text_of(&doc(8), "count(//a/namespace::*)").is_ok());
    assert!(text_of(&doc(24), "count(//a/namespace::*)").is_err());
}

#[test]
fn many_declarations_and_defaults_do_not_take_quadratic_time() {
    // Sizes at which a quadratic form would take minutes; the test timeout is the guard.
    let decls: String = (0..200_000)
        .map(|i| format!(" xmlns:p{i}=\"u{i}\""))
        .collect();
    let doc = format!("<r{decls}>{}</r>", "<a/>".repeat(200_000));
    assert_eq!(text_of(&doc, "count(/r/a)").unwrap(), "200000");
    let attlist: String = (0..200_000).map(|i| format!(" a{i} CDATA \"\"")).collect();
    let doc = format!("<!DOCTYPE r [<!ATTLIST r{attlist}>]><r/>");
    assert_eq!(text_of(&doc, "count(/r/@*)").unwrap(), "200000");
    // An empty declaration (`xmlns:p=""`) is a namespace node in Spark, so every child holds each one of its
    // parent: the budget refuses the large form early.
    let doc = |n: usize| {
        let empties: String = (0..n).map(|i| format!(" xmlns:p{i}=\"\"")).collect();
        format!("<r{empties}>{}</r>", "<a xmlns:q=\"\"/>".repeat(n))
    };
    // `xml`, `q` and the hundred of `r`, on each of a hundred elements.
    let count = "count(//a/namespace::*)";
    assert_eq!(text_of(&doc(100), count).unwrap(), "10200");
    assert!(text_of(&doc(100_000), count).is_err());
}

#[test]
fn string_value_work_is_charged() {
    // 900 nested elements around 2 MiB of text: a string-value per element copies 1.8 GiB.
    let nested = format!(
        "{}{}{}",
        "<a>".repeat(900),
        "t".repeat(2 << 20),
        "</a>".repeat(900)
    );
    assert!(text_of(&nested, "count(//*[string-length(.) > 0])").is_err());
    // Compared in place, nothing is copied.
    assert_eq!(text_of(&nested, "count(//*[. = 'q'])").unwrap(), "0");
    // A node-set against a node-set holds the right side's string-values at once.
    let held = format!(
        "{}{}{}",
        "<a>".repeat(900),
        "t".repeat(100 << 20),
        "</a>".repeat(900)
    );
    assert!(text_of(&held, "string(//a = //a)").is_err());
}

#[test]
fn the_node_visit_bound_is_an_error_not_a_short_answer() {
    let doc = |n: usize| format!("<r>{}</r>", "<a/>".repeat(n));
    assert_eq!(text_of(&doc(2000), "count(//*[//*[.='q']])").unwrap(), "0");
    assert!(text_of(&doc(9000), "count(//*[//*[.='q']])").is_err());
}

#[test]
fn the_entity_byte_bound_counts_what_each_reference_produces() {
    // A 9 MiB literal in an attribute, then two 1-byte entities: under the 16 MiB bound.
    let lit = "x".repeat(9 << 20);
    let doc = format!("<!DOCTYPE a [<!ENTITY e \"y\">]><a v=\"{lit}&e;&e;\"/>");
    assert_eq!(
        text_of(&doc, "string-length(/a/@v)").unwrap(),
        (9 * 1024 * 1024 + 2).to_string()
    );
    // 40 references to a 100 KB entity (4 MB) are fine; 200 (20 MB) are past the bound.
    let one = "z".repeat(100_000);
    let many = |n: usize| {
        format!(
            "<!DOCTYPE a [<!ENTITY one \"{one}\"><!ENTITY many \"{}\">]><a>&many;</a>",
            "&one;".repeat(n)
        )
    };
    assert_eq!(text_of(&many(40), "string-length(/a)").unwrap(), "4000000");
    assert!(text_of(&many(200), "string-length(/a)").is_err());
}

#[test]
fn entity_nesting_stops_at_sixteen_levels() {
    let chain = |n: usize| {
        let mut d = String::from("<!DOCTYPE a [<!ENTITY e0 \"x\">");
        for i in 1..=n {
            d.push_str(&format!("<!ENTITY e{i} \"&e{};\">", i - 1));
        }
        format!("{d}]><a>&e{n};</a>")
    };
    assert_eq!(text_of(&chain(16), "string(/a)").unwrap(), "x");
    assert!(text_of(&chain(17), "string(/a)").is_err());
}

#[test]
fn a_default_attribute_value_is_read_as_an_attribute_value() {
    let doc = "<!DOCTYPE a [<!ENTITY e \"E\"><!ATTLIST a x CDATA \"a&amp;b&e;&#65;\ty\">]><a/>";
    assert_eq!(text_of(doc, "string(/a/@x)").unwrap(), "a&bEA y");
}

#[test]
fn a_character_reference_in_replacement_text_is_data() {
    let doc = "<!DOCTYPE a [<!ENTITY e \"&#38;#60;\">]><a>&e;</a>";
    assert_eq!(text_of(doc, "string(/a)").unwrap(), "<");
}

#[test]
fn a_parameter_entity_reference_and_a_signed_character_reference_are_refused() {
    let pe = "<!DOCTYPE a [<!ENTITY % p \"<!ENTITY e 'v'>\">%p;]><a>&e;</a>";
    assert!(text_of(pe, "string(/a)").is_err());
    assert!(text_of("<a>&#+65;</a>", "string(/a)").is_err());
    assert!(text_of("<a>&#x+41;</a>", "string(/a)").is_err());
    assert_eq!(text_of("<a>&#65;&#x41;</a>", "string(/a)").unwrap(), "AA");
}

#[test]
fn translate_over_long_strings_is_linear() {
    let doc = format!("<r><a>{}</a></r>", "ab".repeat(500_000));
    let out = text_of(&doc, "string-length(translate(/r/a, /r/a, ''))").unwrap();
    assert_eq!(out, "0");
}

#[test]
fn string_values_are_charged_where_they_are_copied() {
    // 200 nested elements around 8 MiB of text: a string-value per element copies 1.6 GiB, past the bound
    // whichever function converts them.
    let nested = format!(
        "{}{}{}",
        "<a>".repeat(200),
        "9".repeat(8 << 20),
        "</a>".repeat(200)
    );
    // `x` equals every `a`, so `!=` finds no differing pair and has to copy them all.
    let doc = format!("<r>{nested}<x>{}</x></r>", "9".repeat(8 << 20));
    for path in [
        "sum(//a)",
        "//a = 1",
        "//a < 'x'",
        "//a != //x",
        "//a < //a",
    ] {
        assert!(text_of(&doc, path).is_err(), "{path}");
    }
}

#[test]
fn relational_comparison_converts_each_node_once() {
    // 20 nested `<a>` around 1 MiB of digits against 3,000 small nodes: 60,000 pairs, which parsed
    // per pair is 60 GB of digits.
    let doc = format!(
        "<r>{}{}{}{}</r>",
        "<a>".repeat(20),
        "1".repeat(1 << 20),
        "</a>".repeat(20),
        "<b>1</b>".repeat(3_000)
    );
    assert_eq!(text_of(&doc, "//a < //b").unwrap(), "false");
    assert_eq!(text_of(&doc, "//b < //a").unwrap(), "true");
    assert_eq!(text_of(&doc, "//b < string(/r)").unwrap(), "true");
}

#[test]
fn a_long_path_of_descendant_steps_compiles_in_linear_time_or_is_refused() {
    let path = "//a".repeat(300_000);
    assert!(text_of("<r><a/></r>", &format!("count({path})")).is_err());
    // Within the bound the folded path still evaluates.
    let path = "//a".repeat(50);
    assert_eq!(
        text_of("<r><a><a/></a></r>", &format!("count({path})")).unwrap(),
        "0"
    );
}

#[test]
fn predefined_references_in_replacement_text_are_charged() {
    // Each use of `e` produces 100,000 bytes out of `&amp;` references only.
    let body = "&amp;".repeat(100_000);
    let doc = |n: usize, attr: bool| {
        let uses = "&e;".repeat(n);
        let root = if attr {
            format!("<a v=\"{uses}\"/>")
        } else {
            format!("<a>{uses}</a>")
        };
        format!("<!DOCTYPE a [<!ENTITY e \"{body}\">]>{root}")
    };
    assert_eq!(
        text_of(&doc(40, false), "string-length(/a)").unwrap(),
        "4000000"
    );
    assert!(text_of(&doc(200, false), "string-length(/a)").is_err());
    assert!(text_of(&doc(200, true), "string-length(/a/@v)").is_err());
}

#[test]
fn the_walk_of_an_empty_string_value_is_charged() {
    // 200 nested `a` around 400,000 empty elements: no text to copy, 80 million nodes to walk.
    let doc = format!(
        "<r>{}{}{}</r>",
        "<a>".repeat(200),
        "<e/>".repeat(400_000),
        "</a>".repeat(200)
    );
    assert!(text_of(&doc, "sum(//a)").is_err());
    assert!(text_of(&doc, "count(//a[. = ''])").is_err());
}

#[test]
fn an_empty_node_set_compares_false_whatever_the_other_side_holds() {
    // Eight nested `a` around 10 MiB: 80 MiB of string-values, past what a comparison holds.
    let doc = format!(
        "<r>{}{}{}</r>",
        "<a>".repeat(8),
        "t".repeat(10 << 20),
        "</a>".repeat(8)
    );
    for op in ["=", "!=", "<", "<=", ">", ">="] {
        for path in [format!("//none {op} //a"), format!("//a {op} //none")] {
            assert_eq!(text_of(&doc, &path).unwrap(), "false", "{path}");
        }
    }
}

#[test]
fn node_set_equality_does_not_compare_every_pair() {
    // 42 million pairs of 10 KiB strings that differ in the last byte: 400 GB if compared pair by
    // pair. The test timeout is the guard.
    let same = "x".repeat(10_239);
    let doc = format!(
        "<r>{}{}</r>",
        format!("<a>{same}a</a>").repeat(6500),
        format!("<b>{same}b</b>").repeat(6500)
    );
    assert_eq!(text_of(&doc, "/r/a = /r/b").unwrap(), "false");
    assert_eq!(text_of(&doc, "/r/a != /r/a").unwrap(), "false");
    assert_eq!(text_of(&doc, "/r/a != /r/b").unwrap(), "true");
}

#[test]
fn node_set_equality_is_existential() {
    let doc = "<r><a>1</a><a>2</a><b>2</b><b>3</b><c>2</c><d>9</d></r>";
    for (path, want) in [
        ("/r/a = /r/b", "true"),
        ("/r/a = /r/d", "false"),
        ("/r/c = /r/c", "true"),
        ("/r/c != /r/c", "false"),
        ("/r/c != /r/b", "true"),
        ("/r/a != /r/c", "true"),
        ("/r/c != /r/a", "true"),
    ] {
        assert_eq!(text_of(doc, path).unwrap(), want, "{path}");
    }
}

#[test]
fn a_sibling_step_does_not_scan_the_siblings_before_it() {
    // 2,000 context nodes at the end of 2 million siblings: 4 billion comparisons if each step
    // searches from the first sibling. The test timeout is the guard.
    let doc = format!("<r>{}</r>", "<a/>".repeat(2_000_000));
    assert_eq!(
        text_of(
            &doc,
            "count(/r/a[position() > 1998000]/following-sibling::*[1])"
        )
        .unwrap(),
        "1999"
    );
}

#[test]
fn a_path_past_the_length_bound_is_an_error() {
    let path = |n: usize| format!("concat('a'{})", ",'a'".repeat(n));
    assert_eq!(text_of("<a/>", &path(1000)).unwrap(), "a".repeat(1001));
    assert!(text_of("<a/>", &path(300_000)).is_err());
}

#[test]
fn the_copy_bound_holds_for_the_conversion_of_the_result() {
    // The predicate copies 1,016 MiB; the string-value of the selected `b` (9 MiB) passes 1 GiB.
    let doc = |b: usize| {
        format!(
            "<r><c>{}{}{}</c><b>{}</b></r>",
            "<a>".repeat(127),
            "9".repeat(8 << 20),
            "</a>".repeat(127),
            "1".repeat(b)
        )
    };
    let path = "/r/b[count(/r/c//a[string-length(.) > 0]) > 0]";
    assert_eq!(text_of(&doc(1), path).unwrap(), "1");
    assert!(text_of(&doc(9 << 20), path).is_err());
    assert!(run_case("xpath_double", Some(&doc(9 << 20)), path).is_err());
}

#[test]
fn a_notation_attribute_type_is_declared_not_refused() {
    let doc = "<!DOCTYPE a [<!NOTATION gif SYSTEM 'g'><!NOTATION png SYSTEM 'p'>\
               <!ATTLIST a fmt NOTATION (gif|png) 'gif'>]><a/>";
    assert_eq!(text_of(doc, "string(/a/@fmt)").unwrap(), "gif");
}

#[test]
fn a_string_literal_in_a_predicate_is_charged_to_the_copy_bound() {
    // 4,000 elements x a 512 KiB literal (under the 1 MiB path bound) copies 2 GiB, past the 1 GiB bound.
    let lit = "x".repeat(1 << 19);
    let doc = format!("<r>{}</r>", "<a/>".repeat(4000));
    assert_eq!(text_of(&doc, "count(//a['x'])").unwrap(), "4000");
    assert_eq!(
        text_of(&doc, &format!("count(//a['{lit}'])")).unwrap_err(),
        ErrorClass::KrishivXpathFailed
    );
}

#[test]
fn a_predicate_xalan_may_treat_as_positional_keeps_the_local_name_match() {
    let doc = "<r><p:x xmlns:p=\"u\"><y/></p:x></r>";
    assert_eq!(text_of(doc, "count(//x[y or false()])").unwrap(), "1");
}

/// Spark 4.2.1 runs: parentheses make a predicate maybe positional, a filtered or continued path does not.
#[test]
fn parentheses_keep_the_local_name_match_and_a_path_with_a_base_does_not() {
    let doc = "<r><p:x xmlns:p=\"u\"><y><w>q</w></y></p:x></r>";
    for (predicate, count) in [
        ("(y)", "1"),
        ("(y|z)", "1"),
        ("y|z", "1"),
        ("(y) = \"q\"", "1"),
        ("y = (\"q\")", "1"),
        ("boolean((y))", "1"),
        ("count((y)) > 0", "1"),
        ("y = \"q\"", "0"),
        ("(y)[1]", "0"),
        ("(y)/w", "0"),
        ("(y|z)/w = \"q\"", "0"),
        ("string((y)[1]//w) = \"q\"", "0"),
        ("(//w)[1]", "0"),
    ] {
        let expr = format!("count(//x[{predicate}])");
        assert_eq!(text_of(doc, &expr).unwrap(), count, "{expr}");
    }
}
