// SPDX-License-Identifier: Apache-2.0
//! `mode`, `encoding`, comment lines and lone surrogates of JSON reads (acceptance S4-R-5). Expected
//! values are from Spark 3.5.9, 4.0.5, 4.1.4, 4.2.0 and 4.3.0 runs.

use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use serde_json::json;

use super::options::{JsonOptions, Mode};
use super::tests::{ddl, infer, options, options_under, read, rows_of};
use crate::request::ScanRequest;

#[test]
fn mode_names_are_any_case_and_any_other_text_is_permissive() {
    for (name, want) in [
        ("failfast", Mode::FailFast),
        ("DropMalformed", Mode::DropMalformed),
        ("permissive", Mode::Permissive),
        ("NONSENSE", Mode::Permissive),
        ("", Mode::Permissive),
        (" FAILFAST", Mode::Permissive),
        ("FAIL_FAST", Mode::Permissive),
    ] {
        let parsed = JsonOptions::new(&options(&json!({"mode": name})), false).expect("mode");
        assert_eq!(parsed.mode, want, "{name:?}");
    }
}

#[test]
fn encodings_are_spark_4_names_unless_java_charsets_are_on() {
    for (writing, class) in [(false, "`JSONOptionsInRead`"), (true, "`JSONOptions`")] {
        let o = options(&json!({"encoding": "latin1"}));
        let e = JsonOptions::new(&o, writing).expect_err("latin1");
        assert_eq!(e.error_class(), ErrorClass::InvalidParameterValueCharset);
        assert!(e.to_string().contains(class), "{e}");
        JsonOptions::new(
            &options(&json!({"charset": "Iso-8859-1", "lineSep": "\n"})),
            writing,
        )
        .expect("a name");
    }
    let o = options_under(
        &json!({"encoding": "latin1", "lineSep": "\n"}),
        &json!({"spark.sql.legacy.javaCharsets": "true"}),
    );
    JsonOptions::new(&o, false).expect("a Java alias");
}

#[test]
fn a_line_holding_only_comments_gives_no_row() {
    let text = b"// c\n{\"id\":1}\n/* d */\n  \n{\"id\":2} // t\n/* e */ {\"id\":3}\n/* open\n#x\n";
    let o = options(&json!({"allowComments": "true"}));
    let schema = ddl("id int, _corrupt_record string");
    let got = read(text, &o, &ScanRequest::all(Arc::clone(&schema))).expect("read");
    let row =
        |id: Option<&str>, bad: Option<&str>| vec![id.map(str::to_owned), bad.map(str::to_owned)];
    assert_eq!(
        rows_of(&got),
        [
            row(Some("1"), None),
            row(Some("2"), None),
            row(Some("3"), None),
            row(None, Some("/* open")),
            row(None, Some("#x")),
        ]
    );
    let inferred = infer(b"// c\n{\"id\":1}\n", &o).expect("infer");
    let names: Vec<&str> = inferred
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(names, ["id"]);
}

#[test]
fn a_line_comment_ends_at_a_carriage_return_too() {
    let o = options(&json!({"allowComments": "true", "lineSep": "\n"}));
    let all = ScanRequest::all(ddl("id int"));
    let got = read(b"// c\r{\"id\":1}\n{\"id\":2} // d\r\n// e\r\n", &o, &all).expect("read");
    assert_eq!(
        rows_of(&got),
        [[Some("1".to_owned())], [Some("2".to_owned())]]
    );
}

#[test]
fn a_lone_surrogate_in_a_value_reads_as_a_question_mark() {
    let text = concat!(
        "{\"n\":\"\\ud800\"}\n",
        "{\"n\":\"a\\udc00b\"}\n",
        "{\"n\":\"\\ud800\\ud800\"}\n",
        "{\"\\ud800\":1}\n",
        "{\"n\":\"\\ud83d\\ude00\"}\n",
        "{\"n\":\"\\ud800\\u0041\\ud800x\\ud800\\ud83d\\ude00\"}\n",
    );
    let schema = ddl("n string, _corrupt_record string");
    let got = read(
        text.as_bytes(),
        &options(&json!({})),
        &ScanRequest::all(schema),
    )
    .expect("read");
    let value = |v: &str| vec![Some(v.to_owned()), None];
    assert_eq!(
        rows_of(&got),
        [
            value("?"),
            value("a?b"),
            value("??"),
            // A lone surrogate in a field name leaves the record malformed (Spark 4.x).
            vec![None, Some("{\"\\ud800\":1}".to_owned())],
            value("\u{1f600}"),
            value("?A?x?\u{1f600}"),
        ]
    );
}
