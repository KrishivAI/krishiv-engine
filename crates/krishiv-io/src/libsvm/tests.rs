// SPDX-License-Identifier: Apache-2.0
//! Line parsing against the cases of `tests/fixtures/spark-4.2.0/libsvm.json`.

use super::decode::{Point, line_text, parse_line};

fn point(line: &str) -> Point {
    parse_line(line)
        .ok()
        .flatten()
        .unwrap_or_else(|| panic!("no row from {line:?}"))
}

fn message(line: &str) -> String {
    match parse_line(line) {
        Err(e) => e.to_string(),
        Ok(p) => panic!("{line:?} parsed as {p:?}"),
    }
}

#[test]
fn parses_one_based_indices() {
    let p = point("  1d 1:2.5 3:-1e3  ");
    assert_eq!(p.indices, [0, 2]);
    assert_eq!(p.values, [2.5, -1000.0]);
    assert!((p.label - 1.0).abs() < f64::EPSILON);
    assert!(point("NaN").label.is_nan());
    assert!(point("-Infinity 1:1").label.is_infinite());
}

#[test]
fn skips_blank_lines_and_comments() {
    assert!(matches!(parse_line("   "), Ok(None)));
    assert!(matches!(parse_line(" # 1 1:1"), Ok(None)));
}

#[test]
fn refuses_what_spark_refuses() {
    assert!(message("a 1:1").contains("For input string: \"a\""));
    assert!(message("inf").contains("For input string"));
    assert!(message("1\t1:1").contains("For input string"));
    assert!(message("1 2").contains("Index 1 out of bounds for length 1"));
    assert!(message("1 3:1 2:1").contains("found current=1, previous=2"));
    assert!(message("1 0:1").contains("found current=-1, previous=-1"));
}

#[test]
fn strips_the_byte_order_mark_of_the_file_only() {
    assert_eq!(line_text(b"\xEF\xBB\xBF1", 0), "1");
    assert_eq!(line_text(b"\xEF\xBB\xBF1", 4), "\u{feff}1");
}
