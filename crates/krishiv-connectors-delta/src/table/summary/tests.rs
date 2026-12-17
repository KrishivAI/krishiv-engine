// SPDX-License-Identifier: Apache-2.0
//! The merge of files' statistics, one guard at a time.

use super::*;

const COLUMNS: [(&str, Option<Bound>); 6] = [
    ("ti", Some(Bound::Byte)),
    ("si", Some(Bound::Short)),
    ("i", Some(Bound::Integer)),
    ("l", Some(Bound::Long)),
    ("d", Some(Bound::Date)),
    ("s", None),
];

fn summarizer() -> Summarizer {
    Summarizer::new(
        COLUMNS.map(|(n, _)| n.to_owned()).to_vec(),
        COLUMNS.map(|(n, _)| format!("col-{n}")).to_vec(),
        COLUMNS
            .map(|(_, bound)| Column {
                bound,
                values: Some(0),
                range: Range::Empty,
            })
            .to_vec(),
    )
}

/// The statistics of a file whose column `name` has `nulls`, `min` and `max`.
fn stats(name: &str, nulls: i64, min: &str, max: &str) -> String {
    format!(
        r#"{{"numRecords":4,"minValues":{{"col-{name}":{min}}},"maxValues":{{"col-{name}":{max}}},"nullCount":{{"col-{name}":{nulls}}}}}"#
    )
}

/// The summary of files without a deletion vector, of four rows each.
fn merged(files: &[&str]) -> Summary {
    let mut s = summarizer();
    for f in files {
        s.file(Some(4), None, Some(f));
    }
    s.finish()
}

fn longs(min: i64, max: i64) -> Option<(Literal, Literal)> {
    Some((Literal::Long(min), Literal::Long(max)))
}

#[test]
fn counts_and_bounds_merge_over_the_files() {
    let s = merged(&[
        &stats("l", 1, "-3", "5"),
        &stats("l", 0, "2", "9"),
        &stats("l", 4, "null", "null"),
    ]);
    assert_eq!(s.count("l"), Some(Literal::Long(7)));
    assert_eq!(s.bounds("l"), longs(-3, 9));
    // Absent from the files, and not a column.
    for other in ["i", "col-l", "x"] {
        assert_eq!(s.count(other), None);
        assert_eq!(s.bounds(other), None);
    }
}

#[test]
fn no_row_gives_zero_and_null() {
    let mut s = summarizer();
    // A file without a row, whose statistics are not looked at.
    s.file(Some(0), None, None);
    let s = s.finish();
    assert_eq!(s.count("s"), Some(Literal::Long(0)));
    assert_eq!(s.bounds("s"), None);
    for (name, t) in [
        ("ti", krishiv_types::DataType::Byte),
        ("si", krishiv_types::DataType::Short),
        ("i", krishiv_types::DataType::Integer),
        ("l", krishiv_types::DataType::Long),
        ("d", krishiv_types::DataType::Date),
    ] {
        let null = Literal::Null(Some(t));
        assert_eq!(s.bounds(name), Some((null.clone(), null)));
    }
}

#[test]
fn bigints_are_read_as_64_bits() {
    let above = (1_i64 << 53) + 1;
    assert_eq!(
        merged(&[&stats("l", 0, &i64::MIN.to_string(), &i64::MAX.to_string())]).bounds("l"),
        longs(i64::MIN, i64::MAX)
    );
    assert_eq!(
        merged(&[&stats("l", 0, &above.to_string(), &above.to_string())]).bounds("l"),
        longs(above, above)
    );
    for other in [
        "1.0",
        "1e2",
        "9223372036854775808",
        "\"1\"",
        "true",
        "[1]",
        "{\"a\":1}",
    ] {
        let s = merged(&[&stats("l", 0, "0", other)]);
        assert_eq!(s.bounds("l"), None, "{other}");
        assert_eq!(s.count("l"), Some(Literal::Long(4)), "{other}");
    }
}

#[test]
fn a_bound_the_type_does_not_hold_proves_nothing() {
    for (name, max, over) in [
        ("ti", Literal::Byte(127), "128"),
        ("si", Literal::Short(32767), "32768"),
        ("i", Literal::Integer(2_147_483_647), "2147483648"),
    ] {
        let fits = match &max {
            Literal::Byte(v) => v.to_string(),
            Literal::Short(v) => v.to_string(),
            Literal::Integer(v) => v.to_string(),
            _ => unreachable!(),
        };
        let bounds = merged(&[&stats(name, 0, "0", &fits)]).bounds(name);
        assert_eq!(bounds.map(|b| b.1), Some(max));
        assert_eq!(merged(&[&stats(name, 0, "0", over)]).bounds(name), None);
    }
    assert_eq!(merged(&[&stats("l", 0, "2", "1")]).bounds("l"), None);
}

#[test]
fn dates_are_read_strictly() {
    let date = |text: &str| {
        let text = format!("\"{text}\"");
        merged(&[&stats("d", 0, &text, &text)])
            .bounds("d")
            .map(|b| b.0)
    };
    assert_eq!(date("1970-01-01"), Some(Literal::Date(0)));
    assert_eq!(date("2024-02-29"), Some(Literal::Date(19_782)));
    assert_eq!(date("0001-01-01"), Some(Literal::Date(-719_162)));
    for other in [
        "2023-02-29",
        "2024-2-09",
        "+2024-02-9",
        "12024-02-09",
        "2024-02-09T00:00:00",
        "2024/02/09",
        "",
    ] {
        assert_eq!(date(other), None, "{other}");
    }
}

#[test]
fn a_bound_in_the_other_form_proves_nothing() {
    // A date string on an integer column, and a number on a date column.
    let s = merged(&[&stats("l", 0, "\"2020-01-01\"", "\"2020-01-02\"")]);
    assert_eq!(s.bounds("l"), None);
    assert_eq!(s.count("l"), Some(Literal::Long(4)));
    let s = merged(&[&stats("d", 0, "1", "2")]);
    assert_eq!(s.bounds("d"), None);
    assert_eq!(s.count("d"), Some(Literal::Long(4)));
    // One form for the minimum and the other for the maximum.
    assert_eq!(
        merged(&[&stats("d", 0, "\"1970-01-01\"", "2")]).bounds("d"),
        None
    );
    assert_eq!(
        merged(&[&stats("l", 0, "0", "\"1970-01-03\"")]).bounds("l"),
        None
    );
}

#[test]
fn a_date_string_is_not_a_null_count() {
    let file = r#"{"numRecords":4,"minValues":{"col-l":1},"maxValues":{"col-l":2},"nullCount":{"col-l":"1970-01-01"}}"#;
    let s = merged(&[file]);
    assert_eq!(s.bounds("l"), None);
    assert_eq!(s.count("l"), None);
}

#[test]
fn a_file_without_the_statistic_ends_the_column() {
    let whole = stats("l", 0, "1", "2");
    let no_nulls = r#"{"numRecords":4,"minValues":{"col-l":1},"maxValues":{"col-l":2}}"#;
    let no_max = r#"{"numRecords":4,"minValues":{"col-l":1},"nullCount":{"col-l":0}}"#;
    for (other, count) in [
        (no_nulls, None),
        (no_max, Some(Literal::Long(8))),
        (r#"{"numRecords":4}"#, None),
        // More NULLs than rows, and fewer than none.
        (&stats("l", 5, "1", "2"), None),
        (&stats("l", -1, "1", "2"), None),
    ] {
        // In either order: a later whole file does not bring the column back.
        for files in [[whole.as_str(), other], [other, whole.as_str()]] {
            let s = merged(&files);
            assert_eq!(s.bounds("l"), None, "{other}");
            assert_eq!(s.count("l"), count, "{other}");
        }
    }
}

#[test]
fn statistics_that_are_missing_loose_or_broken_end_every_column() {
    let whole = stats("l", 0, "1", "2");
    let loose = whole.replacen('{', r#"{"tightBounds":false,"#, 1);
    let late = format!(
        "{},\"tightBounds\":false}}",
        whole.strip_suffix('}').unwrap()
    );
    for other in [
        None,
        Some(loose.as_str()),
        Some(&late),
        Some("{"),
        Some("[]"),
        Some("{} x"),
    ] {
        let mut s = summarizer();
        s.file(Some(4), None, Some(&whole));
        s.file(Some(4), None, other);
        let s = s.finish();
        assert_eq!((s.count("l"), s.bounds("l")), (None, None), "{other:?}");
    }
    let mut s = summarizer();
    s.file(None, None, Some(&whole));
    assert_eq!(s.finish().count("l"), None);
    for tight in ["true", "null"] {
        let text = whole.replacen('{', &format!(r#"{{"tightBounds":{tight},"#), 1);
        assert_eq!(merged(&[&text]).bounds("l"), longs(1, 2));
    }
}

#[test]
fn a_deletion_vector_ends_the_bounds_and_leaves_sure_counts() {
    for (nulls, deleted, count) in [
        (0, 1, Some(3)),
        (4, 1, Some(0)),
        // Which rows were deleted is not known.
        (2, 1, None),
        (2, 4, Some(0)),
        // More deleted than there are.
        (0, 5, None),
    ] {
        let mut s = summarizer();
        s.file(Some(4), Some(deleted), Some(&stats("l", nulls, "1", "2")));
        let s = s.finish();
        assert_eq!(s.count("l"), count.map(Literal::Long), "{nulls} {deleted}");
        assert_eq!(s.bounds("l"), None);
    }
}

#[test]
fn columns_are_found_in_any_order_and_by_escaped_names() {
    let s = merged(&[
        r#"{"maxValues":{"col-d":"1970-01-03","x":{"y":1},"col-i":7,"col-ti":1},"nullCount":{"x":[1],"col-d":0,"col-i":0,"col-ti":0,"col-s":3},"extra":{"a":[1,{}]},"minValues":{"col-i":6,"col-ti":0,"col-d":"1970-01-02"}}"#,
    ]);
    assert_eq!(
        s.bounds("i"),
        Some((Literal::Integer(6), Literal::Integer(7)))
    );
    assert_eq!(s.bounds("ti"), Some((Literal::Byte(0), Literal::Byte(1))));
    assert_eq!(s.bounds("d"), Some((Literal::Date(1), Literal::Date(2))));
    assert_eq!(s.count("s"), Some(Literal::Long(1)));
}
