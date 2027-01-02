// SPDX-License-Identifier: Apache-2.0
//! The pruning rule on statistics as a log holds them; the files a merge then skips are in
//! `mv/tests/delta_apply.rs`.

use serde_json::json;

use super::*;

fn integers(kind: Kind, values: &[i64]) -> Column {
    Column {
        physical: "c".to_owned(),
        kind,
        values: Values::Integers(values.iter().copied().collect()),
        null: false,
    }
}

fn strings(values: &[&str]) -> Column {
    Column {
        physical: "c".to_owned(),
        kind: Kind::String,
        values: Values::Strings(values.iter().map(|v| (*v).to_owned()).collect()),
        null: false,
    }
}

fn bounds(min: &Value, max: &Value) -> Value {
    json!({"numRecords": 3, "minValues": {"c": min}, "maxValues": {"c": max}, "nullCount": {"c": 0}})
}

#[test]
fn an_integer_prunes_outside_both_bounds_and_only_there() {
    let stats = bounds(&json!(10), &json!(20));
    for (values, held) in [
        (&[9_i64][..], false),
        (&[10], true),
        (&[20], true),
        (&[21], false),
        (&[9, 21], false),
        (&[9, 15, 21], true),
    ] {
        assert_eq!(
            integers(Kind::Integer, values).may_hold(&stats),
            held,
            "{values:?}"
        );
    }
    let long = bounds(&json!(i64::MAX - 1), &json!(i64::MAX));
    assert!(!integers(Kind::Integer, &[i64::MAX - 2]).may_hold(&long));
}

#[test]
fn a_bound_that_is_missing_unreadable_or_reversed_keeps_the_file() {
    let c = integers(Kind::Integer, &[5]);
    for stats in [
        json!({}),
        json!({"numRecords": 3}),
        json!({"minValues": {"other": 9}, "maxValues": {"other": 9}}),
        bounds(&json!("x"), &json!("y")),
        bounds(&json!(1.5), &json!(2.5)),
        bounds(&Value::Null, &Value::Null),
        bounds(&json!(9), &json!(1)),
    ] {
        assert!(c.may_hold(&stats), "{stats}");
    }
    // One side is enough to prune.
    assert!(!c.may_hold(&json!({"minValues": {"c": 6}})));
    assert!(!c.may_hold(&json!({"maxValues": {"c": 4}})));
    let probes = Probes { columns: vec![c] };
    assert!(probes.may_hold("not json"));
    assert!(probes.may_hold(""));
}

#[test]
fn a_cut_string_bound_never_hides_a_value() {
    // The real maximum may be "abcdef", cut to "abc" by a writer that adds no tie-breaker.
    let cut = bounds(&json!("abb"), &json!("abc"));
    assert!(strings(&["abcdef"]).may_hold(&cut));
    assert!(strings(&["abc"]).may_hold(&cut));
    assert!(strings(&["abbz"]).may_hold(&cut));
    assert!(!strings(&["abd"]).may_hold(&cut));
    assert!(!strings(&["ab"]).may_hold(&cut));
    assert!(!strings(&["aba", "abd"]).may_hold(&cut));
    assert!(strings(&["aba", "abcz", "abd"]).may_hold(&cut));
    // The order is that of the bytes, as the statistics': U+FFFF is below U+10000.
    let wide = bounds(&json!("a"), &json!("\u{10000}"));
    assert!(strings(&["\u{ffff}"]).may_hold(&wide));
    // The empty string is a value, and a bound.
    assert!(!strings(&[""]).may_hold(&cut));
    assert!(strings(&[""]).may_hold(&bounds(&json!(""), &json!("z"))));
}

/// delta-spark's own cut of long values, over every value it could have been cut from.
#[test]
fn delta_sparks_cut_bounds_hold_every_value_they_stand_for() {
    use crate::write::stats::{truncate_max, truncate_min};
    let letters = [
        'a',
        '\u{7f}',
        '\u{e9}',
        '\u{ffff}',
        '\u{10000}',
        '\u{10ffff}',
    ];
    let mut values = vec![String::new()];
    for _ in 0..4 {
        let longer: Vec<String> = values
            .iter()
            .flat_map(|v| letters.iter().map(move |l| format!("{v}{l}")))
            .collect();
        values.extend(longer);
        values.sort();
        values.dedup();
    }
    for v in &values {
        for prefix in 1..4 {
            let min = truncate_min(v, prefix).map_or(Value::Null, Value::String);
            let max = truncate_max(v, prefix).map_or(Value::Null, Value::String);
            assert!(
                strings(&[v]).may_hold(&bounds(&min, &max)),
                "{v:?} at {prefix}"
            );
        }
    }
}

#[test]
fn dates_and_timestamps_prune_with_a_millisecond_to_spare() {
    let day = bounds(&json!("1970-01-02"), &json!("1970-01-03"));
    assert!(!integers(Kind::Date, &[0]).may_hold(&day));
    assert!(integers(Kind::Date, &[1]).may_hold(&day));
    assert!(integers(Kind::Date, &[2]).may_hold(&day));
    assert!(!integers(Kind::Date, &[3]).may_hold(&day));

    // 1 s and 2 s after the epoch; a value of 2.000999 s is written as 2.000.
    let zoned = bounds(
        &json!("1970-01-01T01:00:01.000+01:00"),
        &json!("1970-01-01T00:00:02.000Z"),
    );
    let ntz = bounds(
        &json!("1970-01-01T00:00:01.000"),
        &json!("1970-01-01T00:00:02.000"),
    );
    for (kind, stats) in [(Kind::Timestamp, &zoned), (Kind::TimestampNtz, &ntz)] {
        assert!(integers(kind, &[2_000_999]).may_hold(stats), "{kind:?}");
        assert!(integers(kind, &[1_000_000]).may_hold(stats), "{kind:?}");
        assert!(!integers(kind, &[2_001_001]).may_hold(stats), "{kind:?}");
        assert!(!integers(kind, &[998_999]).may_hold(stats), "{kind:?}");
    }
    // A zoned column's text without a zone says nothing.
    assert!(integers(Kind::Timestamp, &[9_000_000]).may_hold(&ntz));
}

#[test]
fn a_null_is_left_out_only_by_a_null_count_of_zero() {
    let mut c = integers(Kind::Integer, &[]);
    c.null = true;
    let mut stats = bounds(&json!(1), &json!(2));
    assert!(!c.may_hold(&stats));
    stats["nullCount"]["c"] = json!(1);
    assert!(c.may_hold(&stats));
    stats["nullCount"] = json!({});
    assert!(c.may_hold(&stats));
}

#[test]
fn a_floating_point_a_collated_and_a_char_column_never_prune() {
    let nullable = |t: DataType| StructField::nullable("c", t);
    assert_eq!(Kind::of(&nullable(DataType::DOUBLE)), None);
    assert_eq!(Kind::of(&nullable(DataType::FLOAT)), None);
    assert_eq!(Kind::of(&nullable(DataType::BINARY)), None);
    assert_eq!(Kind::of(&nullable(DataType::STRING)), Some(Kind::String));
    let with = |key: &str, value: &str| {
        nullable(DataType::STRING)
            .with_metadata([(key.to_owned(), MetadataValue::String(value.to_owned()))])
    };
    assert_eq!(
        Kind::of(&with("__CHAR_VARCHAR_TYPE_STRING", "char(4)")),
        None
    );
    assert_eq!(
        Kind::of(&with("__CHAR_VARCHAR_TYPE_STRING", "varchar(4)")),
        Some(Kind::String)
    );
    assert_eq!(Kind::of(&with("__COLLATIONS", "icu.UNICODE_CI")), None);
}

/// Arrow's sort numbers rows with 32 bits, and fails or wraps past them.
#[test]
fn more_rows_than_arrow_can_sort_are_not_sorted() {
    let rows = |n: usize| {
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(n));
        let schema = Arc::new(arrow_schema::Schema::empty());
        RecordBatch::try_new_with_options(schema, Vec::new(), &options).unwrap()
    };
    let most = u32::MAX as usize;
    assert_eq!(sortable_rows(&[rows(most - 1), rows(1)]), Some(most));
    assert_eq!(sortable_rows(&[rows(most), rows(1)]), None);
    assert_eq!(sortable_rows(&[]), Some(0));
}

#[test]
fn a_batch_keeps_only_the_strings_it_shows() {
    let long = "a string too long to be stored in its view";
    let all: ArrayRef = Arc::new(arrow_array::StringViewArray::from(vec![long; 10_000]));
    let all = RecordBatch::try_from_iter([("s", all)]).unwrap();
    let part = own_views(all.slice(10, 2)).unwrap();
    assert_eq!(part, all.slice(10, 2));
    assert!(part.get_array_memory_size() * 100 < all.get_array_memory_size());
}
