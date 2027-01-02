// SPDX-License-Identifier: Apache-2.0
//! The pruning rule on statistics as a log holds them; the files a merge then skips are in
//! `mv/tests/delta_apply.rs`.

use serde_json::json;

use super::*;

impl Column {
    /// Whether a file with the statistics `stats` can hold one of the values.
    fn holds(&self, stats: &Value) -> bool {
        self.may_hold(&self.bounds(stats))
    }
}

fn integers(kind: Kind, values: &[i64]) -> Column {
    Column {
        name: "c".to_owned(),
        data_type: ArrowType::Int64,
        physical: "c".to_owned(),
        kind,
        values: Values::Integers(values.iter().copied().collect()),
        null: false,
    }
}

fn strings(values: &[&str]) -> Column {
    Column {
        name: "c".to_owned(),
        data_type: ArrowType::Utf8View,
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
            integers(Kind::Integer, values).holds(&stats),
            held,
            "{values:?}"
        );
    }
    let long = bounds(&json!(i64::MAX - 1), &json!(i64::MAX));
    assert!(!integers(Kind::Integer, &[i64::MAX - 2]).holds(&long));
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
        assert!(c.holds(&stats), "{stats}");
    }
    for values in [&["b"][..], &["zz"], &["0"]] {
        assert!(
            strings(values).holds(&bounds(&json!("z"), &json!("a"))),
            "{values:?}"
        );
    }
    // One side is enough to prune.
    assert!(!c.holds(&json!({"minValues": {"c": 6}})));
    assert!(!c.holds(&json!({"maxValues": {"c": 4}})));
    let probes = Probes {
        columns: vec![c],
        rows: None,
    };
    assert!(probes.may_hold("not json"));
    assert!(probes.may_hold(""));
}

#[test]
fn a_cut_string_bound_never_hides_a_value() {
    // The real maximum may be "abcdef", cut to "abc" by a writer that adds no tie-breaker.
    let cut = bounds(&json!("abb"), &json!("abc"));
    assert!(strings(&["abcdef"]).holds(&cut));
    assert!(strings(&["abc"]).holds(&cut));
    assert!(strings(&["abbz"]).holds(&cut));
    assert!(!strings(&["abd"]).holds(&cut));
    assert!(!strings(&["ab"]).holds(&cut));
    assert!(!strings(&["aba", "abd"]).holds(&cut));
    assert!(strings(&["aba", "abcz", "abd"]).holds(&cut));
    // The order is that of the bytes, as the statistics': U+FFFF is below U+10000.
    let wide = bounds(&json!("a"), &json!("\u{10000}"));
    assert!(strings(&["\u{ffff}"]).holds(&wide));
    // The empty string is a value, and a bound.
    assert!(!strings(&[""]).holds(&cut));
    assert!(strings(&[""]).holds(&bounds(&json!(""), &json!("z"))));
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
                strings(&[v]).holds(&bounds(&min, &max)),
                "{v:?} at {prefix}"
            );
        }
    }
}

#[test]
fn dates_and_timestamps_prune_with_a_millisecond_to_spare() {
    let day = bounds(&json!("1970-01-02"), &json!("1970-01-03"));
    assert!(!integers(Kind::Date, &[0]).holds(&day));
    assert!(integers(Kind::Date, &[1]).holds(&day));
    assert!(integers(Kind::Date, &[2]).holds(&day));
    assert!(!integers(Kind::Date, &[3]).holds(&day));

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
        assert!(integers(kind, &[2_000_999]).holds(stats), "{kind:?}");
        assert!(integers(kind, &[1_000_000]).holds(stats), "{kind:?}");
        assert!(!integers(kind, &[2_001_001]).holds(stats), "{kind:?}");
        assert!(!integers(kind, &[998_999]).holds(stats), "{kind:?}");
    }
    // A zoned column's text without a zone says nothing.
    assert!(integers(Kind::Timestamp, &[9_000_000]).holds(&ntz));
}

#[test]
fn a_null_is_left_out_only_by_a_null_count_of_zero() {
    let mut c = integers(Kind::Integer, &[]);
    c.null = true;
    let mut stats = bounds(&json!(1), &json!(2));
    assert!(!c.holds(&stats));
    stats["nullCount"]["c"] = json!(1);
    assert!(c.holds(&stats));
    stats["nullCount"] = json!({});
    assert!(c.holds(&stats));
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

/// The probes for whole rows of an integer `a` and a string `b`.
fn pairs(rows: &[(Option<i64>, Option<&str>)]) -> Probes {
    let a = Cells::Integers(rows.iter().map(|r| r.0).collect());
    let b = Cells::Strings(rows.iter().map(|r| r.1).collect());
    let column = |physical: &str, kind, values, null| Column {
        name: physical.to_owned(),
        data_type: if kind == Kind::String {
            ArrowType::Utf8View
        } else {
            ArrowType::Int64
        },
        physical: physical.to_owned(),
        kind,
        values,
        null,
    };
    Probes {
        columns: vec![
            column(
                "a",
                Kind::Integer,
                values(&a),
                rows.iter().any(|r| r.0.is_none()),
            ),
            column(
                "b",
                Kind::String,
                values(&b),
                rows.iter().any(|r| r.1.is_none()),
            ),
        ],
        rows: Some(Rows::new(vec![a, b]).unwrap()),
    }
}

fn file(a: (i64, i64), b: (&str, &str), nulls: (u64, u64)) -> String {
    json!({
        "minValues": {"a": a.0, "b": b.0},
        "maxValues": {"a": a.1, "b": b.1},
        "nullCount": {"a": nulls.0, "b": nulls.1},
    })
    .to_string()
}

#[test]
fn a_file_is_read_only_for_a_row_inside_all_its_ranges() {
    let probes = pairs(&[(Some(1), Some("x")), (Some(9), Some("b"))]);
    // Each column alone finds a value here, and no row is in both ranges.
    assert!(!probes.may_hold(&file((0, 5), ("a", "c"), (0, 0))));
    assert!(probes.may_hold(&file((0, 5), ("a", "y"), (0, 0))));
    assert!(probes.may_hold(&file((5, 9), ("a", "c"), (0, 0))));
    // A maximum may be cut, so what starts with it counts as in it.
    let long = pairs(&[(Some(1), Some("cde")), (Some(9), Some("a"))]);
    assert!(long.may_hold(&file((0, 5), ("a", "c"), (0, 0))));
    // Nor with bounds the wrong way round, in the first column or another.
    assert!(probes.may_hold(&file((5, 9), ("z", "a"), (0, 0))));
    assert!(probes.may_hold(&file((9, 5), ("w", "y"), (0, 0))));
    // Without bounds a column leaves nothing out.
    assert!(probes.may_hold(r#"{"minValues": {"a": 0}, "maxValues": {"a": 5}}"#));
    assert!(probes.may_hold("{}"));
}

#[test]
fn a_row_with_a_null_is_looked_for_where_a_null_may_be() {
    let probes = pairs(&[(None, Some("x")), (Some(9), None), (Some(3), Some("a"))]);
    assert!(probes.may_hold(&file((4, 5), ("w", "y"), (1, 0))));
    assert!(!probes.may_hold(&file((4, 5), ("w", "y"), (0, 1))));
    assert!(probes.may_hold(&file((8, 9), ("w", "y"), (0, 1))));
    assert!(!probes.may_hold(&file((8, 9), ("w", "y"), (1, 0)).replace('w', "y")));
}

/// Every small file against every row it may hold: the test by rows never skips one that a test of
/// each row alone keeps, and skips each it leaves out.
#[test]
fn the_order_of_the_rows_hides_none_of_them() {
    let texts = ["", "a", "ab", "b", "c"];
    let mut rows = Vec::new();
    for a in [None, Some(0), Some(1), Some(1), Some(3)] {
        for b in [None, Some("a"), Some("ab"), Some("c")] {
            rows.push((a, b));
        }
    }
    for step in 1..rows.len() {
        let some: Vec<_> = rows.iter().rev().step_by(step).copied().collect();
        let probes = pairs(&some);
        for (min, max) in [(0, 0), (0, 1), (1, 2), (2, 2), (2, 3), (4, 9)] {
            for (i, low) in texts.iter().enumerate() {
                for high in &texts[i..] {
                    for nulls in [(0, 0), (0, 1), (1, 0), (1, 1)] {
                        let by_hand = some.iter().any(|(a, b)| {
                            a.map_or(nulls.0 > 0, |a| (min..=max).contains(&a))
                                && b.map_or(nulls.1 > 0, |b| {
                                    b >= *low && (b <= *high || b.starts_with(high))
                                })
                        });
                        let file = file((min, max), (low, high), nulls);
                        assert_eq!(probes.may_hold(&file), by_hand, "{some:?} in {file}");
                    }
                }
            }
        }
    }
}

#[test]
fn a_file_with_too_many_rows_to_test_is_read() {
    let row = (Some(1), Some("x"));
    let other = file((0, 5), ("a", "c"), (0, 0));
    // The column `b` alone does not leave the file out.
    let with = |n: usize| {
        let mut rows = vec![row; n];
        rows.push((Some(9), Some("b")));
        pairs(&rows)
    };
    assert!(!with(ROWS_PER_FILE).may_hold(&other));
    assert!(with(ROWS_PER_FILE + 1).may_hold(&other));
}

/// The test of a file's pages names the values by the table's name and type, and a NULL beside them.
#[test]
fn the_pages_are_tested_for_the_values_in_the_type_of_the_column() {
    let path = || ColumnPath::new("c");
    let any_of = |values: Vec<ScalarValue>| PushdownExpr::In {
        column: path(),
        values,
        collation: Collation::Utf8Binary,
    };
    for (data_type, literal) in [
        (ArrowType::Int8, ScalarValue::Int8(5)),
        (ArrowType::Int16, ScalarValue::Int16(5)),
        (ArrowType::Int32, ScalarValue::Int32(5)),
        (ArrowType::Int64, ScalarValue::Int64(5)),
        (ArrowType::Date32, ScalarValue::Date32(5)),
        (
            ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ScalarValue::TimestampMicros(5),
        ),
    ] {
        let mut c = integers(Kind::Integer, &[5]);
        c.physical = "col-1234".to_owned();
        c.data_type = data_type;
        assert_eq!(c.predicate(), Some(any_of(vec![literal])));
    }
    // A type without a literal is not tested.
    let mut c = integers(Kind::Integer, &[5]);
    c.data_type = ArrowType::Timestamp(TimeUnit::Nanosecond, None);
    assert_eq!(c.predicate(), None);

    let mut c = strings(&["b", "a"]);
    let texts = any_of(vec![
        ScalarValue::Utf8("a".to_owned()),
        ScalarValue::Utf8("b".to_owned()),
    ]);
    assert_eq!(c.predicate(), Some(texts.clone()));
    c.null = true;
    let null = PushdownExpr::IsNull(path());
    assert_eq!(
        c.predicate(),
        Some(PushdownExpr::Or(vec![texts, null.clone()]))
    );
    c.values = Values::Strings(BTreeSet::new());
    assert_eq!(c.predicate(), Some(null));
    c.null = false;
    assert_eq!(c.predicate(), None);
}

#[test]
fn many_values_are_tested_as_the_range_they_lie_in() {
    let count = i64::try_from(LITERALS).unwrap();
    let all: Vec<i64> = (0..=count).map(|i| i * 3).collect();
    let few = integers(Kind::Integer, &all[1..]).predicate();
    assert!(matches!(few, Some(PushdownExpr::In { values, .. }) if values.len() == LITERALS));
    let path = || ColumnPath::new("c");
    assert_eq!(
        integers(Kind::Integer, &all).predicate(),
        Some(PushdownExpr::And(vec![
            PushdownExpr::cmp(path(), CmpOp::GtEq, ScalarValue::Int64(0)),
            PushdownExpr::cmp(path(), CmpOp::LtEq, ScalarValue::Int64(count * 3)),
        ]))
    );
}

fn ordered<'a>(rows: &'a [RecordBatch], columns: &[usize]) -> Ordered<'a> {
    let keys = SortKeys::of(rows, columns).unwrap();
    Ordered::of(rows, keys.order().unwrap()).unwrap()
}

/// All rows of `ordered`, chunk by chunk.
fn picks<'a>(ordered: &Ordered<'a>) -> Vec<Pick<'a>> {
    let mut picks: Vec<Pick<'a>> = Vec::new();
    let mut start = 0;
    while start < ordered.len() {
        let pick = ordered.pick(start).unwrap();
        start += pick.len();
        picks.push(pick);
    }
    assert!(ordered.pick(start).is_none());
    picks
}

/// Batches whose rows all show the same 256 KiB string: each is small, and 2 GiB with a copy per row.
fn shared_strings() -> Vec<RecordBatch> {
    (0..8_i64)
        .map(|b| {
            let value = "x".repeat(256 << 10);
            let one = StringViewArray::from(vec![value.as_str()]);
            let (_, buffers, _) = one.clone().into_parts();
            let views = vec![one.views()[0]; 1_024];
            let strings = StringViewArray::new(views.into(), buffers, None);
            let keys: Int64Array = (0..1_024).map(|i| Some(i * 8 + b)).collect();
            RecordBatch::try_from_iter([
                ("k", Arc::new(keys) as ArrayRef),
                ("s", Arc::new(strings) as ArrayRef),
            ])
            .unwrap()
        })
        .collect()
}

#[test]
fn a_chunk_is_cut_by_the_bytes_its_rows_get_and_not_by_those_they_share() {
    let rows = shared_strings();
    let shared: usize = rows.iter().map(RecordBatch::get_array_memory_size).sum();
    assert!(shared < CHUNK_BYTES, "{shared}");
    let ordered = ordered(&rows, &[0]);
    let picks = picks(&ordered);
    assert!(picks.iter().all(|pick| pick.bytes <= CHUNK_BYTES));
    assert_eq!(picks.iter().map(Pick::len).sum::<usize>(), 8 * 1_024);
    let first = picks[0].batch().unwrap();
    assert_eq!(first.num_rows(), 63);
    assert!(first.get_array_memory_size() > CHUNK_BYTES / 2);
    assert!(first.get_array_memory_size() <= picks[0].room());
    // One batch of them all would not fit Delta's 32-bit offsets.
    assert!(joined_bytes(&rows).unwrap() > JOINED_BYTES);
}

/// The estimate a chunk is reserved by covers the chunk, for each type a view's rows have.
#[test]
fn a_chunk_takes_no_more_than_the_room_asked_for_it() {
    use arrow_array::builder::{
        Int32Builder, ListBuilder, MapBuilder, StringBuilder, StringViewBuilder,
    };
    use arrow_array::{BinaryArray, BooleanArray, Decimal128Array, StructArray};
    let n = 4_000_i64;
    let text = |i: i64| "text ".repeat(usize::try_from(i % 9).unwrap());
    let mut list = ListBuilder::new(StringBuilder::new());
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    let mut views = StringViewBuilder::new();
    for i in 0..n {
        for j in 0..i % 4 {
            list.values().append_value(text(i + j));
            map.keys().append_value(text(j + 1));
            map.values().append_option((j > 0).then_some(1));
        }
        list.append(i % 5 > 0);
        map.append(true).unwrap();
        views.append_option((i % 7 > 0).then(|| text(i)));
    }
    let id: ArrayRef = Arc::new(Int64Array::from_iter_values((0..n).rev()));
    let flag: ArrayRef = Arc::new((0..n).map(|i| Some(i % 2 > 0)).collect::<BooleanArray>());
    let bytes = BinaryArray::from_iter_values((0..n).map(text));
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::clone(&id)),
        ("flag", Arc::clone(&flag)),
        ("bytes", Arc::new(bytes) as ArrayRef),
        (
            "decimal",
            Arc::new(Decimal128Array::from_iter_values((0..n).map(i128::from))) as ArrayRef,
        ),
        ("list", Arc::new(list.finish()) as ArrayRef),
        ("map", Arc::new(map.finish()) as ArrayRef),
        ("view", Arc::new(views.finish()) as ArrayRef),
        (
            "struct",
            Arc::new(StructArray::try_from(vec![("id", id), ("flag", flag)]).unwrap()) as ArrayRef,
        ),
    ])
    .unwrap();
    let rows = [batch];
    let ordered = ordered(&rows, &[0]);
    let picks = picks(&ordered);
    assert_eq!(picks.len(), 1);
    let chunk = picks[0].batch().unwrap();
    assert_eq!(chunk.num_rows(), 4_000);
    let (got, room) = (chunk.get_array_memory_size(), picks[0].room());
    assert!(got <= room, "{got} > {room}");
}

/// Arrow numbers the buffers of every array it is given, and slices of one array show all of its
/// buffers each: 8,192 slices of 8,192 buffers need 256 MiB for strings of 160 KiB in all.
#[test]
fn a_chunk_is_cut_by_what_arrow_holds_beside_the_copy() {
    use arrow_array::builder::StringViewBuilder;
    let n = 8_192_u32;
    let mut strings = StringViewBuilder::new();
    for i in 0..n {
        let block = strings.append_block(format!("text of the row {i:04}").into_bytes().into());
        strings.try_append_view(block, 0, 20).unwrap();
    }
    let strings = strings.finish();
    assert_eq!(strings.data_buffers().len(), n as usize);
    let all = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from_iter_values(0..i64::from(n))) as ArrayRef,
        ),
        ("s", Arc::new(strings) as ArrayRef),
    ])
    .unwrap();
    let rows: Vec<RecordBatch> = (0..n as usize).map(|i| all.slice(i, 1)).collect();
    let order = UInt32Array::from_iter_values(0..n);
    let ordered = Ordered::of(&rows, order).unwrap();
    let picks = picks(&ordered);
    assert_eq!(picks.iter().map(Pick::len).sum::<usize>(), n as usize);
    for pick in &picks {
        let numbers = pick.used.len() * n as usize * size_of::<u32>();
        assert!(numbers <= CHUNK_BYTES, "{numbers}");
        assert!(pick.room() >= numbers, "{} < {numbers}", pick.room());
    }
    let chunk = picks[1].batch().unwrap();
    assert_eq!(chunk.num_rows(), picks[1].len());
    let text = format!("text of the row {:04}", picks[0].len());
    assert_eq!(chunk.column(1).as_string_view().value(0), text);
}

/// Arrow lists the array and the row of every element of a list before it copies them, 16 bytes each.
/// A single row is copied whatever its size, so its room has to have them.
#[test]
fn the_room_of_a_list_has_the_index_of_its_elements() {
    use arrow_array::builder::{BooleanBuilder, ListBuilder, MapBuilder};
    let n = 2_000_000;
    let index = n * size_of::<(usize, usize)>();
    let mut list = ListBuilder::new(BooleanBuilder::new());
    list.values().append_n(n, true);
    list.append(true);
    let mut nested = ListBuilder::new(ListBuilder::new(BooleanBuilder::new()));
    nested.values().values().append_n(n, true);
    nested.values().append(true);
    nested.append(true);
    let mut map = MapBuilder::new(None, BooleanBuilder::new(), BooleanBuilder::new());
    map.keys().append_n(n, true);
    map.values().append_n(n, true);
    map.append(true).unwrap();
    let columns: [ArrayRef; 3] = [
        Arc::new(list.finish()),
        Arc::new(nested.finish()),
        Arc::new(map.finish()),
    ];
    for column in columns {
        let name = column.data_type().to_string();
        let rows = [RecordBatch::try_from_iter([("c", column)]).unwrap()];
        let ordered = Ordered::of(&rows, UInt32Array::from(vec![0])).unwrap();
        let picks = picks(&ordered);
        let room = picks[0].room();
        // The copy, a byte or two for each element, is beside it.
        assert!(room >= index + 2 * n, "{name}: {room}");
        let chunk = picks[0].batch().unwrap();
        assert!(chunk.get_array_memory_size() + index <= room, "{name}");
    }
}

/// The references to the sort columns are counted before one is taken.
#[test]
fn the_room_of_the_sort_has_the_references_to_every_batch() {
    let keys = Arc::new(Int64Array::from(vec![1])) as ArrayRef;
    let one = RecordBatch::try_from_iter([("a", Arc::clone(&keys)), ("b", keys)]).unwrap();
    let bytes = one.get_array_memory_size();
    let rows = vec![one; 1_000];
    let room = SortKeys::room(&rows, &[0, 1]).unwrap();
    let references = 2 * 1_000 * 2 * size_of::<ArrayRef>();
    assert!(room >= 2 * 1_000 * bytes + references, "{room}");
    // A column a batch does not have: nothing is sorted.
    assert!(SortKeys::room(&rows, &[2]).is_none());
    assert!(SortKeys::of(&rows, &[2]).is_none());
}

/// A row that cannot be sized is not handed out: the rows are then written as they are.
#[test]
fn a_dictionary_is_not_sized() {
    let values: arrow_array::DictionaryArray<arrow_array::types::Int32Type> =
        ["a", "b", "a"].into_iter().collect();
    assert!(row_cost(&values, 0).is_none());
}

/// Every row once, whatever batch it came from, with its other columns beside it.
#[test]
fn a_whole_view_is_handed_out_in_the_order_of_its_columns() {
    let batch = |from: i64, rows: i64| {
        let keys = (from..from + rows)
            .map(|i| (i % 11 != 0).then(|| format!("key {:07}", i * 7_919 % 20_011)));
        let keys: StringViewArray = keys.collect();
        let ids: Int64Array = (from..from + rows).map(Some).collect();
        RecordBatch::try_from_iter([
            ("id", Arc::new(ids) as ArrayRef),
            ("k", Arc::new(keys) as ArrayRef),
        ])
        .unwrap()
    };
    let rows = vec![
        batch(0, 9_000),
        batch(9_000, 0),
        batch(9_000, 1),
        batch(9_001, 11_010),
    ];
    let chunks: Vec<RecordBatch> = picks(&ordered(&rows, &[1, 0]))
        .iter()
        .map(|pick| pick.batch().unwrap())
        .collect();
    assert_eq!(chunks.len(), 3);
    let pairs = |batches: &[RecordBatch]| -> Vec<(Option<String>, i64)> {
        batches
            .iter()
            .flat_map(|b| {
                let keys = b.column(1).as_string_view().clone();
                let ids = b.column(0).as_primitive::<Int64Type>().clone();
                (0..b.num_rows())
                    .map(|i| {
                        let key = keys.is_valid(i).then(|| keys.value(i).to_owned());
                        (key, ids.value(i))
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    };
    let mut want = pairs(&rows);
    want.sort();
    assert_eq!(pairs(&chunks), want);
    // A chunk does not keep the buffers of the batches its strings came from.
    let all: usize = rows.iter().map(RecordBatch::get_array_memory_size).sum();
    assert!(
        chunks
            .iter()
            .all(|c| c.get_array_memory_size() < all * 3 / 4)
    );
}

#[test]
fn nothing_to_sort_needs_no_room() {
    let empty = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("k", ArrowType::Int64, true),
    ])));
    assert!(SortKeys::room(&[], &[0]).is_none());
    assert!(SortKeys::room(std::slice::from_ref(&empty), &[0]).is_none());
    let one = RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
        .unwrap();
    assert!(SortKeys::room(std::slice::from_ref(&one), &[]).is_none());
    assert!(SortKeys::room(&[one], &[0]).is_some());
}

/// Arrow's sort numbers rows with 32 bits. Above that its order is cut short, and a merge that wrote
/// the sorted rows would lose some.
#[test]
fn more_rows_than_the_sort_can_number_are_not_sorted() {
    let most = u32::MAX as usize;
    assert!(sortable(0));
    assert!(sortable(most));
    assert!(!sortable(most + 1));
}
