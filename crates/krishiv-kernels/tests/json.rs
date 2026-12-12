// SPDX-License-Identifier: Apache-2.0
//! JSON kernels against Spark 4.2 behaviour (goldens and the function
//! matrix in `tests/fixtures/spark-4.2.0/function-matrix/cases/json.jsonl`):
//! `NULL`s, empty input, nesting, large offsets, malformed text and the
//! element/field failure rules of `from_json`.

#![expect(
    clippy::unwrap_used,
    reason = "test helpers outside #[test] fns fail loudly"
)]

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int32Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef, Int32Array, ListArray, MapArray, StringArray, StructArray};
use arrow_schema::{DataType, Field};
use krishiv_kernels::cast::FixedOffset;
use krishiv_kernels::json::{
    JsonOptions, ParseMode, get_json_object, infer_json, json_array_length, json_object_keys,
    read_json, write_json,
};

fn strs(v: &[Option<&str>]) -> StringArray {
    StringArray::from(v.to_vec())
}

fn zone() -> FixedOffset {
    FixedOffset(0)
}

fn rows(a: &StringArray) -> Vec<Option<String>> {
    a.iter().map(|s| s.map(str::to_owned)).collect()
}

fn ints(a: &Int32Array) -> Vec<Option<i32>> {
    a.iter().collect()
}

fn utf8_field(name: &str, nullable: bool) -> Arc<Field> {
    Arc::new(Field::new(name, DataType::Utf8View, nullable))
}

fn list_of(element: Arc<Field>) -> DataType {
    DataType::List(element)
}

fn struct_of(fields: Vec<Field>) -> DataType {
    DataType::Struct(fields.into())
}

fn map_of(key: Field, value: Field) -> DataType {
    let entries = DataType::Struct(vec![key, value].into());
    DataType::Map(Arc::new(Field::new("entries", entries, false)), false)
}

/// `read_json` of `texts` into `target`.
fn read(texts: &[Option<&str>], target: &DataType, opts: &JsonOptions) -> ArrayRef {
    read_json(&strs(texts), target, opts, &zone(), 0).unwrap()
}

/// `write_json` of `col`.
fn write(col: &ArrayRef, opts: &JsonOptions) -> Vec<Option<String>> {
    let out = write_json(col, opts, &zone()).unwrap();
    rows(out.as_string::<i32>())
}

#[test]
fn array_length_counts_top_level_elements() {
    let out = json_array_length(&strs(&[
        None,
        Some("[1,2,3,4]"),
        Some("[1,2,3,{\"f1\":1,\"f2\":[5,6]},4]"),
        Some("[]"),
        Some("[[1,2],[5,6,7]]"),
        Some("[{\"a\":123},{\"b\":\"hello\"}]"),
        Some("[1,2,3,[33,44],{\"key\":[2,3,4]}]"),
        Some("{\"key\":\"not a json array\"}"),
        Some(""),
        Some("[1,2,3,4,5"),
        Some("[1,2"),
        Some("   [7]   "),
    ]))
    .unwrap();
    assert_eq!(
        ints(out.as_primitive::<Int32Type>()),
        [
            None,
            Some(4),
            Some(5),
            Some(0),
            Some(2),
            Some(2),
            Some(5),
            None,
            None,
            None,
            None,
            Some(1),
        ]
    );
}

#[test]
fn object_keys_lists_top_level_keys_in_order() {
    let out = json_object_keys(&strs(&[
        None,
        Some("{}"),
        Some("{\"key\": 1}"),
        Some("{\"key\": \"value\", \"key2\": 2}"),
        Some("{\"arrayKey\": [1, 2, 3]}"),
        Some("{\"f1\":\"abc\",\"f2\":{\"f3\":\"a\", \"f4\":\"b\"}}"),
        Some(""),
        Some("{[1,2]}"),
        Some("{\"key\": 45, \"random_string\"}"),
        Some("[1, 2, 3]"),
        Some("{\"a\":1,\"a\":2}"),
    ]))
    .unwrap();
    let list = out.as_list::<i32>();
    let values = list.values().as_string_view();
    let offsets = list.value_offsets();
    let keys: Vec<Option<Vec<String>>> = (0..list.len())
        .map(|i| {
            if list.is_null(i) {
                return None;
            }
            let (start, end) = (
                usize::try_from(offsets[i]).unwrap_or(0),
                usize::try_from(offsets[i.saturating_add(1)]).unwrap_or(0),
            );
            Some(
                (start..end)
                    .map(|j| values.value(j).to_owned())
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(
        keys,
        [
            None,
            Some(vec![]),
            Some(vec!["key".to_owned()]),
            Some(vec!["key".to_owned(), "key2".to_owned()]),
            Some(vec!["arrayKey".to_owned()]),
            Some(vec!["f1".to_owned(), "f2".to_owned()]),
            None,
            None,
            None,
            None,
            Some(vec!["a".to_owned(), "a".to_owned()]),
        ]
    );
}

#[test]
fn get_json_object_selects_fields_indexes_and_wildcards() {
    let json = strs(&[
        None,
        Some("{\"a\":\"b\"}"),
        Some("[{\"a\":\"b\"},{\"a\":\"c\"}]"),
        Some("[{\"a\":\"b\"},{\"a\":\"c\"}]"),
        Some("{\"a\":{\"b\":[1,2]}}"),
        Some("{\"a\":1}"),
        Some("not json"),
        Some("{\"a\":\"b\"}"),
        Some("{\"a\":null}"),
    ]);
    let path = strs(&[
        Some("$.a"),
        Some("$.a"),
        Some("$[0].a"),
        Some("$[*].a"),
        Some("$.a.b[1]"),
        Some("$.missing"),
        Some("$.a"),
        Some("a"),
        Some("$.a"),
    ]);
    let got = get_json_object(&json, &path).unwrap();
    assert_eq!(
        rows(got.as_string::<i32>()),
        [
            None,
            Some("b".to_owned()),
            Some("b".to_owned()),
            Some("[\"b\",\"c\"]".to_owned()),
            Some("2".to_owned()),
            None,
            None,
            None,
            None,
        ]
    );
}

#[test]
fn read_struct_fields_missing_and_malformed() {
    let target = struct_of(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8View, true),
    ]);
    let opts = JsonOptions::new();
    let out = read(
        &[
            None,
            Some("{\"a\":1, \"b\":\"x\"}"),
            Some("{\"a\":1}"),
            Some("{\"b\":\"x\", \"c\":true}"),
            Some("{\"a\":null, \"b\":null}"),
            // Not objects: structs of NULLs.
            Some("abc"),
            Some("1"),
            Some("[1,2]"),
            Some(""),
            Some("null"),
        ],
        &target,
        &opts,
    );
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let a: Vec<Option<i32>> = st.column(0).as_primitive::<Int32Type>().iter().collect();
    let b: Vec<Option<String>> = st
        .column(1)
        .as_string_view()
        .iter()
        .map(|s| s.map(str::to_owned))
        .collect();
    assert_eq!(
        a,
        [
            None,
            Some(1),
            Some(1),
            None,
            None,
            None,
            None,
            None,
            None,
            None
        ]
    );
    assert_eq!(
        b,
        [
            None,
            Some("x".to_owned()),
            None,
            Some("x".to_owned()),
            None,
            None,
            None,
            None,
            None,
            None
        ]
    );
    assert!(st.is_null(0));
    assert!(!st.is_null(5));
}

#[test]
fn read_arrays_fail_whole_on_bad_elements() {
    let target = list_of(Arc::new(Field::new("element", DataType::Int32, true)));
    let out = read(
        &[
            Some("[1, 2, 3]"),
            Some("[1, \"2\", 3]"),
            Some("[1, 2, null]"),
            None,
        ],
        &target,
        &JsonOptions::new(),
    );
    let list = out.as_any().downcast_ref::<ListArray>().unwrap();
    assert!(!list.is_null(0));
    assert_eq!(list.value_length(0), 3);
    assert!(list.is_null(1));
    assert!(!list.is_null(2));
    assert_eq!(list.value_length(2), 3);
    assert!(list.is_null(3));
}

#[test]
fn read_single_object_wraps_to_one_element() {
    let target = list_of(Arc::new(Field::new(
        "element",
        struct_of(vec![Field::new("a", DataType::Int32, true)]),
        true,
    )));
    let out = read(
        &[Some("{\"a\": 1}"), Some("[null, {\"a\":2}]"), Some("1")],
        &target,
        &JsonOptions::new(),
    );
    let list = out.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value_length(0), 1);
    assert_eq!(list.value_length(1), 2);
    assert!(list.is_null(2));
}

#[test]
fn read_maps_entries_and_poisoning() {
    let target = map_of(
        Field::new("key", DataType::Utf8View, false),
        Field::new("value", DataType::Int32, true),
    );
    let out = read(
        &[
            Some("{\"a\":1, \"b\":2}"),
            Some("{}"),
            Some("{\"a\":1, \"b\":\"x\"}"),
            Some("[1,2]"),
        ],
        &target,
        &JsonOptions::new(),
    );
    let map = out.as_any().downcast_ref::<MapArray>().unwrap();
    assert!(!map.is_null(0));
    assert_eq!(map.value_length(0), 2);
    assert!(!map.is_null(1));
    assert_eq!(map.value_length(1), 0);
    assert!(map.is_null(2));
    assert!(map.is_null(3));
}

#[test]
fn read_scalars_strictly() {
    let target = struct_of(vec![
        Field::new("i", DataType::Int32, true),
        Field::new("d", DataType::Float64, true),
        Field::new("s", DataType::Utf8View, true),
        Field::new("b", DataType::Boolean, true),
    ]);
    let out = read(
        &[
            Some("{\"i\":1, \"d\":0.8, \"s\":\"x\", \"b\":true}"),
            Some("{\"i\":\"2\", \"d\":1, \"s\":1, \"b\":\"true\"}"),
            Some("{\"i\":1.5, \"d\":\"x\", \"s\":null, \"b\":1}"),
            Some("{\"i\":2147483648, \"d\":1e400, \"s\":\"\", \"b\":false}"),
        ],
        &target,
        &JsonOptions::new(),
    );
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let i: Vec<Option<i32>> = st.column(0).as_primitive::<Int32Type>().iter().collect();
    let d: Vec<Option<f64>> = st.column(1).as_primitive::<Float64Type>().iter().collect();
    assert_eq!(i, [Some(1), None, None, None]);
    assert_eq!(d[0], Some(0.8));
    assert_eq!(d[1], Some(1.0));
    assert_eq!(d[2], None);
    assert_eq!(d[3], Some(f64::INFINITY));
}

#[test]
fn read_dates_timestamps_default_and_custom() {
    let target = struct_of(vec![
        Field::new("d", DataType::Date32, true),
        Field::new(
            "t",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]);
    let opts = JsonOptions::new();
    let out = read(
        &[
            Some("{\"d\": \"2012-12-15\", \"t\": \"2012-12-15 15:15:15\"}"),
            Some("{\"d\": \"02-29\", \"t\": \"02-29\"}"),
        ],
        &target,
        &opts,
    );
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let d: Vec<Option<i32>> = st.column(0).as_primitive::<Date32Type>().iter().collect();
    assert_eq!(d[0], Some(15689));
    assert_eq!(d[1], None);
    let t: Vec<Option<i64>> = st
        .column(1)
        .as_primitive::<TimestampMicrosecondType>()
        .iter()
        .collect();
    assert_eq!(t[0], Some(1_355_584_515_000_000));
    assert_eq!(t[1], None);

    let mut opts = JsonOptions::new();
    opts.date_format = Some(
        krishiv_kernels::datetime_pattern::DateTimePattern::new(
            "MM/dd yyyy",
            krishiv_kernels::datetime_pattern::Purpose::Parse,
        )
        .unwrap(),
    );
    opts.timestamp_format = Some(
        krishiv_kernels::datetime_pattern::DateTimePattern::new(
            "MM/dd yyyy HH:mm:ss",
            krishiv_kernels::datetime_pattern::Purpose::Parse,
        )
        .unwrap(),
    );
    let out = read(
        &[Some(
            "{\"d\": \"12/15 2012\", \"t\": \"12/15 2012 15:15:15\"}",
        )],
        &target,
        &opts,
    );
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let d: Vec<Option<i32>> = st.column(0).as_primitive::<Date32Type>().iter().collect();
    assert_eq!(d[0], Some(15689));
}

/// A user's datetime pattern reads a lone surrogate as Spark's Java string holds it, never as the `?`
/// a string field shows (Spark 4.2.0 and 4.3.0 runs: `from_json` with `dateFormat '?'yyyy-MM-dd`
/// gives `{null, null, "?x"}` for the first record and every value for the second).
#[test]
fn read_datetime_patterns_do_not_match_a_lone_surrogate() {
    use krishiv_kernels::datetime_pattern::{DateTimePattern, Purpose};
    let target = struct_of(vec![
        Field::new("d", DataType::Date32, true),
        Field::new(
            "t",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("s", DataType::Utf8View, true),
    ]);
    let mut opts = JsonOptions::new();
    opts.date_format = Some(DateTimePattern::new("'?'yyyy-MM-dd", Purpose::Parse).unwrap());
    opts.timestamp_format =
        Some(DateTimePattern::new("'?'yyyy-MM-dd HH:mm:ss", Purpose::Parse).unwrap());
    let out = read(
        &[
            Some(r#"{"d":"\ud8002024-01-02","t":"\ud8002024-01-02 03:04:05","s":"\ud800x"}"#),
            Some(r#"{"d":"?2024-01-02","t":"?2024-01-02 03:04:05","s":"?x"}"#),
        ],
        &target,
        &opts,
    );
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let d: Vec<Option<i32>> = st.column(0).as_primitive::<Date32Type>().iter().collect();
    assert_eq!(d, [None, Some(19_724)]);
    let t: Vec<Option<i64>> = st
        .column(1)
        .as_primitive::<TimestampMicrosecondType>()
        .iter()
        .collect();
    assert_eq!(t, [None, Some(1_704_164_645_000_000)]);
    let s: Vec<Option<&str>> = st.column(2).as_string_view().iter().collect();
    assert_eq!(s, [Some("?x"), Some("?x")]);
}

#[test]
fn read_large_and_nested_offsets() {
    // 10 000 elements with nesting: offsets stay 32-bit and aligned.
    let inner = struct_of(vec![Field::new("a", DataType::Int32, true)]);
    let target = list_of(Arc::new(Field::new(
        "element",
        list_of(Arc::new(Field::new("element", inner, true))),
        true,
    )));
    let row = format!(
        "[{}]",
        (0..10_000)
            .map(|i| format!("[{{\"a\":{i}}}]"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let out = read(&[Some(&row), None], &target, &JsonOptions::new());
    let list = out.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value_length(0), 10_000);
    assert!(list.is_null(1));
}

#[test]
fn write_structs_maps_arrays_and_scalars() {
    let opts = JsonOptions::new();
    // Struct, map and array literals through the reader, then back out.
    let struct_target = struct_of(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, true),
    ]);
    let col = read(&[Some("{\"a\":1, \"b\":2}"), None], &struct_target, &opts);
    assert_eq!(
        write(&col, &opts),
        [Some("{\"a\":1,\"b\":2}".to_owned()), None]
    );
    let map_target = map_of(
        Field::new("key", DataType::Utf8View, false),
        Field::new("value", DataType::Int32, true),
    );
    let col = read(&[Some("{\"a\":1}"), None], &map_target, &opts);
    assert_eq!(write(&col, &opts), [Some("{\"a\":1}".to_owned()), None]);
    let list_target = list_of(utf8_field("element", true));
    let col = read(&[Some("[\"1\",\"2\",\"3\"]"), None], &list_target, &opts);
    assert_eq!(
        write(&col, &opts),
        [Some("[\"1\",\"2\",\"3\"]".to_owned()), None]
    );
}

#[test]
fn write_escapes_sorts_and_formats() {
    let opts = JsonOptions::new();
    let col = Arc::new(StringArray::from(vec![Some("a\"b\\c\né"), None])) as ArrayRef;
    assert_eq!(
        write(&col, &opts),
        [Some("\"a\\\"b\\\\c\\né\"".to_owned()), None]
    );
    // Struct keys sort with `sortKeys`.
    let mut sort = JsonOptions::new();
    sort.sort_keys = true;
    let target = struct_of(vec![
        Field::new("b", DataType::Int32, true),
        Field::new("a", DataType::Int32, true),
    ]);
    let col = read(&[Some("{\"b\":1, \"a\":2}")], &target, &JsonOptions::new());
    assert_eq!(write(&col, &sort), [Some("{\"a\":2,\"b\":1}".to_owned())]);
    // A string that is not a struct poisons a struct-keyed map.
    let key_struct = struct_of(vec![Field::new("a", DataType::Int32, true)]);
    let entries = DataType::Struct(
        vec![
            Field::new("key", key_struct, false),
            Field::new("value", DataType::Int32, true),
        ]
        .into(),
    );
    let map_target = DataType::Map(Arc::new(Field::new("entries", entries, false)), false);
    let col = read(&[Some("{\"[1]\":2}")], &map_target, &JsonOptions::new());
    assert_eq!(write(&col, &opts), [None]);
}

#[test]
fn write_dates_timestamps_decimals_and_doubles() {
    use arrow_array::{Date32Array, Decimal128Array, Float64Array, TimestampMicrosecondArray};
    let opts = JsonOptions::new();
    let col = Arc::new(Date32Array::from(vec![Some(15689), None])) as ArrayRef;
    assert_eq!(
        write(&col, &opts),
        [Some("\"2012-12-15\"".to_owned()), None]
    );
    let col = Arc::new(
        TimestampMicrosecondArray::from(vec![Some(1_355_584_515_000_000), None])
            .with_timezone("UTC"),
    ) as ArrayRef;
    assert_eq!(
        write(&col, &opts),
        [Some("\"2012-12-15T15:15:15.000Z\"".to_owned()), None]
    );
    let col = Arc::new(
        Decimal128Array::from(vec![Some(15), None])
            .with_precision_and_scale(10, 2)
            .unwrap(),
    ) as ArrayRef;
    assert_eq!(write(&col, &opts), [Some("0.15".to_owned()), None]);
    let col = Arc::new(Float64Array::from(vec![Some(0.8), Some(1.0), None])) as ArrayRef;
    assert_eq!(
        write(&col, &opts),
        [Some("0.8".to_owned()), Some("1.0".to_owned()), None]
    );
}

#[test]
fn infer_types_primitives_nesting_and_options() {
    let opts = JsonOptions::new();
    let json = strs(&[
        Some("{\"c1\":0, \"c2\":[1]}"),
        Some("{\"c1\":1}"),
        Some("[{\"col\":0}]"),
        Some("true"),
        Some("null"),
        Some("1.5"),
        Some("\"x\""),
        Some(""),
        None,
    ]);
    let got = infer_json(&json, &opts).unwrap();
    let show = |t: &Option<DataType>| match t {
        None => "NULL".to_owned(),
        Some(t) => format!("{t:?}"),
    };
    let kinds: Vec<String> = got.iter().map(show).collect();
    assert!(kinds[0].contains("Struct"), "{kinds:?}");
    assert_eq!(kinds[3], "Boolean");
    assert_eq!(kinds[4], "Null");
    assert_eq!(kinds[5], "Float64");
    assert!(kinds[6].contains("Utf8"));
    assert_eq!(kinds[7], "Null");
    assert_eq!(kinds[8], "NULL");
    // Malformed text fails with `KRISHIV_MALFORMED_JSON` (Spark raises a
    // parse error for `schema_of_json('not json')`).
    let err = infer_json(&strs(&[Some("abc")]), &opts).unwrap_err();
    assert_eq!(
        err.error_class(),
        krishiv_common::error::ErrorClass::KrishivMalformedJson
    );
    // Nesting past 1000 (Jackson's default `MAX_JSON_DEPTH`) infers NULL.
    let deep = format!("{}null{}", "[".repeat(1001), "]".repeat(1001));
    let got = infer_json(&strs(&[Some(&deep)]), &opts).unwrap();
    assert_eq!(got[0], None);
    // `prefersDecimal` and `primitivesAsString`.
    let mut decimal = JsonOptions::new();
    decimal.prefers_decimal = true;
    decimal.allow_numeric_leading_zeros = true;
    let got = infer_json(&strs(&[Some("{\"c1\":01, \"c2\":0.1}")]), &decimal).unwrap();
    assert!(matches!(got[0], Some(DataType::Struct(_))), "{got:?}");
    let mut strings = JsonOptions::new();
    strings.primitives_as_string = true;
    let got = infer_json(&strs(&[Some("{\"c1\":1}")]), &strings).unwrap();
    assert!(matches!(got[0], Some(DataType::Struct(_))), "{got:?}");
}

/// `inferTimestamp` types strings as Spark's `JsonInferSchema` does (the
/// session-level goldens are `krishiv-session/tests/schema_of_json_time.rs`):
/// `TIME` only with the session's gate, NTZ only by default type, NTZ with
/// `TIMESTAMP` merges to `TIMESTAMP`, `TIME` with anything else to `STRING`;
/// an escaped string is read unescaped.
#[test]
fn infer_timestamp_types_strings_by_the_session() {
    use arrow_schema::TimeUnit;
    use krishiv_kernels::json::{InferSession, infer_json_with};
    let mut opts = JsonOptions::new();
    opts.infer_timestamp = true;
    let one = |text: &str, session: &InferSession<'_>| {
        infer_json_with(&strs(&[Some(text)]), &opts, session).unwrap()[0].clone()
    };
    let ts_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let ts = Some(ts_type.clone());
    let ntz = Some(DataType::Timestamp(TimeUnit::Microsecond, None));
    let time = Some(DataType::Time64(TimeUnit::Nanosecond));
    let off = InferSession::default();
    let on = InferSession {
        time_type: true,
        ..InferSession::default()
    };
    let by_ntz = InferSession {
        default_ntz: true,
        ..InferSession::default()
    };
    assert_eq!(one("\"12:34:56\"", &off), ts);
    assert_eq!(one("\"12:34:56\"", &on), time);
    assert_eq!(one("\"12\\u003a34:56\"", &on), time);
    assert_eq!(one("\"2024-01-02 03:04:05\"", &by_ntz), ntz);
    assert_eq!(one("\"2024-01-02T03:04:05+01:00\"", &by_ntz), ts);
    assert_eq!(
        one(
            "[\"2024-01-02 03:04:05\", \"2024-01-02T03:04:05Z\"]",
            &by_ntz
        ),
        Some(DataType::List(
            arrow_schema::Field::new("element", ts_type, true).into()
        ))
    );
    let utf8 = Some(DataType::List(
        arrow_schema::Field::new("element", DataType::Utf8View, true).into(),
    ));
    assert_eq!(one("[\"12:34:56\", \"2024-01-02 03:04:05\"]", &on), utf8);
    assert_eq!(one("\"not a time\"", &on), Some(DataType::Utf8View));
    // Without `inferTimestamp` a string stays a string.
    let plain = infer_json_with(&strs(&[Some("\"12:34:56\"")]), &JsonOptions::new(), &on).unwrap();
    assert_eq!(plain[0], Some(DataType::Utf8View));
}

#[test]
fn options_parse_booleans_and_reject_bad_patterns() {
    use std::collections::BTreeMap;
    let opts = JsonOptions::from_map(&BTreeMap::from([
        ("timestampFormat".to_owned(), "dd/MM/yyyy".to_owned()),
        ("primitivesAsString".to_owned(), "True".to_owned()),
        ("bogus".to_owned(), "x".to_owned()),
    ]))
    .unwrap();
    assert!(opts.timestamp_format.is_some());
    assert!(opts.primitives_as_string);
    assert!(
        JsonOptions::from_map(&BTreeMap::from([(
            "dateFormat".to_owned(),
            "QQQ".to_owned(),
        )]))
        .is_err()
    );
}

#[test]
fn option_names_are_case_insensitive_like_spark() {
    use std::collections::BTreeMap;
    // Spark 4.2.0: `DATEFORMAT`, `dateformat` and `dateFormat` are one option.
    for name in ["DATEFORMAT", "dateformat", "dateFormat"] {
        let opts = JsonOptions::from_map(&BTreeMap::from([
            (name.to_owned(), "dd/MM/yyyy".to_owned()),
            ("PRIMITIVESASSTRING".to_owned(), "true".to_owned()),
            ("Mode".to_owned(), "FAILFAST".to_owned()),
        ]))
        .unwrap();
        assert!(opts.date_format.is_some(), "{name}");
        assert!(opts.primitives_as_string, "{name}");
    }
    let off = JsonOptions::from_map_with(
        &BTreeMap::from([(
            "ENABLEDATETIMEPARSINGFALLBACK".to_owned(),
            "false".to_owned(),
        )]),
        true,
    )
    .unwrap();
    assert!(!off.datetime_fallback);
}

#[test]
fn base64_round_trips_binary() {
    let target = DataType::BinaryView;
    let out = read(
        &[Some("\"aGVsbG8=\""), Some("\"!!!\""), None],
        &target,
        &JsonOptions::new(),
    );
    assert_eq!(
        write(&out, &JsonOptions::new()),
        [Some("\"aGVsbG8=\"".to_owned()), None, None]
    );
}

#[test]
fn read_string_accepts_any_token_as_json_text() {
    // Spark 4.2 oracle: `from_json` to a STRING field accepts any token
    // and yields its JSON text.
    let target = struct_of(vec![
        Field::new("a", DataType::Utf8View, true),
        Field::new("b", DataType::Utf8View, true),
        Field::new("c", DataType::Utf8View, true),
        Field::new("d", DataType::Utf8View, true),
        Field::new("e", DataType::Utf8View, true),
    ]);
    let out = read(
        &[Some(
            "{\"a\":1,\"b\":1.5,\"c\":true,\"d\":[1,2],\"e\":{\"x\":1}}",
        )],
        &target,
        &JsonOptions::new(),
    );
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let col = |i: usize| {
        st.column(i)
            .as_string_view()
            .iter()
            .map(|s| s.map(str::to_owned))
            .collect::<Vec<_>>()
    };
    assert_eq!(col(0), [Some("1".to_owned())]);
    assert_eq!(col(1), [Some("1.5".to_owned())]);
    assert_eq!(col(2), [Some("true".to_owned())]);
    assert_eq!(col(3), [Some("[1,2]".to_owned())]);
    assert_eq!(col(4), [Some("{\"x\":1}".to_owned())]);
    // Nested whitespace compacts, strings re-quote, null stays NULL.
    let target = struct_of(vec![
        Field::new("a", DataType::Utf8View, true),
        Field::new("b", DataType::Utf8View, true),
    ]);
    let out = read(
        &[Some("{\"a\": [1, 2], \"b\": null}")],
        &target,
        &JsonOptions::new(),
    );
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let a: Vec<Option<String>> = st
        .column(0)
        .as_string_view()
        .iter()
        .map(|s| s.map(str::to_owned))
        .collect();
    let b: Vec<Option<String>> = st
        .column(1)
        .as_string_view()
        .iter()
        .map(|s| s.map(str::to_owned))
        .collect();
    assert_eq!(a, [Some("[1,2]".to_owned())]);
    assert_eq!(b, [None]);
    // Float into INT stays NULL; string "1" into INT stays NULL.
    let target = struct_of(vec![
        Field::new("i", DataType::Int32, true),
        Field::new("j", DataType::Int32, true),
    ]);
    let out = read(
        &[Some("{\"i\":1.5, \"j\":\"1\"}")],
        &target,
        &JsonOptions::new(),
    );
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let i: Vec<Option<i32>> = st.column(0).as_primitive::<Int32Type>().iter().collect();
    let j: Vec<Option<i32>> = st.column(1).as_primitive::<Int32Type>().iter().collect();
    assert_eq!(i, [None]);
    assert_eq!(j, [None]);
}

/// Spark 4.2.0: `from_json('{"a":"zz"}', 'a double', map('mode','FAILFAST'))` is
/// `MALFORMED_RECORD_IN_PARSING.CANNOT_PARSE_STRING_AS_DATATYPE` (float and double only;
/// an int field keeps `WITHOUT_SUGGESTION`; a numeric word such as `NaN` reads).
#[test]
fn read_failfast_string_that_is_not_a_float_has_its_own_class() {
    use krishiv_common::error::ErrorClass;
    use std::collections::BTreeMap;
    let opts = JsonOptions::from_map(&BTreeMap::from([(
        "mode".to_owned(),
        "FAILFAST".to_owned(),
    )]))
    .unwrap();
    for (ty, name) in [
        (DataType::Float64, "DoubleType"),
        (DataType::Float32, "FloatType"),
    ] {
        let target = struct_of(vec![Field::new("a", ty, true)]);
        let err =
            read_json(&strs(&[Some("{\"a\":\"zz\"}")]), &target, &opts, &zone(), 0).unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::MalformedRecordInParsingCannotParseStringAsDatatype
        );
        let m = err.message();
        assert!(
            m.contains("'zz'") && m.contains("`a`") && m.contains(name),
            "{m}"
        );
    }
    let ints = struct_of(vec![Field::new("a", DataType::Int32, true)]);
    let err = read_json(&strs(&[Some("{\"a\":\"zz\"}")]), &ints, &opts, &zone(), 0).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::MalformedRecordInParsingWithoutSuggestion
    );
}

/// The class and, for the string error, the field and value named, of a FAILFAST read of one row.
fn failfast_outcome(json: &str, fields: Vec<Field>) -> String {
    use krishiv_common::error::ErrorClass;
    use std::collections::BTreeMap;
    let opts = JsonOptions::from_map(&BTreeMap::from([(
        "mode".to_owned(),
        "FAILFAST".to_owned(),
    )]))
    .unwrap();
    let err = read_json(&strs(&[Some(json)]), &struct_of(fields), &opts, &zone(), 0).unwrap_err();
    match err.error_class() {
        ErrorClass::MalformedRecordInParsingCannotParseStringAsDatatype => {
            // The whole message, from the quoted value on: value, field, target and input type.
            let m = err.message();
            format!("string:{}", &m[m.find("value").unwrap_or_default()..])
        }
        ErrorClass::MalformedRecordInParsingWithoutSuggestion => "plain".to_owned(),
        other => format!("{other:?} {}", err.message()),
    }
}

/// Spark 4.2.1 runs (review of 87325a6fa): the error is for the first failing value in document order,
/// only a struct field's own non-empty string counts, and a repeated key keeps the class.
#[test]
fn read_failfast_not_a_float_follows_spark_4_2_1() {
    let f = |n: &str, t: DataType| Field::new(n, t, true);
    let string = |v: &str, n: &str, ty: &str| {
        format!(
            "string:value '{v}' of the field {n} as target spark data type {ty} from the input type StringType."
        )
    };
    let string = |v: &str, n: &str| string(v, n, "DoubleType");
    let map = map_of(
        Field::new("key", DataType::Utf8View, false),
        Field::new("value", DataType::Float64, true),
    );
    let list = DataType::List(Arc::new(Field::new("item", DataType::Float64, true)));
    let nested = DataType::Struct(vec![f("x", DataType::Float64)].into());
    let ab = || vec![f("a", DataType::Float64), f("b", DataType::Int32)];
    let ba = || vec![f("b", DataType::Int32), f("a", DataType::Float64)];
    // 2: document order, not schema order.
    assert_eq!(
        failfast_outcome(r#"{"a":"zz","b":"yy"}"#, ba()),
        string("zz", "`a`")
    );
    assert_eq!(failfast_outcome(r#"{"b":"yy","a":"zz"}"#, ab()), "plain");
    assert_eq!(
        failfast_outcome(
            r#"{"b":"y","a":"z"}"#,
            vec![f("a", DataType::Float64), f("b", DataType::Float64)]
        ),
        string("y", "`b`")
    );
    // 3: a map value, even through an array, is an ordinary bad record; a struct in it keeps the class.
    assert_eq!(
        failfast_outcome(r#"{"m":{"k":"zz"}}"#, vec![f("m", map)]),
        "plain"
    );
    // 4: an array element has no field name.
    assert_eq!(
        failfast_outcome(r#"{"a":["zz"]}"#, vec![f("a", list)]),
        "plain"
    );
    // An array of structs keeps the class, naming the inner field.
    let arr_of_struct = DataType::List(Arc::new(Field::new("item", nested.clone(), true)));
    assert_eq!(
        failfast_outcome(r#"{"a":[{"x":"zz"}]}"#, vec![f("a", arr_of_struct)]),
        string("zz", "`x`")
    );
    assert_eq!(
        failfast_outcome(r#"{"n":{"x":"zz"}}"#, vec![f("n", nested)]),
        string("zz", "`x`")
    );
    // 5: an empty string is an ordinary bad record.
    assert_eq!(
        failfast_outcome(r#"{"a":""}"#, vec![f("a", DataType::Float64)]),
        "plain"
    );
    assert_eq!(
        failfast_outcome(r#"{"a":""}"#, vec![f("a", DataType::Float32)]),
        "plain"
    );
    // 6: a repeated key, either order.
    let a = || vec![f("a", DataType::Float64)];
    assert_eq!(
        failfast_outcome(r#"{"a":"zz","a":1.0}"#, a()),
        string("zz", "`a`")
    );
    assert_eq!(
        failfast_outcome(r#"{"a":1.0,"a":"zz"}"#, a()),
        string("zz", "`a`")
    );
    // 7: a dotted name is a multi-part identifier.
    assert_eq!(
        failfast_outcome(r#"{"a.b":"zz"}"#, vec![f("a.b", DataType::Float64)]),
        string("zz", "`a`.`b`")
    );
    // Repeated keys: the first failing span in document order decides, across keys.
    assert_eq!(
        failfast_outcome(r#"{"a":1.0,"b":"yy","a":"zz"}"#, ab()),
        "plain"
    );
    assert_eq!(
        failfast_outcome(
            r#"{"a":1,"b":"zz","a":"yy"}"#,
            vec![f("a", DataType::Int32), f("b", DataType::Float64)]
        ),
        string("zz", "`b`")
    );
    let n = DataType::Struct(vec![f("x", DataType::Float64)].into());
    assert_eq!(
        failfast_outcome(
            r#"{"n":{"x":1.0},"b":"yy","n":{"x":"zz"}}"#,
            vec![f("n", n), f("b", DataType::Int32)]
        ),
        "plain"
    );
    // Field names as `toSQLId`: a backticked name is one part, an invalid name is its own error.
    assert_eq!(
        failfast_outcome(r#"{"`a.b`":"zz"}"#, vec![f("`a.b`", DataType::Float64)]),
        string("zz", "`a.b`")
    );
    for bad in ["a..b", "a.", "a`b"] {
        let json = format!(r#"{{"{bad}":"zz"}}"#);
        let out = failfast_outcome(&json, vec![f(bad, DataType::Float64)]);
        assert!(
            out.starts_with("InvalidAttributeNameSyntax"),
            "{bad}: {out}"
        );
    }
}

#[test]
fn read_failfast_valid_unaffected_and_malformed_fails() {
    use std::collections::BTreeMap;
    let target = struct_of(vec![Field::new("a", DataType::Int32, true)]);
    let opts = JsonOptions::from_map(&BTreeMap::from([(
        "mode".to_owned(),
        "FAILFAST".to_owned(),
    )]))
    .unwrap();
    // Valid input is unaffected.
    let out = read(&[Some("{\"a\":1}"), None], &target, &opts);
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let a: Vec<Option<i32>> = st.column(0).as_primitive::<Int32Type>().iter().collect();
    assert_eq!(a, [Some(1), None]);
    // Malformed input fails with MALFORMED_RECORD_IN_PARSING.
    let err = read_json(&strs(&[Some("not json")]), &target, &opts, &zone(), 0).unwrap_err();
    assert_eq!(
        err.error_class(),
        krishiv_common::error::ErrorClass::MalformedRecordInParsingWithoutSuggestion
    );
    assert!(err.message().contains("FAILFAST"), "{err}");
    // A field conversion failure also fails in FAILFAST (PERMISSIVE would
    // null the field).
    let err = read_json(&strs(&[Some("{\"a\":\"x\"}")]), &target, &opts, &zone(), 0).unwrap_err();
    assert_eq!(
        err.error_class(),
        krishiv_common::error::ErrorClass::MalformedRecordInParsingWithoutSuggestion
    );
    // PERMISSIVE maps the same inputs to struct-of-NULLs / field NULL.
    let permissive = JsonOptions::new();
    let out = read(&[Some("not json")], &target, &permissive);
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    assert!(!st.is_null(0));
    let a: Vec<Option<i32>> = st.column(0).as_primitive::<Int32Type>().iter().collect();
    assert_eq!(a, [None]);
    let out = read(&[Some("{\"a\":\"x\"}")], &target, &permissive);
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    assert!(!st.is_null(0));
    let a: Vec<Option<i32>> = st.column(0).as_primitive::<Int32Type>().iter().collect();
    assert_eq!(a, [None]);
}

/// A top-level array that is not an array of objects, read as a struct under
/// FAILFAST, fails with the array-specific sub-class (Spark's
/// `CANNOT_PARSE_JSON_ARRAYS_AS_STRUCTS`).
#[test]
fn read_failfast_top_level_array_as_struct_has_its_own_error_class() {
    use std::collections::BTreeMap;
    let target = struct_of(vec![Field::new("a", DataType::Int32, true)]);
    let opts = JsonOptions::from_map(&BTreeMap::from([(
        "mode".to_owned(),
        "FAILFAST".to_owned(),
    )]))
    .unwrap();
    let err = read_json(&strs(&[Some("[1, 2]")]), &target, &opts, &zone(), 0).unwrap_err();
    assert_eq!(
        err.error_class(),
        krishiv_common::error::ErrorClass::MalformedRecordInParsingCannotParseJsonArraysAsStructs
    );
    assert!(err.message().contains("FAILFAST"), "{err}");
}

/// A malformed record in PERMISSIVE mode is a struct of NULLs, not a NULL
/// struct, whether the lexer fails at once (`nope`), mid-document (a
/// truncated object), in a string escape or the document is JSON `null`; a
/// non-struct target stays NULL.
#[test]
fn read_malformed_records_are_structs_of_nulls() {
    let target = struct_of(vec![Field::new("a", DataType::Int32, true)]);
    let out = read(
        &[
            Some("nope"),
            Some("{\"a\":1"),
            Some("{\"a\":\"\\q\"}"),
            Some("{\"a\":2}"),
            Some("null"),
        ],
        &target,
        &JsonOptions::new(),
    );
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let valid: Vec<bool> = (0..st.len()).map(|i| st.is_valid(i)).collect();
    assert_eq!(valid, [true, true, true, true, true]);
    let a: Vec<Option<i32>> = st.column(0).as_primitive::<Int32Type>().iter().collect();
    assert_eq!(a, [None, None, None, Some(2), None]);
    let list = list_of(Arc::new(Field::new("element", DataType::Int32, true)));
    let out = read(&[Some("[1"), Some("nope")], &list, &JsonOptions::new());
    let lists = out.as_any().downcast_ref::<ListArray>().unwrap();
    assert!(lists.is_null(0) && lists.is_null(1));
}

#[test]
fn read_maps_keep_duplicate_keys_struct_last_wins() {
    // Duplicate keys in a map target are kept.
    let target = map_of(
        Field::new("key", DataType::Utf8View, false),
        Field::new("value", DataType::Int32, true),
    );
    let out = read(&[Some("{\"a\":1, \"a\":2}")], &target, &JsonOptions::new());
    let map = out.as_any().downcast_ref::<MapArray>().unwrap();
    assert!(!map.is_null(0));
    assert_eq!(map.value_length(0), 2);
    // Duplicate keys in a struct target: last wins.
    let target = struct_of(vec![Field::new("a", DataType::Int32, true)]);
    let out = read(&[Some("{\"a\":1, \"a\":2}")], &target, &JsonOptions::new());
    let st = out.as_any().downcast_ref::<StructArray>().unwrap();
    let a: Vec<Option<i32>> = st.column(0).as_primitive::<Int32Type>().iter().collect();
    assert_eq!(a, [Some(2)]);
}

#[test]
fn a_fail_fast_array_behind_a_comment_names_the_array_error() {
    // Spark 4.2.0 runs, `allowComments` and `FAILFAST` into a struct.
    let mut opts = JsonOptions::new();
    opts.mode = ParseMode::FailFast;
    opts.allow_comments = true;
    let target = struct_of(vec![Field::new("a", DataType::Int32, true)]);
    for text in ["/*c*/[1]", "  [1]", "//x\n [1]"] {
        let err = read_json(&strs(&[Some(text)]), &target, &opts, &zone(), 0).unwrap_err();
        assert_eq!(
            err.error_class().name(),
            "MALFORMED_RECORD_IN_PARSING.CANNOT_PARSE_JSON_ARRAYS_AS_STRUCTS",
            "{text}"
        );
    }
    for text in ["/*c*/{bad", "/*c*/1"] {
        let err = read_json(&strs(&[Some(text)]), &target, &opts, &zone(), 0).unwrap_err();
        assert_eq!(
            err.error_class().name(),
            "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION",
            "{text}"
        );
    }
}

#[test]
fn nested_duplicate_keys_are_read_without_doubling_per_level() {
    // Each level repeats `a`: converting the selected value again at every level would take 2^64 reads.
    // Reduced under Miri (the job has a 45-minute budget); the plain run keeps the depth that would take 2^64 reads.
    const DEPTH: usize = if cfg!(miri) { 6 } else { 64 };
    let mut text = "7".to_owned();
    let mut target = DataType::Int32;
    for _ in 0..DEPTH {
        text = format!("{{\"a\":null,\"a\":{text}}}");
        target = struct_of(vec![Field::new("a", target, true)]);
    }
    for mode in [ParseMode::Permissive, ParseMode::FailFast] {
        let mut opts = JsonOptions::new();
        opts.mode = mode;
        let mut column = read(&[Some(&text)], &target, &opts);
        for _ in 0..DEPTH {
            assert!(column.is_valid(0));
            column = Arc::clone(column.as_struct().column(0));
        }
        assert!(column.is_valid(0));
        assert_eq!(column.as_primitive::<Int32Type>().value(0), 7);
    }
}

#[test]
fn a_duplicated_key_falls_back_to_the_last_value_that_reads() {
    // The last value fails: the one before it wins, in a struct, a scalar and a list.
    let target = struct_of(vec![
        Field::new(
            "s",
            struct_of(vec![Field::new("x", DataType::Int32, true)]),
            true,
        ),
        Field::new("n", DataType::Int32, true),
        Field::new(
            "l",
            list_of(Arc::new(Field::new("item", DataType::Int32, true))),
            true,
        ),
    ]);
    let text = r#"{"s":{"x":1},"s":{"x":2},"s":3,"n":4,"n":"z","l":[5],"l":[6,"z"]}"#;
    let column = read(&[Some(text)], &target, &JsonOptions::new());
    let row = column.as_struct();
    assert_eq!(
        row.column(0)
            .as_struct()
            .column(0)
            .as_primitive::<Int32Type>()
            .value(0),
        2
    );
    assert_eq!(row.column(1).as_primitive::<Int32Type>().value(0), 4);
    let list = row.column(2).as_list::<i32>().value(0);
    assert_eq!(list.as_primitive::<Int32Type>().values(), &[5]);
}
