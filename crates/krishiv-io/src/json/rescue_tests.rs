// SPDX-License-Identifier: Apache-2.0
//! `with_rescued_data` on JSON records: what the rescued data column holds.
//!
//! What is rescued follows the documentation of rescued data in the design
//! note `0.4-cloudfiles-parity`, section 3.3. The text of the values is ours:
//! the documentation does not state it.

use std::sync::Arc;

use arrow_array::{Array as _, StructArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use serde_json::json;

use super::tests::{ddl, options, read, rows_of};
use crate::request::{ColumnPath, ScanRequest};
use crate::rescued::RescuedData;

const COL: &str = "_rescued_data";

type Rows = Vec<Vec<Option<String>>>;

fn some(s: &str) -> Option<String> {
    Some(s.to_owned())
}

/// `data` read as `schema` with the rescued data column after it.
fn rescued_as(data: &str, schema: &str, opts: &serde_json::Value) -> Rows {
    let schema = ddl(&format!("{schema}, {COL} string"));
    let o = options(opts).with_rescued_data(Some(RescuedData::new(COL)));
    rows_of(&read(data.as_bytes(), &o, &ScanRequest::all(schema)).expect("read"))
}

fn rescued(data: &str, schema: &str) -> Rows {
    rescued_as(data, schema, &json!({}))
}

/// The rescued data of the only record.
fn only(data: &str, schema: &str) -> Option<String> {
    let rows = rescued(data, schema);
    assert_eq!(rows.len(), 1, "{rows:?}");
    rows[0].last().cloned().flatten()
}

#[test]
fn a_record_with_a_place_for_every_value_has_no_rescued_data() {
    assert_eq!(
        rescued(r#"{"a":1,"b":"x"}"#, "a bigint, b string"),
        [[some("1"), some("x"), None]]
    );
    // A missing column and a null hold nothing to rescue.
    assert_eq!(only(r#"{"a":null,"c":null}"#, "a bigint, b string"), None);
}

#[test]
fn an_unknown_field_is_rescued() {
    assert_eq!(
        rescued(r#"{"a":1,"c":[1,{"d":"é\n"}]}"#, "a bigint"),
        [[some("1"), some(r#"{"c":[1,{"d":"é\n"}]}"#)]]
    );
}

#[test]
fn a_value_of_another_type_is_rescued_and_its_column_is_null() {
    assert_eq!(
        rescued(r#"{"a":"one","b":"x"}"#, "a bigint, b string"),
        [[None, some("x"), some(r#"{"a":"one"}"#)]]
    );
}

#[test]
fn a_field_that_differs_in_case_is_rescued() {
    assert_eq!(
        rescued(r#"{"ID":7}"#, "id bigint"),
        [[None, some(r#"{"ID":7}"#)]]
    );
}

#[test]
fn a_mismatch_neither_drops_the_record_nor_fails_the_read() {
    for mode in ["PERMISSIVE", "DROPMALFORMED", "FAILFAST"] {
        assert_eq!(
            rescued_as(r#"{"a":"one"}"#, "a bigint", &json!({"mode": mode})),
            [[None, some(r#"{"a":"one"}"#)]],
            "{mode}"
        );
    }
}

#[test]
fn a_record_that_is_not_json_stays_malformed() {
    let data = "{\"a\":1}\n{\"a\":\n";
    assert_eq!(rescued(data, "a bigint"), [[some("1"), None], [None, None]]);
    let drop = json!({"mode": "DROPMALFORMED"});
    assert_eq!(rescued_as(data, "a bigint", &drop), [[some("1"), None]]);
    let o = options(&json!({"mode": "FAILFAST"})).with_rescued_data(Some(RescuedData::new(COL)));
    let req = ScanRequest::all(ddl(&format!("a bigint, {COL} string")));
    assert!(read(data.as_bytes(), &o, &req).is_err());
}

#[test]
fn the_corrupt_record_column_is_not_set_for_a_rescued_record() {
    let schema = ddl(&format!("a bigint, _corrupt_record string, {COL} string"));
    let o = options(&json!({})).with_rescued_data(Some(RescuedData::new(COL)));
    let data = b"{\"a\":\"one\"}\n{\"a\":\n";
    assert_eq!(
        rows_of(&read(data, &o, &ScanRequest::all(schema)).expect("read")),
        [
            [None, None, some(r#"{"a":"one"}"#)],
            [None, some("{\"a\":"), None]
        ]
    );
}

/// `s struct<a: bigint>, l array<bigint>, m map<string, bigint>` and the
/// rescued data column.
fn nested(data: &str) -> Vec<Option<String>> {
    let entries = Field::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int64, true),
        ])),
        false,
    );
    let element = Field::new("element", DataType::Int64, true);
    let st = DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int64, true)]));
    let schema = Schema::new(vec![
        Field::new("s", st, true),
        Field::new("l", DataType::List(Arc::new(element)), true),
        Field::new("m", DataType::Map(Arc::new(entries), false), true),
        Field::new(COL, DataType::Utf8View, true),
    ]);
    let mut req = ScanRequest::all(Arc::new(schema));
    req.projection = vec![ColumnPath::new(COL)];
    let o = options(&json!({})).with_rescued_data(Some(RescuedData::new(COL)));
    rows_of(&read(data.as_bytes(), &o, &req).expect("read"))
        .into_iter()
        .map(|mut r| r.pop().flatten())
        .collect()
}

#[test]
fn a_struct_gives_only_its_lost_members_and_a_list_or_map_all_of_it() {
    assert_eq!(
        nested(
            "{\"s\":{\"a\":1,\"b\":2}}\n{\"s\":{\"a\":\"x\"}}\n{\"s\":5}\n\
             {\"l\":[1,\"x\"]}\n{\"m\":{\"k\":1,\"n\":\"x\"}}\n\
             {\"s\":{\"a\":1},\"l\":[1],\"m\":{\"k\":1}}\n"
        ),
        [
            some(r#"{"s":{"b":2}}"#),
            some(r#"{"s":{"a":"x"}}"#),
            some(r#"{"s":5}"#),
            some(r#"{"l":[1,"x"]}"#),
            some(r#"{"m":{"k":1,"n":"x"}}"#),
            None,
        ]
    );
}

#[test]
fn the_projection_does_not_change_the_rescued_data() {
    let data = r#"{"a":"one","b":"x","c":2}"#;
    let mut req = ScanRequest::all(ddl(&format!("a bigint, b string, {COL} string")));
    let o = options(&json!({})).with_rescued_data(Some(RescuedData::new(COL)));
    let all = rows_of(&read(data.as_bytes(), &o, &req).expect("read"));
    req.projection = vec![ColumnPath::new(COL)];
    let one = rows_of(&read(data.as_bytes(), &o, &req).expect("read"));
    assert_eq!(all[0][2], some(r#"{"a":"one","c":2}"#));
    assert_eq!(one, [[all[0][2].clone()]]);
}

#[test]
fn without_the_rescued_column_in_the_projection_a_mismatch_is_still_no_malformed_record() {
    let mut req = ScanRequest::all(ddl(&format!("a bigint, {COL} string")));
    req.projection = vec![ColumnPath::new("a")];
    let o = options(&json!({"mode": "FAILFAST"})).with_rescued_data(Some(RescuedData::new(COL)));
    let rows = rows_of(&read(br#"{"a":"one"}"#, &o, &req).expect("read"));
    assert_eq!(rows, [[None]]);
}

#[test]
fn each_element_of_a_top_level_array_has_its_own_rescued_data() {
    assert_eq!(
        rescued(r#"[{"a":1,"b":2},{"a":3}]"#, "a bigint"),
        [[some("1"), some(r#"{"b":2}"#)], [some("3"), None]]
    );
}

#[test]
fn a_repeated_field_gives_its_last_value() {
    assert_eq!(only(r#"{"c":1,"c":2}"#, "a bigint"), some(r#"{"c":2}"#));
    // The column and the rescued data agree on which value was last.
    assert_eq!(
        rescued(r#"{"a":1,"a":"x"}"#, "a bigint"),
        [[None, some(r#"{"a":"x"}"#)]]
    );
    assert_eq!(
        rescued(r#"{"a":"x","a":1}"#, "a bigint"),
        [[some("1"), None]]
    );
    // `rows_of` prints no struct, so only the rescued data is read.
    let mut req = ScanRequest::all(ddl(&format!("s struct<f: bigint>, {COL} string")));
    req.projection = vec![ColumnPath::new(COL)];
    let o = options(&json!({})).with_rescued_data(Some(RescuedData::new(COL)));
    let data = br#"{"s":{"f":"x","f":1}}"#;
    assert_eq!(rows_of(&read(data, &o, &req).expect("read")), [[None]]);
    // Inside a struct too: a member that converted, then one that fails.
    let mut req = ScanRequest::all(ddl(&format!("s struct<f: bigint>, {COL} string")));
    req.projection = vec![ColumnPath::new("s")];
    let data = br#"{"s":{"f":1,"f":"bad"}}"#;
    let got = read(data, &o, &req).expect("read");
    let s = got[0].column(0).as_any().downcast_ref::<StructArray>();
    assert!(s.expect("struct").column(0).is_null(0));
}

#[test]
fn a_field_named_like_the_rescued_column_is_rescued() {
    assert_eq!(
        only(r#"{"_rescued_data":"x"}"#, "a bigint"),
        some(r#"{"_rescued_data":"x"}"#)
    );
}

#[test]
fn a_file_path_is_the_last_member_and_only_beside_rescued_data() {
    let req = ScanRequest::all(ddl(&format!("a bigint, {COL} string")));
    let data = b"{\"a\":1}\n{\"b\":2}\n{\"_file_path\":\"mine\",\"b\":3}\n";
    let with = |on: bool| {
        let r = RescuedData::new(COL)
            .with_file_path(on)
            .for_file("s3://b/\"q\".json");
        let o = options(&json!({})).with_rescued_data(Some(r));
        rows_of(&read(data, &o, &req).expect("read"))
            .into_iter()
            .map(|r| r[1].clone())
            .collect::<Vec<_>>()
    };
    let path = r#""_file_path":"s3://b/\"q\".json"}"#;
    assert_eq!(
        with(true),
        [
            None,
            Some(format!(r#"{{"b":2,{path}"#)),
            Some(format!(r#"{{"b":3,{path}"#)),
        ]
    );
    assert_eq!(
        with(false),
        [
            None,
            some(r#"{"b":2}"#),
            some(r#"{"_file_path":"mine","b":3}"#)
        ]
    );
}

#[test]
fn a_member_that_is_not_read_is_still_checked() {
    let long = |n: &str| Field::new(n, DataType::Int64, true);
    let st = DataType::Struct(Fields::from(vec![long("a"), long("b")]));
    let item = Arc::new(Field::new("element", st.clone(), true));
    let schema = Schema::new(vec![
        Field::new("s", st, true),
        Field::new("l", DataType::List(item), true),
        Field::new(COL, DataType::Utf8View, true),
    ]);
    let mut req = ScanRequest::all(Arc::new(schema));
    let o = options(&json!({})).with_rescued_data(Some(RescuedData::new(COL)));
    let data = concat!(
        r#"{"s":{"a":1,"b":"x"},"l":[{"a":1,"b":"y"}]}"#,
        "\n",
        r#"{"s":{"a":1,"b":2},"l":[{"a":1,"b":2}]}"#,
    );
    let projections = [
        vec![ColumnPath::new(COL)],
        vec![ColumnPath::nested(["s", "a"]), ColumnPath::new(COL)],
        vec![
            ColumnPath::nested(["l", "a"]),
            ColumnPath::nested(["s", "a"]),
            ColumnPath::new(COL),
        ],
    ];
    for projection in projections {
        req.projection = projection;
        let batches = read(data.as_bytes(), &o, &req).expect("read");
        let only: Vec<_> = (batches.iter())
            .map(|b| b.project(&[b.num_columns() - 1]).expect("the last column"))
            .collect();
        assert_eq!(
            rows_of(&only),
            [[some(r#"{"s":{"b":"x"},"l":[{"a":1,"b":"y"}]}"#)], [None]],
            "{:?}",
            req.projection
        );
    }
}

/// A record with very many names costs time in proportion to them, and its
/// members keep the order of the record.
#[test]
fn a_record_with_very_many_names_is_read_quickly() {
    const NAMES: usize = 200_000;
    let members: Vec<String> = (0..NAMES).map(|i| format!("\"k{i}\":1")).collect();
    // The known member comes again after every tenth name.
    let fields: Vec<String> = (members.chunks(10))
        .map(|ten| format!("{},\"a\":1", ten.join(",")))
        .collect();
    let (top, all) = (fields.join(","), members.join(","));
    let data = format!("{{{top},\"s\":{{{top}}}}}");
    let schema = ddl(&format!("a bigint, s struct<a: bigint>, {COL} string"));
    let mut req = ScanRequest::all(schema);
    req.projection = vec![ColumnPath::new(COL)];
    let o = options(&json!({})).with_rescued_data(Some(RescuedData::new(COL)));
    let start = std::time::Instant::now();
    let batches = read(data.as_bytes(), &o, &req).expect("read");
    let took = start.elapsed();
    let mut rows = rows_of(&batches);
    let got = rows.pop().and_then(|mut r| r.pop().flatten());
    assert!(rows.is_empty() && got == Some(format!("{{{all},\"s\":{{{all}}}}}")));
    assert!(took.as_secs() < 20, "{took:?}");
}
