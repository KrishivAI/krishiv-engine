// SPDX-License-Identifier: Apache-2.0
//! `with_rescued_data` over a Parquet file.
//!
//! What is rescued follows the documentation of rescued data in the design
//! note `0.4-cloudfiles-parity`, section 3.3 (the value as JSON, from a
//! comparison of the file's schema and the read schema). The exact text of
//! the values is ours: the documentation does not state it.

use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::ErrorClass;
use krishiv_types::variant::VariantBuilder;
use parquet::file::properties::WriterProperties;

use super::tests::{Env, write};
use crate::csv::tests::rows_of;
use crate::io::FileRef;
use crate::options::FormatOptions;
use crate::request::{CmpOp, ColumnPath, FieldMapping, PushdownExpr, ScalarValue, ScanRequest};
use crate::rescued::RescuedData;

const COL: &str = "_rescued_data";

fn utf8(name: &str) -> Field {
    Field::new(name, DataType::Utf8View, true)
}

fn int(name: &str) -> Field {
    Field::new(name, DataType::Int32, true)
}

/// A table schema of `fields` and the rescued column.
fn table(mut fields: Vec<Field>) -> SchemaRef {
    fields.push(utf8(COL));
    Arc::new(Schema::new(fields))
}

fn ints(values: &[Option<i32>]) -> ArrayRef {
    Arc::new(Int32Array::from(values.to_vec()))
}

fn put(env: &Env, columns: Vec<(&str, ArrayRef)>) -> FileRef {
    let batch =
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true)))
            .unwrap();
    env.put("f.parquet", write(&[batch], WriterProperties::default()))
}

/// Rescued data without the file path.
fn on(env: &Env) -> FormatOptions {
    env.options(&[])
        .with_rescued_data(Some(RescuedData::new(COL).with_file_path(false)))
}

/// The rows of a scan; `-` for a null.
fn got(env: &Env, file: &FileRef, req: &ScanRequest) -> Vec<Vec<String>> {
    rows_of(&env.scan(file, req, &on(env)).unwrap())
        .into_iter()
        .map(|r| {
            (r.into_iter())
                .map(|c| c.unwrap_or_else(|| "-".to_owned()))
                .collect()
        })
        .collect()
}

/// The rescued column alone.
fn rescued(env: &Env, file: &FileRef, fields: Vec<Field>) -> Vec<String> {
    let req = ScanRequest::new(table(fields), vec![ColumnPath::new(COL)]);
    got(env, file, &req).into_iter().flatten().collect()
}

#[test]
fn an_unknown_column_is_rescued_and_a_null_is_not() {
    let env = Env::new();
    let text: ArrayRef = Arc::new(StringArray::from(vec![Some("say \"hi\""), None, None]));
    let file = put(
        &env,
        vec![
            ("a", ints(&[Some(1), Some(2), None])),
            ("t", text),
            ("n", ints(&[Some(7), Some(8), None])),
        ],
    );
    assert_eq!(
        got(&env, &file, &ScanRequest::all(table(vec![int("a")]))),
        [
            ["1", r#"{"t":"say \"hi\"","n":7}"#],
            ["2", r#"{"n":8}"#],
            ["-", "-"],
        ]
    );
}

#[test]
fn a_file_that_fits_the_table_has_no_rescued_data() {
    let env = Env::new();
    let file = put(&env, vec![("a", ints(&[Some(1)]))]);
    // A wider type and a column the file lacks lose nothing.
    let long = Field::new("a", DataType::Int64, true);
    let req = ScanRequest::all(table(vec![long, int("missing")]));
    assert_eq!(got(&env, &file, &req), [["1", "-", "-"]]);
}

#[test]
fn a_value_of_another_type_is_rescued_and_reads_as_null() {
    let env = Env::new();
    let text: ArrayRef = Arc::new(StringArray::from(vec![Some("x"), None]));
    let file = put(&env, vec![("a", text), ("b", ints(&[Some(1), Some(2)]))]);
    let req = ScanRequest::all(table(vec![int("a"), int("b")]));
    assert_eq!(
        got(&env, &file, &req),
        [["-", "1", r#"{"a":"x"}"#], ["-", "2", "-"]]
    );
    // The same read without rescued data is an error.
    let plain = ScanRequest::all(Arc::new(Schema::new(vec![int("a")])));
    assert!(env.scan(&file, &plain, &env.options(&[])).is_err());
}

#[test]
fn an_integer_that_would_be_narrowed_is_rescued() {
    let env = Env::new();
    let file = put(&env, vec![("a", ints(&[Some(1), Some(70_000)]))]);
    let short = Field::new("a", DataType::Int16, true);
    assert_eq!(
        got(&env, &file, &ScanRequest::all(table(vec![short]))),
        [["-", r#"{"a":1}"#], ["-", r#"{"a":70000}"#]]
    );
}

#[test]
fn a_name_in_another_case_is_rescued_only_when_names_are_case_sensitive() {
    let env = Env::new();
    let file = put(&env, vec![("ID", ints(&[Some(1)]))]);
    let mut req = ScanRequest::all(table(vec![int("id")]));
    req.mapping = FieldMapping::ByName {
        case_sensitive: true,
    };
    assert_eq!(got(&env, &file, &req), [["-", r#"{"ID":1}"#]]);
    req.mapping = FieldMapping::ByName {
        case_sensitive: false,
    };
    assert_eq!(got(&env, &file, &req), [["1", "-"]]);
}

#[test]
fn a_struct_keeps_the_members_that_fit() {
    let env = Env::new();
    let fields = vec![int("x"), int("new")];
    let s: ArrayRef = Arc::new(StructArray::new(
        fields.into(),
        vec![ints(&[Some(1), Some(2)]), ints(&[Some(3), None])],
        None,
    ));
    let file = put(&env, vec![("s", s)]);
    let kept = Field::new("s", DataType::Struct(vec![int("x")].into()), true);
    let req = ScanRequest::all(table(vec![kept]));
    let out = env.scan(&file, &req, &on(&env)).unwrap();
    let batch = out.first().unwrap();
    let x = batch.column(0).as_struct().column(0);
    assert_eq!(x.as_ref(), &Int32Array::from(vec![1, 2]) as &dyn Array);
    let text = batch.column(1).as_string_view();
    assert_eq!(
        text.iter().collect::<Vec<_>>(),
        [Some(r#"{"s":{"new":3}}"#), None]
    );
}

#[test]
fn a_list_and_a_map_are_rescued_whole() {
    let env = Env::new();
    let mut list = ListBuilder::new(Int32Builder::new());
    list.append_value([Some(1), None]);
    list.append_value([]);
    list.append_null();
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    map.keys().append_value("k");
    map.values().append_value(5);
    map.append(true).unwrap();
    map.append(true).unwrap();
    map.append(false).unwrap();
    let file = put(
        &env,
        vec![
            ("l", Arc::new(list.finish()) as ArrayRef),
            ("m", Arc::new(map.finish())),
        ],
    );
    // Unknown columns: an empty list or map is a value too.
    assert_eq!(
        rescued(&env, &file, vec![int("a")]),
        [r#"{"l":[1,null],"m":{"k":5}}"#, r#"{"l":[],"m":{}}"#, "-"]
    );
    // Elements of another type: the column reads as NULL in every row, so an
    // empty list is rescued too.
    let element = Arc::new(Field::new("item", DataType::Boolean, true));
    let l = Field::new("l", DataType::List(element), true);
    assert_eq!(
        rescued(&env, &file, vec![l, int("m")]),
        [r#"{"l":[1,null],"m":{"k":5}}"#, r#"{"l":[],"m":{}}"#, "-"]
    );
}

#[test]
fn an_unknown_variant_is_rescued_as_its_json() {
    let env = Env::new();
    let (metadata, value) = VariantBuilder::from_json(r#"{"a":[1,"x"]}"#).unwrap();
    let DataType::Struct(fields) = krishiv_types::DataType::Variant.to_arrow() else {
        panic!("a variant is a struct");
    };
    let columns = (fields.iter())
        .map(|f| {
            let bytes = if f.name() == "value" {
                &value
            } else {
                &metadata
            };
            let a: ArrayRef = Arc::new(BinaryViewArray::from_iter_values([bytes.as_slice()]));
            a
        })
        .collect();
    let v: ArrayRef = Arc::new(StructArray::new(fields, columns, None));
    let file = put(&env, vec![("v", v)]);
    assert_eq!(
        rescued(&env, &file, vec![int("a")]),
        [r#"{"v":{"a":[1,"x"]}}"#]
    );
}

#[test]
fn a_partition_column_in_the_file_is_known() {
    let env = Env::new();
    let one = || ints(&[Some(1)]);
    let file = put(&env, vec![("a", one()), ("Day", one()), ("n", one())]);
    let mut req = ScanRequest::all(table(vec![int("a")]));
    req.partition_columns = vec!["day".to_owned()];
    req.mapping = FieldMapping::ByName {
        case_sensitive: false,
    };
    assert_eq!(got(&env, &file, &req), [["1", r#"{"n":1}"#]]);
}

#[test]
fn a_file_column_with_the_name_of_the_rescued_column_is_rescued() {
    let env = Env::new();
    let own: ArrayRef = Arc::new(StringArray::from(vec!["mine"]));
    let file = put(&env, vec![("a", ints(&[Some(1)])), (COL, own)]);
    assert_eq!(
        got(&env, &file, &ScanRequest::all(table(vec![int("a")]))),
        [["1", r#"{"_rescued_data":"mine"}"#]]
    );
}

#[test]
fn the_rescued_column_does_not_have_to_be_read() {
    let env = Env::new();
    let file = put(&env, vec![("a", ints(&[Some(1)])), ("n", ints(&[Some(2)]))]);
    let schema = table(vec![int("a")]);
    let only_a = ScanRequest::new(Arc::clone(&schema), vec![ColumnPath::new("a")]);
    assert_eq!(got(&env, &file, &only_a), [["1"]]);
    let none = ScanRequest::new(schema, Vec::new());
    let out = env.scan(&file, &none, &on(&env)).unwrap();
    assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

#[test]
fn a_filter_never_drops_a_row_by_a_value_that_reads_as_null() {
    let env = Env::new();
    let long: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let file = put(&env, vec![("a", ints(&[Some(1), Some(2)])), ("b", long)]);
    let short = Field::new("a", DataType::Int16, true);
    let schema = table(vec![short, Field::new("b", DataType::Int64, true)]);
    let want = [["-", "1", r#"{"a":1}"#], ["-", "2", r#"{"a":2}"#]];
    let filters = [
        PushdownExpr::IsNull(ColumnPath::new("a")),
        PushdownExpr::IsNotNull(ColumnPath::new(COL)),
        PushdownExpr::cmp(ColumnPath::new(COL), CmpOp::NotEq, ScalarValue::Int32(9)),
    ];
    for filter in filters {
        let mut req = ScanRequest::all(Arc::clone(&schema));
        req.predicate = Some(filter);
        assert_eq!(got(&env, &file, &req), want, "{:?}", req.predicate);
    }
}

#[test]
fn the_row_index_stays_the_last_column() {
    let env = Env::new();
    let file = put(&env, vec![("n", ints(&[Some(5), Some(6)]))]);
    let mut req = ScanRequest::all(table(vec![int("a")]));
    req.metadata_cols.row_index = true;
    assert_eq!(
        got(&env, &file, &req),
        [["-", r#"{"n":5}"#, "0"], ["-", r#"{"n":6}"#, "1"]]
    );
}

#[test]
fn the_file_path_is_the_last_member_and_only_beside_rescued_data() {
    let env = Env::new();
    let file = put(&env, vec![("n", ints(&[Some(5), None]))]);
    let o = (env.options(&[])).with_rescued_data(Some(RescuedData::new(COL)));
    let req = ScanRequest::new(table(vec![int("a")]), vec![ColumnPath::new(COL)]);
    let out = rows_of(&env.scan(&file, &req, &o).unwrap());
    let first = out[0][0].as_deref().unwrap();
    assert!(first.starts_with(r#"{"n":5,"_file_path":""#), "{first}");
    assert!(first.ends_with(r#"f.parquet"}"#), "{first}");
    assert_eq!(out[1][0], None);
}

#[test]
fn an_unknown_field_error_comes_before_rescued_data() {
    let env = Env::new();
    let file = put(&env, vec![("n", ints(&[Some(5)]))]);
    let req = ScanRequest::all(table(vec![int("a")]));
    let e = (env.scan(&file, &req, &on(&env).with_unknown_fields_error(true))).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnknownFieldInRecord);
}
