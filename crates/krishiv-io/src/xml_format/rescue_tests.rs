// SPDX-License-Identifier: Apache-2.0
//! `with_rescued_data` on XML records: what the rescued data column holds.
//!
//! What is rescued follows the documentation of rescued data in the design
//! note `0.4-cloudfiles-parity`, section 3.3. The text of the values is ours:
//! the documentation does not state it.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use bytes::Bytes;
use krishiv_common::config::Config;

use super::XmlFormat;
use super::decode::XmlDecoder;
use crate::csv::tests::{ddl, rows_of};
use crate::error::FormatError;
use crate::format::{Decoder, FileFormat, FileMetadata, Step};
use crate::io::ByteRange;
use crate::options::FormatOptions;
use crate::request::{ColumnPath, FieldMapping, ScanRequest};
use crate::rescued::RescuedData;
use crate::text::TextMetadata;
use krishiv_common::secret::OptionValue;

const COL: &str = "_rescued_data";

type Rows = Vec<Vec<Option<String>>>;

fn on(more: &[(&str, &str)]) -> FormatOptions {
    let user: BTreeMap<String, OptionValue> = [("rowTag", "r")]
        .iter()
        .chain(more)
        .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, *v)))
        .collect();
    XmlFormat
        .options()
        .parse(&user, &Config::new())
        .expect("options")
        .0
        .with_rescued_data(Some(RescuedData::new(COL)))
}

fn all(schema: &str) -> ScanRequest {
    ScanRequest::all(ddl(&format!("{schema}, {COL} string")))
}

/// A request for one column `name` of `dt` and the rescued data.
fn typed(name: &str, dt: DataType) -> ScanRequest {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new(name, dt, true),
        Field::new(COL, DataType::Utf8View, true),
    ]));
    ScanRequest::all(schema)
}

fn read(data: &str, o: &FormatOptions, req: &ScanRequest) -> Result<Rows, FormatError> {
    Ok(rows_of(&batches(data, o, req)?))
}

fn batches(
    data: &str,
    o: &FormatOptions,
    req: &ScanRequest,
) -> Result<Vec<RecordBatch>, FormatError> {
    let bytes = Bytes::copy_from_slice(data.as_bytes());
    let size = bytes.len() as u64;
    let m: Arc<dyn FileMetadata> = Arc::new(TextMetadata { size, codec: None });
    let split = ByteRange::new(0, size);
    let units = XmlFormat.plan_units(m.as_ref(), &split, req)?;
    let mut d = XmlDecoder::new(&m, &units, req, o)?;
    let mut batches = Vec::new();
    loop {
        match d.step()? {
            Step::Done => return Ok(batches),
            Step::Batch(b) => batches.push(b),
            Step::NeedData(ranges) => {
                let data = ranges
                    .into_iter()
                    .map(|r| {
                        let at = usize::try_from(r.start).expect("start")
                            ..usize::try_from(r.end).expect("end");
                        (r, bytes.slice(at))
                    })
                    .collect();
                d.push(data)?;
            }
        }
    }
}

fn got(data: &str, req: &ScanRequest) -> Rows {
    read(data, &on(&[]), req).expect("read")
}

/// `-` is null.
fn rows(want: &[&[&str]]) -> Rows {
    want.iter()
        .map(|r| {
            r.iter()
                .map(|v| (*v != "-").then(|| (*v).to_owned()))
                .collect()
        })
        .collect()
}

#[test]
fn a_record_that_fits_rescues_nothing() {
    assert_eq!(
        got("<r><id>1</id></r>", &all("id bigint")),
        rows(&[&["1", "-"]])
    );
}

#[test]
fn unknown_elements_and_attributes_are_rescued() {
    assert_eq!(
        got(
            r#"<r k="v"><id>1</id><b>2</b><c x="1"><d>e</d></c></r>"#,
            &all("id bigint")
        ),
        rows(&[&["1", r#"{"_k":"v","b":"2","c":{"_x":"1","d":"e"}}"#]])
    );
}

#[test]
fn a_repeated_unknown_element_is_an_array() {
    assert_eq!(
        got("<r><id>1</id><b>2</b><b/><b>3</b></r>", &all("id bigint")),
        rows(&[&["1", r#"{"b":["2",null,"3"]}"#]])
    );
}

#[test]
fn a_mismatched_value_is_null_and_its_text_rescued() {
    assert_eq!(
        got("<r><id>x</id><s>y</s></r>", &all("id bigint, s string")),
        rows(&[&["-", "y", r#"{"id":"x"}"#]])
    );
}

#[test]
fn the_last_of_a_repeated_scalar_decides() {
    let req = all("id bigint");
    assert_eq!(
        got("<r><id>x</id><id>2</id></r>", &req),
        rows(&[&["2", "-"]])
    );
    assert_eq!(
        got("<r><id>2</id><id>x</id></r>", &req),
        rows(&[&["-", r#"{"id":"x"}"#]])
    );
}

#[test]
fn an_attribute_column_converts_or_is_rescued() {
    let req = all("_k bigint");
    assert_eq!(got(r#"<r k="1"/>"#, &req), rows(&[&["1", "-"]]));
    assert_eq!(got(r#"<r k="x"/>"#, &req), rows(&[&["-", r#"{"_k":"x"}"#]]));
}

#[test]
fn the_attributes_of_a_scalar_element_are_rescued() {
    assert_eq!(
        got(r#"<r><id unit="m">1</id></r>"#, &all("id bigint")),
        rows(&[&["1", r#"{"id":{"_unit":"m"}}"#]])
    );
}

#[test]
fn text_beside_elements_is_rescued_under_the_value_tag() {
    assert_eq!(
        got("<r>note<id>1</id></r>", &all("id bigint")),
        rows(&[&["1", r#"{"_VALUE":"note"}"#]])
    );
}

#[test]
fn empty_and_null_texts_have_nothing_to_rescue() {
    let o = on(&[("nullValue", "NA")]);
    assert_eq!(
        read("<r><id>NA</id><b>NA</b><c></c></r>", &o, &all("id bigint")).expect("read"),
        rows(&[&["-", "-"]])
    );
}

#[test]
fn a_struct_keeps_its_good_members() {
    let s = DataType::Struct(Fields::from(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ]));
    // Only the rescued column is read, so the struct needs no renderer.
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("s", s, true),
        Field::new(COL, DataType::Utf8View, true),
    ]));
    let req = ScanRequest::new(schema, vec![ColumnPath(vec![COL.to_owned()])]);
    assert_eq!(
        got("<r><s><a>1</a><b>x</b><c>3</c></s></r>", &req),
        rows(&[&[r#"{"s":{"b":"x","c":"3"}}"#]])
    );
    assert_eq!(
        got("<r><s>5</s></r>", &req),
        rows(&[&[r#"{"s":{"_VALUE":"5"}}"#]])
    );
}

#[test]
fn a_list_is_rescued_whole() {
    let item = Arc::new(Field::new("item", DataType::Int64, true));
    let schema = typed("l", DataType::List(item)).table_schema;
    let req = ScanRequest::new(schema, vec![ColumnPath(vec![COL.to_owned()])]);
    assert_eq!(
        got(
            "<R><r><l>1</l><l>x</l></r><r><l>1</l><l>2</l></r><r><l>x</l></r></R>",
            &req
        ),
        rows(&[&[r#"{"l":["1","x"]}"#], &["-"], &[r#"{"l":["x"]}"#]])
    );
}

#[test]
fn names_match_by_case_when_the_request_says_so() {
    let mut req = all("id bigint");
    assert_eq!(got("<r><ID>1</ID></r>", &req), rows(&[&["1", "-"]]));
    req.mapping = FieldMapping::ByName {
        case_sensitive: true,
    };
    assert_eq!(
        got("<r><ID>1</ID></r>", &req),
        rows(&[&["-", r#"{"ID":"1"}"#]])
    );
}

#[test]
fn a_partition_column_is_known() {
    let mut req = all("id bigint, p string");
    req.partition_columns = vec!["p".to_owned()];
    req.projection = vec![
        ColumnPath(vec!["id".to_owned()]),
        ColumnPath(vec![COL.to_owned()]),
    ];
    assert_eq!(got("<r><id>1</id><p>9</p></r>", &req), rows(&[&["1", "-"]]));
}

#[test]
fn an_element_named_as_the_rescued_column_is_unknown() {
    assert_eq!(
        got(
            &format!("<r><id>1</id><{COL}>z</{COL}></r>"),
            &all("id bigint")
        ),
        rows(&[&["1", r#"{"_rescued_data":"z"}"#]])
    );
}

#[test]
fn the_text_does_not_depend_on_the_columns_read() {
    let schema = all("id bigint, n bigint").table_schema;
    let req = ScanRequest::new(schema, vec![ColumnPath(vec![COL.to_owned()])]);
    assert_eq!(
        got("<r><id>1</id><n>x</n><u>2</u></r>", &req),
        rows(&[&[r#"{"n":"x","u":"2"}"#]])
    );
}

#[test]
fn a_mismatch_is_not_malformed_in_any_mode() {
    let data = "<R><r><id>x</id></r><r><id>2</id></r></R>";
    let want = rows(&[&["-", r#"{"id":"x"}"#], &["2", "-"]]);
    for mode in ["PERMISSIVE", "DROPMALFORMED", "FAILFAST"] {
        let o = on(&[("mode", mode)]);
        assert_eq!(
            read(data, &o, &all("id bigint")).expect("read"),
            want,
            "{mode}"
        );
    }
}

#[test]
fn a_record_that_does_not_parse_is_malformed_and_not_rescued() {
    // The file is read up to its first markup error, as without rescued data.
    let data = "<R><r><id>2</id></r><r><id>1</b></r></R>";
    let req = all("id bigint, _corrupt_record string");
    let permissive = got(data, &req);
    assert_eq!(
        permissive,
        // Spark's corrupt record is the text it parsed from: the whole file.
        rows(&[&["2", "-", "-"], &["-", data, "-"]])
    );
    let drop = on(&[("mode", "DROPMALFORMED")]);
    assert_eq!(
        read(data, &drop, &all("id bigint")).expect("read"),
        rows(&[&["2", "-"]])
    );
    let fail = on(&[("mode", "FAILFAST")]);
    assert!(read(data, &fail, &all("id bigint")).is_err());
}

#[test]
fn the_file_path_is_the_last_member() {
    let on_path = |with: bool| {
        let settings = RescuedData::new(COL).with_file_path(with);
        on(&[]).with_rescued_data(Some(settings.for_file("s3://b/f.xml")))
    };
    let req = all("id bigint");
    let data = "<R><r><id>1</id><b>2</b></r><r><id>2</id></r></R>";
    assert_eq!(
        read(data, &on_path(true), &req).expect("read"),
        rows(&[
            &["1", r#"{"b":"2","_file_path":"s3://b/f.xml"}"#],
            &["2", "-"]
        ])
    );
    assert_eq!(
        read(data, &on_path(false), &req).expect("read"),
        rows(&[&["1", r#"{"b":"2"}"#], &["2", "-"]])
    );
}

/// `s.a` and the rescued data of a table with `s struct<a: bigint, b: b>`.
fn member(data: &str, b: DataType) -> Rows {
    member_of(data, Field::new("b", b, true))
}

fn member_of(data: &str, b: Field) -> Rows {
    let s = DataType::Struct(Fields::from(vec![
        Field::new("a", DataType::Int64, true),
        b,
    ]));
    let mut req = typed("s", s);
    req.projection = vec![ColumnPath::nested(["s", "a"]), ColumnPath::new(COL)];
    let mut rows = Vec::new();
    for b in batches(data, &on(&[]), &req).expect("read") {
        assert_eq!(b.schema(), req.output_schema().expect("schema"));
        let a = b.column(0).as_struct().column(0);
        let rescued = b.project(&[1]).expect("the rescued column");
        for (a, mut r) in a
            .as_primitive::<Int64Type>()
            .iter()
            .zip(rows_of(&[rescued]))
        {
            r.insert(0, a.map(|a| a.to_string()));
            rows.push(r);
        }
    }
    rows
}

#[test]
fn a_member_that_is_not_read_is_known_and_still_checked() {
    let data = "<R><r><s><a>1</a><b>2</b></s></r><r><s><a>1</a><b>x</b><c>3</c></s></r></R>";
    assert_eq!(
        member(data, DataType::Int64),
        rows(&[&["1", "-"], &["1", r#"{"s":{"b":"x","c":"3"}}"#]])
    );
}

/// As when none of the column is read.
#[test]
fn a_column_with_a_member_the_reader_lacks_rescues_nothing() {
    let list = |t| DataType::List(Arc::new(Field::new("item", t, true)));
    assert_eq!(
        member(
            "<r><s><a>1</a><b>2</b></s><u>3</u></r>",
            list(list(DataType::Int64))
        ),
        rows(&[&["1", r#"{"u":"3"}"#]])
    );
}

#[test]
fn excluded_attributes_are_neither_read_nor_rescued() {
    let data = r#"<r id="7" k="v"><n x="1">2</n><u y="2">3</u><w z="3"><d>4</d></w></r>"#;
    let o = on(&[("excludeAttribute", "true")]);
    assert_eq!(
        read(data, &o, &all("_id bigint, n bigint")).expect("read"),
        rows(&[&["-", "2", r#"{"u":"3","w":{"d":"4"}}"#]])
    );
}

/// `excludeAttribute` leaves the attributes of a map in, so one that does not
/// convert is rescued: of a column, of a list's item and of a member.
#[test]
fn excluded_attributes_of_a_map_are_read_and_rescued() {
    let entries = Fields::from(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, true),
    ]);
    let entries = Field::new("entries", DataType::Struct(entries), false);
    let map = DataType::Map(Arc::new(entries), false);
    let list = |t| DataType::List(Arc::new(Field::new("item", t, true)));
    let row = DataType::Struct(Fields::from(vec![
        Field::new("m", map.clone(), true),
        Field::new("b", DataType::Int64, true),
    ]));
    let o = on(&[("excludeAttribute", "true")]);
    let check = |data: &str, dt: DataType, want: &str| {
        let got = batches(data, &o, &typed("c", dt)).expect("read");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].column(0).null_count(), 1, "{data}");
        assert_eq!(rows_of(&[got[0].project(&[1]).unwrap()]), rows(&[&[want]]));
    };
    let bad = r#"<r><c k="bad"/></r>"#;
    check(bad, map.clone(), r#"{"c":{"_k":"bad"}}"#);
    check(bad, list(map.clone()), r#"{"c":[{"_k":"bad"}]}"#);
    // A map does not read the text of its element, which can have the same name.
    let data = r#"<r><c VALUE="bad">7</c></r>"#;
    check(data, map.clone(), r#"{"c":{"_VALUE":["bad","7"]}}"#);
    let data = r#"<r><c k="bad"><_k>5</_k></c></r>"#;
    check(data, map, r#"{"c":{"_k":["bad","5"]}}"#);
    // The struct converts, its map does not: only the map is NULL.
    let data = r#"<r><c z="1"><m k="bad"/><b y="2">3</b></c></r>"#;
    let got = batches(data, &o, &typed("c", list(row))).expect("read");
    assert_eq!(
        rows_of(&[got[0].project(&[1]).unwrap()]),
        rows(&[&[r#"{"c":[{"m":{"_k":"bad"},"b":"3"}]}"#]])
    );
}

/// An attribute, the text and a child of one name are all kept, in the record
/// and in an element of it.
#[test]
fn rescued_values_of_one_name_are_all_kept() {
    let data = r#"<R><r VALUE="a"><n>1</n>7</r>
        <r k="a"><n>2</n><_k>b</_k><_k>c</_k></r>
        <r><n>3</n><u VALUE="a">7</u></r>
        <r><n VALUE="a" k="b">4</n></r>
        <r k="a"><n>5</n><_k/></r></R>"#;
    assert_eq!(
        read(data, &on(&[]), &all("n bigint")).expect("read"),
        rows(&[
            &["1", r#"{"_VALUE":["a","7"]}"#],
            &["2", r#"{"_k":["a","b","c"]}"#],
            &["3", r#"{"u":{"_VALUE":["a","7"]}}"#],
            &["4", r#"{"n":{"_VALUE":"a","_k":"b"}}"#],
            &["5", r#"{"_k":"a"}"#],
        ])
    );
}

/// What is only checked does not fail the read: a member or column that is
/// declared not null, or of a type no array is built of.
#[test]
fn a_member_that_is_not_read_cannot_fail_the_read() {
    let data = "<R><r><s><a>1</a></s></r><r><s><a>1</a><b>x</b></s></r></R>";
    assert_eq!(
        member_of(data, Field::new("b", DataType::Int64, false)),
        rows(&[&["1", "-"], &["1", r#"{"s":{"b":"x"}}"#]])
    );
    let item = Arc::new(Field::new("item", DataType::Int64, true));
    assert_eq!(
        member(data, DataType::LargeList(item)),
        rows(&[&["1", "-"], &["1", r#"{"s":{"b":["x"]}}"#]])
    );
    let schema = Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new(COL, DataType::Utf8View, true),
    ]);
    let req = ScanRequest::new(Arc::new(schema), vec![ColumnPath::new(COL)]);
    assert_eq!(
        got("<R><r><n>x</n></r><r/></R>", &req),
        rows(&[&[r#"{"n":"x"}"#], &["-"]])
    );
}

/// A record with very many names costs time in proportion to them, and its
/// members keep the order of the record.
#[test]
fn a_record_with_very_many_names_is_read_quickly() {
    const NAMES: usize = 200_000;
    let attributes: String = (0..NAMES).map(|i| format!(" a{i}=\"1\"")).collect();
    let children: String = (0..NAMES).map(|i| format!("<c{i}>1</c{i}>")).collect();
    let data = format!("<R><r{attributes}>{children}<u{attributes}>{children}</u></r></R>");
    let members: Vec<String> = (0..NAMES)
        .map(|i| format!("\"_a{i}\":\"1\""))
        .chain((0..NAMES).map(|i| format!("\"c{i}\":\"1\"")))
        .collect();
    let members = members.join(",");
    let start = std::time::Instant::now();
    let got = read(&data, &on(&[]), &all("n bigint")).expect("read");
    let took = start.elapsed();
    let want = format!("{{{members},\"u\":{{{members}}}}}");
    assert!(got == rows(&[&["-", &want]]));
    assert!(took.as_secs() < 20, "{took:?}");
}
