// SPDX-License-Identifier: Apache-2.0
//! `with_rescued_data` on CSV records: what the rescued data column holds.
//!
//! What is rescued follows the documentation of rescued data in the design
//! note `0.4-cloudfiles-parity`, section 3.3. The text of the values is ours:
//! the documentation does not state it.

use serde_json::{Value, json};

use super::tests::{ddl, options, read, read_split, rows_of};
use crate::io::ByteRange;
use crate::options::FormatOptions;
use crate::request::{ColumnPath, FieldMapping, ScanRequest};
use crate::rescued::RescuedData;

const COL: &str = "_rescued_data";

type Rows = Vec<Vec<Option<String>>>;

fn on(more: &Value) -> FormatOptions {
    options(more).with_rescued_data(Some(RescuedData::new(COL)))
}

fn header() -> FormatOptions {
    on(&json!({"header": "true"}))
}

fn all(schema: &str) -> ScanRequest {
    ScanRequest::all(ddl(&format!("{schema}, {COL} string")))
}

/// Rows with `-` for a null.
fn rows(want: &[&[&str]]) -> Rows {
    let cell = |c: &&str| (*c != "-").then(|| (*c).to_owned());
    want.iter().map(|r| r.iter().map(cell).collect()).collect()
}

fn got(data: &str, o: &FormatOptions, req: &ScanRequest) -> Rows {
    rows_of(&read(data.as_bytes(), o, req).expect("read"))
}

#[test]
fn a_record_with_a_place_for_every_value_has_no_rescued_data() {
    assert_eq!(
        got("id,b\n1,x\n,\n", &header(), &all("id bigint, b string")),
        rows(&[&["1", "x", "-"], &["-", "-", "-"]])
    );
}

#[test]
fn an_unknown_column_is_rescued_by_its_name() {
    assert_eq!(
        got(
            "new,id\n\"say \"\"hi\"\"\",1\n,2\n",
            &on(&json!({"header": "true", "escape": "\""})),
            &all("id bigint")
        ),
        rows(&[&["1", r#"{"new":"say \"hi\""}"#], &["2", "-"]])
    );
}

#[test]
fn a_value_of_another_type_is_rescued_as_its_text() {
    let data = "id,d\n007x,2026-13-01\n2,2026-01-02\n";
    let want = rows(&[
        &["-", "-", r#"{"id":"007x","d":"2026-13-01"}"#],
        &["2", "2026-01-02", "-"],
    ]);
    for mode in ["PERMISSIVE", "DROPMALFORMED", "FAILFAST"] {
        let o = on(&json!({"header": "true", "mode": mode}));
        assert_eq!(got(data, &o, &all("id bigint, d date")), want, "{mode}");
    }
}

#[test]
fn without_a_header_values_after_the_last_column_are_rescued_by_position() {
    for mode in ["PERMISSIVE", "DROPMALFORMED", "FAILFAST"] {
        assert_eq!(
            got(
                "1,x,y,,z\n",
                &on(&json!({"mode": mode})),
                &all("a bigint, b string")
            ),
            rows(&[&["1", "x", r#"{"_c2":"y","_c4":"z"}"#]]),
            "{mode}"
        );
    }
}

#[test]
fn a_value_after_the_last_header_name_is_rescued() {
    assert_eq!(
        got("id\n1,x\n", &header(), &all("id bigint")),
        rows(&[&["1", r#"{"_c1":"x"}"#]])
    );
}

#[test]
fn a_record_with_too_few_values_is_still_malformed() {
    let schema = "a bigint, b string, _corrupt_record string";
    assert_eq!(
        got("x\n1,y\n", &on(&json!({})), &all(schema)),
        rows(&[&["-", "-", "x", "-"], &["1", "y", "-", "-"]])
    );
    let drop = on(&json!({"mode": "DROPMALFORMED"}));
    assert_eq!(
        got("x\n1,y\n", &drop, &all("a bigint, b string")),
        rows(&[&["1", "y", "-"]])
    );
}

#[test]
fn names_match_as_the_request_says() {
    let mut req = all("id bigint");
    req.mapping = FieldMapping::ByName {
        case_sensitive: true,
    };
    assert_eq!(
        got("ID\n7\n", &header(), &req),
        rows(&[&["-", r#"{"ID":"7"}"#]])
    );
    req.mapping = FieldMapping::ByName {
        case_sensitive: false,
    };
    assert_eq!(got("ID\n7\n", &header(), &req), rows(&[&["7", "-"]]));
}

#[test]
fn the_rescued_data_does_not_depend_on_the_columns_read() {
    let mut req = all("id bigint, b bigint");
    let data = "id,b,c\nx,y,z\n1,2,\n";
    req.projection = vec![ColumnPath::new(COL)];
    assert_eq!(
        got(data, &header(), &req),
        rows(&[&[r#"{"id":"x","b":"y","c":"z"}"#], &["-"]])
    );
    // A read without the column keeps the same rows.
    req.projection = vec![ColumnPath::new("b")];
    let drop = on(&json!({"header": "true", "mode": "DROPMALFORMED"}));
    assert_eq!(got(data, &drop, &req), rows(&[&["-"], &["2"]]));
    // A short record is malformed whichever columns are read.
    let drop = on(&json!({"mode": "DROPMALFORMED"}));
    req.projection = vec![ColumnPath::new(COL)];
    assert_eq!(got("x\n1,2\n", &drop, &req), rows(&[&["-"]]));
}

#[test]
fn a_file_column_named_as_the_rescued_or_the_corrupt_column_is_not_rescued() {
    assert_eq!(
        got(
            "id,_rescued_data,_corrupt_record\n1,x,y\n",
            &header(),
            &all("id bigint")
        ),
        rows(&[&["1", "-"]])
    );
}

#[test]
fn every_split_of_a_file_rescues_by_the_header() {
    let data = "new,id\na,1\nb,2\nc,3\n";
    let req = all("id bigint");
    let want = rows(&[
        &["1", r#"{"new":"a"}"#],
        &["2", r#"{"new":"b"}"#],
        &["3", r#"{"new":"c"}"#],
    ]);
    let len = data.len() as u64;
    for at in 1..len {
        let mut got = Rows::new();
        for split in [ByteRange::new(0, at), ByteRange::new(at, len)] {
            let part = read_split(data.as_bytes(), &header(), &req, split).expect("read");
            got.extend(rows_of(&part));
        }
        assert_eq!(got, want, "split at {at}");
    }
}

#[test]
fn whole_files_are_rescued_as_lines_are() {
    let o = on(&json!({"header": "true", "multiLine": "true"}));
    assert_eq!(
        got("new,id\n\"a\nb\",one\n", &o, &all("id bigint")),
        rows(&[&["-", r#"{"new":"a\nb","id":"one"}"#]])
    );
}

#[test]
fn an_unknown_column_that_must_fail_the_read_does() {
    let o = header().with_unknown_fields_error(true);
    assert!(read(b"id,new\n1,x\n", &o, &all("id bigint")).is_err());
}

#[test]
fn a_partition_column_in_the_file_is_known() {
    let mut req = all("id bigint");
    req.partition_columns = vec!["day".to_owned()];
    assert_eq!(
        got("id,day,n\n1,2,3\n", &header(), &req),
        rows(&[&["1", r#"{"n":"3"}"#]])
    );
}

#[test]
fn a_text_that_stands_for_null_is_not_rescued() {
    let o = on(&json!({"header": "true", "nullValue": "NA"}));
    assert_eq!(
        got("id,n\nNA,NA\n1,x\n", &o, &all("id bigint")),
        rows(&[&["-", "-"], &["1", r#"{"n":"x"}"#]])
    );
}

#[test]
fn a_count_reads_every_record() {
    let mut req = all("id bigint");
    req.projection = Vec::new();
    let out = read(b"id,n\nx,1\n2,\n", &header(), &req).expect("read");
    assert_eq!(
        out.iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        2
    );
}
