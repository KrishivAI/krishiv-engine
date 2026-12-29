// SPDX-License-Identifier: Apache-2.0
//! `with_columns_by_header` and `with_unknown_fields_error`: files of one
//! table whose headers differ.

use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde_json::{Value, json};

use super::tests::{ddl, options, read, read_split, rows_of};
use crate::io::ByteRange;
use crate::options::FormatOptions;
use crate::request::{FieldMapping, ScanRequest};
use crate::{FileRef, IoConfig, IoScheduler, StoreId};

type Rows = Vec<Vec<Option<String>>>;

fn header(more: &Value) -> FormatOptions {
    let mut m = more.clone();
    m["header"] = json!("true");
    options(&m)
}

fn by_name(more: &Value) -> FormatOptions {
    header(more).with_columns_by_header(true)
}

fn rows(want: &[&[&str]]) -> Rows {
    let cell = |c: &&str| (*c != "-").then(|| (*c).to_owned());
    want.iter().map(|r| r.iter().map(cell).collect()).collect()
}

fn got(data: &str, o: &FormatOptions, req: &ScanRequest) -> Rows {
    rows_of(&read(data.as_bytes(), o, req).expect("read"))
}

fn all(schema: &str) -> ScanRequest {
    ScanRequest::all(ddl(schema))
}

/// The field a refusal names.
fn named_field(message: &str) -> String {
    let from = message.find("field ").expect("field") + "field ".len();
    let to = message.find(" that").expect("that");
    message[from..to].to_owned()
}

/// The unknown column the read is refused for, or `None` when it reads.
fn unknown(data: &str, o: FormatOptions, req: &ScanRequest) -> Option<String> {
    let e = read(data.as_bytes(), &o.with_unknown_fields_error(true), req).err()?;
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnknownFieldInRecord,
        "{e}"
    );
    Some(named_field(&e.to_string()))
}

#[test]
fn a_new_column_in_the_middle_does_not_move_the_others() {
    let data = "a,x,b\n1,2,3\n";
    let merged = all("a int, b int, x int");
    assert_eq!(
        got(data, &by_name(&json!({})), &merged),
        rows(&[&["1", "3", "2"]])
    );
    // By position, as Spark reads it, the values are under other names.
    assert_eq!(
        got(data, &header(&json!({})), &merged),
        rows(&[&["1", "2", "3"]])
    );
}

#[test]
fn a_column_the_file_lacks_is_null_and_the_record_is_not_malformed() {
    let o = by_name(&json!({"mode": "FAILFAST"}));
    assert_eq!(
        got("b\n3\n4\n", &o, &all("a int, b int, x string")),
        rows(&[&["-", "3", "-"], &["-", "4", "-"]])
    );
}

#[test]
fn a_record_is_malformed_against_its_own_header() {
    let o = by_name(&json!({"mode": "DROPMALFORMED"}));
    assert_eq!(
        got("b,a\n1,2\n3\n4,5,6\n", &o, &all("a int, b int, x int")),
        rows(&[&["2", "1", "-"]])
    );
}

#[test]
fn the_corrupt_record_column_is_not_looked_up_in_the_header() {
    let schema = all("a int, _corrupt_record string, b int");
    assert_eq!(
        got("b,a\n1,2\nq,3\n", &by_name(&json!({})), &schema),
        rows(&[&["2", "-", "1"], &["3", "q,3", "-"]])
    );
}

#[test]
fn only_the_selected_columns_are_read_by_name() {
    let schema = ddl("a int, b int, x int");
    let whole = ScanRequest::all(Arc::clone(&schema));
    let pick = |i: usize| ScanRequest::new(Arc::clone(&schema), vec![whole.projection[i].clone()]);
    let o = by_name(&json!({}));
    let data = "x,b\n1,2\n3,4\n";
    assert_eq!(got(data, &o, &pick(2)), rows(&[&["1"], &["3"]]));
    assert_eq!(got(data, &o, &pick(0)), rows(&[&["-"], &["-"]]));
    // A count reads no value, but still not the header as a row.
    let count = ScanRequest::new(schema, Vec::new());
    let n: usize = read(data.as_bytes(), &o, &count)
        .expect("count")
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .sum();
    assert_eq!(n, 2);
}

#[test]
fn names_compare_as_the_scan_does() {
    let data = "B,a\n1,2\n";
    let mut req = all("a int, b int");
    req.mapping = FieldMapping::ByName {
        case_sensitive: false,
    };
    let o = by_name(&json!({}));
    assert_eq!(got(data, &o, &req), rows(&[&["2", "1"]]));
    assert_eq!(unknown(data, o.clone(), &req), None);
    req.mapping = FieldMapping::ByName {
        case_sensitive: true,
    };
    assert_eq!(got(data, &o, &req), rows(&[&["2", "-"]]));
    assert_eq!(unknown(data, o, &req).as_deref(), Some("B"));
}

#[tokio::test]
async fn a_scan_stream_compares_names_as_the_scan_does() {
    let data = "B,a\n1,2\n";
    let mut req = all("a int, b int");
    req.mapping = FieldMapping::ByName {
        case_sensitive: false,
    };
    let batches = super::tests::streamed(data.as_bytes(), &by_name(&json!({})), &req).await;
    assert_eq!(super::tests::rows_of(&batches), rows(&[&["2", "1"]]));
}

#[test]
fn blank_and_repeated_names_are_the_inferred_ones() {
    let o = by_name(&json!({}));
    let data = "a,,a\n1,2,3\n";
    assert_eq!(
        got(data, &o, &all("a2 int, _c1 int, a0 int")),
        rows(&[&["3", "2", "1"]])
    );
    assert_eq!(
        unknown(data, o, &all("a0 int, a2 int")).as_deref(),
        Some("_c1")
    );
}

#[test]
fn every_split_uses_the_header_of_its_file() {
    let data = b"# note\nb,a\n1,2\n3,4\n5,6\n";
    let o = by_name(&json!({"comment": "#"}));
    let mut req = all("a int, b int, x int");
    let want = rows(&[&["2", "1", "-"], &["4", "3", "-"], &["6", "5", "-"]]);
    let len = data.len() as u64;
    for indexed in [false, true] {
        req.metadata_cols.row_index = indexed;
        for at in 1..len {
            let mut rows = Vec::new();
            for split in [ByteRange::new(0, at), ByteRange::new(at, len)] {
                rows.extend(rows_of(&read_split(data, &o, &req, split).expect("split")));
            }
            if indexed {
                let index: Vec<_> = rows.iter_mut().filter_map(Vec::pop).flatten().collect();
                assert_eq!(index, ["0", "1", "2"], "split at {at}");
            }
            assert_eq!(rows, want, "split at {at}, indexed {indexed}");
        }
    }
}

#[test]
fn a_record_over_several_lines_is_read_by_name() {
    let o = by_name(&json!({"multiLine": "true"}));
    assert_eq!(
        got("b,\"a\"\n\"x\ny\",2\n", &o, &all("a int, b string")),
        rows(&[&["2", "x\ny"]])
    );
}

#[test]
fn an_unknown_header_name_fails_whatever_is_read() {
    let schema = ddl("a int, b int");
    let data = "a,x y,b\n1,2,3\n";
    for o in [header(&json!({})), by_name(&json!({}))] {
        let whole = ScanRequest::all(Arc::clone(&schema));
        assert_eq!(unknown(data, o.clone(), &whole).as_deref(), Some("`x y`"));
        let count = ScanRequest::new(Arc::clone(&schema), Vec::new());
        assert_eq!(unknown(data, o.clone(), &count).as_deref(), Some("`x y`"));
        assert_eq!(unknown("b\n1\n", o, &whole), None);
    }
}

#[test]
fn partition_and_corrupt_record_columns_are_not_new() {
    let mut req = all("a int");
    let data = "a,day,_corrupt_record\n1,2,3\n";
    let o = by_name(&json!({}));
    assert_eq!(unknown(data, o.clone(), &req).as_deref(), Some("day"));
    req.partition_columns = vec!["day".to_owned()];
    assert_eq!(unknown(data, o, &req), None);
}

#[test]
fn without_a_header_only_a_value_after_the_last_column_is_new() {
    let req = all("_c0 int, _c1 int");
    // By header name has nothing to go by, so columns keep their positions.
    let o = options(&json!({})).with_columns_by_header(true);
    assert_eq!(got("1,2\n", &o, &req), rows(&[&["1", "2"]]));
    assert_eq!(unknown("1\n", o.clone(), &req), None);
    assert_eq!(unknown("1,2,3\n", o.clone(), &req).as_deref(), Some("_c2"));
    // Inference looks at the first record only, so a longer one after it is
    // malformed and not a new column.
    assert_eq!(unknown("1,2\n1,2,3\n", o.clone(), &req), None);
    let count = ScanRequest::new(ddl("_c0 int"), Vec::new());
    assert_eq!(unknown("1,2\n", o, &count).as_deref(), Some("_c1"));
}

/// The schema of `files` inferred together, as `name type` pairs.
fn inferred(files: &[&str], o: &FormatOptions) -> String {
    let sched = IoScheduler::new(IoConfig::default());
    let store = Arc::new(InMemory::new());
    let id = StoreId::new("memory://csv");
    sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    let schema = rt.block_on(async {
        let mut refs = Vec::new();
        for (i, data) in files.iter().enumerate() {
            let path = Path::from(format!("{i}.csv"));
            let bytes = data.as_bytes().to_vec();
            store.put(&path, bytes.into()).await.expect("put");
            let meta = store.head(&path).await.expect("head");
            refs.push(FileRef::from_meta(id.clone(), &meta));
        }
        let io = sched.context();
        super::infer::infer(&io, &refs, o).await.expect("infer")
    });
    let column = |f: &arrow_schema::FieldRef| {
        let t = super::infer::ddl_type(f.data_type()).expect("type");
        format!("{} {t}", f.name())
    };
    schema
        .fields()
        .iter()
        .map(column)
        .collect::<Vec<_>>()
        .join(", ")
}

#[test]
fn inference_joins_the_columns_of_every_header() {
    let files = ["id,b\n1,x\n", "id,a,b\n2,true,y\n", "", "c\n"];
    let o = json!({"inferSchema": "true"});
    assert_eq!(
        inferred(&files, &by_name(&o)),
        "id INT, b STRING, a BOOLEAN, c STRING"
    );
    // By position the header of the first partition names every file's columns,
    // as in Spark. Partitions are packed from the largest split down, so that is
    // the second file's, and the other headers are rows of text.
    assert_eq!(
        inferred(&files, &header(&o)),
        "id STRING, a STRING, b STRING"
    );
    assert_eq!(
        inferred(&files, &by_name(&json!({"multiLine": "true"}))),
        "id STRING, b STRING, a STRING, c STRING"
    );
}

#[test]
fn a_file_with_an_empty_column_does_not_change_its_type() {
    let o = by_name(&json!({"inferSchema": "true"}));
    let files = ["n,m\n,1\n", "m,n\n2.5,7\n", "n\n3000000000\n"];
    assert_eq!(inferred(&files, &o), "n BIGINT, m DOUBLE");
}
