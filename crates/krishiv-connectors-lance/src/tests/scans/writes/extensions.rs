// SPDX-License-Identifier: Apache-2.0
//! JSON and WKB columns: Lance writes them, the engine reads them and appends to them, and Lance
//! reads what the engine appended.

use std::collections::HashMap;

use arrow_array::{Array, StringViewArray};

use super::*;

const NAME: &str = "ARROW:extension:name";
const METADATA: &str = "ARROW:extension:metadata";

/// The little-endian WKB of a point.
fn point(x: f64, y: f64) -> Vec<u8> {
    [
        &[1][..],
        &1_u32.to_le_bytes(),
        &x.to_le_bytes(),
        &y.to_le_bytes(),
    ]
    .concat()
}

/// Columns `j` (JSON, given to Lance as text: Lance's writer makes the JSONB) and `g` (WKB).
fn stored(json: &[Option<&str>], wkb: &[Option<&[u8]>]) -> RecordBatch {
    let extension = |name: &str, metadata: &str| {
        HashMap::from([
            (NAME.to_owned(), name.to_owned()),
            (METADATA.to_owned(), metadata.to_owned()),
        ])
    };
    let j = Field::new("j", DataType::Utf8, true).with_metadata(extension("arrow.json", ""));
    let g = Field::new("g", DataType::Binary, true)
        .with_metadata(extension("geoarrow.wkb", r#"{"crs":"EPSG:3857"}"#));
    let columns: Vec<a59::ArrayRef> = vec![
        Arc::new(a59::StringArray::from(json.to_vec())),
        Arc::new(a59::BinaryArray::from(wkb.to_vec())),
    ];
    RecordBatch::try_new(Arc::new(Schema::new(vec![j, g])), columns).unwrap()
}

/// The JSON text and the WKB of every row.
fn values(batches: &[Batch]) -> Vec<(Option<String>, Option<Vec<u8>>)> {
    let mut rows = Vec::new();
    for batch in batches {
        let json = arrow_cast::cast(batch.data().column(0), &A::Utf8).unwrap();
        let json = json.as_string::<i32>().iter();
        let spatial = batch.data().column(1).as_struct().clone();
        for (row, text) in json.enumerate() {
            let wkb = spatial.is_valid(row).then(|| {
                let srid = spatial.column(0).as_primitive::<engine::Int32Type>();
                assert_eq!(srid.value(row), 3857);
                spatial.column(1).as_binary_view().value(row).to_vec()
            });
            rows.push((text.map(str::to_owned), wkb));
        }
    }
    rows.sort_unstable();
    rows
}

#[tokio::test]
async fn json_and_wkb_go_from_lance_to_the_engine_and_back() {
    let dir = tempfile::tempdir().unwrap();
    let (first, second) = (point(1.0, 2.0), point(3.0, 4.0));
    let object = r#"{"a":[1,null,"x"]}"#;
    write(
        dir.path(),
        stored(&[Some(object), None], &[Some(&first), None]),
    )
    .await;

    let table = latest(dir.path()).await;
    let batches = run(&table, None, &query()).await.unwrap();
    let expected = [(None, None), (Some(object.to_owned()), Some(first.clone()))];
    assert_eq!(values(&batches), expected);

    // The engine appends its own batch with other JSON, and the same rows are there afterwards.
    let schema = Arc::clone(table.schema());
    let read = arrow_select::concat::concat_batches(&schema, batches.iter().map(Batch::data));
    let read = read.unwrap();
    let texts: ArrayRef = Arc::new(StringViewArray::from(vec![Some("[true]"), Some("1.50")]));
    let more = arrow_array::RecordBatch::try_new(
        Arc::clone(&schema),
        vec![texts, Arc::clone(read.column(1))],
    );
    let target = table.writable(Handle::current());
    store(&target, WriteMode::Append, &schema, vec![more.unwrap()])
        .await
        .unwrap();
    let after = latest(dir.path()).await;
    let after = values(&run(&after, None, &query()).await.unwrap());
    let text = |t: &str| Some(t.to_owned());
    let whole = [
        (None, None),
        // Stored as a 64-bit float, as every Lance writer does.
        (text("1.5"), None),
        (text("[true]"), Some(first.clone())),
        (text(object), Some(first.clone())),
    ];
    assert_eq!(after, whole);

    // Lance still accepts the table's columns after our append.
    write(dir.path(), stored(&[Some("{}")], &[Some(&second)])).await;
    let last = latest(dir.path()).await;
    let last = values(&run(&last, None, &query()).await.unwrap());
    assert_eq!(last.len(), 5);
    assert!(last.contains(&(Some("{}".to_owned()), Some(second))));
}

#[tokio::test]
async fn text_that_is_not_json_fails_the_write_and_leaves_the_table() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), stored(&[Some("1")], &[None])).await;
    let table = latest(dir.path()).await;
    let schema = Arc::clone(table.schema());
    let read = run(&table, None, &query()).await.unwrap();
    let wkb = Arc::clone(read[0].data().column(1));
    let texts: ArrayRef = Arc::new(StringViewArray::from(vec![Some("{secret")]));
    let bad = arrow_array::RecordBatch::try_new(Arc::clone(&schema), vec![texts, wkb]).unwrap();
    let target = table.writable(Handle::current());
    let error = store(&target, WriteMode::Append, &schema, vec![bad])
        .await
        .unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivInvalidArrowData);
    assert!(!error.to_string().contains("secret"), "{error}");
    assert_eq!(latest(dir.path()).await.version(), table.version());
}

#[tokio::test]
async fn an_overwrite_keeps_a_json_column_json() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), stored(&[Some("{}")], &[None])).await;
    let table = latest(dir.path()).await;
    let schema = Arc::clone(table.schema());
    let rows = run(&table, None, &query()).await.unwrap();
    let text = |text: &str| {
        let texts: ArrayRef = Arc::new(StringViewArray::from(vec![Some(text)]));
        let wkb = Arc::clone(rows[0].data().column(1));
        arrow_array::RecordBatch::try_new(Arc::clone(&schema), vec![texts, wkb]).unwrap()
    };
    let target = table.writable(Handle::current());
    store(&target, WriteMode::Truncate, &schema, vec![text("[1]")])
        .await
        .unwrap();
    let after = latest(dir.path()).await;
    let read = values(&run(&after, None, &query()).await.unwrap());
    assert_eq!(read, [(Some("[1]".to_owned()), None)]);

    // Only a JSON column refuses text that is not JSON.
    let target = after.writable(Handle::current());
    let refused = store(&target, WriteMode::Append, &schema, vec![text("not json")]).await;
    assert_eq!(
        refused.unwrap_err().error_class(),
        ErrorClass::KrishivInvalidArrowData
    );
}
