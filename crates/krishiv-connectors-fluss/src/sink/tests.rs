// SPDX-License-Identifier: Apache-2.0
//! The sink against the in-memory server of `crate::fake`; what it writes is read back.

use arrow_array::{Int32Array, Int64Array, LargeStringArray, StringArray};
use arrow_schema::{Field, Schema};
use serde_json::json;

use super::*;
use crate::error::NOT_LEADER;
use crate::fake::{Fake, contents, scope};
use crate::proto::Api;
use crate::schema::tests::table;

fn writer(fake: &Fake) -> FlussWriter {
    let id = SinkId::parse("s").unwrap();
    FlussSink::try_new(id, &fake.options(&[]), scope())
        .unwrap()
        .task_writer(0)
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> Batch {
    let field =
        |(name, array): &(&str, ArrayRef)| Field::new(*name, array.data_type().clone(), true);
    let fields: Vec<_> = columns.iter().map(field).collect();
    let arrays = columns.into_iter().map(|(_, array)| array).collect();
    Batch::new(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap())
}

fn longs(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn texts(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

async fn write(writer: &mut FlussWriter, batch: Batch) -> Result<PreparedTxn> {
    writer.write(&batch).await?;
    writer.prepare(EpochId(1)).await
}

async fn refused(fake: &Fake, columns: Vec<(&str, ArrayRef)>) -> String {
    write(&mut writer(fake), batch(columns))
        .await
        .unwrap_err()
        .to_string()
}

#[tokio::test]
async fn rows_are_in_the_table_after_prepare() {
    let fake = Fake::with_table(1).await;
    let mut writer = writer(&fake);
    // Another order of the columns, other cases of the names.
    let rows = batch(vec![
        ("NAME", texts(&[Some("a"), None])),
        ("Id", longs(&[1, 2])),
    ]);
    writer.write(&rows).await.unwrap();
    assert!(
        contents(&fake).await.is_empty(),
        "the rows wait for the end of the epoch"
    );
    writer.prepare(EpochId(1)).await.unwrap();
    let expected = [
        ("0".to_owned(), 1, Some("a".to_owned())),
        ("0".to_owned(), 2, None),
    ];
    assert_eq!(contents(&fake).await, expected);

    // The writer goes on with the next epoch; one without rows writes nothing.
    write(
        &mut writer,
        batch(vec![("id", longs(&[3])), ("name", texts(&[None]))]),
    )
    .await
    .unwrap();
    writer.prepare(EpochId(2)).await.unwrap();
    assert_eq!(contents(&fake).await.len(), 3);
    assert_eq!(fake.state().produced.len(), 2);
}

#[tokio::test]
async fn a_bucket_key_places_equal_rows_together() {
    let fake = Fake::start().await;
    let mut node = table(&[], 4);
    node["bucket_key"] = json!(["id"]);
    fake.create("db.t", node);
    for _ in 0..2 {
        let ids: Vec<i64> = (0..40).collect();
        let names = texts(&[None; 40]);
        let rows = batch(vec![("id", longs(&ids)), ("name", names)]);
        write(&mut writer(&fake), rows).await.unwrap();
    }
    let rows = contents(&fake).await;
    assert_eq!(rows.len(), 80);
    let mut places = BTreeMap::new();
    for (split, id, _) in rows {
        assert_eq!(
            *places.entry(id).or_insert_with(|| split.clone()),
            split,
            "the id {id}"
        );
    }
    let used: std::collections::BTreeSet<_> = places.values().collect();
    assert_eq!(used.len(), 4);
}

#[tokio::test]
async fn rows_go_to_their_partition() {
    let fake = Fake::start().await;
    fake.create("db.t", table(&["name"], 1));
    fake.partition("db.t", "a", 1);
    let mut writer = writer(&fake);
    let rows = |id, name| batch(vec![("id", longs(&[id])), ("name", texts(&[Some(name)]))]);
    write(&mut writer, rows(1, "a")).await.unwrap();
    // A partition that was made after the writer started.
    fake.partition("db.t", "b", 1);
    write(&mut writer, rows(2, "b")).await.unwrap();
    let found: Vec<_> = contents(&fake)
        .await
        .into_iter()
        .map(|r| (r.0, r.1))
        .collect();
    assert_eq!(found, [("a/0".to_owned(), 1), ("b/0".to_owned(), 2)]);

    let error = write(&mut writer, rows(3, "c"))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("the partition of a row does not exist; create it first"),
        "{error}"
    );
}

#[tokio::test]
async fn rows_that_do_not_fit_the_table_are_refused() {
    let fake = Fake::with_table(1).await;
    let id = || ("id", longs(&[1]));
    let name = || ("name", texts(&[None]));
    let null: ArrayRef = Arc::new(Int64Array::from(vec![None]));
    let int: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    for (columns, part) in [
        (vec![id()], "the rows lack the table's column `name`"),
        (
            vec![id(), name(), ("more", longs(&[1]))],
            "the rows have the column `more`, which the table does not have",
        ),
        (
            vec![id(), ("Name", texts(&[None])), ("NAME", texts(&[None]))],
            "the rows have more than one column `name`",
        ),
        (
            vec![("id", int), name()],
            "has another type in the rows than in the table",
        ),
        (
            vec![("id", null), name()],
            "is NULL in a row, and the table does not allow that",
        ),
    ] {
        let error = refused(&fake, columns).await;
        assert!(error.contains(part), "{part}: {error}");
    }
    assert!(contents(&fake).await.is_empty());
}

#[tokio::test]
async fn large_strings_fit_a_string_column() {
    let fake = Fake::with_table(1).await;
    let large: ArrayRef = Arc::new(LargeStringArray::from(vec!["x"]));
    let rows = batch(vec![("id", longs(&[1])), ("name", large)]);
    write(&mut writer(&fake), rows).await.unwrap();
    assert_eq!(
        contents(&fake).await,
        [("0".to_owned(), 1, Some("x".to_owned()))]
    );
}

#[tokio::test]
async fn a_failed_append_is_sent_again() {
    let fake = Fake::with_table(1).await;
    let mut writer = writer(&fake);
    let before = fake.state().count(Api::Metadata);
    fake.state().fail.push_back((Api::ProduceLog, NOT_LEADER));
    let rows = batch(vec![("id", longs(&[1])), ("name", texts(&[None]))]);
    write(&mut writer, rows).await.unwrap();
    assert_eq!(contents(&fake).await.len(), 1);
    let state = fake.state();
    assert!(
        state.count(Api::Metadata) > before + 1,
        "the leader was looked up again"
    );
    assert_eq!(state.count(Api::ProduceLog), 2);
}

#[tokio::test]
async fn a_writer_is_not_used_after_a_failure() {
    let fake = Fake::with_table(1).await;
    let mut writer = writer(&fake);
    // Not an error to try again.
    fake.state().fail.push_back((Api::ProduceLog, 46));
    let rows = || batch(vec![("id", longs(&[1])), ("name", texts(&[None]))]);
    let error = write(&mut writer, rows()).await.unwrap_err().to_string();
    assert!(error.contains("append to the table"), "{error}");
    assert!(!error.contains("private detail"), "{error}");
    let error = write(&mut writer, rows()).await.unwrap_err().to_string();
    assert!(
        error.contains("used again after a write that did not finish"),
        "{error}"
    );
}

#[tokio::test]
async fn many_rows_are_sent_in_parts() {
    let fake = Fake::with_table(1).await;
    let text = "x".repeat(1024);
    let ids: Vec<i64> = (0..5000).collect();
    let names = texts(&vec![Some(text.as_str()); 5000]);
    let rows = batch(vec![("id", longs(&ids)), ("name", names)]);
    write(&mut writer(&fake), rows).await.unwrap();
    assert!(fake.state().produced.len() > 1);
    let found: Vec<_> = contents(&fake).await.into_iter().map(|r| r.1).collect();
    assert_eq!(found, ids);
}

#[tokio::test]
async fn a_lake_table_with_a_bucket_key_is_refused() {
    let fake = Fake::start().await;
    let mut node = table(&[], 2);
    node["bucket_key"] = json!(["id"]);
    node["properties"]["table.datalake.format"] = json!("paimon");
    fake.create("db.t", node);
    let error = refused(&fake, vec![("id", longs(&[1])), ("name", texts(&[None]))]).await;
    assert!(error.contains("table.datalake.format"), "{error}");
}
