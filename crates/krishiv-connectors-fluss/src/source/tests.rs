// SPDX-License-Identifier: Apache-2.0
//! The source and its readers against the in-memory server of `crate::fake`.

use krishiv_common::error::ErrorClass;
use krishiv_stream::source::SplitEvent;
use serde_json::json;

use super::*;
use crate::error::NOT_LEADER;
use crate::fake::{Fake, Offsets, Row, contents, read, scope};
use crate::proto::Api;
use crate::schema::tests::table;

const EARLIEST: (&str, &str) = ("startingOffsets", "earliest");
const MAY_LOSE: (&str, &str) = ("failOnDataLoss", "false");
const DATA_LOSS: ErrorClass = ErrorClass::KrishivStreamSourceDataLoss;

async fn open(fake: &Fake, options: &[(&str, &str)]) -> Result<FlussSource> {
    let id = SourceId(0);
    FlussSource::open(id, &fake.options(options), scope()).await
}

async fn begin(source: &FlussSource, at_query_start: bool) -> Result<Offsets> {
    let mut start = Offsets::new();
    for split in source.splits().await? {
        let offset = source.initial_offset(split.clone(), at_query_start).await?;
        start.insert(split, offset);
    }
    Ok(start)
}

async fn end(source: &FlussSource, start: &Offsets) -> Offsets {
    let limit = ReadLimit::SourceDefault;
    source.latest_offset(start, &limit).await.unwrap()
}

fn at(offsets: &Offsets, split: &str) -> i64 {
    Position::decode(&offsets[&SplitId::new(split)])
        .unwrap()
        .offset
}

fn ids(rows: &[Row]) -> Vec<i64> {
    rows.iter().map(|r| r.1).collect()
}

fn row(split: &str, id: i64, name: Option<&str>) -> Row {
    (split.to_owned(), id, name.map(str::to_owned))
}

/// Six rows in the bucket 0, two in each batch, at the times 10, 20 and 30.
async fn six() -> Fake {
    let fake = Fake::with_table(1).await;
    for (time, id) in [(10, 0), (20, 2), (30, 4)] {
        fake.append("db.t", None, 0, time, &[(id, Some("a")), (id + 1, None)]);
    }
    fake
}

#[tokio::test]
async fn rows_of_every_bucket_are_read() {
    let fake = Fake::with_table(3).await;
    fake.append("db.t", None, 0, 1, &[(1, Some("a")), (2, None)]);
    fake.append("db.t", None, 2, 1, &[(3, Some("c"))]);
    let expected = [
        row("0", 1, Some("a")),
        row("0", 2, None),
        row("2", 3, Some("c")),
    ];
    assert_eq!(contents(&fake).await, expected);
}

#[tokio::test]
async fn a_query_goes_on_where_it_was() {
    let fake = six().await;
    let source = open(&fake, &[EARLIEST]).await.unwrap();
    let start = begin(&source, true).await.unwrap();
    let first = end(&source, &start).await;
    assert_eq!(
        ids(&read(&source, &start, &first).await.unwrap()),
        [0, 1, 2, 3, 4, 5]
    );
    fake.append("db.t", None, 0, 40, &[(6, None)]);
    let second = end(&source, &first).await;
    assert_eq!(ids(&read(&source, &first, &second).await.unwrap()), [6]);
    // The same bounds give the same rows.
    assert_eq!(
        ids(&read(&source, &start, &first).await.unwrap()),
        [0, 1, 2, 3, 4, 5]
    );
    assert!(read(&source, &second, &second).await.unwrap().is_empty());
}

#[tokio::test]
async fn the_start_follows_the_options() {
    let fake = six().await;
    for (options, first) in [
        (vec![], 6),
        (vec![("startingOffsets", "latest")], 6),
        (vec![EARLIEST], 0),
        (vec![("startingTimestamp", "20")], 2),
        (vec![("startingTimestamp", "31")], 6),
        // Later than the clock of the server.
        (vec![("startingTimestamp", "99999999")], 6),
        (vec![("startingOffsets", r#"{"0":"3"}"#)], 3),
        (vec![("startingOffsets", r#"{"0":"latest"}"#)], 6),
    ] {
        let source = open(&fake, &options).await.unwrap();
        let start = begin(&source, true).await.unwrap();
        assert_eq!(at(&start, "0"), first, "{options:?}");
        // A bucket that is new to a running query is read from its first row.
        let new = begin(&source, false).await.unwrap();
        assert_eq!(at(&new, "0"), 0, "{options:?}");
    }
}

#[tokio::test]
async fn a_start_can_be_inside_a_batch() {
    let fake = six().await;
    let source = open(&fake, &[("startingOffsets", r#"{"0":"3"}"#)])
        .await
        .unwrap();
    let start = begin(&source, true).await.unwrap();
    let end = end(&source, &start).await;
    assert_eq!(ids(&read(&source, &start, &end).await.unwrap()), [3, 4, 5]);
}

#[tokio::test]
async fn offsets_that_do_not_fit_the_table_are_refused() {
    let fake = six().await;
    for (offsets, part) in [
        (r#"{"0":"7"}"#, "the bucket 0 ends at the offset 6"),
        (r#"{"0":"1","1":"1"}"#, "the table has no such bucket"),
    ] {
        let source = open(&fake, &[("startingOffsets", offsets)]).await.unwrap();
        let error = begin(&source, true).await.unwrap_err().to_string();
        assert!(error.contains(part), "{offsets}: {error}");
    }
}

#[tokio::test]
async fn a_row_limit_is_shared_by_the_buckets() {
    let fake = Fake::with_table(2).await;
    for id in 0..5 {
        fake.append("db.t", None, 0, 1, &[(id, None)]);
        fake.append("db.t", None, 1, 1, &[(id + 10, None)]);
    }
    let source = open(&fake, &[EARLIEST, ("maxOffsetsPerTrigger", "4")])
        .await
        .unwrap();
    let start = begin(&source, true).await.unwrap();
    let first = end(&source, &start).await;
    assert_eq!((at(&first, "0"), at(&first, "1")), (2, 2));
    assert_eq!(
        ids(&read(&source, &start, &first).await.unwrap()),
        [0, 1, 10, 11]
    );
    // The lower of the two limits counts, and every bucket gets a row.
    let one = source
        .latest_offset(&start, &ReadLimit::MaxRows(1))
        .await
        .unwrap();
    assert_eq!((at(&one, "0"), at(&one, "1")), (1, 1));
    // `Trigger.Once` reads everything, whatever the option says.
    let all = source.latest_offset(&start, &ReadLimit::All).await.unwrap();
    assert_eq!((at(&all, "0"), at(&all, "1")), (5, 5));
}

#[test]
fn everything_available_overrides_the_option() {
    assert_eq!(row_limit(&ReadLimit::SourceDefault, Some(5)), Some(5));
    assert_eq!(row_limit(&ReadLimit::SourceDefault, None), None);
    assert_eq!(row_limit(&ReadLimit::MaxRows(7), Some(5)), Some(5));
    assert_eq!(row_limit(&ReadLimit::All, Some(5)), None);
    let composite = ReadLimit::Composite(vec![ReadLimit::MaxRows(4), ReadLimit::All]);
    assert_eq!(row_limit(&composite, Some(5)), None);
}

#[tokio::test]
async fn partitions_are_splits_of_their_own() {
    let fake = Fake::start().await;
    fake.create("db.t", table(&["name"], 1));
    fake.partition("db.t", "a", 2);
    fake.append("db.t", Some("a"), 1, 1, &[(1, Some("a"))]);
    let source = open(&fake, &[EARLIEST]).await.unwrap();
    let start = begin(&source, true).await.unwrap();
    assert_eq!(
        start.keys().map(SplitId::as_str).collect::<Vec<_>>(),
        ["a/0", "a/1"]
    );
    // A partition made while the query runs is found by the next listing.
    fake.partition("db.t", "b", 1);
    fake.append("db.t", Some("b"), 0, 1, &[(2, Some("b"))]);
    let start = begin(&source, false).await.unwrap();
    let end = end(&source, &start).await;
    let rows = read(&source, &start, &end).await.unwrap();
    assert_eq!(rows, [row("a/1", 1, Some("a")), row("b/0", 2, Some("b"))]);
}

#[tokio::test]
async fn deleted_rows_are_data_loss() {
    let fake = six().await;
    let strict = open(&fake, &[EARLIEST]).await.unwrap();
    let lenient = open(&fake, &[EARLIEST, MAY_LOSE]).await.unwrap();
    assert!(lenient.may_lose() && !strict.may_lose());
    let start = begin(&strict, true).await.unwrap();
    let end = end(&strict, &start).await;
    fake.state().log("db.t", None, 0).delete_before(4);
    let error = read(&strict, &start, &end).await.unwrap_err();
    assert_eq!(error.error_class(), DATA_LOSS, "{error}");
    assert!(!lenient.data_lost());
    assert_eq!(ids(&read(&lenient, &start, &end).await.unwrap()), [4, 5]);
    assert!(lenient.data_lost());
}

#[tokio::test]
async fn a_log_that_became_shorter_is_data_loss() {
    let fake = six().await;
    let strict = open(&fake, &[EARLIEST]).await.unwrap();
    let lenient = open(&fake, &[EARLIEST, MAY_LOSE]).await.unwrap();
    let start = begin(&strict, true).await.unwrap();
    let end = end(&strict, &start).await;
    fake.state().log("db.t", None, 0).cut(2);
    let error = read(&strict, &start, &end).await.unwrap_err();
    assert_eq!(error.error_class(), DATA_LOSS, "{error}");
    assert!(
        error.to_string().contains("the log ends at the offset 2"),
        "{error}"
    );
    assert_eq!(ids(&read(&lenient, &start, &end).await.unwrap()), [0, 1]);
    assert!(lenient.data_lost());
}

#[tokio::test]
async fn a_dropped_partition_is_data_loss() {
    let fake = Fake::start().await;
    fake.create("db.t", table(&["name"], 1));
    fake.partition("db.t", "a", 1);
    fake.append("db.t", Some("a"), 0, 1, &[(1, Some("a"))]);
    let strict = open(&fake, &[EARLIEST]).await.unwrap();
    let lenient = open(&fake, &[EARLIEST, MAY_LOSE]).await.unwrap();
    let start = begin(&strict, true).await.unwrap();
    let end = end(&strict, &start).await;
    {
        let mut state = fake.state();
        let table = state.table("db.t");
        table.partitions.clear();
        table.logs.clear();
    }
    // A query that starts again has not listed the partition before.
    let strict_again = open(&fake, &[EARLIEST]).await.unwrap();
    let error = read(&strict_again, &start, &end).await.unwrap_err();
    assert_eq!(error.error_class(), DATA_LOSS, "{error}");
    assert!(
        error.to_string().contains("the partition was dropped"),
        "{error}"
    );
    assert!(read(&lenient, &start, &end).await.unwrap().is_empty());
    assert!(lenient.data_lost());
}

#[tokio::test]
async fn a_table_made_again_is_read_from_its_first_row() {
    let fake = six().await;
    let old = open(&fake, &[EARLIEST]).await.unwrap();
    let start = end(&old, &begin(&old, true).await.unwrap()).await;
    fake.create("db.t", table(&[], 1));
    fake.append("db.t", None, 0, 1, &[(100, None)]);
    let strict = open(&fake, &[]).await.unwrap();
    let error = strict.latest_offset(&start, &ReadLimit::All).await;
    let error = match error {
        Ok(end) => read(&strict, &start, &end).await.unwrap_err(),
        Err(error) => error,
    };
    assert_eq!(error.error_class(), DATA_LOSS, "{error}");
    let lenient = open(&fake, &[MAY_LOSE]).await.unwrap();
    let end = end(&lenient, &start).await;
    assert_eq!(ids(&read(&lenient, &start, &end).await.unwrap()), [100]);
    assert!(lenient.data_lost());
}

#[tokio::test]
async fn a_table_made_again_during_a_query_follows_the_data_loss_option() {
    let fake = six().await;
    let strict = open(&fake, &[EARLIEST]).await.unwrap();
    let lenient = open(&fake, &[EARLIEST, MAY_LOSE]).await.unwrap();
    let start = begin(&strict, true).await.unwrap();
    let start = end(&strict, &start).await;
    end(&lenient, &start).await;
    fake.create("db.t", table(&[], 1));
    fake.append("db.t", None, 0, 1, &[(100, None)]);
    let error = strict.splits().await.unwrap_err();
    assert_eq!(error.error_class(), DATA_LOSS, "{error}");
    lenient.splits().await.unwrap();
    let end = end(&lenient, &start).await;
    assert_eq!(ids(&read(&lenient, &start, &end).await.unwrap()), [100]);
    assert!(lenient.data_lost());
}

#[tokio::test]
async fn a_batch_larger_than_one_request_is_read() {
    let fake = Fake::with_table(1).await;
    let name = "x".repeat(9 << 20);
    fake.append("db.t", None, 0, 1, &[(1, Some(&name))]);
    let source = open(&fake, &[EARLIEST]).await.unwrap();
    let start = begin(&source, true).await.unwrap();
    let end = end(&source, &start).await;
    assert_eq!(ids(&read(&source, &start, &end).await.unwrap()), [1]);
}

#[tokio::test]
async fn a_moved_leader_is_looked_up_again() {
    let fake = six().await;
    let source = open(&fake, &[EARLIEST]).await.unwrap();
    let start = begin(&source, true).await.unwrap();
    let end = end(&source, &start).await;
    let before = fake.state().count(Api::Metadata);
    fake.state().fail.push_back((Api::FetchLog, NOT_LEADER));
    assert_eq!(read(&source, &start, &end).await.unwrap().len(), 6);
    assert_eq!(fake.state().count(Api::Metadata), before + 1);
}

#[tokio::test]
async fn rows_only_in_the_remote_storage_are_refused() {
    let fake = six().await;
    fake.state().log("db.t", None, 0).remote = true;
    let source = open(&fake, &[EARLIEST]).await.unwrap();
    let start = begin(&source, true).await.unwrap();
    let end = end(&source, &start).await;
    let error = read(&source, &start, &end).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivFlussClientError);
    let error = error.to_string();
    assert!(
        error.contains("only in the table's remote storage"),
        "{error}"
    );
    assert!(!error.contains("s3://"), "{error}");
}

#[tokio::test]
async fn a_column_added_later_is_null_in_older_rows() {
    let fake = six().await;
    let mut schema = table(&[], 1)["schema"].clone();
    schema["columns"][1]["name"] = json!("title");
    let columns = schema["columns"].as_array_mut().unwrap();
    columns.push(json!({"name": "size", "data_type": {"type": "INTEGER"}, "id": 2}));
    fake.evolve("db.t", schema);
    let source = open(&fake, &[EARLIEST]).await.unwrap();
    let schema = StreamSource::schema(&source);
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["id", "title", "size"]);
    let start = begin(&source, true).await.unwrap();
    let to = end(&source, &start).await;
    let split = SplitId::new("0");
    let units = source.read_units(
        split.clone(),
        start[&split].clone(),
        Some(to[&split].clone()),
    );
    let mut reader = source.reader(units.await.unwrap().remove(0)).await.unwrap();
    let SplitEvent::Data(batch) = reader.next().await.unwrap() else {
        panic!("no rows")
    };
    let batch = batch.into_parts().0;
    assert_eq!(batch.column(2).null_count(), batch.num_rows());
    // The renamed column keeps its values: the ids of the columns count, not the names.
    assert_eq!(batch.column(1).null_count(), batch.num_rows() / 2);
}

#[tokio::test]
async fn the_login_goes_to_the_server() {
    let fake = six().await;
    let login = [EARLIEST, ("username", "reader"), ("password", "secret")];
    open(&fake, &login).await.unwrap();
    let expected = ("PLAIN".to_owned(), "\0reader\0secret".into());
    assert_eq!(fake.state().logins.first(), Some(&expected));

    // A refused login is not tried again, and the error has neither the password nor the server's text.
    let fake = six().await;
    fake.state().fail.push_back((Api::Authenticate, 46));
    let error = open(&fake, &login).await.unwrap_err().to_string();
    assert_eq!(fake.state().count(Api::Authenticate), 1);
    assert!(
        !error.contains("secret") && !error.contains("private detail"),
        "{error}"
    );
}

#[tokio::test]
async fn a_table_that_does_not_exist_is_an_error() {
    let fake = Fake::start().await;
    let error = open(&fake, &[]).await.unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivFlussClientError,
        "{error}"
    );
    assert_eq!(fake.state().count(Api::TableInfo), 1);
}
