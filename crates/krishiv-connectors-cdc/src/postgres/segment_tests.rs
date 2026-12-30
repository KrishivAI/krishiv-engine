// SPDX-License-Identifier: Apache-2.0
//! Segments written to and read from a store in memory.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_ipc::writer::FileWriter;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::StreamExt;
use krishiv_connector_sdk::SpoolStore;
use krishiv_stream::connector::storage::ObjectSpool;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use object_store::{ObjectStore, ObjectStoreExt};

use super::super::Lsn;
use super::super::pgoutput::{Column, Relation, ReplicaIdentity, Value};
use super::super::rows::Change;
use super::*;
use crate::spool::segment::{VERSION_KEY, parse_ends};

const BIGINT: u32 = 20;
const TEXT: u32 = 25;
/// Larger than anything here, so rows are written only when a file closes.
const NO_LIMIT: usize = usize::MAX;

/// A table with a `bigint` key and these text columns.
fn table(texts: &[&str]) -> Arc<TableSchema> {
    let column = |name: &str, type_id| Column {
        name: name.to_owned(),
        key: type_id == BIGINT,
        type_id,
        type_modifier: -1,
    };
    let mut columns = vec![column("id", BIGINT)];
    columns.extend(texts.iter().map(|name| column(name, TEXT)));
    let relation = Relation {
        id: 1,
        schema: "public".to_owned(),
        name: "t".to_owned(),
        replica_identity: ReplicaIdentity::Default,
        columns,
    };
    Arc::new(TableSchema::new(&relation).unwrap())
}

/// The files of the spool as the engine makes them, in a folder of the store.
fn files_of(store: &Arc<dyn ObjectStore>) -> Arc<dyn SpoolStore> {
    Arc::new(ObjectSpool::new(Arc::clone(store), Path::from("slot/run")))
}

fn spool(store: &Arc<dyn ObjectStore>) -> Spool {
    Spool::new(files_of(store))
}

fn memory() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

async fn insert(
    writer: &mut SegmentWriter,
    to: u32,
    schema: &Arc<TableSchema>,
    row: &[&str],
    lsn: u64,
) -> Result<(), SegmentError> {
    let row: Vec<Value> = row
        .iter()
        .map(|v| Value::Text(Bytes::copy_from_slice(v.as_bytes())))
        .collect();
    writer
        .push(to, schema, Change::Insert(&row), Lsn(lsn), 0)
        .await
}

/// The rows of a file as `(id, commit position)`, and how many batches they came in.
async fn read(store: &Arc<dyn ObjectStore>, part: &Part) -> (Vec<(i64, i64)>, usize) {
    let rows = Arc::clone(part.schema.rows());
    let mut reader = PartReader::new(files_of(store), part.file.clone(), rows);
    let (mut out, mut batches) = (Vec::new(), 0);
    while let Some(batch) = reader.next().await.unwrap() {
        assert_eq!(batch.schema_ref(), part.schema.rows());
        let id = batch.column(0).as_primitive::<Int64Type>();
        let sequence = batch.column_by_name("_sequence").unwrap().as_struct();
        let commit = sequence.column(0).as_primitive::<Int64Type>();
        out.extend(
            id.values()
                .iter()
                .copied()
                .zip(commit.values().iter().copied()),
        );
        batches += 1;
    }
    (out, batches)
}

async fn files(store: &Arc<dyn ObjectStore>) -> usize {
    store.list(None).count().await
}

#[tokio::test]
async fn rows_come_back_with_the_end_of_their_transaction() {
    let store = memory();
    let schema = table(&["v"]);
    for (batch_bytes, one_batch) in [(NO_LIMIT, true), (100, false), (0, false)] {
        let mut writer = SegmentWriter::new(spool(&store), 7, Lsn(100), batch_bytes);
        let mut expected = BTreeMap::<u32, Vec<(i64, i64)>>::new();
        let mut id = 0;
        for (rows, end) in [(1_u64, 200_u64), (40, 300), (3, 400)] {
            for i in 0..rows {
                let to = u32::try_from(i % 2).unwrap();
                insert(
                    &mut writer,
                    to,
                    &schema,
                    &[&id.to_string(), "text"],
                    end - 50 + i,
                )
                .await
                .unwrap();
                expected
                    .entry(to)
                    .or_default()
                    .push((id, i64::try_from(end).unwrap()));
                id += 1;
            }
            writer.commit(Lsn(end)).unwrap();
        }
        let segment = writer.finish(Lsn(450)).await.unwrap();
        assert_eq!(
            (segment.number, segment.from, segment.end),
            (7, Lsn(100), Lsn(450))
        );
        assert!(segment.stopped.is_empty());
        assert_eq!(segment.parts.len(), 2);
        for part in &segment.parts {
            let (rows, batches) = read(&store, part).await;
            assert_eq!(rows, expected[&part.table]);
            assert_eq!(rows.len() as u64, part.file.rows);
            assert_eq!(
                batches == 1,
                one_batch,
                "{batches} batches at {batch_bytes}"
            );
            assert_eq!((part.file.from, part.file.to), (Lsn(100), Lsn(400)));
        }
    }
}

#[tokio::test]
async fn a_segment_without_changes_has_no_files() {
    let store = memory();
    let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(1), NO_LIMIT);
    writer.commit(Lsn(5)).unwrap();
    let segment = writer.finish(Lsn(9)).await.unwrap();
    assert!(segment.parts.is_empty());
    assert_eq!(files(&store).await, 0);
}

#[tokio::test]
async fn new_columns_start_a_new_file_where_the_old_one_ends() {
    let store = memory();
    let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(0), NO_LIMIT);
    insert(&mut writer, 1, &table(&["v"]), &["1", "a"], 5)
        .await
        .unwrap();
    writer.commit(Lsn(10)).unwrap();
    // The server describes a table again after a reconnect: equal columns stay in the file.
    insert(&mut writer, 1, &table(&["v"]), &["2", "b"], 15)
        .await
        .unwrap();
    writer.commit(Lsn(20)).unwrap();
    insert(&mut writer, 1, &table(&["v", "w"]), &["3", "c", "d"], 25)
        .await
        .unwrap();
    writer.commit(Lsn(30)).unwrap();
    let segment = writer.finish(Lsn(30)).await.unwrap();

    let ranges: Vec<_> = segment
        .parts
        .iter()
        .map(|p| (p.file.from.0, p.file.to.0))
        .collect();
    assert_eq!(ranges, [(0, 20), (20, 30)]);
    assert_eq!(read(&store, &segment.parts[0]).await.0, [(1, 10), (2, 20)]);
    assert_eq!(read(&store, &segment.parts[1]).await.0, [(3, 30)]);
}

#[tokio::test]
async fn columns_that_change_after_a_row_of_the_transaction_stop_only_that_table() {
    let store = memory();
    let (old, new) = (table(&["v"]), table(&["v", "w"]));
    let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(0), NO_LIMIT);
    insert(&mut writer, 1, &old, &["1", "a"], 5).await.unwrap();
    insert(&mut writer, 2, &old, &["7", "a"], 6).await.unwrap();
    let error = insert(&mut writer, 1, &new, &["2", "b", "c"], 7)
        .await
        .unwrap_err();
    assert!(matches!(error, SegmentError::SchemaChange { table: 1 }));
    assert_eq!(error.stopped_table(), Some(1));
    // Later changes of the stopped table are skipped, those of the other are not.
    insert(&mut writer, 1, &new, &["3", "b", "c"], 8)
        .await
        .unwrap();
    insert(&mut writer, 2, &old, &["8", "a"], 9).await.unwrap();
    writer.commit(Lsn(10)).unwrap();
    let segment = writer.finish(Lsn(10)).await.unwrap();
    assert_eq!(segment.stopped, BTreeMap::from([(1, Lsn(0))]));
    assert_eq!(segment.parts.len(), 1);
    assert_eq!(read(&store, &segment.parts[0]).await.0, [(7, 10), (8, 10)]);
}

#[tokio::test]
async fn a_value_that_cannot_be_read_stops_the_table_at_its_last_closed_file() {
    let store = memory();
    let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(0), 100);
    let (old, new) = (table(&["v"]), table(&["w"]));
    insert(&mut writer, 1, &old, &["1", "a"], 5).await.unwrap();
    writer.commit(Lsn(10)).unwrap();
    insert(&mut writer, 1, &new, &["2", "a"], 15).await.unwrap();
    writer.commit(Lsn(20)).unwrap();
    let error = insert(&mut writer, 1, &new, &["x", "a"], 25)
        .await
        .unwrap_err();
    assert!(
        matches!(error, SegmentError::Row { table: 1, .. }),
        "{error:?}"
    );
    assert_eq!(writer.held(), 0);
    writer.commit(Lsn(30)).unwrap();
    let segment = writer.finish(Lsn(30)).await.unwrap();
    // The second file has the broken row, so its good transaction goes with it: the position says so.
    assert_eq!(segment.stopped, BTreeMap::from([(1, Lsn(10))]));
    assert_eq!(segment.parts.len(), 1);
    assert_eq!(segment.parts[0].file.to, Lsn(10));
    assert_eq!(files(&store).await, 1);
}

#[tokio::test]
async fn a_table_stopped_between_transactions_keeps_what_it_has() {
    let store = memory();
    let schema = table(&["v"]);
    let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(0), NO_LIMIT);
    insert(&mut writer, 1, &schema, &["1", "a"], 5)
        .await
        .unwrap();
    writer.commit(Lsn(10)).unwrap();
    writer.stop(1).await.unwrap();
    // One that has no changes yet, and one in the middle of a transaction.
    writer.stop(2).await.unwrap();
    insert(&mut writer, 3, &schema, &["1", "a"], 15)
        .await
        .unwrap();
    writer.stop(3).await.unwrap();
    insert(&mut writer, 1, &schema, &["2", "a"], 16)
        .await
        .unwrap();
    writer.commit(Lsn(20)).unwrap();
    let segment = writer.finish(Lsn(20)).await.unwrap();
    assert_eq!(
        segment.stopped,
        BTreeMap::from([(1, Lsn(10)), (2, Lsn(10)), (3, Lsn(10))])
    );
    assert_eq!(segment.parts.len(), 1);
    assert_eq!(read(&store, &segment.parts[0]).await.0, [(1, 10)]);
}

#[tokio::test]
async fn a_segment_ends_only_after_whole_transactions() {
    let store = memory();
    let schema = table(&["v"]);
    let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(10), NO_LIMIT);
    assert!(matches!(
        writer.commit(Lsn(10)),
        Err(SegmentError::Position { .. })
    ));
    writer.commit(Lsn(20)).unwrap();
    assert_eq!(writer.boundary(), Lsn(20));
    insert(&mut writer, 1, &schema, &["1", "a"], 25)
        .await
        .unwrap();
    let open = writer.finish(Lsn(30)).await.unwrap_err();
    assert!(matches!(open, SegmentError::Position { .. }), "{open:?}");

    let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(10), NO_LIMIT);
    writer.commit(Lsn(20)).unwrap();
    let early = writer.finish(Lsn(19)).await.unwrap_err();
    assert!(matches!(early, SegmentError::Position { .. }), "{early:?}");
}

#[tokio::test]
async fn a_transaction_larger_than_memory_goes_to_the_store_in_pieces() {
    const ROWS: usize = 40;
    let store = memory();
    let schema = table(&["v"]);
    let text = "x".repeat(1 << 20);
    let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(0), 2 << 20);
    let mut most = 0;
    for id in 0..ROWS {
        insert(&mut writer, 1, &schema, &[&id.to_string(), &text], 5)
            .await
            .unwrap();
        most = most.max(writer.held());
    }
    // Two parts of an upload, the last piece, and a batch in hand.
    assert!(most < 20 << 20, "{most} bytes held");
    assert!(writer.written() > 30 << 20);
    writer.commit(Lsn(10)).unwrap();
    let segment = writer.finish(Lsn(10)).await.unwrap();
    let (rows, batches) = read(&store, &segment.parts[0]).await;
    assert_eq!(rows.len(), ROWS);
    assert!(batches > 10);
}

#[tokio::test]
async fn a_write_that_was_dropped_fails_the_segment() {
    let slow = ThrottleConfig {
        wait_put_per_call: Duration::from_secs(3600),
        ..ThrottleConfig::default()
    };
    let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(InMemory::new(), slow));
    let schema = table(&["v"]);
    let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(0), NO_LIMIT);
    insert(&mut writer, 1, &schema, &["1", "a"], 5)
        .await
        .unwrap();
    writer.commit(Lsn(10)).unwrap();
    tokio::time::timeout(Duration::from_millis(20), writer.stop(1))
        .await
        .unwrap_err();
    let error = insert(&mut writer, 2, &schema, &["1", "a"], 15)
        .await
        .unwrap_err();
    assert!(matches!(error, SegmentError::Failed));
    assert!(matches!(writer.commit(Lsn(20)), Err(SegmentError::Failed)));
    assert!(matches!(
        writer.finish(Lsn(20)).await,
        Err(SegmentError::Failed)
    ));
}

#[tokio::test]
async fn a_read_that_was_dropped_gives_the_same_batch_again() {
    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let plain: Arc<dyn ObjectStore> = Arc::clone(&store) as _;
    let schema = table(&["v"]);
    let mut writer = SegmentWriter::new(spool(&plain), 0, Lsn(0), 0);
    for id in ["1", "2", "3"] {
        insert(&mut writer, 1, &schema, &[id, "a"], 5)
            .await
            .unwrap();
    }
    writer.commit(Lsn(10)).unwrap();
    let segment = writer.finish(Lsn(10)).await.unwrap();
    let file = segment.parts[0].file.clone();
    let mut reader = PartReader::new(files_of(&plain), file, Arc::clone(schema.rows()));
    for id in 1..=3 {
        store.config_mut(|c| c.wait_get_per_call = Duration::from_secs(3600));
        tokio::time::timeout(Duration::from_millis(20), reader.next())
            .await
            .unwrap_err();
        store.config_mut(|c| c.wait_get_per_call = Duration::ZERO);
        let batch = reader.next().await.unwrap().unwrap();
        assert_eq!(batch.column(0).as_primitive::<Int64Type>().values(), &[id]);
    }
    assert!(reader.next().await.unwrap().is_none());
    assert!(reader.next().await.unwrap().is_none());
}

#[tokio::test]
async fn a_range_gives_the_transactions_that_end_in_it() {
    let store = memory();
    let schema = table(&["v"]);
    // One batch for all, and one for each row.
    for batch_bytes in [NO_LIMIT, 0] {
        let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(0), batch_bytes);
        for (id, end) in [("1", 10), ("2", 20), ("3", 30)] {
            for _ in 0..2 {
                insert(&mut writer, 1, &schema, &[id, "a"], end - 1)
                    .await
                    .unwrap();
            }
            writer.commit(Lsn(end)).unwrap();
        }
        let segment = writer.finish(Lsn(30)).await.unwrap();
        for (from, to, expected) in [
            (0, 30, vec![1, 1, 2, 2, 3, 3]),
            (0, 100, vec![1, 1, 2, 2, 3, 3]),
            (10, 20, vec![2, 2]),
            (9, 19, vec![1, 1]),
            (20, 100, vec![3, 3]),
            (0, 10, vec![1, 1]),
            (10, 19, vec![]),
            (30, 40, vec![]),
        ] {
            let file = segment.parts[0].file.clone();
            let rows = Arc::clone(schema.rows());
            let reader = PartReader::new(files_of(&store), file, rows);
            let mut reader = reader.between(Lsn(from), Lsn(to));
            let mut ids = Vec::new();
            while let Some(batch) = reader.next().await.unwrap() {
                assert!(batch.num_rows() > 0);
                ids.extend_from_slice(batch.column(0).as_primitive::<Int64Type>().values());
            }
            assert_eq!(ids, expected, "({from}, {to}], {batch_bytes}");
        }
    }
}

#[tokio::test]
async fn files_are_deleted_once_or_twice_and_never_those_of_another_run() {
    let store = memory();
    let other = Path::from("slot/run2/x");
    store.put(&other, "x".into()).await.unwrap();
    let schema = table(&["v"]);
    let spool = spool(&store);
    let mut parts = Vec::new();
    for number in 0..3 {
        let mut writer = SegmentWriter::new(spool.clone(), number, Lsn(0), NO_LIMIT);
        insert(&mut writer, 1, &schema, &["1", "a"], 5)
            .await
            .unwrap();
        writer.commit(Lsn(10)).unwrap();
        if number == 2 {
            writer.stop(1).await.unwrap();
            assert_eq!(files(&store).await, 4);
            writer.abort().await.unwrap();
        } else {
            parts.extend(writer.finish(Lsn(10)).await.unwrap().parts);
        }
    }
    assert_eq!(files(&store).await, 3);
    for _ in 0..2 {
        spool.remove([&parts[0].file]).await.unwrap();
        assert_eq!(files(&store).await, 2);
    }
    spool.clear().await.unwrap();
    assert_eq!(files(&store).await, 1);
    store.head(&other).await.unwrap();
}

#[tokio::test]
async fn a_file_that_is_not_what_the_unit_says_is_refused() {
    async fn first(store: &Arc<dyn ObjectStore>, file: PartFile, rows: &SchemaRef) -> String {
        let mut reader = PartReader::new(files_of(store), file, Arc::clone(rows));
        let error = reader.next().await.unwrap_err();
        assert_eq!(error.stopped_table(), None);
        match error {
            SegmentError::Damaged { what, .. } => what.to_owned(),
            SegmentError::Rows { source, .. } => format!("rows: {source:?}"),
            SegmentError::Store { .. } => "store".to_owned(),
            other => format!("{other:?}"),
        }
    }

    let store = memory();
    let schema = table(&["v"]);
    let mut writer = SegmentWriter::new(spool(&store), 0, Lsn(0), NO_LIMIT);
    insert(&mut writer, 1, &schema, &["1", "a"], 5)
        .await
        .unwrap();
    writer.commit(Lsn(10)).unwrap();
    let good = writer.finish(Lsn(10)).await.unwrap().parts.remove(0).file;
    let rows = schema.rows();

    let cases = [
        (
            PartFile {
                rows: 2,
                ..good.clone()
            },
            "it does not have the rows it should have",
        ),
        (
            PartFile {
                to: Lsn(9),
                ..good.clone()
            },
            "a transaction is outside its stretch of the log",
        ),
        (
            PartFile {
                from: Lsn(10),
                ..good.clone()
            },
            "a transaction is outside its stretch of the log",
        ),
        (
            PartFile {
                size: 4,
                ..good.clone()
            },
            "it is too short",
        ),
        (
            PartFile {
                path: "slot/none".to_owned(),
                ..good.clone()
            },
            "store",
        ),
    ];
    for (file, expected) in cases {
        assert_eq!(first(&store, file, rows).await, expected);
    }
    let cut = PartFile {
        size: good.size - 1,
        ..good.clone()
    };
    assert!(first(&store, cut, rows).await.starts_with("rows: "));
    let other = first(&store, good.clone(), table(&["w"]).rows()).await;
    assert!(
        other.contains("other columns than the query reads"),
        "{other}"
    );

    // A file of a later version, which this one must not guess at.
    let path = Path::from("slot/run").join(good.path.as_str());
    let mut ipc = FileWriter::try_new(Vec::new(), schema.spooled()).unwrap();
    ipc.write_metadata(VERSION_KEY, "2");
    let bytes = ipc.into_inner().unwrap();
    let later = PartFile {
        size: bytes.len() as u64,
        ..good
    };
    store.put(&path, bytes.into()).await.unwrap();
    assert_eq!(
        first(&store, later, rows).await,
        "it is not a segment file of this version"
    );
}

#[test]
fn a_list_of_transactions_is_read_strictly() {
    assert_eq!(parse_ends(""), Some(Vec::new()));
    assert_eq!(
        parse_ends("3@0/A 1@1/0"),
        Some(vec![(3, Lsn(10)), (1, Lsn(1 << 32))])
    );
    for bad in ["3", "0@0/A", "x@0/A", "3@A", "-1@0/A"] {
        assert_eq!(parse_ends(bad), None, "{bad}");
    }
}
