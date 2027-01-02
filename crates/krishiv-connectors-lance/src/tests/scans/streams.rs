// SPDX-License-Identifier: Apache-2.0
//! Streams over a table: the source's versions, limits and refusals, and the sink's epochs.

use krishiv_exec::testing::standalone_task_context;
use krishiv_memory::{ConsumerHandle, MemoryConfig, TreePool};
use krishiv_stream::sink::{PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink as _};
use krishiv_stream::{ReadLimit, SplitEvent, StreamSource as _, StreamTaskContext};
use krishiv_types::stream::{EpochId, QueryId, SinkId, SourceId, SourceOffset, SplitId, TaskId};
use tokio::runtime::Handle;

use super::*;
use crate::{
    LanceStreamOptions, LanceStreamSink, LanceStreamSource, LanceStreamStart, LanceWriteOptions,
};

const ALL: ReadLimit = ReadLimit::All;

fn location(folder: &Path) -> LanceLocation {
    LanceLocation::new(
        local(),
        Arc::new(StoreRegistry::new(Arc::new(Config::default()))),
        BTreeMap::new(),
        LanceCaches::with_capacity(1 << 20, 1 << 20),
        url(folder).parse().unwrap(),
        nowhere(),
    )
}

fn rows(a: std::ops::Range<i64>) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable([(
        "a",
        Arc::new(Int64Array::from_iter_values(a)) as a59::ArrayRef,
        true,
    )])
    .unwrap()
}

async fn source(folder: &Path, options: LanceStreamOptions) -> LanceStreamSource {
    LanceStreamSource::open(SourceId(0), location(folder), options)
        .await
        .unwrap()
}

fn from(start: LanceStreamStart) -> LanceStreamOptions {
    LanceStreamOptions {
        start,
        ..Default::default()
    }
}

async fn start(source: &LanceStreamSource) -> SourceOffset {
    source
        .initial_offset(SplitId::new("0"), true)
        .await
        .unwrap()
}

/// One trigger: the rows of column `a` from `offset`, which moves on.
async fn trigger(
    source: &LanceStreamSource,
    offset: &mut SourceOffset,
    limit: &ReadLimit,
) -> krishiv_exec::Result<Vec<i64>> {
    let split = SplitId::new("0");
    let starts = BTreeMap::from([(split.clone(), offset.clone())]);
    let end = source.latest_offset(&starts, limit).await?[&split].clone();
    let rows = replay(source, offset, &end).await?;
    *offset = end;
    Ok(rows)
}

async fn replay(
    source: &LanceStreamSource,
    from: &SourceOffset,
    to: &SourceOffset,
) -> krishiv_exec::Result<Vec<i64>> {
    let split = SplitId::new("0");
    let units = source
        .read_units(split, from.clone(), Some(to.clone()))
        .await?;
    let mut all = Vec::new();
    for unit in units {
        let mut reader = source.reader(unit).await?;
        while let SplitEvent::Data(batch) = reader.next().await? {
            assert_eq!(batch.data().schema(), source.schema());
            let column = batch.data().column(0);
            all.extend(column.as_primitive::<engine::Int64Type>().values());
        }
    }
    Ok(all)
}

#[tokio::test]
async fn a_blob_over_the_block_bound_needs_a_memory_consumer() {
    let dir = tempfile::tempdir().unwrap();
    let mut blobs = BlobArrayBuilder::new(1);
    blobs.push_bytes([7_u8; 200]).unwrap();
    let field = blob_field_with_options("data", true, BlobFieldOptions::default());
    let schema = Arc::new(Schema::new(vec![field]));
    let row = RecordBatch::try_new(schema, vec![blobs.finish().unwrap()]).unwrap();
    write_as(dir.path(), row, LanceFileVersion::V2_2).await;

    let options = from(LanceStreamStart::Snapshot);
    let stream = source(dir.path(), options).await;
    let error = stream_blobs(&stream).await.unwrap_err();
    assert!(error.to_string().contains("200 bytes of blobs"), "{error}");

    let pool = TreePool::new(&MemoryConfig::default());
    let consumer = ConsumerHandle::register(pool, "lance-stream", None);
    let stream = source(dir.path(), options).await.with_memory(consumer);
    assert_eq!(stream_blobs(&stream).await.unwrap(), 1);
}

/// Reads every row of the first range, returning how many there were.
async fn stream_blobs(source: &LanceStreamSource) -> krishiv_exec::Result<usize> {
    let from = start(source).await;
    let split = SplitId::new("0");
    let starts = [(split.clone(), from.clone())].into();
    let ends = source.latest_offset(&starts, &ReadLimit::All).await?;
    let to = ends[&split].clone();
    let mut rows = 0;
    for unit in source.read_units(split, from, Some(to)).await? {
        let mut reader = source.reader(unit).await?;
        while let SplitEvent::Data(batch) = reader.next().await? {
            rows += batch.data().num_rows();
        }
    }
    Ok(rows)
}

#[tokio::test]
async fn a_stream_reads_the_table_and_then_each_append_once() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), rows(0..3)).await;
    write(dir.path(), rows(3..5)).await;
    let stream = source(dir.path(), LanceStreamOptions::default()).await;
    let mut at = start(&stream).await;
    let first = at.clone();
    assert_eq!(
        trigger(&stream, &mut at, &ALL).await.unwrap(),
        [0, 1, 2, 3, 4]
    );
    assert!(trigger(&stream, &mut at, &ALL).await.unwrap().is_empty());

    write(dir.path(), rows(5..7)).await;
    write(dir.path(), rows(7..8)).await;
    let before = at.clone();
    assert_eq!(trigger(&stream, &mut at, &ALL).await.unwrap(), [5, 6, 7]);
    // A restarted query reads the same rows between the same offsets.
    let again = source(dir.path(), LanceStreamOptions::default()).await;
    assert_eq!(replay(&again, &before, &at).await.unwrap(), [5, 6, 7]);
    let all: Vec<i64> = (0..8).collect();
    assert_eq!(replay(&again, &first, &at).await.unwrap(), all);
}

#[tokio::test]
async fn a_limit_stops_between_fragments() {
    let dir = tempfile::tempdir().unwrap();
    for n in 0..4 {
        write(dir.path(), rows(n * 2..n * 2 + 2)).await;
    }
    for options in [
        LanceStreamOptions::default(),
        from(LanceStreamStart::Version(1)),
    ] {
        let stream = source(dir.path(), options).await;
        let mut at = start(&stream).await;
        let rows = ReadLimit::MaxRows(5);
        assert_eq!(
            trigger(&stream, &mut at, &rows).await.unwrap(),
            [0, 1, 2, 3]
        );
        let one = ReadLimit::MaxRows(1);
        assert_eq!(trigger(&stream, &mut at, &one).await.unwrap(), [4, 5]);
        let files = ReadLimit::MaxFiles(3);
        assert_eq!(trigger(&stream, &mut at, &files).await.unwrap(), [6, 7]);
        assert!(trigger(&stream, &mut at, &one).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_stream_starts_where_the_option_says() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), rows(0..1)).await;
    write(dir.path(), rows(1..2)).await;
    let second = source(dir.path(), from(LanceStreamStart::Version(2))).await;
    let latest = source(dir.path(), from(LanceStreamStart::Latest)).await;
    let (mut a, mut b) = (start(&second).await, start(&latest).await);
    write(dir.path(), rows(2..3)).await;
    assert_eq!(trigger(&second, &mut a, &ALL).await.unwrap(), [1, 2]);
    assert_eq!(trigger(&latest, &mut b, &ALL).await.unwrap(), [2]);

    let late = source(dir.path(), from(LanceStreamStart::Version(9))).await;
    let e = late
        .initial_offset(SplitId::new("0"), true)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("startingVersion"), "{e}");
}

#[tokio::test]
async fn a_stream_starts_after_a_cleaned_up_version() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), rows(0..1)).await;
    write(dir.path(), rows(1..2)).await;
    // Remove version 1 as cleaning up old versions does: the older manifest sorts last.
    let mut manifests: Vec<_> = std::fs::read_dir(dir.path().join("_versions"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "manifest"))
        .collect();
    manifests.sort();
    assert_eq!(manifests.len(), 2);
    std::fs::remove_file(manifests.pop().unwrap()).unwrap();

    let stream = source(dir.path(), from(LanceStreamStart::Version(2))).await;
    let mut at = start(&stream).await;
    assert_eq!(trigger(&stream, &mut at, &ALL).await.unwrap(), [1]);
}

#[tokio::test]
async fn a_version_that_deletes_fails_the_stream_unless_it_is_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let table = write(dir.path(), rows(0..3)).await;
    delete(&table, &[1]).await;
    write(dir.path(), rows(3..4)).await;

    let first = from(LanceStreamStart::Version(1));
    let stream = source(dir.path(), first).await;
    let mut at = start(&stream).await;
    let e = trigger(&stream, &mut at, &ALL).await.unwrap_err();
    assert!(e.to_string().contains("skipChangeCommits"), "{e}");

    let skip = LanceStreamOptions {
        skip_change_commits: true,
        ..first
    };
    let stream = source(dir.path(), skip).await;
    assert!(stream.may_lose());
    let mut at = start(&stream).await;
    assert_eq!(trigger(&stream, &mut at, &ALL).await.unwrap(), [0, 1, 2, 3]);
    // A stream that starts with the table's rows starts after the delete.
    let stream = source(dir.path(), LanceStreamOptions::default()).await;
    let mut at = start(&stream).await;
    assert_eq!(trigger(&stream, &mut at, &ALL).await.unwrap(), [0, 2, 3]);
}

#[tokio::test]
async fn a_table_that_was_replaced_fails_the_stream() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    write(&folder, rows(0..1)).await;
    write(&folder, rows(1..2)).await;
    let mut at = start(&source(&folder, LanceStreamOptions::default()).await).await;
    std::fs::remove_dir_all(&folder).unwrap();
    write(&folder, rows(5..6)).await;
    let stream = source(&folder, LanceStreamOptions::default()).await;
    let e = trigger(&stream, &mut at, &ALL).await.unwrap_err();
    assert!(e.to_string().contains("replaced"), "{e}");
}

#[tokio::test]
async fn a_unit_planned_before_its_table_was_replaced_is_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    write(&folder, rows(0..1)).await;
    let stream = source(&folder, LanceStreamOptions::default()).await;
    let from = start(&stream).await;
    let split = SplitId::new("0");
    let starts = BTreeMap::from([(split.clone(), from.clone())]);
    let to = stream.latest_offset(&starts, &ALL).await.unwrap()[&split].clone();
    let units = stream.read_units(split, from, Some(to)).await.unwrap();
    std::fs::remove_dir_all(&folder).unwrap();
    write(&folder, rows(5..6)).await;
    let mut opened = 0;
    for unit in units {
        let Err(e) = stream.reader(unit).await else {
            opened += 1;
            continue;
        };
        assert!(e.to_string().contains("replaced"), "{e}");
    }
    assert_eq!(opened, 0);
}

fn sink(folder: &Path) -> LanceStreamSink {
    LanceStreamSink::new(
        location(folder),
        LanceWriteOptions::default(),
        SinkId::default_single(),
        Handle::current(),
    )
}

fn task() -> StreamTaskContext {
    StreamTaskContext {
        query: QueryId(1),
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation: 0,
        writer: krishiv_stream::WriterId::random(),
        conf: Arc::default(),
        key_groups: 0..1,
        released: Default::default(),
        exec: standalone_task_context().unwrap(),
    }
}

/// What one task prepares for `epoch`.
async fn prepare(sink: &LanceStreamSink, epoch: u64, a: std::ops::Range<i64>) -> PreparedTxn {
    let mut writer = sink.writer(&task()).unwrap();
    let column = arrow_array::Int64Array::from_iter_values(a);
    let batch = arrow_array::RecordBatch::try_from_iter_with_nullable([(
        "a",
        Arc::new(column) as arrow_array::ArrayRef,
        true,
    )]);
    writer.write(&Batch::new(batch.unwrap())).await.unwrap();
    writer.prepare(EpochId(epoch)).await.unwrap()
}

fn epoch(query: u128, c: u64) -> StreamCommit {
    StreamCommit {
        query_id: QueryId(query),
        sink_id: SinkId::default_single(),
        c: EpochId(c),
        committed_through: None,
        recovered: false,
        recovered_set_has_files: false,
    }
}

async fn content(folder: &Path) -> (u64, Vec<i64>) {
    let table = plan(folder, LanceRef::Latest, nowhere()).await.unwrap();
    let version = location(folder).open_ref(&LanceRef::Latest).await.unwrap();
    (version.version_id(), numbers(&table).await.unwrap())
}

#[tokio::test]
async fn an_epoch_is_one_version_and_is_committed_once() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), rows(0..1)).await;
    let out = sink(dir.path());
    let txns = vec![prepare(&out, 1, 1..3).await, prepare(&out, 1, 3..4).await];
    assert!(txns.iter().all(|t| t.has_file_actions));
    assert_eq!(content(dir.path()).await, (1, vec![0]));
    let done = out.commit(epoch(1, 1), txns.clone()).await.unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    assert_eq!(content(dir.path()).await, (2, vec![0, 1, 2, 3]));

    // Another process, after another writer's commit.
    write(dir.path(), rows(9..10)).await;
    let again = sink(dir.path()).commit(epoch(1, 1), txns).await.unwrap();
    assert_eq!(again, StreamCommitOutcome::NoOp);
    assert_eq!(content(dir.path()).await, (3, vec![0, 1, 2, 3, 9]));

    // The same epoch of another query is another epoch.
    let other = vec![prepare(&out, 1, 20..21).await];
    let done = out.commit(epoch(2, 1), other).await.unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    assert_eq!(content(dir.path()).await.0, 4);
}

#[tokio::test]
async fn a_commit_of_several_epochs_leaves_out_those_in_the_table() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), rows(0..1)).await;
    let out = sink(dir.path());
    let first = prepare(&out, 1, 1..2).await;
    let second = prepare(&out, 2, 2..3).await;
    out.commit(epoch(1, 1), vec![first.clone()]).await.unwrap();
    let both = out.commit(epoch(1, 2), vec![first, second]).await.unwrap();
    assert_eq!(both, StreamCommitOutcome::Committed);
    assert_eq!(content(dir.path()).await, (3, vec![0, 1, 2]));
}

#[tokio::test]
async fn an_epoch_without_rows_makes_no_version() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), rows(0..1)).await;
    let out = sink(dir.path());
    let empty = prepare(&out, 1, 0..0).await;
    assert!(!empty.has_file_actions);
    let done = out.commit(epoch(1, 1), vec![empty]).await.unwrap();
    assert_eq!(done, StreamCommitOutcome::SkippedEmpty);
    assert_eq!(content(dir.path()).await, (1, vec![0]));
}

fn data_files(folder: &Path) -> usize {
    std::fs::read_dir(folder.join("data")).unwrap().count()
}

#[tokio::test]
async fn an_abort_deletes_only_files_that_were_not_committed() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), rows(0..1)).await;
    let out = sink(dir.path());
    let id = SinkId::default_single();
    let kept = prepare(&out, 1, 1..2).await;
    out.commit(epoch(1, 1), vec![kept.clone()]).await.unwrap();
    let dropped = prepare(&out, 2, 2..3).await;
    assert_eq!(data_files(dir.path()), 3);
    out.abort(QueryId(1), &id, vec![kept, dropped])
        .await
        .unwrap();
    assert_eq!(data_files(dir.path()), 2);
    assert_eq!(content(dir.path()).await, (2, vec![0, 1]));
}
