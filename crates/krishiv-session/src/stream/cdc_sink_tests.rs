// SPDX-License-Identifier: Apache-2.0
//! Tests of the AUTO CDC sink: the order of epochs, a failed one, and the memory of staged rows.

use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::Int32Array;
use arrow_schema::{DataType, Field, Schema};
use krishiv_memory::{MemoryConfig, TreePool};

use super::*;

/// Every call of the apply step: the epoch and its number of rows.
type Calls = Arc<Mutex<Vec<(u64, usize)>>>;

fn rows(n: i32) -> Batch {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let values = Int32Array::from_iter_values(0..n);
    Batch::new(RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap())
}

fn sink(limit: Option<usize>, fail: &Arc<AtomicBool>) -> (CdcSink, Calls) {
    let memory: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
        limit,
        ..MemoryConfig::default()
    });
    let calls = Calls::default();
    let (seen, fail) = (Arc::clone(&calls), Arc::clone(fail));
    let apply: Apply = Arc::new(move |epoch, rows| {
        let count = rows.iter().map(RecordBatch::num_rows).sum();
        seen.lock().unwrap().push((epoch, count));
        let result = if fail.load(Ordering::SeqCst) {
            Err(crate::partitions::internal("refused".to_owned()))
        } else {
            Ok(())
        };
        ready(result).boxed()
    });
    (CdcSink::new(SinkId::default_single(), memory, apply), calls)
}

fn up_to(epoch: u64) -> StreamCommit {
    StreamCommit {
        query_id: QueryId(1),
        sink_id: SinkId::default_single(),
        c: EpochId(epoch),
        committed_through: None,
        recovered: false,
        recovered_set_has_files: false,
    }
}

async fn stage(sink: &CdcSink, epoch: u64, n: i32) -> PreparedTxn {
    let mut writer = sink.task_writer();
    writer.write(&rows(n)).await.unwrap();
    writer.prepare(EpochId(epoch)).await.unwrap()
}

#[tokio::test]
async fn epochs_are_applied_in_order_and_only_up_to_the_commit() {
    let (sink, calls) = sink(None, &Arc::default());
    // Two tasks of one epoch are one batch.
    stage(&sink, 2, 5).await;
    stage(&sink, 1, 1).await;
    stage(&sink, 1, 2).await;
    stage(&sink, 3, 7).await;
    sink.commit(up_to(2), Vec::new()).await.unwrap();
    assert_eq!(*calls.lock().unwrap(), [(1, 3), (2, 5)]);
    sink.commit(up_to(3), Vec::new()).await.unwrap();
    assert_eq!(*calls.lock().unwrap(), [(1, 3), (2, 5), (3, 7)]);
}

#[tokio::test]
async fn a_failed_epoch_is_applied_again_and_holds_back_the_next() {
    let fail = Arc::new(AtomicBool::new(true));
    let (sink, calls) = sink(None, &fail);
    stage(&sink, 1, 1).await;
    stage(&sink, 2, 2).await;
    sink.commit(up_to(2), Vec::new()).await.unwrap_err();
    assert_eq!(*calls.lock().unwrap(), [(1, 1)]);
    fail.store(false, Ordering::SeqCst);
    sink.commit(up_to(2), Vec::new()).await.unwrap();
    assert_eq!(*calls.lock().unwrap(), [(1, 1), (1, 1), (2, 2)]);
}

#[tokio::test]
async fn an_aborted_epoch_is_not_applied() {
    let (sink, calls) = sink(None, &Arc::default());
    let aborted = stage(&sink, 1, 1).await;
    stage(&sink, 2, 2).await;
    let id = SinkId::default_single();
    sink.abort(QueryId(1), &id, vec![aborted]).await.unwrap();
    sink.commit(up_to(2), Vec::new()).await.unwrap();
    assert_eq!(*calls.lock().unwrap(), [(2, 2)]);
}

#[tokio::test]
async fn staged_rows_are_charged_until_they_are_applied() {
    // Room for one of the batches (400,000 bytes), not for two.
    let (sink, _) = sink(Some(600_000), &Arc::default());
    stage(&sink, 1, 100_000).await;
    let mut writer = sink.task_writer();
    writer.write(&rows(100_000)).await.unwrap_err();
    drop(writer);
    sink.commit(up_to(1), Vec::new()).await.unwrap();
    stage(&sink, 2, 100_000).await;
}
