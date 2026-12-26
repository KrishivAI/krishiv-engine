// SPDX-License-Identifier: Apache-2.0
//! The decode's peak is reserved on the query's pool before the decode starts.

use std::sync::Arc;

use arrow_array::RecordBatch;
use bytes::Bytes;
use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory};

use super::{ImageFormat, OPTIONS, data_schema};
use crate::request::{ColumnPath, ScanRequest};
use crate::{
    ByteRange, FileRef, IoConfig, IoContext, IoScheduler, ScanGate, ScanOptions, ScanStream,
    StoreId,
};

const STORE: &str = "memory://image";

/// A 4x3 24-bit BMP.
fn bmp() -> Vec<u8> {
    let mut f = b"BM".to_vec();
    f.extend_from_slice(&(54u32 + 36).to_le_bytes());
    f.extend_from_slice(&[0; 4]);
    f.extend_from_slice(&54u32.to_le_bytes());
    f.extend_from_slice(&40u32.to_le_bytes());
    f.extend_from_slice(&4i32.to_le_bytes());
    f.extend_from_slice(&3i32.to_le_bytes());
    f.extend_from_slice(&1u16.to_le_bytes());
    f.extend_from_slice(&24u16.to_le_bytes());
    f.extend_from_slice(&[0; 24]);
    f.extend_from_slice(&[7u8; 36]);
    f
}

async fn file() -> (IoContext, FileRef) {
    let store = Arc::new(InMemory::new());
    let sched = IoScheduler::new(IoConfig::default());
    sched.register_store(
        StoreId::new(STORE),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
    );
    let path = Path::from("d/a.bmp");
    store
        .put(&path, Bytes::from(bmp()).into())
        .await
        .expect("put");
    let meta = store.head(&path).await.expect("head");
    (
        sched.context(),
        FileRef::from_meta(StoreId::new(STORE), &meta),
    )
}

fn query_pool(limit: usize) -> (Arc<TreePool>, Arc<dyn MemoryPool>) {
    let root = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        quantum: 1,
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    });
    let query = root.child("query", None);
    (root, query)
}

async fn stream(
    io: &IoContext,
    file: &FileRef,
    pool: &Arc<dyn MemoryPool>,
    gate: Option<&Arc<ScanGate>>,
) -> ScanStream {
    let (o, _) = OPTIONS
        .parse(&std::collections::BTreeMap::new(), &Config::new())
        .expect("options");
    let req = ScanRequest::new(data_schema(), vec![ColumnPath::new("image")]);
    let id = pool.register("FileScan", None);
    let s = ScanStream::open(
        io,
        &ImageFormat,
        file.clone(),
        ByteRange::whole(file.size),
        &req,
        &o,
        Reservation::new(Arc::clone(pool), id),
        ScanOptions {
            prefetch_bytes: 0,
            ..ScanOptions::default()
        },
    )
    .await
    .expect("open");
    match gate {
        Some(gate) => s.with_gate(Arc::clone(gate)),
        None => s,
    }
}

fn assert_refused(got: crate::error::Result<Option<RecordBatch>>) {
    let e = got.expect_err("a decode that does not fit must not start");
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory, "{e}");
}

fn held() -> usize {
    // The decoder holds its 36 bytes and the 36 converted ones.
    bmp().len() + 72
}

#[tokio::test]
async fn a_decode_that_does_not_fit_is_refused_not_an_invalid_row() {
    let (io, file) = file().await;
    // The file fits; the file and the decode's peak do not.
    let (_root, pool) = query_pool(held() - 1);
    let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
    let mut s = stream(&io, &file, &pool, Some(&gate)).await;
    assert_refused(s.next_batch().await);
}

#[tokio::test]
async fn a_decode_that_does_not_fit_is_refused_without_a_gate() {
    let (io, file) = file().await;
    let (_root, pool) = query_pool(held() - 1);
    let mut s = stream(&io, &file, &pool, None).await;
    assert_refused(s.next_batch().await);
}

#[tokio::test]
async fn the_peak_is_charged_while_the_batch_lives_and_released_after() {
    let (io, file) = file().await;
    let (_root, pool) = query_pool(4 * held());
    let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
    let mut s = stream(&io, &file, &pool, Some(&gate)).await;
    let batch = s.next_batch().await.expect("batch").expect("a row");
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(pool.reserved(), held());
    drop(batch);
    assert!(s.next_batch().await.expect("end").is_none());
    assert_eq!((gate.bytes(), pool.reserved()), (0, 0));
}

#[tokio::test]
async fn the_peak_is_charged_without_a_gate_too() {
    let (io, file) = file().await;
    let (_root, pool) = query_pool(4 * held());
    let mut s = stream(&io, &file, &pool, None).await;
    s.next_batch().await.expect("batch").expect("a row");
    assert_eq!(pool.reserved(), held());
    assert!(s.next_batch().await.expect("end").is_none());
    assert_eq!(pool.reserved(), 0);
}

/// Another stream holds all but the file's size: the stream must not keep the file while it waits for
/// room for the decode, or streams fill the memory with files none of which can be decoded.
#[tokio::test(start_paused = true)]
async fn a_stream_waits_for_room_holding_nothing() {
    let (io, file) = file().await;
    let limit = 4 * held();
    let (_root, pool) = query_pool(limit);
    let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
    let other = gate.stream_id();
    let taken = limit - bmp().len() - 10;
    gate.acquire_held(other, taken, None).await.expect("fits");
    let mut s = stream(&io, &file, &pool, Some(&gate)).await;
    let (batch, ()) = tokio::join!(s.next_batch(), async {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert_eq!(pool.reserved(), taken);
        gate.shrink(other, 0);
    });
    assert_eq!(batch.expect("batch").expect("a row").num_rows(), 1);
    assert_eq!(pool.reserved(), held());
}

#[tokio::test(start_paused = true)]
async fn a_batch_with_its_consumer_is_waited_for_briefly() {
    let (io, file) = file().await;
    let (_root, pool) = query_pool(held() + bmp().len() + 10);
    let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
    let mut first = stream(&io, &file, &pool, Some(&gate)).await;
    let _batch = first.next_batch().await.expect("batch").expect("a row");
    let mut second = stream(&io, &file, &pool, Some(&gate)).await;
    let minute = std::time::Duration::from_secs(60);
    let got = tokio::time::timeout(minute, second.next_batch())
        .await
        .expect("only the first stream's consumer can return its bytes");
    assert_refused(got);
}
