// SPDX-License-Identifier: Apache-2.0
//! One partition of a Python data source, read as a stream: [`PartitionRead`], as [`SourceRead::open`] gives it.
//!
//! A pool call thread holds one worker for the read (wire `source` step `read`, then a `result` per batch, each
//! answered by `next`, then `done`) and hands over one batch at a time, so a source larger than memory is read in
//! the memory of a batch or two: the one handed over and the one the worker makes next. Batches are decoded where
//! they are taken, on the consumer's thread.
//!
//! **A reader that stalls must not hold the pool.** A consumer may stop taking batches for as long as another call of
//! the same query runs (a `mapInPandas` over the source, a merge of two sources), and that call may need the thread
//! or the worker this read holds. So when a batch waited for [`GRACE`] and calls wait that this read may hold back
//! (`CallThreads::contended`), the batches go to an unlinked temporary file for as long as they do. The read keeps
//! its thread and worker while it does so, and frees them at the partition's end. A call that already has a thread
//! and waits only for a worker is not among the calls that `contended` counts. What waits on disk is bounded by
//! [`SourceReadLimits::max_spill_bytes`]; past it the read fails (`KRISHIV_PYTHON_DATA_SOURCE_LIMIT`). So a caller
//! opens a partition when it is about to read it, not every partition at once.
//!
//! [`SourceRead::open`]: crate::SourceRead::open
//! [`SourceReadLimits::max_spill_bytes`]: crate::SourceReadLimits::max_spill_bytes

use std::collections::VecDeque;
use std::fs::File;
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_buffer::{Buffer, MutableBuffer};
use arrow_schema::SchemaRef;
use futures::Stream;
use krishiv_common::error::{InternalError, KrishivError, KrishivPythonDataSourceLimit};
use rustix::fs::FallocateFlags;

use crate::runtime::CancelOnDrop;
use crate::worker::{decode_batch, invalid};

/// How long a batch waits for its consumer before the read makes room for other calls that wait.
const GRACE: Duration = Duration::from_millis(500);

/// How often a waiting read looks whether other calls wait.
const LOOK: Duration = Duration::from_millis(50);

/// The most rows of a batch without columns, which holds no bytes per row to bound them.
const MAX_ROWS_WITHOUT_COLUMNS: usize = i32::MAX as usize;

/// The batches of one partition, in the order its reader gave them. Dropping it kills the worker that reads.
///
/// Polling decodes a batch and may first read it back from disk, so it blocks for that long: a caller on a shared
/// executor polls from a thread that may block. Up to two batches are held outside any memory reservation.
pub struct PartitionRead {
    shared: Arc<Shared>,
    schema: SchemaRef,
    /// Kills the read's worker when dropped; `None` once the stream ended.
    cancel: Option<CancelOnDrop>,
}

impl PartitionRead {
    /// A handle that kills the read's worker when dropped, for a caller that waits for a batch on a
    /// thread that cannot drop the read meanwhile. `None` once the stream ended.
    #[must_use]
    pub fn canceller(&self) -> Option<impl Send + use<>> {
        let cancel = self.cancel.as_ref()?;
        Some(CancelOnDrop(Arc::clone(&cancel.0)))
    }
}

impl std::fmt::Debug for PartitionRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartitionRead")
            .field("schema", &self.schema)
            .field("ended", &self.cancel.is_none())
            .finish_non_exhaustive()
    }
}

/// What the reading thread and the consumer share.
#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    /// Told when a batch was taken or the consumer went away.
    taken: Condvar,
}

#[derive(Default)]
struct State {
    /// The batch handed over in memory; older than any on disk.
    ready: Option<Buffer>,
    /// Set once the read gave way to other calls.
    spill: Option<Spill>,
    /// The read is over: with `failure`, or at the partition's end.
    ended: bool,
    failure: Option<KrishivError>,
    /// The consumer went away.
    gone: bool,
    waker: Option<Waker>,
}

impl State {
    /// Whether batches wait on disk.
    fn behind(&self) -> bool {
        self.spill.as_ref().is_some_and(|s| !s.pending.is_empty())
    }

    /// Whether a batch handed over now would have to wait.
    fn waits(&self) -> bool {
        self.ready.is_some() || self.behind()
    }
}

/// The batches on disk that were not taken yet.
struct Spill {
    file: Arc<File>,
    /// The lengths of the batches in the file from `read_at` on.
    pending: VecDeque<u64>,
    read_at: u64,
    write_at: u64,
    /// The end of the batches whose place on disk was given back. A file system frees whole blocks, so up to one
    /// block before it is still occupied.
    given_back: u64,
    /// The size of the file system's blocks.
    block: u64,
}

impl Spill {
    fn create(dir: &Path) -> io::Result<Self> {
        let file = tempfile::tempfile_in(dir)?;
        let block = file.metadata()?.blksize().max(1);
        Ok(Self {
            file: Arc::new(file),
            pending: VecDeque::new(),
            read_at: 0,
            write_at: 0,
            given_back: 0,
            block,
        })
    }
}

/// Where a read puts the batches its consumer does not take in time.
pub(crate) struct SpillTo {
    /// The source's name, for the error.
    pub(crate) source: String,
    pub(crate) dir: PathBuf,
    pub(crate) limit: u64,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Changes the state and wakes the consumer.
    fn update(&self, change: impl FnOnce(&mut State)) {
        let waker = {
            let mut state = self.lock();
            change(&mut state);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// The reading thread's end. Dropped without [`Self::finish`] (a panic, or a job that never ran), the read fails
/// rather than end as if the partition were complete.
pub(crate) struct BatchSender {
    shared: Arc<Shared>,
    finished: bool,
}

/// A stream of batches of `schema`, and the end that fills it. Dropping the stream drops `cancel`.
pub(crate) fn partition_read(
    schema: SchemaRef,
    cancel: CancelOnDrop,
) -> (BatchSender, PartitionRead) {
    let shared = Arc::new(Shared::default());
    (
        BatchSender {
            shared: Arc::clone(&shared),
            finished: false,
        },
        PartitionRead {
            shared,
            schema,
            cancel: Some(cancel),
        },
    )
}

impl BatchSender {
    /// Hands over one encoded batch: waits until the consumer took the one before, or spills (see the module
    /// doc). `false` when the consumer went away.
    pub(crate) fn put(
        &self,
        batch: Buffer,
        contended: impl Fn() -> bool,
        spill: &SpillTo,
    ) -> Result<bool, KrishivError> {
        let since = Instant::now();
        loop {
            let state = self.shared.lock();
            if state.gone {
                return Ok(false);
            }
            // Once behind on disk, a batch in memory would overtake those there.
            let behind = state.behind();
            if !state.waits() {
                drop(state);
                self.shared.update(|state| state.ready = Some(batch));
                return Ok(true);
            }
            // The pool's lock is never taken under this one.
            drop(state);
            if (behind || since.elapsed() >= GRACE) && contended() {
                return self.spill(&batch, spill);
            }
            let state = self.shared.lock();
            if !state.gone && state.waits() {
                drop(self.shared.taken.wait_timeout(state, LOOK));
            }
        }
    }

    /// Appends `batch` to the spill file. Only this thread writes, so the place it writes to is its own until the
    /// length is published.
    fn spill(&self, batch: &Buffer, spill: &SpillTo) -> Result<bool, KrishivError> {
        let len = batch.len() as u64;
        // Created without the lock, which the consumer's executor thread takes.
        let first = self.shared.lock().spill.is_none();
        let created = if first {
            Some(Spill::create(&spill.dir).map_err(|e| spill_failed(&e))?)
        } else {
            None
        };
        let (file, at) = {
            let mut state = self.shared.lock();
            if state.gone {
                return Ok(false);
            }
            if created.is_some() {
                state.spill = created;
            }
            let Some(open) = &mut state.spill else {
                return Err(internal("a Python data source's spill file is missing"));
            };
            let held = (open.write_at - open.given_back).saturating_add(len);
            if held > spill.limit {
                return Err(KrishivPythonDataSourceLimit {
                    source: spill.source.clone(),
                    bytes: held.to_string(),
                    limit: spill.limit.to_string(),
                }
                .into());
            }
            (Arc::clone(&open.file), open.write_at)
        };
        file.write_all_at(batch.as_slice(), at)
            .map_err(|e| spill_failed(&e))?;
        self.shared.update(|state| {
            if let Some(open) = &mut state.spill {
                open.write_at += len;
                open.pending.push_back(len);
            }
        });
        Ok(true)
    }

    /// Ends the stream after the batches handed over: with `result`'s failure, or as complete.
    pub(crate) fn finish(mut self, result: Result<(), KrishivError>) {
        self.finished = true;
        self.end(result.err());
    }

    fn end(&self, failure: Option<KrishivError>) {
        self.shared.update(|state| {
            state.ended = true;
            state.failure = failure;
        });
    }
}

impl Drop for BatchSender {
    fn drop(&mut self) {
        if !self.finished {
            self.end(Some(internal(
                "a Python data source's read ended without a result",
            )));
        }
    }
}

/// What the consumer finds.
enum Next {
    Batch(Buffer),
    Spilled { file: Arc<File>, at: u64, len: u64 },
    End(Option<KrishivError>),
}

impl PartitionRead {
    fn next(&self, cx: &Context<'_>) -> Poll<Next> {
        let mut state = self.shared.lock();
        if let Some(batch) = state.ready.take() {
            drop(state);
            self.shared.taken.notify_one();
            return Poll::Ready(Next::Batch(batch));
        }
        if let Some(open) = &mut state.spill
            && let Some(len) = open.pending.pop_front()
        {
            let at = open.read_at;
            open.read_at += len;
            let file = Arc::clone(&open.file);
            drop(state);
            self.shared.taken.notify_one();
            return Poll::Ready(Next::Spilled { file, at, len });
        }
        if state.ended {
            return Poll::Ready(Next::End(state.failure.take()));
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    /// Reads a spilled batch back and gives its place on disk back.
    fn unspill(&self, file: &File, at: u64, len: u64) -> Result<Buffer, KrishivError> {
        let bytes = read_at(file, at, len).map_err(|e| spill_failed(&e))?;
        let done = at + len;
        let Some((from, to)) = self.shared.lock().spill.as_ref().map(|open| {
            let floor = |at: u64| at - at % open.block;
            (floor(open.given_back), floor(done))
        }) else {
            return Ok(bytes);
        };
        // A hole frees only the whole blocks in it, so it starts where the last one ended, not at this batch: small
        // batches would free nothing. Where the file system makes no holes, the bytes count against the limit.
        let punch = FallocateFlags::PUNCH_HOLE | FallocateFlags::KEEP_SIZE;
        if (to == from || rustix::fs::fallocate(file, punch, from, to - from).is_ok())
            && let Some(open) = &mut self.shared.lock().spill
        {
            open.given_back = done;
        }
        Ok(bytes)
    }

    fn decode(&self, bytes: Buffer) -> Result<RecordBatch, KrishivError> {
        let batch = decode_batch(bytes, &self.schema)?;
        if self.schema.fields().is_empty() && batch.num_rows() > MAX_ROWS_WITHOUT_COLUMNS {
            return Err(invalid(format!(
                "over {MAX_ROWS_WITHOUT_COLUMNS} rows without columns in one batch"
            )));
        }
        Ok(batch)
    }

    /// The consumer takes no more: the reading thread stops, and its worker is killed if it still reads.
    fn close(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            self.shared.lock().gone = true;
            self.shared.taken.notify_one();
            drop(cancel);
        }
    }
}

impl Stream for PartitionRead {
    type Item = Result<RecordBatch, KrishivError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.cancel.is_none() {
            return Poll::Ready(None);
        }
        let bytes = match self.next(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Next::End(failure)) => {
                self.close();
                return Poll::Ready(failure.map(Err));
            }
            Poll::Ready(Next::Batch(bytes)) => Ok(bytes),
            Poll::Ready(Next::Spilled { file, at, len }) => self.unspill(&file, at, len),
        };
        let batch = bytes.and_then(|bytes| self.decode(bytes));
        if batch.is_err() {
            self.close();
        }
        Poll::Ready(Some(batch))
    }
}

impl Drop for PartitionRead {
    fn drop(&mut self) {
        self.close();
    }
}

/// `len` bytes of `file` from `at`, in an Arrow buffer (64-byte aligned, as the decoder's column slices need).
fn read_at(file: &File, at: u64, len: u64) -> io::Result<Buffer> {
    let n = usize::try_from(len).map_err(io::Error::other)?;
    let mut out = MutableBuffer::new(0);
    out.try_reserve(n)
        .map_err(|e| io::Error::new(io::ErrorKind::OutOfMemory, e.to_string()))?;
    out.resize(n, 0);
    file.read_exact_at(out.as_slice_mut(), at)?;
    Ok(out.into())
}

fn spill_failed(e: &io::Error) -> KrishivError {
    internal(&format!("cannot spill a Python data source's rows: {e}"))
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt as _;
    use futures::executor::block_on;
    use krishiv_common::error::ErrorClass;

    use super::*;
    use crate::runtime::CallState;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]))
    }

    fn encoded(value: i64) -> Buffer {
        let column = Arc::new(Int64Array::from(vec![value]));
        let batch = RecordBatch::try_new(schema(), vec![column]).unwrap();
        let mut out = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), &schema()).unwrap();
        out.write(&batch).unwrap();
        out.finish().unwrap();
        out.into_inner().unwrap().into()
    }

    fn pair() -> (BatchSender, PartitionRead) {
        let call = Arc::new(Mutex::new(CallState::default()));
        partition_read(schema(), CancelOnDrop(call))
    }

    fn spill_to(limit: u64) -> SpillTo {
        SpillTo {
            source: "demo".to_owned(),
            dir: std::env::temp_dir(),
            limit,
        }
    }

    fn next(read: &mut PartitionRead) -> Option<Result<i64, KrishivError>> {
        let batch = block_on(read.next())?;
        Some(batch.map(|b| {
            arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(b.column(0))
                .value(0)
        }))
    }

    #[test]
    fn without_contention_a_batch_waits_in_memory_for_its_consumer() {
        let (sender, mut read) = pair();
        let shared = Arc::clone(&sender.shared);
        let writer = std::thread::spawn(move || {
            for i in 0..5 {
                assert!(sender.put(encoded(i), || false, &spill_to(0)).unwrap());
            }
            sender.finish(Ok(()));
        });
        std::thread::sleep(GRACE + LOOK * 4);
        assert!(!writer.is_finished(), "the second batch waits");
        for i in 0..5 {
            assert_eq!(next(&mut read).unwrap().unwrap(), i);
        }
        assert!(next(&mut read).is_none());
        assert!(next(&mut read).is_none(), "and stays ended");
        writer.join().unwrap();
        assert!(shared.lock().spill.is_none());
    }

    #[test]
    fn a_stalled_read_gives_way_on_disk_and_keeps_the_order() {
        let (sender, mut read) = pair();
        for i in 0..5 {
            assert!(sender.put(encoded(i), || true, &spill_to(1 << 20)).unwrap());
        }
        assert_eq!(
            sender.shared.lock().spill.as_ref().unwrap().pending.len(),
            4
        );
        for i in 0..5 {
            assert_eq!(next(&mut read).unwrap().unwrap(), i);
        }
        // Caught up: the next batches go through memory again, then to disk behind it.
        assert!(sender.put(encoded(5), || true, &spill_to(1 << 20)).unwrap());
        assert!(sender.shared.lock().ready.is_some());
        assert!(sender.put(encoded(6), || true, &spill_to(1 << 20)).unwrap());
        sender.finish(Ok(()));
        assert_eq!(next(&mut read).unwrap().unwrap(), 5);
        assert_eq!(next(&mut read).unwrap().unwrap(), 6);
        assert!(next(&mut read).is_none());
    }

    #[test]
    fn small_batches_give_their_disk_back() {
        let (sender, mut read) = pair();
        let one = encoded(0).len() as u64;
        // Smaller than a block each, and far more in all than the limit.
        let limit = spill_to(one * 40);
        let mut taken = 0;
        for i in 0..1_000 {
            assert!(sender.put(encoded(i), || true, &limit).unwrap());
            if i - taken > 20 {
                assert_eq!(next(&mut read).unwrap().unwrap(), taken);
                taken += 1;
            }
        }
        let (file, block, written) = {
            let state = sender.shared.lock();
            let open = state.spill.as_ref().unwrap();
            (Arc::clone(&open.file), open.block, open.write_at)
        };
        assert!(one < block && written > limit.limit * 10);
        let on_disk = file.metadata().unwrap().blocks() * 512;
        assert!(
            on_disk <= limit.limit + 2 * block,
            "{on_disk} bytes are still on disk"
        );
        sender.finish(Ok(()));
        for i in taken..1_000 {
            assert_eq!(next(&mut read).unwrap().unwrap(), i);
        }
        assert!(next(&mut read).is_none());
    }

    #[test]
    fn the_disk_is_bounded_and_the_failure_follows_the_rows() {
        let (sender, mut read) = pair();
        let limit = spill_to(encoded(0).len() as u64);
        assert!(sender.put(encoded(0), || true, &limit).unwrap());
        assert!(sender.put(encoded(1), || true, &limit).unwrap());
        let e = sender.put(encoded(2), || true, &limit).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivPythonDataSourceLimit);
        sender.finish(Err(e));
        assert_eq!(next(&mut read).unwrap().unwrap(), 0);
        assert_eq!(next(&mut read).unwrap().unwrap(), 1);
        assert!(next(&mut read).unwrap().is_err());
        assert!(next(&mut read).is_none());
    }

    #[test]
    fn a_consumer_that_leaves_ends_a_waiting_put() {
        let (sender, read) = pair();
        assert!(sender.put(encoded(0), || false, &spill_to(0)).unwrap());
        let writer =
            std::thread::spawn(move || sender.put(encoded(1), || false, &spill_to(0)).unwrap());
        drop(read);
        assert!(!writer.join().unwrap());
    }

    #[test]
    fn a_read_that_ends_without_a_result_fails() {
        let (sender, mut read) = pair();
        drop(sender);
        let e = next(&mut read).unwrap().unwrap_err();
        assert!(e.to_string().contains("without a result"), "{e}");
        assert!(next(&mut read).is_none());
    }

    #[test]
    fn a_refused_batch_ends_the_stream() {
        let (sender, mut read) = pair();
        let junk = Buffer::from(vec![7_u8; 64]);
        assert!(sender.put(junk, || false, &spill_to(0)).unwrap());
        assert!(next(&mut read).unwrap().is_err());
        assert!(next(&mut read).is_none());
        assert!(!sender.put(encoded(1), || false, &spill_to(0)).unwrap());
    }
}
