// SPDX-License-Identifier: Apache-2.0
//! One task's rows of one epoch, for many tables, with a limit on open files.
//!
//! A file is written per key: a table section (table, schema, spec) and a partition tuple. The
//! first keys get an open file each. Once `max_open` files are open, or memory was refused, the
//! rows of further keys are held back and written after the open files are finished, one file
//! after another. No file is finished early to make room for another key, so a key gets one file
//! per epoch, or more only when it reaches the target file size.
//!
//! All buffers are charged to one reservation. When it cannot grow, the larger of these goes
//! first: the largest open row group is flushed to its file, or held-back rows are spilled. Spilled
//! rows are ordered by key, never by value: a run lists its keys in order with their batch counts,
//! so that reading a key back needs no comparison of rows.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use futures::{StreamExt as _, TryStreamExt as _};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_memory::Reservation;

type Result<T> = std::result::Result<T, KrishivError>;

/// Open files finished at the same time at the epoch's end.
const PARALLEL_FINISH: usize = 16;
/// Small held-back batches of a key are joined up to this many rows.
const JOINED_ROWS: usize = 8_192;
/// A section's runs are merged into one at this number, as reading holds each of them open.
const MAX_RUNS: usize = 64;

/// The files of one task. Dropping it before [`keep`](KeyFiles::keep) deletes every file that it
/// finished; dropping an open file abandons that file.
pub(crate) trait KeyFiles: Send {
    /// The file of one key.
    type Open: OpenFile<File = Self::File>;
    /// A finished file.
    type File: Send;

    /// Opens the file of `partition` in `section`.
    fn open(
        &mut self,
        section: u32,
        partition: &[u8],
    ) -> impl Future<Output = Result<Self::Open>> + Send;

    /// The task succeeded: its finished files stay.
    fn keep(self);
}

/// An open file of one key.
pub(crate) trait OpenFile: Send {
    /// A finished file.
    type File: Send;

    /// Adds rows. The implementation starts another file at the target size.
    fn write(&mut self, rows: &RecordBatch) -> impl Future<Output = Result<()>> + Send;

    /// The bytes it buffers in memory.
    fn held(&self) -> usize;

    /// The part of [`Self::held`] that [`Self::flush`] does not free.
    fn fixed(&self) -> usize {
        0
    }

    /// Ends the row group and hands its bytes to the store.
    fn flush(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// Finishes the file, or the files when it reached the target size.
    fn finish(self) -> impl Future<Output = Result<Vec<Self::File>>> + Send;
}

/// Where held-back rows are spilled. A run is deleted when it and its readers are dropped.
pub(crate) trait Runs: Send + Sync {
    /// A run being written.
    type Writer: Send;
    /// A written run.
    type Run: Send;
    /// Reads a run from its start.
    type Reader: Send;

    fn create(&self, schema: SchemaRef) -> impl Future<Output = Result<Self::Writer>> + Send;
    fn put(
        &self,
        to: &mut Self::Writer,
        rows: &RecordBatch,
    ) -> impl Future<Output = Result<()>> + Send;
    fn close(&self, writer: Self::Writer) -> impl Future<Output = Result<Self::Run>> + Send;
    fn read(&self, run: Self::Run) -> impl Future<Output = Result<Self::Reader>> + Send;
    /// The next batch, in the order of the writes and with the same boundaries.
    fn next(
        &self,
        from: &mut Self::Reader,
    ) -> impl Future<Output = Result<Option<RecordBatch>>> + Send;
    /// Gives back the memory charged for the batch read last: the caller has dropped it.
    fn release(&self, from: &mut Self::Reader);
}

/// What the task wrote for one section.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Written<F> {
    pub(crate) section: u32,
    pub(crate) rows: u64,
    pub(crate) files: Vec<F>,
}

/// A run and its keys in order, each with the number of its batches.
struct Spilled<R> {
    run: R,
    keys: VecDeque<(Vec<u8>, usize)>,
}

/// Rows in memory by partition key, oldest batch first.
type Rows = BTreeMap<Vec<u8>, VecDeque<RecordBatch>>;

/// The held-back rows of one section.
struct Held<R> {
    schema: SchemaRef,
    rows: Rows,
    bytes: usize,
    runs: Vec<Spilled<R>>,
}

/// Writes the rows of one task and epoch.
pub(crate) struct TaskWriter<K: KeyFiles, R: Runs> {
    files: K,
    runs: R,
    max_open: usize,
    mem: Reservation,
    open: BTreeMap<(u32, Vec<u8>), K::Open>,
    held: BTreeMap<u32, Held<R::Run>>,
    /// The rows written per section.
    counts: BTreeMap<u32, u64>,
    /// Memory was refused: no further file is opened before the epoch's end.
    tight: bool,
    /// A call failed or was dropped midway, so rows may be missing.
    broken: bool,
}

impl<K: KeyFiles, R: Runs> TaskWriter<K, R> {
    /// A writer with at most `max_open` files open, and at least one.
    pub(crate) fn new(files: K, runs: R, max_open: usize, mem: Reservation) -> Self {
        Self {
            files,
            runs,
            max_open: max_open.max(1),
            mem,
            open: BTreeMap::new(),
            held: BTreeMap::new(),
            counts: BTreeMap::new(),
            tight: false,
            broken: false,
        }
    }

    /// The task's files, to register sections and split batches.
    pub(crate) fn files(&mut self) -> &mut K {
        &mut self.files
    }

    /// Adds rows that all belong to `partition` of `section`. All batches of a section have the
    /// same schema. After an error the writer can only be dropped.
    pub(crate) async fn write(
        &mut self,
        section: u32,
        partition: &[u8],
        rows: RecordBatch,
    ) -> Result<()> {
        if rows.num_rows() == 0 {
            return Ok(());
        }
        self.start()?;
        *self.counts.entry(section).or_default() += rows.num_rows() as u64;
        let key = (section, partition.to_vec());
        if let Some(file) = self.open.get_mut(&key) {
            file.write(&rows).await?;
        } else if self.tight || self.open.len() >= self.max_open {
            // Neither condition ends before the epoch does, so a held-back key never gets a file
            // here, and all its rows reach the same one.
            self.hold(key, rows)?;
        } else {
            let mut file = self.files.open(section, partition).await?;
            file.write(&rows).await?;
            self.open.insert(key, file);
        }
        self.account(0).await?;
        self.broken = false;
        Ok(())
    }

    /// Frees about `bytes` for a request of the memory arbitrator, and returns what it freed.
    pub(crate) async fn shed(&mut self, bytes: usize) -> Result<usize> {
        self.start()?;
        let before = self.mem.size();
        while before.saturating_sub(self.used()) < bytes && self.relieve().await? {}
        self.release(0);
        self.broken = false;
        Ok(before.saturating_sub(self.mem.size()))
    }

    /// Returns to the arbitrator what the writer no longer holds; `extra` is held outside `used`.
    fn release(&mut self, extra: usize) {
        self.mem
            .shrink(self.mem.size().saturating_sub(self.used() + extra));
    }

    /// The bytes that [`shed`](Self::shed) could free.
    pub(crate) fn used(&self) -> usize {
        self.held_bytes() + self.open.values().map(OpenFile::held).sum::<usize>()
    }

    /// Finishes all files and returns them by section. A section without rows is not in it. When
    /// it fails or is dropped, no file stays.
    pub(crate) async fn finish(mut self) -> Result<Vec<Written<K::File>>> {
        self.start()?;
        let mut written: BTreeMap<u32, Written<K::File>> = std::mem::take(&mut self.counts)
            .into_iter()
            .map(|(section, rows)| {
                let files = Vec::new();
                (
                    section,
                    Written {
                        section,
                        rows,
                        files,
                    },
                )
            })
            .collect();
        let mut add = |section: u32, files: Vec<K::File>| {
            if let Some(w) = written.get_mut(&section) {
                w.files.extend(files);
            }
        };

        // `buffered` keeps the order of the keys, so a repeated task lists its files alike.
        let open = std::mem::take(&mut self.open);
        let finished: Vec<_> = futures::stream::iter(open)
            .map(|((section, _), file)| async move {
                Ok::<_, KrishivError>((section, file.finish().await?))
            })
            .buffered(PARALLEL_FINISH)
            .try_collect()
            .await?;
        for (section, files) in finished {
            add(section, files);
        }
        self.release(0);

        while let Some((section, held)) = self.held.pop_first() {
            let mut merge = Merge::new(&self.runs, held).await?;
            while let Some(partition) = merge.key() {
                let key = (section, partition);
                let file = self.files.open(section, &key.1).await?;
                self.open.insert(key.clone(), file);
                while let Some(rows) = merge.next(&self.runs, &key.1).await? {
                    if let Some(file) = self.open.get_mut(&key) {
                        file.write(&rows).await?;
                    }
                    self.account(merge.bytes).await?;
                }
                if let Some(file) = self.open.remove(&key) {
                    add(section, file.finish().await?);
                    self.release(merge.bytes);
                }
            }
        }
        self.files.keep();
        Ok(written.into_values().collect())
    }

    /// Refuses to go on after a failure: a result without the lost rows would be committed.
    fn start(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.broken, true) {
            return Err(internal(
                "a write of this task failed or was cancelled before",
            ));
        }
        Ok(())
    }

    fn held_bytes(&self) -> usize {
        self.held.values().map(|h| h.bytes).sum()
    }

    fn hold(&mut self, (section, partition): (u32, Vec<u8>), rows: RecordBatch) -> Result<()> {
        let held = self.held.entry(section).or_insert_with(|| Held {
            schema: rows.schema(),
            rows: BTreeMap::new(),
            bytes: 0,
            runs: Vec::new(),
        });
        let pieces = held.rows.entry(partition).or_default();
        held.bytes += rows.get_array_memory_size();
        pieces.push_back(rows);
        // Joins the newest pieces while the older one is less than twice as large, so each row is
        // copied a logarithmic number of times and a key has few pieces.
        while let [.., a, b] = &*pieces.make_contiguous()
            && a.num_rows() < 2 * b.num_rows()
            && a.num_rows() + b.num_rows() <= JOINED_ROWS
        {
            let joined = concat_batches(&held.schema, [a, b])
                .map_err(|e| internal(&format!("joining held-back rows: {e}")))?;
            let freed = a.get_array_memory_size() + b.get_array_memory_size();
            held.bytes = held.bytes.saturating_sub(freed) + joined.get_array_memory_size();
            pieces.truncate(pieces.len() - 2);
            pieces.push_back(joined);
        }
        Ok(())
    }

    /// Charges what is buffered, and `extra` bytes that the caller holds.
    async fn account(&mut self, extra: usize) -> Result<()> {
        loop {
            let used = self.used() + extra;
            let charged = self.mem.size();
            if used <= charged {
                self.mem.shrink(charged - used);
                return Ok(());
            }
            if self.mem.try_grow(used - charged).is_ok() {
                return Ok(());
            }
            self.tight = true;
            if !self.relieve().await? {
                // Nothing here can be freed: the arbitrator asks the other consumers.
                self.mem.grow(used - charged).await?;
                return Ok(());
            }
        }
    }

    /// Frees one buffer, the largest that can be freed. `false`: there is none.
    async fn relieve(&mut self) -> Result<bool> {
        let held = self.held_bytes();
        let mut open: Vec<_> = self
            .open
            .values_mut()
            .map(|file| (file.held().saturating_sub(file.fixed()), file))
            .filter(|(bytes, _)| *bytes > held)
            .collect();
        open.sort_by_key(|(bytes, _)| std::cmp::Reverse(*bytes));
        for (before, file) in open {
            file.flush().await?;
            if file.held().saturating_sub(file.fixed()) < before {
                return Ok(true);
            }
        }
        if held > 0 {
            self.spill(held).await?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Spills the sections with the most rows in memory until half of `held` bytes are free, so
    /// that many small sections do not each get a small run every time.
    async fn spill(&mut self, held: usize) -> Result<()> {
        let mut freed = 0;
        while freed < held.div_ceil(2) {
            let Some((&id, section)) = self.held.iter_mut().max_by_key(|(_, h)| h.bytes) else {
                break;
            };
            if section.bytes == 0 {
                break;
            }
            freed += section.bytes;
            let mut writer = self.runs.create(Arc::clone(&section.schema)).await?;
            let mut keys = VecDeque::with_capacity(section.rows.len());
            for (key, pieces) in std::mem::take(&mut section.rows) {
                for rows in &pieces {
                    self.runs.put(&mut writer, rows).await?;
                }
                keys.push_back((key, pieces.len()));
            }
            section.bytes = 0;
            let run = self.runs.close(writer).await?;
            section.runs.push(Spilled { run, keys });
            // The merge below holds readers of its own; the spilled rows are gone by now.
            self.release(0);
            if let Some(section) = self.held.get_mut(&id).filter(|s| s.runs.len() >= MAX_RUNS) {
                let runs = std::mem::take(&mut section.runs);
                let merged = merge_runs(&self.runs, Arc::clone(&section.schema), runs).await?;
                section.runs.push(merged);
            }
        }
        Ok(())
    }
}

/// Merges `runs` into one with the same rows per key, in the same order.
async fn merge_runs<R: Runs>(
    store: &R,
    schema: SchemaRef,
    runs: Vec<Spilled<R::Run>>,
) -> Result<Spilled<R::Run>> {
    let mut writer = store.create(Arc::clone(&schema)).await?;
    let mut keys = VecDeque::new();
    let held = Held {
        schema,
        rows: BTreeMap::new(),
        bytes: 0,
        runs,
    };
    let mut merge = Merge::new(store, held).await?;
    while let Some(key) = merge.key() {
        let mut batches = 0;
        while let Some(rows) = merge.next(store, &key).await? {
            store.put(&mut writer, &rows).await?;
            batches += 1;
        }
        keys.push_back((key, batches));
    }
    let run = store.close(writer).await?;
    Ok(Spilled { run, keys })
}

/// Reads one section's held-back rows key by key: its runs, oldest first, then memory.
struct Merge<R: Runs> {
    runs: Vec<Spilled<R::Reader>>,
    rows: Rows,
    /// The bytes of `rows`.
    bytes: usize,
}

impl<R: Runs> Merge<R> {
    async fn new(store: &R, held: Held<R::Run>) -> Result<Self> {
        let mut runs = Vec::with_capacity(held.runs.len());
        for Spilled { run, keys } in held.runs {
            let run = store.read(run).await?;
            runs.push(Spilled { run, keys });
        }
        Ok(Self {
            runs,
            rows: held.rows,
            bytes: held.bytes,
        })
    }

    /// The smallest key with rows left.
    fn key(&self) -> Option<Vec<u8>> {
        let spilled = self.runs.iter().filter_map(|r| r.keys.front());
        let keys = spilled.map(|(key, _)| key).chain(self.rows.keys().next());
        keys.min().cloned()
    }

    /// The next rows of `key`, which must be the result of [`key`](Self::key). The caller has
    /// dropped the rows of the call before: a run that has no rows for the next keys would keep
    /// them charged until its turn comes, and many runs would add up to more than the pool has.
    async fn next(&mut self, store: &R, key: &[u8]) -> Result<Option<RecordBatch>> {
        for Spilled { run, .. } in &mut self.runs {
            store.release(run);
        }
        let next = |r: &Spilled<R::Reader>| r.keys.front().is_some_and(|(k, _)| k == key);
        if let Some(at) = self.runs.iter().position(next)
            && let Some(Spilled { run, keys }) = self.runs.get_mut(at)
        {
            if let Some((_, left)) = keys.front_mut() {
                *left -= 1;
                if *left == 0 {
                    keys.pop_front();
                }
            }
            let done = keys.is_empty();
            let rows = store.next(run).await?;
            // A run read to its end drops its reader, and with it what the reader holds.
            if done {
                self.runs.remove(at);
            }
            return rows
                .map(Some)
                .ok_or_else(|| internal("a spilled run ended before its last key"));
        }
        let Some(pieces) = self.rows.get_mut(key) else {
            return Ok(None);
        };
        let rows = pieces.pop_front();
        if pieces.is_empty() {
            self.rows.remove(key);
        }
        if let Some(rows) = &rows {
            self.bytes = self.bytes.saturating_sub(rows.get_array_memory_size());
        }
        Ok(rows)
    }
}

fn internal(message: &str) -> KrishivError {
    KrishivError::from(InternalError {
        message: format!("Dynamic Iceberg sink: {message}"),
    })
}

#[cfg(test)]
mod tests;
