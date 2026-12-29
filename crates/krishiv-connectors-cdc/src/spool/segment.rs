// SPDX-License-Identifier: Apache-2.0
//! The spool: the changes of a stretch of the log as files, one or more per table.
//!
//! The slot is read once, by one reader. It writes what it reads as numbered segments, and the queries read the
//! files, on any worker and as often as they need: a task that fails reads the same file again. The files are a
//! cache. The slot still has everything after the confirmed position, so files are thrown away when the reader
//! starts again, and never recovered.
//!
//! A segment covers the log from the end of the one before it to a boundary, and holds whole transactions only.
//! Inside it, each table with changes has one [`Part`], or more when its columns changed: a file has one schema.
//! The writer holds one batch of rows per table, never a transaction, so the size of a transaction is limited by
//! the store and not by memory.
//!
//! A file is an Arrow IPC file of [`SpoolSchema::spooled`] rows. The end of a transaction is known only after its
//! rows are written, so the footer lists how many rows each transaction has and where it ends, and [`PartReader`]
//! puts the two together.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::Block;
use arrow_ipc::convert::try_fb_to_schema;
use arrow_ipc::reader::{FileDecoder, read_footer_length};
use arrow_ipc::writer::FileWriter;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::stream::{self, Stream, StreamExt, TryStreamExt};
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;

use super::Lsn;
use super::rows::{ColumnMapping, RowError, SpoolRows, SpoolSchema, complete};

/// The version of the files, in their footer.
pub(crate) const VERSION_KEY: &str = "krishiv.segment";
const VERSION: &str = "1";
/// The transactions of a file, in its footer: `<rows>@<end>` for each, with a space between them.
const TRANSACTIONS_KEY: &str = "krishiv.transactions";
/// A file up to this size is one request; a larger one is uploaded in parts of it. The least S3 allows.
const UPLOAD_PART: usize = 5 * 1024 * 1024;
/// How much of a file's end is read first, in the hope that the footer is in it.
const TAIL: u64 = 64 * 1024;
/// The footer's length and the magic bytes after it.
const TRAILER: usize = 10;
/// Files closed or deleted at the same time.
const AT_ONCE: usize = 8;

/// Why a segment cannot be written or read.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum SegmentError {
    /// A change cannot be a row. Only this table stops; see [`Segment::stopped`].
    #[error("the changes of a table cannot be read")]
    Row {
        /// The table, by the caller's number.
        table: u32,
        /// What is wrong with the change.
        source: RowError,
    },
    /// The table's columns changed in a transaction that had already changed its rows. Only this table stops.
    #[error("the columns of a table changed in a transaction that had already changed its rows")]
    SchemaChange {
        /// The table, by the caller's number.
        table: u32,
    },
    /// The store refused a file.
    #[error("the segment file `{path}` cannot be written or read")]
    Store {
        /// The file.
        path: String,
        /// The store's error.
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// The rows cannot be written to a file, or read from it.
    #[error("the rows of the segment file `{path}` cannot be written or read")]
    Rows {
        /// The file.
        path: String,
        /// What is wrong with them.
        source: RowError,
    },
    /// The file is not what the writer left.
    #[error("the segment file `{path}` is damaged: {what}")]
    Damaged {
        /// The file.
        path: String,
        /// What is wrong with it.
        what: &'static str,
    },
    /// An earlier write failed or was dropped half-way, so the segment cannot be finished.
    #[error("the segment is incomplete after an earlier error")]
    Failed,
    /// The caller gave a position that does not end the transactions in hand.
    #[error("a segment cannot end or commit at {position}: {what}")]
    Position {
        /// The position.
        position: Lsn,
        /// Why not.
        what: &'static str,
    },
}

impl SegmentError {
    /// The table that stopped, when the error is about one table and the segment goes on without it.
    #[must_use]
    pub fn stopped_table(&self) -> Option<u32> {
        match self {
            Self::Row { table, .. } | Self::SchemaChange { table } => Some(*table),
            _ => None,
        }
    }

    fn store(path: &Path, source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Store {
            path: path.to_string(),
            source: source.into(),
        }
    }

    fn rows(path: &Path, source: impl Into<RowError>) -> Self {
        Self::Rows {
            path: path.to_string(),
            source: source.into(),
        }
    }
}

/// Where the segments of one run of the reader are.
#[derive(Debug, Clone)]
pub struct Spool {
    store: Arc<dyn ObjectStore>,
    root: Path,
}

impl Spool {
    /// `root` must be new for every run of the reader: a task of an earlier run may still read its files, and
    /// one of its uploads may still arrive.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, root: Path) -> Self {
        Self { store, root }
    }

    /// The store, for the readers of its files.
    #[must_use]
    pub fn store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.store)
    }

    /// Deletes files; one that is gone already is fine.
    ///
    /// # Errors
    /// The store refused one. The others may or may not be deleted; it can be called again with all of them.
    pub async fn remove(
        &self,
        files: impl IntoIterator<Item = &PartFile>,
    ) -> Result<(), SegmentError> {
        let paths = files
            .into_iter()
            .map(PartFile::location)
            .collect::<Vec<_>>();
        self.delete(stream::iter(paths)).await
    }

    /// Deletes every file of the spool, also those of segments that were never finished.
    ///
    /// # Errors
    /// The store cannot list the files or refused to delete one.
    pub async fn clear(&self) -> Result<(), SegmentError> {
        let files = self.store.list(Some(&self.root));
        self.delete(files.map(|file| match file {
            Ok(file) => Ok(file.location),
            Err(e) => Err(SegmentError::store(&self.root, e)),
        }))
        .await
    }

    async fn delete(
        &self,
        paths: impl Stream<Item = Result<Path, SegmentError>>,
    ) -> Result<(), SegmentError> {
        paths
            .map(|path| async move {
                let path = path?;
                match self.store.delete(&path).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                    Err(e) => Err(SegmentError::store(&path, e)),
                }
            })
            .buffer_unordered(AT_ONCE)
            .try_collect()
            .await
    }
}

/// One file, as a unit of work names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartFile {
    /// Its path in the store.
    pub path: String,
    /// Its size in bytes.
    pub size: u64,
    /// Its rows.
    pub rows: u64,
    /// It has the table's changes after this position,
    pub from: Lsn,
    /// up to this one.
    pub to: Lsn,
}

impl PartFile {
    fn location(&self) -> Result<Path, SegmentError> {
        Path::parse(&self.path).map_err(|_| self.damaged("its path is not valid"))
    }

    fn damaged(&self, what: &'static str) -> SegmentError {
        SegmentError::Damaged {
            path: self.path.clone(),
            what,
        }
    }
}

/// The changes of one table in a segment, with one schema.
#[derive(Debug, Clone)]
pub struct Part<S> {
    /// The table, by the caller's number.
    pub table: u32,
    /// The table's columns.
    pub schema: Arc<S>,
    /// The file.
    pub file: PartFile,
}

/// A finished stretch of the log.
#[derive(Debug, Clone)]
pub struct Segment<S> {
    /// Its number.
    pub number: u64,
    /// It covers the log after this position,
    pub from: Lsn,
    /// up to this one, a boundary.
    pub end: Lsn,
    /// The files, by table and then by position. A table without changes has none.
    pub parts: Vec<Part<S>>,
    /// The tables that stopped, and the position up to which the segment has their changes. For the others that
    /// is `end`.
    pub stopped: BTreeMap<u32, Lsn>,
}

impl<S> Segment<S> {
    /// The size of its files.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.parts.iter().map(|p| p.file.size).sum()
    }
}

/// Writes one segment.
///
/// Give it each change with [`Self::push`] and each commit with [`Self::commit`], then [`Self::finish`] it at a
/// boundary. When a call that writes fails or is dropped half-way, all later ones fail: throw the segment away
/// with [`Self::abort`] and read it again from the slot.
#[derive(Debug)]
pub struct SegmentWriter<R: SpoolRows> {
    spool: Spool,
    number: u64,
    from: Lsn,
    batch_bytes: usize,
    /// The end of the last whole transaction.
    boundary: Lsn,
    open: BTreeMap<u32, OpenPart<R>>,
    closed: Vec<Part<R::Schema>>,
    stopped: BTreeMap<u32, Lsn>,
    /// The tables with rows of the transaction that has not ended.
    touched: Vec<u32>,
    files: u32,
    /// The size of the rows in hand, over all tables.
    row_bytes: usize,
    failed: bool,
}

impl<R: SpoolRows> SegmentWriter<R> {
    /// Starts a segment after the position `from`. Rows are written out when those in hand, over all tables,
    /// reach `batch_bytes`.
    #[must_use]
    pub fn new(spool: Spool, number: u64, from: Lsn, batch_bytes: usize) -> Self {
        Self {
            spool,
            number,
            from,
            batch_bytes,
            boundary: from,
            open: BTreeMap::new(),
            closed: Vec::new(),
            stopped: BTreeMap::new(),
            touched: Vec::new(),
            files: 0,
            row_bytes: 0,
            failed: false,
        }
    }

    /// Adds a change of a table, which has these columns now. The changes of a table that has stopped are skipped.
    ///
    /// # Errors
    /// When [`SegmentError::stopped_table`] names a table, that table has stopped and the segment goes on.
    /// Otherwise the segment has failed.
    pub async fn push(
        &mut self,
        table: u32,
        schema: &Arc<R::Schema>,
        change: R::Change<'_>,
        lsn: Lsn,
        commit_time: i64,
    ) -> Result<(), SegmentError> {
        self.check()?;
        if self.stopped.contains_key(&table) {
            return Ok(());
        }
        if let Some(part) = self.open.get(&table)
            && !Arc::ptr_eq(&part.schema, schema)
            && part.schema != *schema
        {
            if part.pending > 0 {
                self.discard(table).await;
                return Err(SegmentError::SchemaChange { table });
            }
            self.close(table).await?;
        }
        if !self.open.contains_key(&table) {
            let part = self.start(table, schema)?;
            self.open.insert(table, part);
        }
        let Some(part) = self.open.get_mut(&table) else {
            return Err(SegmentError::Failed);
        };
        let rows = part.rows.len();
        if let Err(source) = part.rows.push(change, lsn, commit_time) {
            self.discard(table).await;
            return Err(SegmentError::Row { table, source });
        }
        if part.pending == 0 {
            self.touched.push(table);
        }
        part.pending += part.rows.len() - rows;
        self.row_bytes += part.rows.bytes() - part.counted;
        part.counted = part.rows.bytes();
        while self.row_bytes >= self.batch_bytes && self.write_largest().await? {}
        Ok(())
    }

    /// Ends the open transaction, whose changes have all been pushed, at `end`.
    ///
    /// # Errors
    /// The position is not after the last one, or the segment failed before.
    pub fn commit(&mut self, end: Lsn) -> Result<(), SegmentError> {
        self.check()?;
        if end <= self.boundary {
            return Err(SegmentError::Position {
                position: end,
                what: "it is not after the transaction before it",
            });
        }
        for table in self.touched.drain(..) {
            // A table that stopped is not there any more.
            if let Some(part) = self.open.get_mut(&table) {
                part.ends.push((part.pending, end));
                part.pending = 0;
            }
        }
        self.boundary = end;
        Ok(())
    }

    /// Stops a table: its later changes are skipped. The segment keeps its changes up to the last commit, unless
    /// the open transaction has changed it; then they go too, back to its last closed file.
    ///
    /// # Errors
    /// The table's file cannot be written; the segment has failed.
    pub async fn stop(&mut self, table: u32) -> Result<(), SegmentError> {
        self.check()?;
        if self.stopped.contains_key(&table) {
            return Ok(());
        }
        if self.open.get(&table).is_some_and(|part| part.pending > 0) {
            self.discard(table).await;
        } else {
            self.close(table).await?;
            self.stopped.insert(table, self.boundary);
        }
        Ok(())
    }

    /// Ends the segment at `end`: the last commit, or a later position that the server says has no changes
    /// before it.
    ///
    /// # Errors
    /// A transaction is open, the position is before the last commit, or a file cannot be written. The files that
    /// were written stay until [`Spool::clear`].
    pub async fn finish(self, end: Lsn) -> Result<Segment<R::Schema>, SegmentError> {
        self.check()?;
        let what = if end < self.boundary {
            Some("it is before the last commit")
        } else {
            (!self.touched.is_empty()).then_some("a transaction is open")
        };
        if let Some(what) = what {
            return Err(SegmentError::Position {
                position: end,
                what,
            });
        }
        let last: Vec<_> = stream::iter(self.open)
            .map(|(table, part)| part.close(table, end))
            .buffer_unordered(AT_ONCE)
            .try_collect()
            .await?;
        let mut parts = self.closed;
        parts.extend(last);
        parts.sort_unstable_by_key(|p| (p.table, p.file.from));
        Ok(Segment {
            number: self.number,
            from: self.from,
            end,
            parts,
            stopped: self.stopped,
        })
    }

    /// Throws the segment away: stops its uploads and deletes its files.
    ///
    /// # Errors
    /// A file cannot be deleted.
    pub async fn abort(mut self) -> Result<(), SegmentError> {
        for part in self.open.values_mut() {
            part.file.abort().await;
        }
        self.spool.remove(self.closed.iter().map(|p| &p.file)).await
    }

    /// The end of the last whole transaction.
    #[must_use]
    pub fn boundary(&self) -> Lsn {
        self.boundary
    }

    /// About how much memory the segment takes: rows, transaction ends and what the uploads hold.
    #[must_use]
    pub fn held(&self) -> usize {
        let files: usize = self
            .open
            .values()
            .map(|p| p.file.held() + p.ends.capacity() * size_of::<(usize, Lsn)>())
            .sum();
        self.row_bytes + files
    }

    /// The bytes written to files so far, for the spool's limit.
    #[must_use]
    pub fn written(&self) -> u64 {
        let open: u64 = self.open.values().map(|p| p.file.size).sum();
        open + self.closed.iter().map(|p| p.file.size).sum::<u64>()
    }

    fn check(&self) -> Result<(), SegmentError> {
        if self.failed {
            return Err(SegmentError::Failed);
        }
        Ok(())
    }

    fn start(&mut self, table: u32, schema: &Arc<R::Schema>) -> Result<OpenPart<R>, SegmentError> {
        let name = format!("{:020}-{table}-{}.arrow", self.number, self.files);
        self.files += 1;
        let path = self.spool.root.clone().join(name);
        let from = self.closed_to(table).unwrap_or(self.from);
        Ok(OpenPart {
            schema: Arc::clone(schema),
            from,
            rows: R::new(schema),
            counted: 0,
            pending: 0,
            ends: Vec::new(),
            file: FileUpload::new(Arc::clone(&self.spool.store), path, schema.spooled())?,
        })
    }

    /// Where the table's last closed file ends.
    fn closed_to(&self, table: u32) -> Option<Lsn> {
        self.closed
            .iter()
            .rfind(|p| p.table == table)
            .map(|p| p.file.to)
    }

    /// Closes a table's file at the last commit; a file without rows cannot be open there.
    async fn close(&mut self, table: u32) -> Result<(), SegmentError> {
        let Some(part) = self.open.remove(&table) else {
            return Ok(());
        };
        self.row_bytes -= part.counted;
        self.failed = true;
        let part = part.close(table, self.boundary).await?;
        self.failed = false;
        self.closed.push(part);
        Ok(())
    }

    /// Stops a table whose file cannot be used: only its closed files count.
    async fn discard(&mut self, table: u32) {
        let Some(mut part) = self.open.remove(&table) else {
            return;
        };
        self.row_bytes -= part.counted;
        let to = if part.ends.is_empty() {
            self.boundary
        } else {
            part.from
        };
        self.stopped.insert(table, to);
        part.file.abort().await;
    }

    /// Writes out the rows of the table that has the most; false when there are none.
    async fn write_largest(&mut self) -> Result<bool, SegmentError> {
        let Some(part) = self
            .open
            .values_mut()
            .filter(|p| p.counted > 0)
            .max_by_key(|p| p.counted)
        else {
            return Ok(false);
        };
        self.row_bytes -= std::mem::take(&mut part.counted);
        self.failed = true;
        part.write_rows().await?;
        self.failed = false;
        Ok(true)
    }
}

/// A table's file that still grows.
#[derive(Debug)]
struct OpenPart<R: SpoolRows> {
    schema: Arc<R::Schema>,
    from: Lsn,
    /// The rows that are not in the file yet.
    rows: R,
    /// Their size as it is in the writer's sum. A change that fails half-way is not in it.
    counted: usize,
    /// How many rows the open transaction has, in the file or not.
    pending: usize,
    /// The rows of each ended transaction, and where it ends.
    ends: Vec<(usize, Lsn)>,
    file: FileUpload,
}

impl<R: SpoolRows> OpenPart<R> {
    async fn write_rows(&mut self) -> Result<(), SegmentError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let batch = self
            .rows
            .finish()
            .map_err(|e| SegmentError::rows(&self.file.path, e))?;
        self.file.write(&batch).await
    }

    /// The file reaches to its last transaction and not to `boundary`, where the log is by now. A query that stopped
    /// after that transaction goes on with other columns, so it must not be given this file again.
    async fn close(mut self, table: u32, boundary: Lsn) -> Result<Part<R::Schema>, SegmentError> {
        let to = self.ends.last().map_or(boundary, |(_, end)| *end);
        self.write_rows().await?;
        let path = self.file.path.to_string();
        let size = self.file.finish(&self.ends).await?;
        Ok(Part {
            table,
            schema: self.schema,
            file: PartFile {
                path,
                size,
                rows: self.ends.iter().map(|(rows, _)| *rows as u64).sum(),
                from: self.from,
                to,
            },
        })
    }
}

/// The size of a block in an Arrow IPC file's footer.
const FOOTER_BLOCK: usize = 24;

/// One Arrow IPC file on its way to the store.
struct FileUpload {
    path: Path,
    /// Encodes into memory; the bytes are taken out after each batch.
    ipc: FileWriter<Vec<u8>>,
    upload: BufWriter,
    size: u64,
    /// The largest piece given to `upload`.
    largest: usize,
    /// How many batches were written.
    blocks: usize,
}

impl std::fmt::Debug for FileUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileUpload")
            .field("path", &self.path)
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

impl FileUpload {
    fn new(
        store: Arc<dyn ObjectStore>,
        path: Path,
        schema: &SchemaRef,
    ) -> Result<Self, SegmentError> {
        let ipc =
            FileWriter::try_new(Vec::new(), schema).map_err(|e| SegmentError::rows(&path, e))?;
        let upload =
            BufWriter::with_capacity(store, path.clone(), UPLOAD_PART).with_max_concurrency(1);
        Ok(Self {
            path,
            ipc,
            upload,
            size: 0,
            largest: 0,
            blocks: 0,
        })
    }

    async fn write(&mut self, batch: &RecordBatch) -> Result<(), SegmentError> {
        self.ipc
            .write(batch)
            .map_err(|e| SegmentError::rows(&self.path, e))?;
        self.blocks += 1;
        self.send().await
    }

    async fn send(&mut self) -> Result<(), SegmentError> {
        let bytes = Bytes::from(std::mem::take(self.ipc.get_mut()));
        self.size += bytes.len() as u64;
        self.largest = self.largest.max(bytes.len());
        self.upload
            .put(bytes)
            .await
            .map_err(|e| SegmentError::store(&self.path, e))
    }

    async fn finish(mut self, ends: &[(usize, Lsn)]) -> Result<u64, SegmentError> {
        let mut list = String::new();
        for (rows, end) in ends {
            let space = if list.is_empty() { "" } else { " " };
            // Writing to a string does not fail.
            let _ = write!(list, "{space}{rows}@{end}");
        }
        self.ipc.write_metadata(VERSION_KEY, VERSION);
        self.ipc.write_metadata(TRANSACTIONS_KEY, list);
        self.ipc
            .finish()
            .map_err(|e| SegmentError::rows(&self.path, e))?;
        self.send().await?;
        self.upload
            .shutdown()
            .await
            .map_err(|e| SegmentError::store(&self.path, e))?;
        Ok(self.size)
    }

    /// Stops the upload. What a store keeps of an upload that cannot be stopped is for its own clean-up rule: the
    /// error would hide the one that led here.
    async fn abort(&mut self) {
        drop(self.upload.abort().await);
    }

    /// At most one part waits, one is on its way, and the last piece can be over the size of a part.
    /// The writer also keeps a block of each batch for the footer.
    fn held(&self) -> usize {
        usize::try_from(self.size)
            .unwrap_or(usize::MAX)
            .min(2 * UPLOAD_PART + self.largest)
            + self.blocks * FOOTER_BLOCK
    }
}

/// Reads one file of a segment as the source's rows.
#[derive(Debug)]
pub struct PartReader {
    store: Arc<dyn ObjectStore>,
    file: PartFile,
    path: Path,
    rows: SchemaRef,
    mapping: ColumnMapping,
    opened: Option<Opened>,
    /// Only the transactions that end in `(from, to]` are read.
    from: Lsn,
    to: Lsn,
}

/// What the footer says, and how far the reader is.
#[derive(Debug)]
struct Opened {
    decoder: FileDecoder,
    blocks: Vec<Block>,
    next_block: usize,
    /// The transactions that are not read yet, the next one last.
    ends: Vec<(usize, Lsn)>,
}

impl PartReader {
    /// `rows` is the schema of the source's rows, [`SpoolSchema::rows`].
    ///
    /// # Errors
    /// The path is not valid.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        file: PartFile,
        rows: SchemaRef,
    ) -> Result<Self, SegmentError> {
        let path = file.location()?;
        Ok(Self {
            store,
            from: file.from,
            to: file.to,
            file,
            path,
            rows,
            mapping: ColumnMapping::default(),
            opened: None,
        })
    }

    /// Reads columns that the file has under another name, or not at all.
    #[must_use]
    pub fn mapped(mut self, mapping: ColumnMapping) -> Self {
        self.mapping = mapping;
        self
    }

    /// Reads only the transactions that end after `from` and not after `to`.
    #[must_use]
    pub fn between(mut self, from: Lsn, to: Lsn) -> Self {
        self.from = self.from.max(from);
        self.to = self.to.min(to);
        self
    }

    /// The next batch, or none at the end. A call that is dropped half-way loses nothing: the next one reads the
    /// same batch.
    ///
    /// # Errors
    /// The file cannot be read, is damaged, or has other columns than the source.
    pub async fn next(&mut self) -> Result<Option<RecordBatch>, SegmentError> {
        loop {
            match self.next_block().await? {
                Some(batch) if batch.num_rows() == 0 => {}
                other => return Ok(other),
            }
        }
    }

    /// The rows of the next block that are asked for, which can be none of them.
    async fn next_block(&mut self) -> Result<Option<RecordBatch>, SegmentError> {
        if self.opened.is_none() {
            self.opened = Some(self.read_footer().await?);
        }
        let Some(opened) = &mut self.opened else {
            return Ok(None);
        };
        // The transactions are in the order of their ends.
        if opened.ends.last().is_some_and(|(_, end)| *end > self.to) {
            return Ok(None);
        }
        let Some(block) = opened.blocks.get(opened.next_block) else {
            if opened.ends.is_empty() {
                return Ok(None);
            }
            return Err(self.file.damaged("it has fewer rows than its footer says"));
        };
        let (range, header) = block_range(block, self.file.size)
            .ok_or_else(|| self.file.damaged("a batch is outside the file"))?;
        let wanted = range.end - range.start;
        let bytes = self
            .store
            .get_range(&self.path, range)
            .await
            .map_err(|e| SegmentError::store(&self.path, e))?;
        // The decoder cuts the header off without a check.
        if bytes.len() as u64 != wanted || bytes.len() < header {
            return Err(self.file.damaged("the store returned a part of a batch"));
        }
        let spooled = opened
            .decoder
            .read_record_batch(block, &Buffer::from(bytes))
            .map_err(|e| SegmentError::rows(&self.path, e))?
            .ok_or_else(|| self.file.damaged("a batch is empty"))?;

        let mut runs = Vec::new();
        let mut left = spooled.num_rows();
        let mut ends = opened.ends.len();
        let mut rest = None;
        while left > 0 {
            let Some((rows, end)) = ends.checked_sub(1).and_then(|i| opened.ends.get(i)) else {
                return Err(self.file.damaged("it has more rows than its footer says"));
            };
            let run = left.min(*rows);
            runs.push((run, *end));
            left -= run;
            ends -= 1;
            rest = (run < *rows).then_some((rows - run, *end));
        }
        let count = |wanted: &dyn Fn(Lsn) -> bool| -> usize {
            let runs = runs.iter().filter(|(_, end)| wanted(*end));
            runs.map(|(rows, _)| rows).sum()
        };
        let skip = count(&|end| end <= self.from);
        let take = count(&|end| end > self.from && end <= self.to);
        let batch = complete(&self.rows, &self.mapping, &spooled, runs)
            .map_err(|e| SegmentError::rows(&self.path, e))?
            .slice(skip, take);
        opened.ends.truncate(ends);
        opened.ends.extend(rest);
        opened.next_block += 1;
        Ok(Some(batch))
    }

    async fn tail(&self, bytes: u64) -> Result<Bytes, SegmentError> {
        let size = self.file.size;
        self.store
            .get_range(&self.path, size.saturating_sub(bytes)..size)
            .await
            .map_err(|e| SegmentError::store(&self.path, e))
    }

    async fn read_footer(&self) -> Result<Opened, SegmentError> {
        let damaged = |what| self.file.damaged(what);
        let arrow = |e| SegmentError::rows(&self.path, e);

        let mut tail = self.tail(TAIL).await?;
        let trailer = tail
            .last_chunk::<TRAILER>()
            .ok_or_else(|| damaged("it is too short"))?;
        let needed = read_footer_length(*trailer)
            .map_err(arrow)?
            .checked_add(TRAILER)
            .ok_or_else(|| damaged("its footer is outside the file"))?;
        if needed > tail.len() {
            if needed as u64 > self.file.size {
                return Err(damaged("its footer is outside the file"));
            }
            tail = self.tail(needed as u64).await?;
        }
        let footer = tail
            .len()
            .checked_sub(needed)
            .and_then(|start| tail.get(start..tail.len() - TRAILER))
            .ok_or_else(|| damaged("the store returned a part of its footer"))?;
        let footer =
            arrow_ipc::root_as_footer(footer).map_err(|_| damaged("its footer cannot be read"))?;

        let mut version = None;
        let mut transactions = None;
        for pair in footer.custom_metadata().into_iter().flatten() {
            match pair.key() {
                Some(VERSION_KEY) => version = pair.value(),
                Some(TRANSACTIONS_KEY) => transactions = pair.value(),
                _ => {}
            }
        }
        if version != Some(VERSION) {
            return Err(damaged("it is not a segment file of this version"));
        }
        let mut ends = transactions
            .and_then(parse_ends)
            .ok_or_else(|| damaged("its list of transactions cannot be read"))?;
        // Each transaction is after the one before it and in the file's stretch of the log.
        let mut last = self.file.from;
        let mut rows = 0_u64;
        for (count, end) in &ends {
            if *end <= last || *end > self.file.to {
                return Err(damaged("a transaction is outside its stretch of the log"));
            }
            last = *end;
            rows = rows.saturating_add(*count as u64);
        }
        if rows != self.file.rows {
            return Err(damaged("it does not have the rows it should have"));
        }
        ends.reverse();

        if footer.dictionaries().is_some_and(|d| !d.is_empty()) {
            return Err(damaged("it has dictionaries"));
        }
        let schema = footer
            .schema()
            .ok_or_else(|| damaged("it has no schema"))
            .and_then(|s| try_fb_to_schema(s).map_err(arrow))?;
        Ok(Opened {
            decoder: FileDecoder::new(Arc::new(schema), footer.version()),
            blocks: footer
                .recordBatches()
                .map(|blocks| blocks.iter().copied().collect())
                .unwrap_or_default(),
            next_block: 0,
            ends,
        })
    }
}

/// Where a batch is in a file of this size, and how long its header is; none when the numbers make no sense.
fn block_range(block: &Block, size: u64) -> Option<(std::ops::Range<u64>, usize)> {
    let header = usize::try_from(block.metaDataLength()).ok()?;
    let start = u64::try_from(block.offset()).ok()?;
    let end = start
        .checked_add(header as u64)?
        .checked_add(u64::try_from(block.bodyLength()).ok()?)?;
    // A header starts with its marker and length, four bytes each.
    (header >= 8 && end <= size).then_some((start..end, header))
}

pub(crate) fn parse_ends(list: &str) -> Option<Vec<(usize, Lsn)>> {
    list.split_ascii_whitespace()
        .map(|one| {
            let (rows, end) = one.split_once('@')?;
            let rows = rows.parse().ok().filter(|rows| *rows > 0)?;
            Some((rows, end.parse().ok()?))
        })
        .collect()
}
