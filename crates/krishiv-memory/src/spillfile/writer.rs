// SPDX-License-Identifier: Apache-2.0
//! Writing a spill file: atomic (temp file, then rename), capped, cancellable.

use std::fs::{self, File};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_data::ArrayData;
use arrow_ipc::writer::{
    DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions, StreamWriter,
    write_message,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use krishiv_types::batch::{Batch, Weights};

use super::cache;
use super::compact;
use super::dir::{ContextUse, ScopeInner, create_new_file};
use super::format::{
    Crc32, FRAME_HEADER_LEN, FrameHeader, KIND_FOOTER, KIND_PLAIN, KIND_WEIGHTED, WEIGHT_COLUMN,
    file_header,
};
use super::reader::SpillFile;
use super::{SpillCodec, SpillError};
use crate::Reservation;

/// Size of the write buffer in front of the file; part of the scratch.
const BUF_BYTES: usize = 64 << 10;

/// Writes [`Batch`]es to one spill file.
///
/// # Atomicity and durability
/// Batches go to `<n>.spill.tmp`; [`finish`](Self::finish) writes the footer
/// and renames it to `<n>.spill`. A `.spill` file is therefore always
/// complete, and a writer that is dropped, fails or is cancelled leaves
/// nothing behind. Durability is not a goal: spill files are scratch data
/// that is only meaningful to the process that wrote them, and after a crash
/// they are deleted at the next start, never read. The writeback wait at
/// `finish` (with drop-behind on; `sync_file_range` on ext4 and xfs, data
/// only and no journal commit, `fdatasync` elsewhere: `cache::sync`) is for memory, not durability: it makes the file's pages clean
/// so they can be dropped from the page cache. Errors that surface only at `close` are not
/// observable on a local file system, which is why a network one is refused.
///
/// # Accounting
/// The IPC bytes stream through a checksum into a 64 KiB buffer and the
/// file; an uncompressed frame streams, while a compressed one has its body
/// built in one buffer first (within the scratch below). Each write charges the spill cap as
/// the bytes go out; the charge is returned when the finished [`SpillFile`]
/// is dropped, or at once when the writer fails or is dropped unfinished.
/// Arrow encodes one batch at a time, so a write needs scratch memory of up
/// to about twice the batch's size, plus, for view columns that share
/// larger buffers, a compacted copy of the bytes their rows reference (only
/// those are written, see [`frame_bytes`](Self::frame_bytes)); a compressed
/// write also needs its body's per-buffer length prefixes and 64-byte
/// padding, which dominate a frame of many short columns. The writer
/// reserves it from the [`Reservation`] it was given and returns it after
/// the write. Pass a
/// *dedicated scratch* reservation: whatever it already holds is not treated
/// as free, so the reservation that holds the state being spilled would be
/// charged on top of that state.
///
/// Hitting the cap in the middle of a file is an error for the whole query: the
/// file is discarded, not truncated.
///
/// The codec state (the LZ4 encoder, about 0.56 MiB, or the zstd context)
/// is not the writer's: each compressed write borrows one from the
/// manager's small set and gives it back, so opening many writers at once
/// costs no codec memory per writer (see `ManagerInner::contexts`). It is
/// not charged to the reservation: a process-wide exception, bounded by the
/// writes running at once (at most one context each) plus the idle set (at
/// most 16 MiB over all managers of the process). Charging it made spills
/// fail at tight limits, where the memory needed to free memory was not
/// there.
///
/// The I/O is blocking: call it from `spawn_blocking`. Each writer holds one
/// file descriptor until it finishes or drops. That includes waiting for the
/// disk: the drop-behind (`krishiv.spill.dropBehindBytes`, see the module
/// docs) syncs the file at `finish`.
#[derive(Debug)]
pub struct SpillWriter {
    scope: Arc<ScopeInner>,
    tmp: PathBuf,
    dest: PathBuf,
    file: Option<Out>,
    schema: SchemaRef,
    weighted_schema: SchemaRef,
    reservation: Reservation,
    charged: u64,
    batches: u64,
    rows: u64,
    /// The largest frame plus its decoded bound ([`SpillFile::max_read_reservation`]).
    max_read: usize,
    /// Drop-behind window (`krishiv.spill.dropBehindBytes`; 0: off).
    window: u64,
    /// Bytes whose writeback was started.
    started: u64,
    committed: bool,
    failed: bool,
}

impl SpillWriter {
    pub(crate) fn create(
        scope: Arc<ScopeInner>,
        tmp: PathBuf,
        dest: PathBuf,
        schema: SchemaRef,
        reservation: Reservation,
    ) -> Result<Self, SpillError> {
        let file = create_new_file(&tmp).map_err(|e| SpillError::io("create", &tmp, e))?;
        let file = Out::new(file);
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(WEIGHT_COLUMN, DataType::Int64, false)));
        let weighted_schema =
            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        let window = scope.manager().drop_behind;
        let mut w = Self {
            scope,
            tmp,
            dest,
            file: Some(file),
            schema,
            weighted_schema,
            // A spill frees memory: the resident-set guard never refuses
            // its working memory.
            reservation: reservation.unguarded(),
            charged: 0,
            batches: 0,
            rows: 0,
            max_read: 0,
            window,
            started: 0,
            committed: false,
            failed: false,
        };
        // A failure here drops `w`, which removes the temp file.
        w.put_raw(&file_header())?;
        Ok(w)
    }

    /// Batches written so far.
    pub fn num_batches(&self) -> u64 {
        self.batches
    }

    /// Rows written so far.
    pub fn num_rows(&self) -> u64 {
        self.rows
    }

    /// Bytes written so far, charged to the spill cap.
    pub fn bytes_written(&self) -> u64 {
        self.charged
    }

    /// Appends one batch, weights included.
    ///
    /// The frame's memory (the copy of its view columns and its encoding
    /// scratch) is asked for in one grant, so a writer holds all it needs or
    /// nothing. A writer on a spill-scratch reservation
    /// ([`Reservation::for_spill_scratch`]) refused it while other frame
    /// writes of its manager hold memory waits for one of them to end and
    /// asks again, for at most `krishiv.memory.spillWaitTimeout`: the pools'
    /// scratch floor is shared by every spill under them, and each frame
    /// write returns its part when the frame is written (issue #1373).
    ///
    /// A [`SpillError::Memory`] refusal is not fatal: nothing was written, so
    /// the driver can wait for memory and call again with the same batch.
    /// After any other error the writer is finished: its temp file is already
    /// gone and its bytes are already returned to the cap.
    ///
    /// # Errors
    /// [`SpillError::Cancelled`] if the scope was cancelled;
    /// [`SpillError::Memory`] if the scratch memory is refused;
    /// [`SpillError::CapExceeded`] if the frame does not fit under the cap;
    /// [`SpillError::Io`] if the file system fails; [`SpillError::Internal`]
    /// if the batch's schema differs from the writer's.
    pub fn write(&mut self, batch: &Batch) -> Result<(), SpillError> {
        self.guarded(|w| w.scope.check_cancelled())?;
        // View columns sharing larger buffers are first copied down to the
        // bytes their rows reference (the copy is scratch too), so the frame
        // holds this batch's rows, not the buffers it shares.
        let copy = copy_bytes(batch);
        // Scratch by the rows' bytes as written, measured here as
        // `write_bytes` measures them (a view column by the bytes the copy
        // holds): `decoded` below (the reader's bound, kept in the frame
        // header) counts a sliced list's whole child, which is not written.
        let written = u64::try_from(Self::frame_bytes(batch)).unwrap_or(u64::MAX);
        let compressed = self.scope.manager().codec() != SpillCodec::None;
        // The scratch of a batch to compact is bounded before the copy is
        // made, as `write_bytes` bounds it, and cut to the measure after.
        let scratch = if copy == 0 {
            scratch_bytes(batch, written, compressed)
        } else {
            compressed_scratch(batch, written, compressed, Largest::Frame)
        };
        let mut held = copy.saturating_add(scratch);
        let wait = self
            .reservation
            .is_spill_scratch()
            .then(|| self.reservation.spill_wait_timeout());
        let reservation = &mut self.reservation;
        self.scope
            .manager()
            .frame_grant(&self.scope, wait, || reservation.try_grow(held))??;
        // Counted as a frame write since the grant; ends when dropped, also
        // on unwind, after the memory is back.
        let frame = FrameWrite(Arc::clone(&self.scope));
        let compacted = if copy == 0 {
            None
        } else {
            match self.guarded(|w| compact_batch(batch).map_err(|e| encode_error(&w.tmp, &e))) {
                Ok(b) => Some(b),
                Err(e) => {
                    self.reservation.shrink(held);
                    drop(frame);
                    return Err(e);
                }
            }
        };
        let batch = compacted.as_ref().unwrap_or(batch);
        if copy > 0 {
            let exact = copy.saturating_add(scratch_bytes(batch, written, compressed));
            if exact < held {
                self.reservation.shrink(held - exact);
            } else if let Err(e) = self.reservation.try_grow(exact - held) {
                self.reservation.shrink(held);
                drop(frame);
                return Err(e.into());
            }
            held = exact;
        }
        let decoded = decoded_bytes(batch);
        let result = self.guarded(|w| w.write_inner(batch, decoded));
        drop(compacted);
        self.reservation.shrink(held);
        drop(frame);
        result
    }

    /// The most encoding scratch (the write buffer included) a
    /// [`write`](Self::write) reserves for a frame of at most `slice` bytes
    /// in at most [`BOUND_BUFFERS`](Self::BOUND_BUFFERS) buffers, whatever
    /// the codec: a compressed write's body `Vec` (twice the frame plus each
    /// buffer's prefix and padding) and the compressed copy of its largest
    /// buffer, at most the whole frame. An operator that funds the writes of
    /// slices of a size up front sizes its credit by this; a wider frame
    /// reserves the rest from the pool as it is written.
    #[must_use]
    pub const fn scratch_bound(slice: usize) -> usize {
        let body = slice.saturating_add(Self::BOUND_BUFFERS.saturating_mul(BODY_BYTES_PER_BUFFER));
        body.saturating_mul(2)
            .saturating_add(copy_bytes_bound(slice))
            .saturating_add(BUF_BYTES)
    }

    /// The buffers a frame of [`scratch_bound`](Self::scratch_bound) holds at
    /// most: 16 primitive columns (IPC writes two buffers for each, validity
    /// and values).
    pub const BOUND_BUFFERS: usize = 32;

    /// Bytes a [`write`](Self::write) of `batch` reserves besides the batch
    /// at most: the copy of its view columns, the encoding scratch (a
    /// compressed write's body `Vec` capacity included) and the write buffer.
    /// An operator that stalls on a write refused for memory waits for this.
    #[must_use]
    pub fn write_bytes(&self, batch: &Batch) -> usize {
        let compressed = self.scope.manager().codec() != SpillCodec::None;
        let frame = u64::try_from(Self::frame_bytes(batch)).unwrap_or(u64::MAX);
        let copy = copy_bytes(batch);
        // A batch `write` compacts is encoded as compacted: its view data in
        // one new buffer, which may be larger than any buffer it shares now
        // (at most the frame, the bound `scratch_bytes` takes then).
        let scratch = if copy > 0 {
            compressed_scratch(batch, frame, compressed, Largest::Frame)
        } else {
            scratch_bytes(batch, frame, compressed)
        };
        copy.saturating_add(scratch)
    }

    /// Bytes `batch`'s rows take in a spill frame (weights included): view
    /// columns count only the bytes their rows reference, as written. Size
    /// write slices by this rather than by the batch's memory, which counts
    /// buffers shared with other batches.
    #[must_use]
    pub fn frame_bytes(batch: &Batch) -> usize {
        let columns: usize = batch
            .data()
            .columns()
            .iter()
            .map(|c| compact::frame_bytes(c.as_ref()))
            .fold(0, usize::saturating_add);
        columns.saturating_add(weight_bytes(batch))
    }

    /// Writes the footer and publishes the file under its final name.
    ///
    /// # Errors
    /// As [`write`](Self::write), and [`SpillError::Io`] if the rename fails.
    pub fn finish(mut self) -> Result<SpillFile, SpillError> {
        self.scope.run_finish_hook();
        self.guarded(Self::finish_inner)?;
        // The file now belongs to the `SpillFile`; our `Drop` must not undo it.
        self.committed = true;
        let bytes = std::mem::take(&mut self.charged);
        if let Some(h) = self.reservation.handle() {
            h.spill_stats().record(bytes);
        }
        Ok(SpillFile::new(
            Arc::clone(&self.scope),
            self.dest.clone(),
            Arc::clone(&self.schema),
            bytes,
            self.rows,
            self.batches,
            self.max_read,
        ))
    }

    fn guarded<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<T, SpillError>,
    ) -> Result<T, SpillError> {
        if self.failed {
            return Err(Self::used_after_error());
        }
        let result = f(self).map_err(|e| match e {
            // A cancel removes the directory under the writer, which can
            // surface as a file system error; it is a cancel.
            SpillError::Io { .. } if self.scope.check_cancelled().is_err() => SpillError::Cancelled,
            other => other,
        });
        if result.is_err() {
            self.failed = true;
            self.abort();
        }
        result
    }

    fn used_after_error() -> SpillError {
        SpillError::Internal("spill writer used after an earlier error".to_owned())
    }

    fn write_inner(&mut self, batch: &Batch, decoded: u64) -> Result<(), SpillError> {
        self.scope.check_cancelled()?;
        if batch.schema() != self.schema {
            return Err(SpillError::Internal(format!(
                "spill writer for schema {:?} got a batch with schema {:?}",
                self.schema,
                batch.schema()
            )));
        }
        let (record, kind, constant) = match batch.weights() {
            Weights::Const(w) => (batch.data().clone(), KIND_PLAIN, *w),
            Weights::Column(column) => {
                let mut columns: Vec<ArrayRef> = batch.data().columns().to_vec();
                columns.push(Arc::new(column.clone()));
                let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                let record = RecordBatch::try_new_with_options(
                    Arc::clone(&self.weighted_schema),
                    columns,
                    &options,
                )
                .map_err(|e| encode_error(&self.tmp, &e))?;
                (record, KIND_WEIGHTED, 0)
            }
        };
        let manager = self.scope.manager();
        let options = manager
            .write_options()
            .map_err(|e| encode_error(&self.tmp, &e))?;
        if manager.codec() == SpillCodec::None {
            // No codec state to keep, and `StreamWriter` writes the body
            // buffers straight to the sink, where `write_stream` copies them
            // into one `Vec` first (the `spill_1m_rows/write_none` bench ran
            // 2x slower that way).
            self.frame(kind, constant, decoded, |sink| {
                let mut stream =
                    StreamWriter::try_new_with_options(sink, &record.schema(), options)?;
                stream.write(&record)?;
                stream.finish()
            })?;
            self.batches += 1;
            self.rows += batch.num_rows() as u64;
            return self.drop_behind(false);
        }
        if self.batches == 0 {
            // Arrow's schema check (`StreamWriter` refuses what IPC cannot
            // encode); the weighted schema only adds an `Int64` column.
            StreamWriter::try_new_with_options(io::sink(), &self.schema, options.clone())
                .map_err(|e| encode_error(&self.tmp, &e))?;
        }
        // A context kept from earlier writes: a new one per frame zero-fills
        // its buffers, which dominated small-frame spills. No buffer of the
        // frame is larger than its decoded bytes.
        let (mut ipc, used) = manager.take_context();
        let mut metadata = 0;
        let result = self.frame(kind, constant, decoded, |sink| {
            metadata = write_stream(sink, &record, &options, &mut ipc)?;
            Ok(())
        });
        result?;
        let buffer = usize::try_from(decoded).unwrap_or(usize::MAX);
        self.scope
            .manager()
            .keep_context(ipc, used.max(ContextUse { buffer, metadata }));
        self.batches += 1;
        self.rows += batch.num_rows() as u64;
        self.drop_behind(false)
    }

    /// Keeps written spill pages from piling up in the page cache. Dirty
    /// pages count against a memory cgroup's limit and cannot be reclaimed
    /// until they are written back, so a spilling query could otherwise
    /// drive its cgroup into the OOM killer with memory it no longer needs.
    ///
    /// Each time a window of bytes (`krishiv.spill.dropBehindBytes`) has
    /// been written, the file so far is advised `DONTNEED`: that starts
    /// writeback of what is dirty and drops what earlier calls had started
    /// writing back (clean by now). At `finish` the file is synced and
    /// dropped. Spill files are mostly smaller than a window, so for most
    /// files only the `finish` step runs. Only complete frames are covered
    /// (their headers are patched in place before), so no byte is written
    /// after its range was dropped. The calls are advisory: a failure is
    /// logged and the write goes on.
    fn drop_behind(&mut self, finish: bool) -> Result<(), SpillError> {
        let end = self.charged;
        if self.window == 0 || (!finish && end.saturating_sub(self.started) < self.window) {
            return Ok(());
        }
        if let Some(out) = self.file.as_mut() {
            out.flush()
                .map_err(|e| SpillError::io("write to", &self.tmp, e))?;
            let file = out.get_ref();
            if finish {
                advisory(&self.tmp, cache::sync(file));
            }
            advisory(&self.tmp, cache::drop_range(file, 0, end));
            self.started = end;
        }
        Ok(())
    }

    fn finish_inner(&mut self) -> Result<(), SpillError> {
        self.scope.check_cancelled()?;
        let (batches, rows) = (self.batches, self.rows);
        self.frame(KIND_FOOTER, 0, 0, |sink| {
            sink.write_all(&batches.to_le_bytes())?;
            Ok(sink.write_all(&rows.to_le_bytes())?)
        })?;
        self.drop_behind(true)?;
        // Flush and close before renaming so no descriptor outlives the writer.
        if let Some(file) = self.file.take() {
            let file = file
                .into_file()
                .map_err(|e| SpillError::io("write to", &self.tmp, e))?;
            drop(file);
        }
        fs::rename(&self.tmp, &self.dest).map_err(|e| SpillError::io("rename", &self.tmp, e))
    }

    /// Writes one frame: a placeholder header, the payload streamed by `body`
    /// (checksummed and charged to the cap as it goes), then the real header.
    fn frame(
        &mut self,
        kind: u8,
        constant: i64,
        decoded: u64,
        body: impl FnOnce(&mut Sink<'_>) -> Result<(), ArrowError>,
    ) -> Result<(), SpillError> {
        let Some(out) = self.file.as_mut() else {
            return Err(SpillError::Internal("spill writer is closed".to_owned()));
        };
        let start = self.charged;
        let mut sink = Sink::new(out, &self.scope, &self.tmp, &mut self.charged);
        let placeholder = sink.put(&[0u8; FRAME_HEADER_LEN], false);
        let result = placeholder
            .map_err(ArrowError::from)
            .and_then(|()| body(&mut sink));
        let (crc, len, error) = (sink.crc, sink.len, sink.error.take());
        drop(sink);
        if let Err(e) = result {
            return Err(error.unwrap_or_else(|| encode_error(&self.tmp, &e)));
        }
        // What `SpillReader::read_payload` reserves for this frame (the
        // next frame's header is read with it).
        let read = usize::try_from(
            len.saturating_add(decoded)
                .saturating_add(FRAME_HEADER_LEN as u64),
        )
        .unwrap_or(usize::MAX);
        self.max_read = self.max_read.max(read);
        let header = FrameHeader {
            kind,
            constant,
            len,
            decoded,
            crc: 0,
        }
        .seal(crc);
        out.patch(start, &header)
            .map_err(|e| SpillError::io("write to", &self.tmp, e))
    }

    /// Writes bytes outside any frame, charged to the cap.
    fn put_raw(&mut self, bytes: &[u8]) -> Result<(), SpillError> {
        let Some(out) = self.file.as_mut() else {
            return Err(SpillError::Internal("spill writer is closed".to_owned()));
        };
        let mut sink = Sink::new(out, &self.scope, &self.tmp, &mut self.charged);
        sink.put(bytes, false).map_err(|e| {
            sink.error
                .take()
                .unwrap_or_else(|| SpillError::io("write to", &self.tmp, e))
        })
    }

    /// Deletes the temp file and returns the charged bytes. Idempotent.
    fn abort(&mut self) {
        drop(self.file.take());
        let _ = fs::remove_file(&self.tmp);
        self.scope
            .manager()
            .uncharge(std::mem::take(&mut self.charged));
    }
}

impl Drop for SpillWriter {
    fn drop(&mut self) {
        if !self.committed {
            self.abort();
        }
    }
}

/// Writes `record` as one Arrow IPC stream (schema, dictionaries, the batch,
/// end-of-stream), the same bytes as a fresh `StreamWriter`, but with the
/// caller's `ctx`, so the codec state is reused across frames; returns the
/// largest metadata message the context's FlatBuffer builder finished. Unlike
/// `StreamWriter::write`, `IpcDataGenerator::encode` copies the body into
/// one `Vec` first, so `krishiv.spill.compression=none`, which has no codec
/// state, writes through `StreamWriter` instead.
fn write_stream<W: Write>(
    mut out: W,
    record: &RecordBatch,
    options: &IpcWriteOptions,
    ctx: &mut IpcWriteContext,
) -> Result<usize, ArrowError> {
    let generator = IpcDataGenerator::default();
    let mut tracker = DictionaryTracker::new(false);
    let schema =
        generator.schema_to_bytes_with_dictionary_tracker(&record.schema(), &mut tracker, options);
    write_message(&mut out, schema, options)?;
    let (dictionaries, batch) = generator.encode(record, &mut tracker, options, ctx)?;
    let mut metadata = batch.ipc_message.len();
    for dictionary in dictionaries {
        metadata = metadata.max(dictionary.ipc_message.len());
        write_message(&mut out, dictionary, options)?;
    }
    write_message(&mut out, batch, options)?;
    // `StreamWriter::finish`: the continuation marker and a zero length.
    out.write_all(&EOS)?;
    out.flush()?;
    Ok(metadata)
}

/// End of an IPC stream (metadata V5; the format writes no other version).
const EOS: [u8; 8] = [0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0];

/// Set once a failed page-cache call was logged as a warning.
static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Logs a failed page-cache call (a warning once per process, then at debug
/// level); the spill goes on.
fn advisory(tmp: &Path, result: std::io::Result<()>) {
    if let Err(e) = result {
        if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
            tracing::warn!(
                path = %tmp.display(),
                error = %e,
                "spill drop-behind failed; spill pages stay in the page cache"
            );
        } else {
            tracing::debug!(path = %tmp.display(), error = %e, "spill drop-behind failed");
        }
    }
}

fn encode_error(tmp: &Path, e: &ArrowError) -> SpillError {
    SpillError::io("encode a batch for", tmp, io::Error::other(e.to_string()))
}

/// An upper bound of the memory the decoded batch needs (the bytes of the
/// rows written, weights included): what the reader reserves beyond the frame.
fn decoded_bytes(batch: &Batch) -> u64 {
    let columns: usize = batch.data().columns().iter().map(column_bytes).sum();
    columns.saturating_add(weight_bytes(batch)) as u64
}

/// The bytes of a column's rows, or of its whole buffers where Arrow cannot
/// tell the rows' share (view arrays, which [`compact`] made compact first).
fn column_bytes(c: &ArrayRef) -> usize {
    c.to_data()
        .get_slice_memory_size()
        .unwrap_or_else(|_| c.get_array_memory_size())
}

fn weight_bytes(batch: &Batch) -> usize {
    match batch.weights() {
        Weights::Const(_) => 0,
        Weights::Column(_) => batch.num_rows().saturating_mul(8),
    }
}

/// Bytes a write of `batch` (`decoded` bytes, from [`decoded_bytes`]) holds
/// besides the batch: twice the decoded bytes plus the write buffer.
///
/// A compressed write builds its IPC body in one `Vec`
/// (`IpcDataGenerator::encode`) that starts empty and grows by doubling, so
/// its capacity, not its length, is what is held. The body's length is at
/// most `decoded` plus [`BODY_BYTES_PER_BUFFER`] per buffer (an 8-byte length
/// prefix and up to 63 bytes of padding to the 64-byte alignment; a buffer the
/// codec would grow is stored raw), so its capacity is at most twice that.
/// Each buffer is compressed into its own new `Vec`, which is alive while
/// Arrow extends the body with it (and may double the body then): that copy
/// is counted on top, for the largest buffer, at twice its length plus the
/// codec's worst-case expansion (a 1/128 share plus [`CODEC_SLACK_BYTES`]),
/// as LZ4 grows it by doubling and a buffer the codec cannot shrink is
/// written raw into the same `Vec`. Not counted: the moment a reallocation
/// of the body moves it (old and new capacity side by side), a transient of
/// the allocator. An uncompressed write streams through `StreamWriter` and
/// keeps the plain bound.
///
/// The largest buffer counts only what the frame writes of it, at most the
/// frame's bytes: a slice of a column whose buffers it shares with the rest
/// of the batch (byte and list values, a dictionary's) writes its rows'
/// share, not the whole buffer.
fn scratch_bytes(batch: &Batch, decoded: u64, compressed: bool) -> usize {
    compressed_scratch(batch, decoded, compressed, Largest::Measured)
}

/// How [`compressed_scratch`] takes the largest buffer.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Largest {
    /// Measured on the batch as it is written, at most the frame.
    Measured,
    /// The frame's bytes: the batch is compacted before it is written.
    Frame,
}

/// [`scratch_bytes`], the largest buffer taken as `largest` says.
fn compressed_scratch(batch: &Batch, decoded: u64, compressed: bool, how: Largest) -> usize {
    let decoded = usize::try_from(decoded).unwrap_or(usize::MAX);
    if !compressed {
        return decoded.saturating_mul(2).saturating_add(BUF_BYTES);
    }
    let mut buffers = 0_usize;
    let mut largest = 0_usize;
    for c in batch.data().columns() {
        let data = c.to_data();
        buffers = buffers.saturating_add(buffer_count(&data));
        largest = largest.max(largest_buffer(&data));
    }
    if matches!(batch.weights(), Weights::Column(_)) {
        buffers = buffers.saturating_add(2);
        largest = largest.max(weight_bytes(batch));
    }
    let largest = match how {
        Largest::Measured => largest.min(decoded),
        Largest::Frame => decoded,
    };
    let body = decoded.saturating_add(buffers.saturating_mul(BODY_BYTES_PER_BUFFER));
    body.saturating_mul(2)
        .saturating_add(copy_bytes_bound(largest))
        .saturating_add(BUF_BYTES)
}

/// The most a compressed copy of a `len`-byte buffer holds: twice the
/// buffer plus the codec's expansion (LZ4 grows its `Vec` by doubling; zstd
/// reserves `compress_bound`, which is less).
const fn copy_bytes_bound(len: usize) -> usize {
    len.saturating_add(len.div_ceil(128))
        .saturating_add(CODEC_SLACK_BYTES)
        .saturating_mul(2)
}

/// The length of the largest buffer of `data` (validity included) or of its
/// children's.
fn largest_buffer(data: &ArrayData) -> usize {
    let own = data
        .buffers()
        .iter()
        .map(arrow_buffer::Buffer::len)
        .chain(data.nulls().map(|n| n.buffer().len()))
        .max()
        .unwrap_or(0);
    data.child_data()
        .iter()
        .fold(own, |m, c| m.max(largest_buffer(c)))
}

/// Length prefix (8) plus the most padding to the 64-byte alignment (63).
const BODY_BYTES_PER_BUFFER: usize = 8 + 63;
/// Frame headers and end marks a codec adds to one compressed buffer.
const CODEC_SLACK_BYTES: usize = 1 << 10;

/// The IPC buffers `data` is written as: its validity slot, its buffers and
/// its children's (a dictionary's values included).
fn buffer_count(data: &ArrayData) -> usize {
    let own = 1 + data.buffers().len();
    data.child_data()
        .iter()
        .fold(own, |n: usize, c| n.saturating_add(buffer_count(c)))
}

/// Bytes compacting `batch`'s view columns copies (0: nothing to compact).
fn copy_bytes(batch: &Batch) -> usize {
    batch
        .data()
        .columns()
        .iter()
        .map(|c| compact::copy_bytes(c.as_ref()))
        .fold(0, usize::saturating_add)
}

/// `batch` with its view columns compacted (see [`compact`]).
fn compact_batch(batch: &Batch) -> Result<Batch, ArrowError> {
    let columns = batch
        .data()
        .columns()
        .iter()
        .map(|c| Ok(compact::compact(c)?.unwrap_or_else(|| Arc::clone(c))))
        .collect::<Result<Vec<ArrayRef>, ArrowError>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    let record = RecordBatch::try_new_with_options(batch.schema(), columns, &options)?;
    Batch::with_weights(record, batch.weights().clone())
        .map_err(|e| ArrowError::InvalidArgumentError(e.to_string()))
}

/// The spill file behind a buffer of [`BUF_BYTES`]. A frame's header is
/// patched after its payload; while the frame is still in the buffer (frames
/// are mostly a few KiB) the patch is made there, so a file is written in
/// whole buffers. A `BufWriter`'s seek flushes, which made two small writes
/// and two seeks of every frame.
#[derive(Debug)]
struct Out {
    file: File,
    buf: Vec<u8>,
    /// The file offset of `buf[0]`: the bytes written to the file so far.
    base: u64,
}

impl Out {
    fn new(file: File) -> Self {
        Self {
            file,
            buf: Vec::with_capacity(BUF_BYTES),
            base: 0,
        }
    }

    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        if self.buf.len().saturating_add(data.len()) > BUF_BYTES {
            self.flush()?;
        }
        if data.len() >= BUF_BYTES {
            self.file.write_all(data)?;
            self.base += data.len() as u64;
        } else {
            self.buf.extend_from_slice(data);
        }
        Ok(())
    }

    /// Writes the buffer to the file.
    fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            self.file.write_all(&self.buf)?;
            self.base += self.buf.len() as u64;
            self.buf.clear();
        }
        Ok(())
    }

    /// Overwrites `bytes` at `offset`, all of them written before; the end
    /// of the file stays where it was.
    fn patch(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let at = offset
            .checked_sub(self.base)
            .and_then(|at| usize::try_from(at).ok());
        let held = at.and_then(|at| self.buf.get_mut(at..at.checked_add(bytes.len())?));
        if let Some(held) = held {
            held.copy_from_slice(bytes);
            return Ok(());
        }
        // Some of it already went to the file (once a buffer at most).
        self.flush()?;
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(bytes)?;
        self.file.seek(SeekFrom::Start(self.base)).map(drop)
    }

    /// The file; bytes still buffered are not in it.
    fn get_ref(&self) -> &File {
        &self.file
    }

    /// Flushes the buffer and returns the file.
    fn into_file(mut self) -> io::Result<File> {
        self.flush()?;
        Ok(self.file)
    }
}

/// Streams frame payload to the file: charges the cap, checks for cancel,
/// counts and checksums the bytes. Failures are kept in `error` because they
/// pass through Arrow's `io::Error`-shaped interface.
struct Sink<'a> {
    out: &'a mut Out,
    scope: &'a ScopeInner,
    tmp: &'a Path,
    charged: &'a mut u64,
    crc: Crc32,
    len: u64,
    error: Option<SpillError>,
}

impl<'a> Sink<'a> {
    fn new(out: &'a mut Out, scope: &'a ScopeInner, tmp: &'a Path, charged: &'a mut u64) -> Self {
        Self {
            out,
            scope,
            tmp,
            charged,
            crc: Crc32::new(),
            len: 0,
            error: None,
        }
    }

    fn put(&mut self, buf: &[u8], hashed: bool) -> io::Result<()> {
        let n = buf.len() as u64;
        let admitted = self
            .scope
            .check_cancelled()
            .and_then(|()| self.scope.manager().try_charge(n));
        if let Err(e) = admitted {
            self.error = Some(e);
            return Err(io::Error::other("spill write refused"));
        }
        *self.charged += n;
        if let Err(e) = self.out.write_all(buf) {
            let kind = e.kind();
            self.error = Some(SpillError::io("write to", self.tmp, e));
            return Err(kind.into());
        }
        if hashed {
            self.crc.update(buf);
            self.len += n;
        }
        Ok(())
    }
}

impl Write for Sink<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.put(buf, true)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod out_tests {
    use super::*;
    use std::io::Read;

    /// Runs `f` on an `Out` over a fresh file and returns the file's bytes.
    fn written(name: &str, f: impl FnOnce(&mut Out)) -> Vec<u8> {
        let path = std::env::temp_dir().join(format!("krishiv-out-{}-{name}", std::process::id()));
        let _ = fs::remove_file(&path);
        let mut out = Out::new(create_new_file(&path).unwrap());
        f(&mut out);
        drop(out.into_file().unwrap());
        let mut bytes = Vec::new();
        File::open(&path).unwrap().read_to_end(&mut bytes).unwrap();
        fs::remove_file(&path).unwrap();
        bytes
    }

    #[test]
    fn a_patch_inside_the_buffer_writes_the_file_once() {
        let bytes = written("held", |out| {
            out.write_all(&[0; 4]).unwrap();
            out.write_all(&[7; 100]).unwrap();
            out.patch(0, &[1, 2, 3, 4]).unwrap();
            // Nothing reached the file yet.
            assert_eq!(out.base, 0);
            assert_eq!(out.get_ref().metadata().unwrap().len(), 0);
        });
        assert_eq!(&bytes[..4], &[1, 2, 3, 4]);
        assert_eq!(bytes.len(), 104);
        assert!(bytes[4..].iter().all(|&b| b == 7));
    }

    #[test]
    fn a_patch_of_written_bytes_goes_to_the_file_and_the_end_stays() {
        // A payload of a whole buffer goes to the file at once, header first.
        let bytes = written("flushed", |out| {
            out.write_all(&[0; 8]).unwrap();
            out.write_all(&vec![5; BUF_BYTES]).unwrap();
            out.patch(0, &[9; 8]).unwrap();
            out.write_all(&[6; 3]).unwrap();
        });
        assert_eq!(bytes.len(), 8 + BUF_BYTES + 3);
        assert_eq!(&bytes[..8], &[9; 8]);
        assert_eq!(&bytes[8 + BUF_BYTES..], &[6; 3]);
        // A header cut by a flush: part in the file, part in the buffer.
        let cut = BUF_BYTES - 4;
        let bytes = written("cut", |out| {
            out.write_all(&vec![1; cut]).unwrap();
            out.write_all(&[0; 8]).unwrap();
            out.patch(cut as u64 - 4, &[2; 8]).unwrap();
            out.write_all(&[3]).unwrap();
        });
        assert_eq!(bytes.len(), cut + 9);
        assert_eq!(&bytes[cut - 4..cut + 4], &[2; 8]);
        assert_eq!(&bytes[cut + 4..cut + 8], &[0; 4]);
        assert_eq!(bytes[cut + 8], 3);
    }
}

#[cfg(test)]
mod drop_behind_tests {
    use super::*;

    #[test]
    fn a_failed_page_cache_call_is_logged_and_never_an_error() {
        let tmp = Path::new("/nonexistent/x.spill.tmp");
        advisory(tmp, Ok(()));
        advisory(tmp, Err(io::Error::from_raw_os_error(9)));
        assert!(WARNED.load(std::sync::atomic::Ordering::Relaxed));
        // Later failures are logged at debug level only.
        advisory(tmp, Err(io::Error::from_raw_os_error(9)));
        assert!(WARNED.load(std::sync::atomic::Ordering::Relaxed));
    }
}

#[cfg(test)]
mod write_stream_tests {
    use super::*;
    use arrow_array::{DictionaryArray, Int32Array, Int64Array, StringArray, types::Int8Type};
    use arrow_ipc::CompressionType;

    fn batches() -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new(
                "d",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                true,
            ),
        ]));
        let make = |n: usize| {
            let ints: Int64Array = (0..n as i64).map(|i| (i % 7 != 0).then_some(i)).collect();
            let strs: StringArray = (0..n).map(|i| Some(format!("row-{}", i % 13))).collect();
            let dict: DictionaryArray<Int8Type> =
                (0..n).map(|i| ["x", "yy", "zzz"][i % 3]).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(ints), Arc::new(strs), Arc::new(dict)],
            )
        };
        let weighted = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int32, false),
                Field::new(WEIGHT_COLUMN, DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![1, -1, 2])),
            ],
        );
        [make(0), make(1), make(500), make(70_000), weighted]
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap_or_default()
    }

    fn stream_writer_bytes(
        record: &RecordBatch,
        options: &IpcWriteOptions,
    ) -> Result<Vec<u8>, ArrowError> {
        let mut out = Vec::new();
        let mut stream =
            StreamWriter::try_new_with_options(&mut out, &record.schema(), options.clone())?;
        stream.write(record)?;
        stream.finish()?;
        drop(stream);
        Ok(out)
    }

    #[test]
    fn a_reused_context_writes_the_bytes_of_a_fresh_stream_writer() -> Result<(), ArrowError> {
        let batches = batches();
        assert_eq!(batches.len(), 5);
        for codec in [
            None,
            Some(CompressionType::LZ4_FRAME),
            Some(CompressionType::ZSTD),
        ] {
            let options = IpcWriteOptions::default().try_with_compression(codec)?;
            let mut ctx = IpcWriteContext::default();
            // Twice over, so later frames run with codec state left by earlier ones.
            for record in batches.iter().chain(&batches) {
                let mut ours = Vec::new();
                write_stream(&mut ours, record, &options, &mut ctx)?;
                assert_eq!(
                    ours,
                    stream_writer_bytes(record, &options)?,
                    "{codec:?}, {} rows",
                    record.num_rows()
                );
            }
        }
        Ok(())
    }
}

/// A frame write of a manager holding its memory
/// ([`ManagerInner::frame_grant`](super::dir::ManagerInner::frame_grant)),
/// ended when dropped, so a panic in the write cannot leave it counted.
struct FrameWrite(Arc<ScopeInner>);

impl Drop for FrameWrite {
    fn drop(&mut self) {
        self.0.manager().frame_end();
    }
}

#[cfg(test)]
mod scratch_tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};
    use arrow_ipc::CompressionType;

    fn wide(columns: usize, nullable: bool) -> Batch {
        let fields: Vec<_> = (0..columns)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, nullable))
            .collect();
        let value = if nullable { None } else { Some(7_i64) };
        let column: ArrayRef = Arc::new(Int64Array::from(vec![value]));
        let record = RecordBatch::try_new(Arc::new(Schema::new(fields)), vec![column; columns])
            .unwrap_or_else(|e| unreachable!("{e}"));
        Batch::with_weights(record, Weights::Const(1)).unwrap_or_else(|e| unreachable!("{e}"))
    }

    fn strings() -> Batch {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let column: StringArray = (0..5_000)
            .map(|i| (i % 11 != 0).then(|| format!("value-{i}")))
            .collect();
        let record = RecordBatch::try_new(schema, vec![Arc::new(column)])
            .unwrap_or_else(|e| unreachable!("{e}"));
        Batch::with_weights(record, Weights::Const(1)).unwrap_or_else(|e| unreachable!("{e}"))
    }

    /// The frame bytes of `batch`, as a write sizes its scratch.
    fn frame(batch: &Batch) -> u64 {
        u64::try_from(SpillWriter::frame_bytes(batch)).unwrap_or(u64::MAX)
    }

    /// The first slice of `batch` cut by frame bytes into 64 KiB slices, as
    /// exec's `write_in_slices` cuts it.
    fn first_slice(batch: &Batch) -> Batch {
        let (rows, bytes) = (batch.num_rows(), SpillWriter::frame_bytes(batch));
        let per = (rows * (64 << 10) / bytes.max(1)).clamp(1, rows);
        batch.slice(0, per).unwrap_or_else(|e| unreachable!("{e}"))
    }

    /// A slice of 20,000 `Utf8` strings of 100 bytes: it shares the whole
    /// 2 MB values buffer.
    fn utf8_slice() -> Batch {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let values: StringArray = (0..20_000).map(|i| Some(format!("{i:0>100}"))).collect();
        let record = RecordBatch::try_new(schema, vec![Arc::new(values)])
            .unwrap_or_else(|e| unreachable!("{e}"));
        first_slice(
            &Batch::with_weights(record, Weights::Const(1)).unwrap_or_else(|e| unreachable!("{e}")),
        )
    }

    /// A slice of 20,000 `List<Int64>` rows of 10 values: it shares the whole
    /// 1.6 MB child.
    fn list_slice() -> Batch {
        let rows = (0..20_000_i64).map(|i| Some((0..10).map(move |j| Some(i * 10 + j))));
        let values =
            arrow_array::ListArray::from_iter_primitive::<arrow_array::types::Int64Type, _, _>(
                rows,
            );
        let field = Field::new("l", values.data_type().clone(), true);
        let record =
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(values)])
                .unwrap_or_else(|e| unreachable!("{e}"));
        first_slice(
            &Batch::with_weights(record, Weights::Const(1)).unwrap_or_else(|e| unreachable!("{e}")),
        )
    }

    /// `rows` pseudo-random `Int64` values (a xorshift), which no codec
    /// shrinks: each buffer is written raw.
    fn random(rows: usize) -> Batch {
        let schema = Arc::new(Schema::new(vec![Field::new("r", DataType::Int64, false)]));
        let mut x = 0x9E37_79B9_7F4A_7C15_u64;
        let values: Int64Array = (0..rows)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                i64::from_le_bytes(x.to_le_bytes())
            })
            .collect();
        let record = RecordBatch::try_new(schema, vec![Arc::new(values)])
            .unwrap_or_else(|e| unreachable!("{e}"));
        Batch::with_weights(record, Weights::Const(1)).unwrap_or_else(|e| unreachable!("{e}"))
    }

    fn weighted() -> Batch {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let record = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))])
            .unwrap_or_else(|e| unreachable!("{e}"));
        Batch::with_weights(record, Weights::Column(Int64Array::from(vec![1, -1, 2])))
            .unwrap_or_else(|e| unreachable!("{e}"))
    }

    /// The record a write encodes: the weights become the last column.
    fn encoded_record(batch: &Batch) -> RecordBatch {
        let Weights::Column(weights) = batch.weights() else {
            return batch.data().clone();
        };
        let mut fields: Vec<_> = batch.schema().fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(WEIGHT_COLUMN, DataType::Int64, false)));
        let mut columns = batch.data().columns().to_vec();
        columns.push(Arc::new(weights.clone()));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .unwrap_or_else(|e| unreachable!("{e}"))
    }

    /// A compressed write reserves at least what its encode holds at once:
    /// the capacity of the `Vec` Arrow builds the body in plus the compressed
    /// copy of the largest buffer, alive while the body is extended with it
    /// (its own `Vec`, at most twice its 8-byte prefix and raw bytes). Shapes:
    /// wide frames of raw, padded short buffers (with and without validity),
    /// a string column, a weighted batch and 100,000 random `Int64` values,
    /// which neither codec shrinks.
    #[test]
    fn a_compressed_write_reserves_its_body_capacity() -> Result<(), ArrowError> {
        let shapes = [
            ("non-null", wide(20_000, false)),
            ("nullable", wide(20_000, true)),
            ("strings", strings()),
            ("weighted", weighted()),
            ("random", random(100_000)),
            ("utf8 slice", utf8_slice()),
            ("list slice", list_slice()),
        ];
        assert_eq!(
            largest_buffer(&shapes[4].1.data().column(0).to_data()),
            800_000
        );
        for codec in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
            let options = IpcWriteOptions::default().try_with_compression(Some(codec))?;
            for (name, batch) in &shapes {
                let record = encoded_record(batch);
                let mut tracker = DictionaryTracker::new(false);
                let mut ctx = IpcWriteContext::default();
                let (_, data) = IpcDataGenerator::default().encode(
                    &record,
                    &mut tracker,
                    &options,
                    &mut ctx,
                )?;
                let reserved = scratch_bytes(batch, frame(batch), true);
                let largest = batch
                    .data()
                    .columns()
                    .iter()
                    .map(|c| largest_buffer(&c.to_data()))
                    .max()
                    .unwrap_or(0)
                    // A slice's encoder writes only its rows' share of a
                    // shared buffer, at most the frame.
                    .min(SpillWriter::frame_bytes(batch));
                let held = data.arrow_data.capacity() + 2 * (8 + largest) + BUF_BYTES;
                assert!(
                    reserved >= held,
                    "{codec:?} {name}: reserved {reserved}, held {held} (body capacity {})",
                    data.arrow_data.capacity()
                );
            }
        }
        // The bound by the body's length alone (each buffer counted once) is
        // short of the nullable frame's capacity: the doubling is what counts.
        let nullable = &shapes[1].1;
        let mut tracker = DictionaryTracker::new(false);
        let mut ctx = IpcWriteContext::default();
        let options =
            IpcWriteOptions::default().try_with_compression(Some(CompressionType::LZ4_FRAME))?;
        let (_, data) = IpcDataGenerator::default().encode(
            &encoded_record(nullable),
            &mut tracker,
            &options,
            &mut ctx,
        )?;
        let decoded = usize::try_from(decoded_bytes(nullable)).unwrap_or(usize::MAX);
        let buffers: usize = nullable
            .data()
            .columns()
            .iter()
            .map(|c| buffer_count(&c.to_data()))
            .sum();
        let by_length = 2 * decoded
            + BUF_BYTES
            + buffers * BODY_BYTES_PER_BUFFER
            + decoded.div_ceil(128)
            + CODEC_SLACK_BYTES;
        assert!(by_length < data.arrow_data.capacity(), "{by_length}");
        Ok(())
    }

    /// `scratch_bound` of a frame's size covers what a write of that frame
    /// reserves for scratch, compressed or not: one 64 KiB column of raw
    /// values (the largest buffer is the whole frame), the same bytes in
    /// eight nullable columns, and a frame of `BOUND_BUFFERS` short buffers
    /// (IPC gives a primitive column two: validity and values); and the
    /// first slice of a large `Utf8` batch and of a `List<Int64>` batch, cut
    /// by frame bytes into 64 KiB slices as exec's `write_in_slices` cuts
    /// them: a slice shares its values buffer with the whole batch but
    /// writes only its rows' share.
    #[test]
    fn scratch_bound_covers_a_slice_of_its_size() {
        let (utf8, list) = (utf8_slice(), list_slice());
        assert!(largest_buffer(&utf8.data().column(0).to_data()) >= 2_000_000);
        // The copy term of a slice is its encoded share, not the 2 MB
        // backing values buffer it shares with the batch.
        for slice in [&utf8, &list] {
            let full = largest_buffer(&slice.data().column(0).to_data());
            assert!(scratch_bytes(slice, frame(slice), true) < copy_bytes_bound(full));
        }
        let eight = {
            let fields: Vec<_> = (0..8)
                .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
                .collect();
            let column: ArrayRef = Arc::clone(random(1_024).data().column(0));
            let record = RecordBatch::try_new(Arc::new(Schema::new(fields)), vec![column; 8])
                .unwrap_or_else(|e| unreachable!("{e}"));
            Batch::with_weights(record, Weights::Const(1)).unwrap_or_else(|e| unreachable!("{e}"))
        };
        let shapes = [
            ("one column", random(8_192)),
            ("eight columns", eight),
            ("short buffers", wide(SpillWriter::BOUND_BUFFERS / 2, false)),
            ("utf8 slice", utf8),
            ("list slice", list),
        ];
        for (name, batch) in &shapes {
            let slice = SpillWriter::frame_bytes(batch);
            let decoded = frame(batch);
            assert!(slice <= 64 << 10, "{name}: a slice of {slice} bytes");
            let bound = SpillWriter::scratch_bound(slice);
            for compressed in [false, true] {
                let reserved = scratch_bytes(batch, decoded, compressed);
                assert!(
                    reserved <= bound,
                    "{name} compressed={compressed}: reserves {reserved}, bound {bound}"
                );
            }
        }
        // A 64 KiB slice's bound, which exec's spill credit is sized by.
        assert_eq!(SpillWriter::scratch_bound(64 << 10), 335_296);
    }
}
