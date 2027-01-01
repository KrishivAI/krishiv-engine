// SPDX-License-Identifier: Apache-2.0
//! The encoder: batches in, the bytes of one Vortex file out.
//!
//! Vortex's writer is a future that takes chunks from a stream. The encoder
//! hands it one chunk per [`Encoder::write`] and runs it, with every task it
//! spawns, on the calling thread until nothing is left to run (D7): the
//! compression of a batch is done when `write` returns, and between calls
//! nothing runs. The bytes gather in memory until `take_bytes`.
//!
//! Vortex has no call to write out early, so [`Encoder::flush`] frees nothing;
//! `buffered_bytes` counts all it holds, and the framework ends the file when
//! that memory cannot be had.

use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use async_trait::async_trait;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, stream};
use krishiv_arrow_bridge::arrow59::{
    Array as _, ArrayRef as StoredArray, SchemaRef as StoredSchema, StructArray as StoredStruct,
};
use krishiv_arrow_bridge::{record_batch_60_to_59_owned, schema_59_to_60, schema_60_to_59};
use krishiv_common::error::UnsupportedDataTypeForDatasource;
use krishiv_io::{Encoder, FormatError, FormatResult, WrittenFile};
use krishiv_types::DataType as SparkType;
use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, Field as PathPart, FieldPath};
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::ArrowSessionExt;
use vortex_btrblocks::BtrBlocksCompressorBuilder;
use vortex_error::VortexResult;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder, WriteSummary};
use vortex_io::{IoBuf, VortexWrite};
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::segments::SegmentSinkRef;
use vortex_layout::sequence::{
    SendableSequentialStream, SequencePointer, SequentialStreamAdapter, SequentialStreamExt,
};
use vortex_layout::{BufferedBytesTracker, LayoutRef, LayoutStrategy, LayoutWriterContext};
use vortex_session::VortexSession;

use crate::contain::caught;
use crate::metadata::{file_statistics, read_types};
use crate::runtime::{Ran, Runner, Start, Tasks};
use crate::session::{read_session, write_session};

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn failed(reason: impl std::fmt::Display) -> FormatError {
    FormatError::WriteFailed(format!("Vortex: {reason}"))
}

/// The chunk on its way to Vortex's writer: at most one.
#[derive(Default)]
struct Input {
    chunk: Option<ArrayRef>,
    ended: bool,
    reader: Option<Waker>,
}

impl Input {
    fn poll_next(&mut self, cx: &Context<'_>) -> Poll<Option<VortexResult<ArrayRef>>> {
        if let Some(chunk) = self.chunk.take() {
            return Poll::Ready(Some(Ok(chunk)));
        }
        if self.ended {
            return Poll::Ready(None);
        }
        self.reader = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// Bytes Vortex wrote and the framework has not taken, and how many it wrote in all.
#[derive(Clone, Default)]
struct Sink(Arc<Mutex<Vec<u8>>>, Arc<AtomicU64>);

impl VortexWrite for Sink {
    async fn write_all<B: IoBuf>(&mut self, buffer: B) -> io::Result<B> {
        locked(&self.0).extend_from_slice(buffer.as_slice());
        self.1
            .fetch_add(buffer.as_slice().len() as u64, Ordering::Relaxed);
        Ok(buffer)
    }

    async fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The uncompressed size of a boolean column's blocks: 1,048,576 rows.
const BOOLEAN_BLOCK_BYTES: u64 = 128 << 10;

/// Vortex's default layout, with smaller blocks for boolean columns.
///
/// Segments leave in the order of their rows, and a column's block holds back
/// all later segments of the file until the column's next block is full. At the default of
/// 1 MiB that is at most a million rows for a column of a byte or more per row, but
/// eight million for one of bits, all kept in memory for every column.
///
/// `compact` picks Zstd and Pco where they are smaller, as vortex-spark's option does.
/// The leaf layout, counting the segment it holds until it is written: Vortex
/// 0.93 does not count a compressed segment that waits for its turn in the file.
struct CountedLeaf(FlatLayoutStrategy);

#[async_trait]
impl LayoutStrategy for CountedLeaf {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let tracker = ctx.buffered_bytes_tracker().clone();
        let held = Arc::new(Mutex::new(Vec::new()));
        let reservations = Arc::clone(&held);
        let dtype = stream.dtype().clone();
        let stream = stream.inspect(move |chunk| {
            if let Ok((_, chunk)) = chunk {
                locked(&reservations).push(tracker.reserve(chunk.nbytes()));
            }
        });
        let stream = SequentialStreamAdapter::new(dtype, stream).sendable();
        let layout = self
            .0
            .write_stream(ctx, segment_sink, stream, eof, session)
            .await;
        drop(held);
        layout
    }
}

/// Rows of a row block. A batch goes to Vortex in slices of at most this many,
/// each with buffers of its own: what Vortex keeps of a batch keeps all of it.
const BLOCK_ROWS: usize = 8192;

/// The rows two repartition layouts hold before a row block leaves.
const HELD_ROWS: u64 = 2 * BLOCK_ROWS as u64;

/// What a batch's constant validity array of one struct column takes.
const VALIDITY_ARRAY_BYTES: u64 = 256;

/// The newest batches, enough of them to cover [`HELD_ROWS`], and the bytes of
/// all input. An average over the file would not bound what is held: wide
/// values can follow many narrow ones.
#[derive(Default)]
pub(crate) struct Recent {
    batches: VecDeque<(u64, u64)>,
    rows: u64,
    bytes: u64,
    total: u64,
}

impl Recent {
    pub(crate) fn push(&mut self, rows: u64, bytes: u64) {
        self.batches.push_back((rows, bytes));
        self.rows = self.rows.saturating_add(rows);
        self.bytes = self.bytes.saturating_add(bytes);
        self.total = self.total.saturating_add(bytes);
        while let Some(&(rows, bytes)) = self.batches.front() {
            if self.rows.saturating_sub(rows) < HELD_ROWS {
                break;
            }
            self.rows = self.rows.saturating_sub(rows);
            self.bytes = self.bytes.saturating_sub(bytes);
            self.batches.pop_front();
        }
    }

    /// An upper bound on the bytes of input the repartition layouts hold, which
    /// Vortex 0.93 does not count: in each column the newest rows up to a row
    /// block, which the newest batches cover, and a data block (1 MiB) twice.
    pub(crate) fn repartitioned(&self, leaves: u64) -> u64 {
        let data_blocks = leaves.saturating_mul(2 << 20);
        self.total.min(self.bytes.saturating_add(data_blocks))
    }
}

/// The bytes of the validity of the structs in `array`, which Vortex collects
/// until the file ends: for a `nullable` struct an array per batch, also when
/// the batch has no null.
fn struct_validity(array: &StoredArray, nullable: bool) -> u64 {
    let Some(columns) = array.as_any().downcast_ref::<StoredStruct>() else {
        return 0;
    };
    let bitmap = array.nulls().map_or(0, |_| array.len().div_ceil(8) as u64);
    let own = if nullable {
        VALIDITY_ARRAY_BYTES.saturating_add(bitmap)
    } else {
        0
    };
    columns
        .columns()
        .iter()
        .zip(columns.fields())
        .map(|(column, field)| struct_validity(column, field.is_nullable()))
        .fold(own, u64::saturating_add)
}

fn leaf_columns(dtype: &DType) -> u64 {
    dtype.as_struct_fields_opt().map_or(1, |columns| {
        columns.fields().map(|f| leaf_columns(&f)).sum()
    })
}

fn strategy(session: &VortexSession, dtype: &DType, compact: bool) -> Arc<dyn LayoutStrategy> {
    let mut paths = Vec::new();
    boolean_columns(dtype, &FieldPath::root(), &mut paths);
    let builder = || {
        let layout = WriteStrategyBuilder::from_session(session)
            .with_flat_strategy(Arc::new(CountedLeaf(FlatLayoutStrategy::default())));
        if compact {
            let compressor = BtrBlocksCompressorBuilder::from_session(session).with_compact();
            layout.with_btrblocks_builder(compressor)
        } else {
            layout
        }
    };
    let mut layout = builder();
    if !paths.is_empty() {
        let small = builder()
            .with_data_block_target_bytes(Some(BOOLEAN_BLOCK_BYTES))
            .build();
        for path in paths {
            layout = layout.with_field_writer(path, Arc::clone(&small));
        }
    }
    layout.build()
}

/// The boolean columns of `dtype`, also inside structs. A list's elements are
/// written with their offsets, which have bytes enough.
fn boolean_columns(dtype: &DType, at: &FieldPath, found: &mut Vec<FieldPath>) {
    if matches!(dtype, DType::Bool(_)) {
        found.push(at.clone());
    } else if let Some(columns) = dtype.as_struct_fields_opt() {
        for (name, dtype) in columns.names().iter().zip(columns.fields()) {
            let path = at.clone().push(PathPart::from(name.clone()));
            boolean_columns(&dtype, &path, found);
        }
    }
}

/// (start, length) of the slices of a batch of `rows` rows that end where a row
/// block ends, `in_block` rows into the block. Vortex then never cuts a slice,
/// so a held row block holds no rows of the next one alive.
pub(crate) fn slices(in_block: usize, rows: usize) -> impl Iterator<Item = (usize, usize)> {
    let first = (BLOCK_ROWS - in_block % BLOCK_ROWS).min(rows);
    let rest = (first..rows).step_by(BLOCK_ROWS);
    let rest = rest.map(move |start| (start, BLOCK_ROWS.min(rows - start)));
    (first > 0).then_some((0, first)).into_iter().chain(rest)
}

/// Encodes one Vortex file on the thread that calls it.
pub(crate) struct VortexEncoder {
    schema: StoredSchema,
    session: VortexSession,
    input: Arc<Mutex<Input>>,
    sink: Sink,
    /// Vortex's count of the bytes its layouts hold.
    counted: BufferedBytesTracker,
    /// Leaf columns of the file.
    leaves: u64,
    recent: Recent,
    /// Bytes of struct validity held until the file ends.
    validity: u64,
    /// Rows handed over of the row block being filled.
    in_block: usize,
    /// Vortex's writer, until it ends or fails.
    writer: Option<BoxFuture<'static, VortexResult<WriteSummary>>>,
    runner: Runner,
    /// Why the file cannot be written any more; every later call repeats it.
    dead: Option<String>,
}

impl VortexEncoder {
    pub(crate) fn new(schema: &Schema, compact: bool) -> FormatResult<Self> {
        check_types(schema)?;
        let tasks = Tasks::new();
        let session = write_session(tasks.handle()).map_err(failed)?;
        let stored = schema_60_to_59(schema).map_err(|e| failed(e.to_string()))?;
        let dtype = session.arrow().from_arrow_schema(&stored).map_err(failed)?;
        let input = Arc::<Mutex<Input>>::default();
        let sink = Sink::default();
        // Vortex panics on two columns of one name.
        let layout = caught(|| strategy(&session, &dtype, compact)).map_err(failed)?;
        let options = session.write_options().with_strategy(layout);
        let leaves = leaf_columns(&dtype);
        let counted = options.buffered_bytes_tracker();
        let chunks = Arc::clone(&input);
        let chunks = stream::poll_fn(move |cx| locked(&chunks).poll_next(cx));
        let writer = options
            .write(sink.clone(), ArrayStreamAdapter::new(dtype, chunks))
            .boxed();
        Ok(Self {
            schema: Arc::new(stored),
            session,
            input,
            sink,
            counted,
            leaves,
            recent: Recent::default(),
            validity: 0,
            in_block: 0,
            writer: Some(writer),
            runner: Runner::new(tasks),
            dead: None,
        })
    }

    /// Runs the writer until nothing is left to run; its result if it ended.
    fn run(&mut self) -> Result<Option<WriteSummary>, String> {
        let Some(writer) = self.writer.as_mut() else {
            return Err("the writer has already ended".to_owned());
        };
        let runner = &mut self.runner;
        let ran = caught(|| runner.run(Start::All, || false, |cx| writer.poll_unpin(cx)))
            .map_err(|panic| format!("the writer panicked: {panic}"))?;
        match ran {
            Ran::Ready(ended) => {
                self.writer = None;
                ended.map(Some).map_err(|e| e.to_string())
            }
            Ran::Waiting | Ran::Idle => Ok(None),
        }
    }

    fn push(&mut self, batch: &RecordBatch) -> Result<(), String> {
        let batch = record_batch_60_to_59_owned(batch).map_err(|e| e.to_string())?;
        let bytes = batch
            .columns()
            .iter()
            .map(krishiv_arrow_bridge::arrow59::Array::get_array_memory_size);
        self.recent
            .push(batch.num_rows() as u64, bytes.sum::<usize>() as u64);
        for (column, field) in batch.columns().iter().zip(self.schema.fields()) {
            let validity = struct_validity(column, field.is_nullable());
            self.validity = self.validity.saturating_add(validity);
        }
        let (session, schema) = (&self.session, &self.schema);
        let chunk = caught(|| session.arrow().from_arrow_record_batch(batch, schema))
            .map_err(|panic| format!("converting a batch panicked: {panic}"))?
            .map_err(|e| e.to_string())?;
        let reader = {
            let mut input = locked(&self.input);
            input.chunk = Some(chunk);
            input.reader.take()
        };
        if let Some(reader) = reader {
            reader.wake();
        }
        if self.run()?.is_some() {
            return Err("the writer ended before the file did".to_owned());
        }
        if locked(&self.input).chunk.is_some() {
            self.runner.stalled();
            return Err("the writer stopped taking rows".to_owned());
        }
        Ok(())
    }

    fn end(&mut self) -> Result<WriteSummary, String> {
        let reader = {
            let mut input = locked(&self.input);
            input.ended = true;
            input.reader.take()
        };
        if let Some(reader) = reader {
            reader.wake();
        }
        self.run()?.ok_or_else(|| {
            self.runner.stalled();
            "the writer stopped before the file was complete".to_owned()
        })
    }

    /// `result`; on a failure nothing of the writer is kept.
    fn or_dead<T>(&mut self, result: Result<T, String>) -> FormatResult<T> {
        result.map_err(|reason| {
            self.writer = None;
            self.runner.clear();
            *locked(&self.input) = Input::default();
            locked(&self.sink.0).clear();
            self.dead = Some(reason.clone());
            failed(reason)
        })
    }

    fn alive(&self) -> FormatResult<()> {
        self.dead.as_ref().map_or(Ok(()), |e| Err(failed(e)))
    }
}

impl Encoder for VortexEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        self.alive()?;
        let rows = batch.num_rows();
        for (start, length) in slices(self.in_block, rows) {
            let pushed = self.push(&batch.slice(start, length));
            self.or_dead(pushed)?;
            self.in_block = (self.in_block + length) % BLOCK_ROWS;
        }
        Ok(())
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        let bytes = std::mem::take(&mut *locked(&self.sink.0));
        (!bytes.is_empty()).then(|| bytes.into())
    }

    fn finish(mut self: Box<Self>) -> FormatResult<WrittenFile> {
        self.alive()?;
        let ended = self.end();
        let summary = self.or_dead(ended)?;
        let tail = std::mem::take(&mut *locked(&self.sink.0));
        let statistics = file_statistics(summary.footer().row_count(), summary.size());
        Ok(WrittenFile::new(tail.into(), statistics))
    }

    fn buffered_bytes(&self) -> usize {
        let held = self
            .counted
            .buffered_bytes()
            .saturating_add(self.recent.repartitioned(self.leaves))
            .saturating_add(self.validity);
        usize::try_from(held)
            .unwrap_or(usize::MAX)
            .saturating_add(locked(&self.sink.0).capacity())
    }

    fn written_bytes(&self) -> u64 {
        // Rows the layouts still hold count at their size in memory.
        self.sink
            .1
            .load(Ordering::Relaxed)
            .saturating_add(self.counted.buffered_bytes())
    }
}

/// Every column of `schema` comes back from a Vortex file as the type it has.
/// A Vortex type keeps no field metadata, so a VARIANT, say, would be read as
/// a struct of two binaries.
///
/// # Errors
/// `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` naming the first column that does not.
pub(crate) fn check_types(schema: &Schema) -> FormatResult<()> {
    let session = read_session();
    schema
        .fields()
        .iter()
        .find(|f| !comes_back(&session, f))
        .map_or(Ok(()), |f| Err(unsupported_column(f)))
}

fn comes_back(session: &VortexSession, field: &Field) -> bool {
    let Ok(ours) = SparkType::from_arrow_field(field) else {
        return false;
    };
    // A file could hold it, but vortex-spark does not write it.
    if has_void(&ours) {
        return false;
    }
    let one = Schema::new(vec![field.clone()]);
    let Ok(one) = schema_60_to_59(&one) else {
        return false;
    };
    let stored = caught(|| {
        let arrow = session.arrow();
        let dtype = arrow.from_arrow_schema(&one)?;
        arrow.to_arrow_schema(&dtype)
    });
    let Ok(Ok(stored)) = stored else {
        return false;
    };
    let Ok(stored) = schema_59_to_60(&stored) else {
        return false;
    };
    let (_, read) = read_types(&stored);
    SparkType::from_arrow_field(read.field(0)).is_ok_and(|read| same(&ours, &read))
}

fn has_void(t: &SparkType) -> bool {
    match t {
        SparkType::Null => true,
        SparkType::Array(a) => has_void(a.element_type()),
        SparkType::Map(m) => has_void(m.key_type()) || has_void(m.value_type()),
        SparkType::Struct(s) => s.fields().iter().any(|f| has_void(f.data_type())),
        _ => false,
    }
}

/// Whether two types hold the same values. A string's collation belongs to the
/// table, not to the file, as in Parquet.
pub(crate) fn same(a: &SparkType, b: &SparkType) -> bool {
    use SparkType as T;
    match (a, b) {
        (T::String | T::CollatedString(_), T::String | T::CollatedString(_)) => true,
        (T::Array(a), T::Array(b)) => same(a.element_type(), b.element_type()),
        (T::Map(a), T::Map(b)) => {
            same(a.key_type(), b.key_type()) && same(a.value_type(), b.value_type())
        }
        (T::Struct(a), T::Struct(b)) => {
            let (a, b) = (a.fields(), b.fields());
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|(a, b)| a.name() == b.name() && same(a.data_type(), b.data_type()))
        }
        _ => a == b,
    }
}

fn unsupported_column(f: &Field) -> FormatError {
    let column_type =
        SparkType::from_arrow_field(f).map_or_else(|_| f.data_type().to_string(), |t| t.sql());
    FormatError::Other(
        UnsupportedDataTypeForDatasource {
            format: "Vortex".to_owned(),
            column_name: format!("`{}`", f.name()),
            column_type: format!("\"{column_type}\""),
        }
        .into(),
    )
}
