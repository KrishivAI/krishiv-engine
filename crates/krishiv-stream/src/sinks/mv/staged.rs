// SPDX-License-Identifier: Apache-2.0
//! The staged rows of a view's sink: the files a task writes before the commit, their names and
//! the transaction that lists them.
//!
//! A file is one Arrow IPC stream of the view's columns and, last, the weight of each row. Its
//! name says who wrote it, not in which epoch: rows arrive before the task learns its epoch. The
//! files are of no use after their commit, so that is enough to clean up.

use std::collections::HashSet;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_cast::cast::{CastOptions, cast_with_options};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::take::take_record_batch;
use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_common::checksum::crc32c;
use krishiv_common::error::{KrishivError, KrishivStreamStagedFileMissing};
use krishiv_exec::Result;
use krishiv_memory::Reservation;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, SinkId, TaskId};
use serde::{Deserialize, Serialize};

use super::internal;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_root::CheckpointRoot;
use crate::context::StreamTaskContext;
use crate::sink::{PreparedTxn, StreamSinkWriter, TxnPayload};

/// The version of the transaction's JSON and of the files it lists.
pub(super) const FORMAT_VERSION: u8 = 1;

/// A file is written out when it holds this many bytes: one part of a multipart upload is not
/// needed for it, and a task holds no more than this of its rows.
const FILE_BYTES: usize = 32 << 20;

/// The last column of a staged file.
const WEIGHT: &str = "__krishiv_weight";

/// Where the files of a sink are, under the checkpoint root.
pub(super) fn dir(sink_id: &SinkId) -> String {
    format!("sinks/{}/staged", sink_id.as_str())
}

/// The parts of a staged file's name that a clean-up reads.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct StagedName {
    pub(super) generation: u32,
    /// [`WriterId::hex`].
    pub(super) writer: String,
    pub(super) bytes: u64,
}

impl StagedName {
    fn format(
        generation: u32,
        writer: WriterId,
        task: TaskId,
        number: u64,
        bytes: usize,
    ) -> String {
        format!(
            "g{generation}-{}-f{}-p{}-n{number}-b{bytes}.arrow",
            writer.hex(),
            task.fragment,
            task.partition
        )
    }

    /// `None` for a name this sink did not make.
    pub(super) fn parse(name: &str) -> Option<Self> {
        let parts: Vec<&str> = name.strip_suffix(".arrow")?.split('-').collect();
        let [generation, writer, fragment, partition, number, bytes] = parts.as_slice() else {
            return None;
        };
        fragment.strip_prefix('f')?.parse::<u32>().ok()?;
        partition.strip_prefix('p')?.parse::<u32>().ok()?;
        number.strip_prefix('n')?.parse::<u64>().ok()?;
        let hex = writer.len() == 32 && writer.bytes().all(|b| b.is_ascii_hexdigit());
        Some(Self {
            generation: generation.strip_prefix('g')?.parse().ok()?,
            writer: hex.then(|| (*writer).to_owned())?,
            bytes: bytes.strip_prefix('b')?.parse().ok()?,
        })
    }
}

/// One staged file, as a transaction lists it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct StagedFile {
    pub(super) name: String,
    rows: u64,
    crc32c: u32,
}

/// The content of a prepared transaction.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct StagedTxn {
    pub(super) files: Vec<StagedFile>,
}

impl StagedTxn {
    /// The content of `txn`.
    pub(super) fn of(txn: &PreparedTxn) -> Result<Self> {
        let bad = |what: String| {
            internal(format!(
                "the transaction of epoch {} of the sink {} {what}",
                txn.epoch,
                txn.sink_id.as_str()
            ))
        };
        if txn.format_version != FORMAT_VERSION {
            return Err(bad(format!(
                "has format version {}, this build reads {FORMAT_VERSION}",
                txn.format_version
            )));
        }
        let TxnPayload::Inline(json) = &txn.payload else {
            return Err(bad("holds no list of staged files".to_owned()));
        };
        let content: Self =
            serde_json::from_slice(json).map_err(|e| bad(format!("cannot be read: {e}")))?;
        // The names become paths: one of another form could lead out of the sink's folder.
        let mut seen = HashSet::new();
        for file in &content.files {
            if StagedName::parse(&file.name).is_none() || !seen.insert(file.name.as_str()) {
                return Err(bad(format!("lists the file {:?}", file.name)));
            }
        }
        Ok(content)
    }
}

/// The file a task is filling.
struct Open {
    ipc: StreamWriter<Vec<u8>>,
    rows: u64,
}

/// The writer of one task.
pub(super) struct Writer {
    root: CheckpointRoot,
    sink_id: SinkId,
    schema: SchemaRef,
    file_schema: SchemaRef,
    task: TaskId,
    generation: u32,
    writer: WriterId,
    held: Reservation,
    file_bytes: usize,
    open: Option<Open>,
    files: Vec<StagedFile>,
    number: u64,
}

impl Writer {
    pub(super) fn new(
        ctx: &StreamTaskContext,
        root: CheckpointRoot,
        sink_id: SinkId,
        schema: SchemaRef,
    ) -> Self {
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().map(Arc::clone).collect();
        fields.push(Arc::new(Field::new(WEIGHT, DataType::Int64, false)));
        Self {
            root,
            sink_id,
            schema,
            file_schema: Arc::new(Schema::new(fields)),
            task: ctx.task,
            generation: ctx.generation,
            writer: ctx.writer,
            held: ctx.exec.consumer().reservation(),
            file_bytes: FILE_BYTES,
            open: None,
            files: Vec::new(),
            number: 0,
        }
    }

    #[cfg(test)]
    pub(super) fn with_file_bytes(mut self, bytes: usize) -> Self {
        self.file_bytes = bytes;
        self
    }

    /// `batch` in the view's types, with the weight column.
    fn weighted(&self, batch: &Batch) -> Result<RecordBatch> {
        let data = batch.data();
        if data.num_columns() != self.schema.fields().len() {
            return Err(internal(format!(
                "the view has {} columns, its query gave {}",
                self.schema.fields().len(),
                data.num_columns()
            )));
        }
        let strict = CastOptions {
            safe: false,
            ..CastOptions::default()
        };
        let mut columns = Vec::with_capacity(data.num_columns() + 1);
        for (column, field) in data.columns().iter().zip(self.schema.fields()) {
            columns.push(if column.data_type() == field.data_type() {
                Arc::clone(column)
            } else {
                cast_with_options(column, field.data_type(), &strict).map_err(|e| {
                    internal(format!("the column {} of the view: {e}", field.name()))
                })?
            });
        }
        columns.push(Arc::new(match batch.weights() {
            Weights::Const(w) => Int64Array::from_value(*w, data.num_rows()),
            Weights::Column(c) => c.clone(),
        }));
        RecordBatch::try_new(Arc::clone(&self.file_schema), columns)
            .map_err(|e| internal(format!("the rows of the view: {e}")))
    }

    async fn stage(&mut self, batch: &Batch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let rows = self.weighted(batch)?;
        // The rows themselves, not the buffers they are slices of.
        let need = rows
            .columns()
            .iter()
            .map(|c| {
                c.to_data()
                    .get_slice_memory_size()
                    .unwrap_or_else(|_| c.get_array_memory_size())
            })
            .fold(0, usize::saturating_add);
        if self.held.try_grow(need).is_err() {
            // The cheapest memory to give back is this task's own.
            self.flush().await?;
            self.held.grow(need).await.map_err(KrishivError::from)?;
        }
        let mut open = match self.open.take() {
            Some(open) => open,
            None => Open {
                ipc: StreamWriter::try_new(Vec::new(), &self.file_schema).map_err(encoding)?,
                rows: 0,
            },
        };
        open.ipc.write(&rows).map_err(encoding)?;
        open.rows = open.rows.saturating_add(rows.num_rows() as u64);
        let (len, capacity) = (open.ipc.get_ref().len(), open.ipc.get_ref().capacity());
        self.open = Some(open);
        let held = self.held.size();
        if held > capacity {
            self.held.shrink(held - capacity);
        } else if self.held.try_grow(capacity - held).is_err() {
            return self.flush().await;
        }
        if len >= self.file_bytes {
            self.flush().await?;
        }
        Ok(())
    }

    /// Writes the open file out.
    async fn flush(&mut self) -> Result<()> {
        if let Some(open) = self.open.take() {
            let bytes = open.ipc.into_inner().map_err(encoding)?;
            let name = StagedName::format(
                self.generation,
                self.writer,
                self.task,
                self.number,
                bytes.len(),
            );
            self.number = self.number.saturating_add(1);
            let crc32c = crc32c(&bytes);
            let path = format!("{}/{name}", dir(&self.sink_id));
            self.root.create(&path, bytes).await?;
            self.files.push(StagedFile {
                name,
                rows: open.rows,
                crc32c,
            });
        }
        self.held.shrink(self.held.size());
        Ok(())
    }
}

impl StreamSinkWriter for Writer {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.stage(batch).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        async move {
            self.flush().await?;
            let content = StagedTxn {
                files: std::mem::take(&mut self.files),
            };
            let json = serde_json::to_vec(&content)
                .map_err(|e| internal(format!("the list of staged files: {e}")))?;
            Ok(PreparedTxn {
                sink_id: self.sink_id.clone(),
                epoch,
                generation: self.generation,
                format_version: FORMAT_VERSION,
                has_file_actions: !content.files.is_empty(),
                payload: TxnPayload::Inline(json.into()),
            })
        }
        .boxed()
    }
}

/// The rows of one staged file of `txn`, in the view's `schema`, paid for by `held`.
pub(super) async fn read(
    root: &CheckpointRoot,
    mv: &str,
    txn: &PreparedTxn,
    file: &StagedFile,
    schema: &SchemaRef,
    held: &mut Reservation,
) -> Result<Vec<Batch>> {
    let path = format!("{}/{}", dir(&txn.sink_id), file.name);
    let size = StagedName::parse(&file.name).map_or(0, |n| n.bytes);
    // The file, and as much again for the rows read from it.
    let raw = usize::try_from(size).unwrap_or(usize::MAX);
    let paid = raw.saturating_mul(2);
    held.grow(paid).await.map_err(KrishivError::from)?;
    let Some(bytes) = root.get(&path).await? else {
        return Err(KrishivStreamStagedFileMissing {
            epoch: txn.epoch.to_string(),
            table: mv.to_owned(),
            count: "1".to_owned(),
            path,
        }
        .into());
    };
    if bytes.len() != raw || crc32c(&bytes) != file.crc32c {
        return Err(internal(format!(
            "the staged file {path} of {mv} does not have the {size} bytes that were written"
        )));
    }
    let damaged = |what: String| internal(format!("the staged file {path} of {mv}: {what}"));
    let reader =
        StreamReader::try_new(Cursor::new(&bytes), None).map_err(|e| damaged(e.to_string()))?;
    let (mut out, mut rows, mut decoded) = (Vec::new(), 0_u64, 0_usize);
    for batch in reader {
        let batch = batch.map_err(|e| damaged(e.to_string()))?;
        rows = rows.saturating_add(batch.num_rows() as u64);
        let batch = unweighted(&batch, schema).map_err(damaged)?;
        decoded = decoded.saturating_add(memory(&batch));
        out.push(batch);
    }
    if rows != file.rows {
        return Err(damaged(format!("{rows} rows instead of {}", file.rows)));
    }
    if decoded > paid {
        held.grow(decoded - paid)
            .await
            .map_err(KrishivError::from)?;
    } else {
        held.shrink(paid - decoded);
    }
    Ok(out)
}

/// A staged batch without its weight column, in buffers of its own: those of a decoded batch are
/// slices of one buffer, which every column would count as its size.
fn unweighted(batch: &RecordBatch, schema: &SchemaRef) -> Result<Batch, String> {
    let n = u32::try_from(batch.num_rows()).map_err(|_| "a batch past 2^32 rows".to_owned())?;
    let all = UInt32Array::from_iter_values(0..n);
    let own = take_record_batch(batch, &all).map_err(|e| e.to_string())?;
    let (weights, columns) = own.columns().split_last().ok_or("no weight column")?;
    let weights = weights
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("no weight column")?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    let data = RecordBatch::try_new_with_options(Arc::clone(schema), columns.to_vec(), &options)
        .map_err(|e| e.to_string())?;
    Batch::with_weights(data, Weights::Column(weights.clone())).map_err(|e| e.to_string())
}

/// The bytes `batch` holds.
pub(super) fn memory(batch: &Batch) -> usize {
    let weights = match batch.weights() {
        Weights::Const(_) => 0,
        Weights::Column(c) => c.get_array_memory_size(),
    };
    batch.data().get_array_memory_size().saturating_add(weights)
}

#[expect(clippy::needless_pass_by_value, reason = "for `map_err`")]
fn encoding(e: arrow_schema::ArrowError) -> KrishivError {
    internal(format!("cannot encode the staged rows of a view: {e}"))
}
