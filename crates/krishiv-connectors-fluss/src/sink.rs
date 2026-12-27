// SPDX-License-Identifier: Apache-2.0
//! The Fluss sink: rows are appended to a log table.
//!
//! Delivery is at least once. A writer waits until the servers have every batch before it reports an epoch as prepared,
//! and an epoch that runs again appends its rows again. The rows of one task and bucket are appended in order.
//!
//! The table decides the types: a value that the table's type cannot hold exactly is an error, never a changed value.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType as ArrowType, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use bytes::Bytes;
use futures::future::{BoxFuture, ready};
use futures::{FutureExt, StreamExt, TryStreamExt};
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
    TxnPayload,
};
use krishiv_types::DataType;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use crate::bucket::{bucket, partition_text, put_key};
use crate::client::{Bucket, Client, Table};
use crate::error::{FlussError, TABLE_NOT_EXIST};
use crate::log::encode;
use crate::options::{SinkOptions, client_error, internal};
use crate::schema::{Column, Description};
use crate::source::PARALLEL;

/// A writer sends what it holds from this many bytes on.
const FLUSH_BYTES: usize = 20 << 20;
/// About the most bytes of one batch in the log, before compression.
const BATCH_BYTES: usize = 2 << 20;

/// The Fluss sink. It appends to a log table that exists.
///
/// Rows have the table's columns, in any order; names ignore case. The partition of a row must exist.
#[derive(Debug, Clone)]
pub struct FlussSink {
    sink_id: SinkId,
    client: Arc<Client>,
    options: Arc<SinkOptions>,
}

impl FlussSink {
    /// A sink with the options of `writeStream.format("fluss")`.
    ///
    /// # Errors
    /// When an option is unknown, missing or not valid.
    pub fn try_new(
        sink_id: SinkId,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let options = SinkOptions::parse(options)?;
        let client = Client::new(options.connection.clone(), scope)
            .map_err(|e| client_error("read the certificates", &e))?;
        Ok(Self {
            sink_id,
            client: Arc::new(client),
            options: Arc::new(options),
        })
    }

    fn task_writer(&self, generation: u32) -> FlussWriter {
        FlussWriter {
            sink: self.clone(),
            generation,
            target: None,
            table_id: None,
            waiting: BTreeMap::new(),
            bytes: 0,
            // Not every task starts with the same bucket.
            turn: (crate::connect::random() >> 33) as u32,
            unfinished: false,
        }
    }
}

impl StreamSink for FlussSink {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceRow
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(Box::new(self.task_writer(ctx.generation)))
    }

    fn commit(
        &self,
        _key: StreamCommit,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        ready(Ok(StreamCommitOutcome::NoOp)).boxed()
    }

    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _generation: u32,
        _committed_through: Option<EpochId>,
        _floor: Option<(u32, EpochId)>,
        _keep: &'a [PreparedTxn],
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }
}

fn unsupported(text: String) -> FlussError {
    FlussError::Unsupported(text)
}

/// The table as it was at the first rows of an epoch.
struct Target {
    table: Table,
    schema_id: i32,
    description: Description,
    stored: SchemaRef,
    /// The places of the key's columns in the table.
    partition_key: Vec<usize>,
    bucket_key: Vec<usize>,
    /// The id and the number of buckets of each partition, by its name.
    partitions: HashMap<String, (i64, i32)>,
}

impl Target {
    async fn open(client: &Client, options: &SinkOptions) -> Result<Self, FlussError> {
        let info = client.table(&options.table).await?;
        let description = Description::parse(&info.table_json)?;
        if !description.bucket_key.is_empty() && description.lake_buckets {
            return Err(unsupported(
                "the table has a bucket key and the property `table.datalake.format`, whose rule for buckets is not supported"
                    .to_owned(),
            ));
        }
        let columns = &description.columns.columns;
        // The description was refused if a key is not one of the columns.
        let places = |key: &[String]| {
            key.iter()
                .filter_map(|name| columns.iter().position(|c| c.name == *name))
                .collect::<Vec<_>>()
        };
        let mut target = Self {
            table: Table {
                path: options.table.clone(),
                id: info.table_id,
            },
            schema_id: info.schema_id,
            stored: description.columns.stored(),
            partition_key: places(&description.partition_key),
            bucket_key: places(&description.bucket_key),
            description,
            partitions: HashMap::new(),
        };
        target.list(client).await?;
        Ok(target)
    }

    /// Asks which partitions there are.
    async fn list(&mut self, client: &Client) -> Result<(), FlussError> {
        if self.partition_key.is_empty() {
            return Ok(());
        }
        let found = client.partitions(&self.table.path).await?;
        self.partitions = found
            .into_iter()
            .map(|partition| {
                let values = partition.partition_spec.partition_key_values;
                let name = values
                    .into_iter()
                    .map(|v| v.value)
                    .collect::<Vec<_>>()
                    .join("$");
                let buckets = partition.bucket_count.unwrap_or(self.description.buckets);
                (name, (partition.partition_id, buckets))
            })
            .collect();
        Ok(())
    }

    /// `rows` with the columns, the order and the types of the log.
    fn store(&self, rows: &RecordBatch) -> Result<RecordBatch, FlussError> {
        let schema = rows.schema();
        let mut used = vec![false; schema.fields().len()];
        let mut columns = Vec::with_capacity(self.stored.fields().len());
        for column in &self.description.columns.columns {
            let at = find(&schema, column)?;
            if std::mem::replace(&mut used[at], true) {
                return Err(unsupported(format!(
                    "the table has two columns for the rows' column `{}`",
                    schema.field(at).name()
                )));
            }
            columns.push(convert(rows.column(at), column)?);
        }
        if let Some(at) = used.iter().position(|used| !used) {
            return Err(unsupported(format!(
                "the rows have the column `{}`, which the table does not have",
                schema.field(at).name()
            )));
        }
        RecordBatch::try_new(Arc::clone(&self.stored), columns).map_err(bad_value)
    }

    /// The names of the partitions of the rows; empty when the table has none.
    fn names(&self, rows: &RecordBatch) -> Result<Vec<String>, FlussError> {
        if self.partition_key.is_empty() {
            return Ok(Vec::new());
        }
        (0..rows.num_rows())
            .map(|row| {
                let values = self.partition_key.iter();
                let values = values.map(|at| partition_text(rows.column(*at), row));
                Ok(values.collect::<Result<Vec<_>, _>>()?.join("$"))
            })
            .collect()
    }

    /// The bucket of a row; `turn` chooses it when the table has no bucket key.
    fn bucket(
        &self,
        rows: &RecordBatch,
        row: usize,
        name: Option<&String>,
        turn: u32,
        key: &mut Vec<u8>,
    ) -> Result<Bucket, FlussError> {
        let (partition, buckets) = match name {
            None => (None, self.description.buckets),
            Some(name) => {
                let (id, buckets) = self.partitions.get(name).ok_or_else(|| {
                    unsupported("the partition of a row does not exist; create it first".to_owned())
                })?;
                (Some((*id, name.clone())), *buckets)
            }
        };
        let number = if self.bucket_key.is_empty() {
            (turn % buckets.max(1).cast_unsigned()).cast_signed()
        } else {
            key.clear();
            for at in &self.bucket_key {
                put_key(rows.column(*at), row, key)?;
            }
            bucket(key, buckets)
        };
        Ok(Bucket { partition, number })
    }

    /// The rows of each bucket, in their order.
    fn split(
        &self,
        rows: &RecordBatch,
        names: &[String],
        turn: u32,
    ) -> Result<Vec<(Bucket, RecordBatch)>, FlussError> {
        let mut key = Vec::new();
        if names.is_empty() && self.bucket_key.is_empty() {
            return Ok(vec![(
                self.bucket(rows, 0, None, turn, &mut key)?,
                rows.clone(),
            )]);
        }
        let mut found = BTreeMap::<Bucket, Vec<u32>>::new();
        for (row, number) in (0..rows.num_rows()).zip(0_u32..) {
            let bucket = self.bucket(rows, row, names.get(row), turn, &mut key)?;
            found.entry(bucket).or_default().push(number);
        }
        found
            .into_iter()
            .map(|(bucket, of)| {
                let part = take_record_batch(rows, &UInt32Array::from(of)).map_err(bad_value)?;
                Ok((bucket, part))
            })
            .collect()
    }
}

/// The place of the table's `column` in the rows: the same name, or else the only one that differs in case.
fn find(rows: &SchemaRef, column: &Column) -> Result<usize, FlussError> {
    let places = |same: &dyn Fn(&str) -> bool| {
        let fields = rows.fields().iter().enumerate();
        fields
            .filter(|(_, f)| same(f.name()))
            .map(|(at, _)| at)
            .collect::<Vec<_>>()
    };
    let mut found = places(&|name| name == column.name);
    if found.is_empty() {
        let lower = column.name.to_lowercase();
        found = places(&|name| name.to_lowercase() == lower);
    }
    match found[..] {
        [at] => Ok(at),
        [] => Err(unsupported(format!(
            "the rows lack the table's column `{}`",
            column.name
        ))),
        _ => Err(unsupported(format!(
            "the rows have more than one column `{}`",
            column.name
        ))),
    }
}

/// The error for a value that is not one of the table's type. The library's words can have the value.
#[expect(clippy::needless_pass_by_value, reason = "passed to `map_err`")]
fn bad_value(error: ArrowError) -> FlussError {
    FlussError::Client {
        reason: "a value does not fit the type of the table's column",
        detail: error.to_string(),
    }
}

/// `values` as the log stores them.
fn convert(values: &ArrayRef, column: &Column) -> Result<ArrayRef, FlussError> {
    let given = DataType::from_arrow(values.data_type()).ok();
    if !given.is_some_and(|given| given.equals_ignore_nullability(&column.shown)) {
        return Err(unsupported(format!(
            "the column `{}` has another type in the rows than in the table",
            column.name
        )));
    }
    if !column.nullable && values.null_count() > 0 {
        return Err(unsupported(format!(
            "the column `{}` is NULL in a row, and the table does not allow that",
            column.name
        )));
    }
    if *values.data_type() == column.stored {
        return Ok(Arc::clone(values));
    }
    let cast = |values: &ArrayRef, to: &ArrowType| {
        // A value that does not fit is an error, not a NULL.
        let options = CastOptions {
            safe: false,
            ..CastOptions::default()
        };
        cast_with_options(values, to, &options).map_err(bad_value)
    };
    match &column.stored {
        ArrowType::Utf8 | ArrowType::Binary => cast(values, &column.stored),
        ArrowType::FixedSizeBinary(_) => cast(&cast(values, &ArrowType::Binary)?, &column.stored),
        stored => {
            let done = cast(values, stored)?;
            // The cast cuts what a coarser unit of time cannot hold.
            if cast(&done, values.data_type())?.as_ref() != values.as_ref() {
                return Err(unsupported(format!(
                    "a value of the column `{}` has more digits than the table's type",
                    column.name
                )));
            }
            Ok(done)
        }
    }
}

fn size(rows: &RecordBatch) -> usize {
    let columns = rows.columns().iter();
    let sizes = columns.map(|c| {
        c.to_data()
            .get_slice_memory_size()
            .unwrap_or_else(|_| c.get_array_memory_size())
    });
    sizes.sum()
}

/// Cuts `parts` into batches of about [`BATCH_BYTES`] and encodes them.
fn batches(parts: &[RecordBatch], target: &Target) -> Result<Vec<Bytes>, FlussError> {
    let mut done = Vec::new();
    let mut open = Vec::new();
    let mut bytes = 0;
    let close = |open: &mut Vec<RecordBatch>| {
        let rows = concat_batches(&target.stored, open.iter()).map_err(bad_value)?;
        open.clear();
        encode(&rows, target.schema_id, target.description.compression)
    };
    for part in parts {
        let pieces = size(part).div_ceil(BATCH_BYTES).max(1);
        let rows = part.num_rows().div_ceil(pieces).max(1);
        for from in (0..part.num_rows()).step_by(rows) {
            let piece = part.slice(from, rows.min(part.num_rows() - from));
            let more = size(&piece);
            if !open.is_empty() && bytes + more > BATCH_BYTES {
                done.push(close(&mut open)?);
                bytes = 0;
            }
            bytes += more;
            open.push(piece);
        }
    }
    if !open.is_empty() {
        done.push(close(&mut open)?);
    }
    Ok(done)
}

struct FlussWriter {
    sink: FlussSink,
    generation: u32,
    /// Asked again in each epoch, so that a new column or partition is seen.
    target: Option<Target>,
    /// The table this writer began with. One made again under the same name is another table.
    table_id: Option<i64>,
    waiting: BTreeMap<Bucket, Vec<RecordBatch>>,
    /// The size of the rows that wait.
    bytes: usize,
    /// Chooses the bucket of the next rows when the table has no bucket key.
    turn: u32,
    /// A call failed or was dropped half way, so rows it was given may not be written.
    unfinished: bool,
}

impl FlussWriter {
    /// Marks the writer unfinished until the call that starts now has succeeded.
    fn begin(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.unfinished, true) {
            return Err(internal(
                "the Fluss sink's writer was used again after a write that did not finish",
            ));
        }
        Ok(())
    }

    async fn add(&mut self, batch: &Batch) -> Result<()> {
        self.begin()?;
        if batch.num_rows() > 0 {
            if !matches!(batch.weights(), Weights::Const(1)) {
                return Err(internal("the Fluss sink was given rows with weights"));
            }
            self.route(batch.data())
                .await
                .map_err(|e| client_error("prepare rows for the table", &e))?;
            if self.bytes >= FLUSH_BYTES {
                self.flush().await?;
            }
        }
        self.unfinished = false;
        Ok(())
    }

    async fn route(&mut self, rows: &RecordBatch) -> Result<(), FlussError> {
        let client = &self.sink.client;
        let target = match &mut self.target {
            Some(target) => target,
            None => {
                let target = Target::open(client, &self.sink.options).await?;
                if *self.table_id.get_or_insert(target.table.id) != target.table.id {
                    return Err(FlussError::service(TABLE_NOT_EXIST, ""));
                }
                self.target.insert(target)
            }
        };
        let rows = target.store(rows)?;
        let names = target.names(&rows)?;
        if names
            .iter()
            .any(|name| !target.partitions.contains_key(name))
        {
            target.list(client).await?;
        }
        self.turn = self.turn.wrapping_add(1);
        for (bucket, part) in target.split(&rows, &names, self.turn)? {
            self.bytes += size(&part);
            self.waiting.entry(bucket).or_default().push(part);
        }
        Ok(())
    }

    async fn finish(&mut self, epoch: EpochId) -> Result<PreparedTxn> {
        self.begin()?;
        self.flush().await?;
        self.target = None;
        self.unfinished = false;
        Ok(PreparedTxn {
            sink_id: self.sink.sink_id.clone(),
            epoch,
            generation: self.generation,
            format_version: 0,
            has_file_actions: false,
            payload: TxnPayload::None,
        })
    }

    /// Appends all rows held, and waits until the servers have them.
    async fn flush(&mut self) -> Result<()> {
        self.bytes = 0;
        let waiting = std::mem::take(&mut self.waiting);
        let Some(target) = &self.target else {
            return Ok(());
        };
        let client = &self.sink.client;
        let writes = waiting.into_iter().map(|(bucket, parts)| {
            async move {
                for records in batches(&parts, target)? {
                    client.append(&target.table, &bucket, records).await?;
                }
                Ok(())
            }
            .boxed()
        });
        // Collected first: the compiler cannot prove a lazy map of borrowing futures `Send`.
        let writes: Vec<BoxFuture<'_, Result<(), FlussError>>> = writes.collect();
        futures::stream::iter(writes)
            .buffer_unordered(PARALLEL)
            .try_collect::<()>()
            .await
            .map_err(|e| client_error("append to the table", &e))
    }
}

impl StreamSinkWriter for FlussWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.add(batch).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        self.finish(epoch).boxed()
    }
}

#[cfg(test)]
mod tests;
