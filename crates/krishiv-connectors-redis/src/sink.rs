// SPDX-License-Identifier: Apache-2.0
//! The Redis Streams sink: every row is one entry, added with `XADD` under an id that the server gives.
//!
//! Delivery is at least once. A writer waits for the answer to every entry before it reports an epoch as prepared, and
//! an epoch that runs again adds its entries again. When a connection breaks, everything from the first entry without an
//! answer on is sent again: the entries of one task keep their order, and some can be there twice.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, ListArray, RecordBatch, StringViewArray, StructArray,
};
use arrow_schema::DataType;
use futures::future::{BoxFuture, ready};
use futures::{FutureExt, StreamExt, TryStreamExt};
use krishiv_common::error::{KrishivError, KrishivRedisClientError};
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
    TxnPayload,
};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use redis::Cmd;
use tokio::time::Instant;

use crate::client::{RedisClient, pause};
use crate::error::RedisFailure;
use crate::options::{SinkOptions, client_error, internal};

/// A writer sends what it holds from this many entries on, or from [`FLUSH_BYTES`].
const FLUSH_RECORDS: usize = 2_000;
const FLUSH_BYTES: usize = 20 << 20;
/// Keys that one writer writes to at a time.
const IN_FLIGHT: usize = 4;

/// The Redis Streams sink.
///
/// Rows have the column `value` (BINARY or STRING), written as the field that `valueField` names, or `fields`
/// (ARRAY<STRUCT<key STRING, value BINARY>>), or both, and if wanted `stream` (STRING), the key to write to instead of
/// `streamKey`. Names ignore case; other columns are not written.
#[derive(Debug, Clone)]
pub struct RedisSink {
    sink_id: SinkId,
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    client: RedisClient,
    options: SinkOptions,
}

impl RedisSink {
    /// A sink of `options` (names ignore case). It connects at the first write, and only to servers that `scope` allows.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` naming the option.
    pub fn try_new(
        sink_id: SinkId,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let options = SinkOptions::parse(options)?;
        let client = RedisClient::new(options.connection.client.clone(), scope);
        Ok(Self {
            sink_id,
            shared: Arc::new(Shared { client, options }),
        })
    }

    fn task_writer(&self, generation: u32) -> RedisWriter {
        RedisWriter {
            sink_id: self.sink_id.clone(),
            shared: Arc::clone(&self.shared),
            generation,
            commands: BTreeMap::new(),
            count: 0,
            bytes: 0,
            unfinished: false,
        }
    }
}

impl StreamSink for RedisSink {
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

struct RedisWriter {
    sink_id: SinkId,
    shared: Arc<Shared>,
    generation: u32,
    /// The entries held, by the key they go to.
    commands: BTreeMap<String, Vec<Cmd>>,
    /// How many `commands` holds, and their size.
    count: usize,
    bytes: usize,
    /// A call failed or was dropped half way, so rows it was given may not be written.
    unfinished: bool,
}

impl RedisWriter {
    /// Marks the writer unfinished until the call that starts now has succeeded.
    fn begin(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.unfinished, true) {
            return Err(internal(
                "the Redis sink's writer was used again after a write that did not finish",
            ));
        }
        Ok(())
    }

    async fn add(&mut self, batch: &Batch) -> Result<()> {
        self.begin()?;
        if batch.num_rows() > 0 {
            if !matches!(batch.weights(), Weights::Const(1)) {
                return Err(internal("the Redis sink was given rows with weights"));
            }
            let columns = Columns::of(batch.data())?;
            for row in 0..batch.num_rows() {
                let (key, command) = columns.entry(row, &self.shared.options)?;
                self.bytes += command.get_packed_command().len();
                self.count += 1;
                match self.commands.get_mut(key) {
                    Some(commands) => commands.push(command),
                    None => {
                        self.commands.insert(key.to_owned(), vec![command]);
                    }
                }
                if self.count >= FLUSH_RECORDS || self.bytes >= FLUSH_BYTES {
                    self.flush().await?;
                }
            }
        }
        self.unfinished = false;
        Ok(())
    }

    async fn finish(&mut self, epoch: EpochId) -> Result<PreparedTxn> {
        self.begin()?;
        self.flush().await?;
        self.unfinished = false;
        Ok(PreparedTxn {
            sink_id: self.sink_id.clone(),
            epoch,
            generation: self.generation,
            format_version: 0,
            has_file_actions: false,
            payload: TxnPayload::None,
        })
    }

    /// Writes all entries held, and waits until the servers have them.
    async fn flush(&mut self) -> Result<()> {
        self.count = 0;
        self.bytes = 0;
        futures::stream::iter(std::mem::take(&mut self.commands))
            .map(|(key, commands)| Arc::clone(&self.shared).send(key, commands))
            .buffer_unordered(IN_FLIGHT)
            .try_collect::<()>()
            .await
    }
}

impl StreamSinkWriter for RedisWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.add(batch).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        self.finish(epoch).boxed()
    }
}

impl Shared {
    /// Adds one key's entries in order. After a failure that can pass, everything from the first entry without an answer
    /// on is sent again.
    async fn send(self: Arc<Self>, key: String, mut commands: Vec<Cmd>) -> Result<()> {
        const WRITE: &str = "write entries";
        let deadline = Instant::now() + self.options.delivery_timeout;
        let mut last = RedisFailure::Timeout;
        let mut attempt = 1_u32;
        loop {
            let answer =
                tokio::time::timeout_at(deadline, self.client.write(&key, &commands)).await;
            let (done, error) = match answer {
                // Why the attempt before failed says more than that the time is up.
                Err(_) => return Err(client_error(WRITE, &last)),
                Ok(Ok(_)) => return Ok(()),
                Ok(Err(failed)) => failed,
            };
            commands.drain(..done.min(commands.len()));
            let pause = pause(attempt);
            if !error.is_transient() || Instant::now() + pause >= deadline {
                return Err(client_error(WRITE, &error));
            }
            tokio::time::sleep(pause).await;
            last = error;
            attempt = attempt.saturating_add(1);
        }
    }
}

/// The columns the sink writes.
struct Columns {
    value: Option<BinaryViewArray>,
    fields: Option<Fields>,
    stream: Option<StringViewArray>,
}

/// The column `fields`: each row's range of names and values.
struct Fields {
    rows: ListArray,
    items: StructArray,
    names: StringViewArray,
    values: BinaryViewArray,
}

impl Columns {
    fn of(batch: &RecordBatch) -> Result<Self> {
        let value = column(batch, "value")?;
        let fields = column(batch, "fields")?;
        if value.is_none() && fields.is_none() {
            return Err(bad_rows("there is no column `value` or `fields`"));
        }
        Ok(Self {
            value: value.map(|c| binary(c, "value")).transpose()?,
            fields: fields.map(Fields::of).transpose()?,
            stream: column(batch, "stream")?
                .map(|c| text(c, "stream"))
                .transpose()?,
        })
    }

    /// The key one row goes to and the command that adds it; an error names the column and never what is in it.
    fn entry<'a>(&'a self, row: usize, options: &'a SinkOptions) -> Result<(&'a str, Cmd)> {
        let stream = self.stream.as_ref().filter(|c| c.is_valid(row));
        let key = stream.map_or(options.connection.stream.as_str(), |c| c.value(row));
        if key.is_empty() {
            return Err(bad_rows("a value of the column `stream` is empty"));
        }
        let mut command = redis::cmd("XADD");
        command.arg(key);
        if let Some(length) = options.max_length {
            command.arg("MAXLEN").arg("~").arg(length);
        }
        command.arg("*");
        let mut empty = true;
        if let Some(value) = self.value.as_ref().filter(|c| c.is_valid(row)) {
            command.arg(&options.value_field).arg(value.value(row));
            empty = false;
        }
        if let Some(fields) = &self.fields {
            empty &= !fields.add(row, &mut command)?;
        }
        if empty {
            return Err(bad_rows(
                "a row has neither a `value` nor `fields`, and Redis takes no empty entry",
            ));
        }
        Ok((key, command))
    }
}

impl Fields {
    fn of(column: &ArrayRef) -> Result<Self> {
        let bad =
            || bad_rows("the column `fields` is not an ARRAY<STRUCT<key STRING, value BINARY>>");
        let rows = column
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(bad)?;
        let items = rows.values().as_any().downcast_ref::<StructArray>();
        let items = items.ok_or_else(bad)?;
        let names = items.column_by_name("key").ok_or_else(bad)?;
        let values = items.column_by_name("value").ok_or_else(bad)?;
        Ok(Self {
            names: text(names, "fields.key")?,
            values: binary(values, "fields.value")?,
            items: items.clone(),
            rows: rows.clone(),
        })
    }

    /// Adds the names and values of `row` to `command`, and tells whether there were any.
    fn add(&self, row: usize, command: &mut Cmd) -> Result<bool> {
        if self.rows.is_null(row) {
            return Ok(false);
        }
        let offsets = self.rows.value_offsets();
        let bound = |i: usize| offsets.get(i).and_then(|o| usize::try_from(*o).ok());
        let range = bound(row).zip(bound(row + 1));
        let (from, to) = range.ok_or_else(|| internal("a list of the Redis sink has no end"))?;
        for i in from..to {
            if self.items.is_null(i) || self.names.is_null(i) || self.values.is_null(i) {
                return Err(bad_rows("an element of the column `fields` holds a NULL"));
            }
            command.arg(self.names.value(i)).arg(self.values.value(i));
        }
        Ok(from < to)
    }
}

/// The column `name`: the one of exactly that name, else the only one that differs in case alone.
fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<Option<&'a ArrayRef>> {
    if let Some(column) = batch.column_by_name(name) {
        return Ok(Some(column));
    }
    let schema = batch.schema_ref();
    let mut found = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .filter(|(field, _)| field.name().eq_ignore_ascii_case(name))
        .map(|(_, column)| column);
    match (found.next(), found.next()) {
        (Some(_), Some(_)) => Err(bad_rows(&format!(
            "more than one column is named `{name}` when case is ignored"
        ))),
        (first, _) => Ok(first),
    }
}

fn is_text(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
        DataType::Dictionary(_, value) => is_text(value),
        _ => false,
    }
}

fn is_binary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => true,
        DataType::Dictionary(_, value) => is_binary(value),
        _ => false,
    }
}

fn text(column: &ArrayRef, name: &str) -> Result<StringViewArray> {
    let cast = is_text(column.data_type())
        .then(|| arrow_cast::cast(column, &DataType::Utf8View).ok())
        .flatten();
    cast.as_ref()
        .and_then(|c| c.as_any().downcast_ref::<StringViewArray>())
        .cloned()
        .ok_or_else(|| bad_rows(&format!("the column `{name}` is not a STRING")))
}

fn binary(column: &ArrayRef, name: &str) -> Result<BinaryViewArray> {
    if is_text(column.data_type()) {
        return Ok(text(column, name)?.to_binary_view());
    }
    let cast = is_binary(column.data_type())
        .then(|| arrow_cast::cast(column, &DataType::BinaryView).ok())
        .flatten();
    cast.as_ref()
        .and_then(|c| c.as_any().downcast_ref::<BinaryViewArray>())
        .cloned()
        .ok_or_else(|| bad_rows(&format!("the column `{name}` is not BINARY or STRING")))
}

fn bad_rows(reason: &str) -> KrishivError {
    KrishivRedisClientError {
        operation: "turn rows into entries".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
