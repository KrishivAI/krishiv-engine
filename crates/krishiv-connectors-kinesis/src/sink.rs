// SPDX-License-Identifier: Apache-2.0
//! The Kinesis sink: every row is one record, written with `PutRecords`.
//!
//! Delivery is at least once. A writer waits for the answer to every record before it reports an epoch as prepared, and
//! an epoch that runs again writes its records again. Only the records that the service refused are sent again, which
//! can put a record behind a later one of its partition key; `ordered` = `true` prevents that within one task.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};

use arrow_array::{Array, ArrayRef, BinaryViewArray, RecordBatch, StringViewArray};
use arrow_schema::DataType;
use bytes::Bytes;
use futures::future::{BoxFuture, ready};
use futures::{FutureExt, StreamExt, TryStreamExt};
use krishiv_common::error::{KrishivError, KrishivKinesisClientError};
use krishiv_exec::Result;
use krishiv_store::PolicyConnector;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
    TxnPayload,
};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use tokio::time::Instant;

use crate::api::{MAX_PUT_RECORDS, PutOutcome, PutRecord};
use crate::client::{CredentialsProvider, KinesisClient, error_code, pause};
use crate::error::KinesisError;
use crate::options::{SinkOptions, client_error, internal};

/// A writer sends what it holds from this many records on, or from [`FLUSH_BYTES`].
const FLUSH_RECORDS: usize = 2_000;
const FLUSH_BYTES: usize = 20 << 20;
/// The aim for one request; the service takes 10 MiB. One larger record goes alone.
const REQUEST_BYTES: usize = 5 << 20;
/// Requests of one writer at a time.
const IN_FLIGHT: usize = 4;
/// The largest record of a stream whose limit was not raised.
const DEFAULT_RECORD_BYTES: usize = 1 << 20;
/// The longest partition key, in characters.
const MAX_KEY_CHARS: usize = 256;

/// The Kinesis sink.
///
/// Rows have the columns `data` (BINARY or STRING), `partitionKey` (STRING) and, if wanted, `explicitHashKey` (STRING,
/// a decimal number below 2^128). Names ignore case; other columns are not written.
#[derive(Debug, Clone)]
pub struct KinesisSink {
    sink_id: SinkId,
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    client: KinesisClient,
    options: SinkOptions,
    /// The stream's largest record, once it was asked for.
    record_limit: OnceLock<RecordLimit>,
}

/// The largest record, its key included.
#[derive(Debug, Clone, Copy)]
struct RecordLimit {
    bytes: usize,
    /// The stream could not be asked.
    assumed: bool,
}

impl KinesisSink {
    /// A sink of `options` (names ignore case), which connects through `connector`. `credentials` is used when the
    /// options hold no access key.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` naming the option, or `KRISHIV_KINESIS_CLIENT_ERROR`.
    pub fn try_new(
        sink_id: SinkId,
        options: &BTreeMap<String, String>,
        connector: &PolicyConnector,
        credentials: Option<Arc<dyn CredentialsProvider>>,
    ) -> Result<Self> {
        let options = SinkOptions::parse(options)?;
        let client = options.connection.open(connector, credentials)?;
        Ok(Self {
            sink_id,
            shared: Arc::new(Shared {
                client,
                options,
                record_limit: OnceLock::new(),
            }),
        })
    }

    fn task_writer(&self, generation: u32) -> KinesisWriter {
        KinesisWriter {
            sink_id: self.sink_id.clone(),
            shared: Arc::clone(&self.shared),
            generation,
            records: Vec::new(),
            bytes: 0,
            unfinished: false,
        }
    }
}

impl StreamSink for KinesisSink {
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

struct KinesisWriter {
    sink_id: SinkId,
    shared: Arc<Shared>,
    generation: u32,
    records: Vec<PutRecord>,
    /// The size of `records`.
    bytes: usize,
    /// A call failed or was dropped half way, so rows it was given may not be written.
    unfinished: bool,
}

impl KinesisWriter {
    /// Marks the writer unfinished until the call that starts now has succeeded.
    fn begin(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.unfinished, true) {
            return Err(internal(
                "the Kinesis sink's writer was used again after a write that did not finish",
            ));
        }
        Ok(())
    }

    async fn add(&mut self, batch: &Batch) -> Result<()> {
        self.begin()?;
        if batch.num_rows() > 0 {
            if !matches!(batch.weights(), Weights::Const(1)) {
                return Err(internal("the Kinesis sink was given rows with weights"));
            }
            let limit = self.shared.record_limit().await?;
            let columns = Columns::of(batch.data())?;
            for row in 0..batch.num_rows() {
                let record = columns.record(row, limit)?;
                self.bytes += size(&record);
                self.records.push(record);
                if self.records.len() >= FLUSH_RECORDS || self.bytes >= FLUSH_BYTES {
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

    /// Writes all records held, and waits until the service has them.
    async fn flush(&mut self) -> Result<()> {
        let records = std::mem::take(&mut self.records);
        self.bytes = 0;
        let rounds = if self.shared.options.ordered {
            rounds(records)
        } else {
            vec![records]
        };
        for round in rounds {
            futures::stream::iter(requests(round))
                .map(|request| Arc::clone(&self.shared).send(request))
                .buffer_unordered(IN_FLIGHT)
                .try_collect::<()>()
                .await?;
        }
        Ok(())
    }
}

impl StreamSinkWriter for KinesisWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.add(batch).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        self.finish(epoch).boxed()
    }
}

impl Shared {
    /// The largest record the stream takes. Writing needs only the right to put records, so a stream that may not be
    /// described has the service's default.
    async fn record_limit(&self) -> Result<RecordLimit> {
        if let Some(limit) = self.record_limit.get() {
            return Ok(*limit);
        }
        let stream = &self.options.connection.stream;
        let limit = match self.client.describe_stream(stream).await {
            Ok(summary) => RecordLimit {
                bytes: summary.max_record_bytes,
                assumed: false,
            },
            Err(e) if e.code() == Some("AccessDeniedException") => {
                tracing::warn!(
                    "the Kinesis stream may not be described; its records are taken to have 1 MiB at most"
                );
                RecordLimit {
                    bytes: DEFAULT_RECORD_BYTES,
                    assumed: true,
                }
            }
            Err(e) => return Err(client_error("describe the stream", &e)),
        };
        Ok(*self.record_limit.get_or_init(|| limit))
    }

    /// Writes one request's records, and those the service refuses for now again, until all are written.
    async fn send(self: Arc<Self>, mut records: Vec<PutRecord>) -> Result<()> {
        const WRITE: &str = "write records";
        let stream = &self.options.connection.stream;
        let deadline = Instant::now() + self.options.delivery_timeout;
        let mut last = KinesisError::Timeout;
        let mut attempt = 1_u32;
        loop {
            let answer =
                tokio::time::timeout_at(deadline, self.client.put_records(stream, &records)).await;
            let error = match answer {
                // Why the attempt before failed says more than that the time is up.
                Err(_) => return Err(client_error(WRITE, &last)),
                Ok(Err(error)) => error,
                Ok(Ok(outcomes)) => match keep_refused(&mut records, outcomes) {
                    None => return Ok(()),
                    Some(error) => error,
                },
            };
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

/// Leaves the refused records only, and gives the reason of one of them: one that will not pass, if there is any.
fn keep_refused(records: &mut Vec<PutRecord>, outcomes: Vec<PutOutcome>) -> Option<KinesisError> {
    let mut reason: Option<KinesisError> = None;
    let mut outcomes = outcomes.into_iter();
    records.retain(|_| {
        let Some(PutOutcome::Failed(code)) = outcomes.next() else {
            return false;
        };
        if reason.as_ref().is_none_or(KinesisError::is_transient) {
            reason = Some(KinesisError::Service {
                status: 200,
                code: Some(error_code(&code)),
                message: None,
            });
        }
        true
    });
    reason
}

/// What a record counts towards the service's limits.
fn size(record: &PutRecord) -> usize {
    record.data.len() + record.partition_key.len()
}

/// `records` in rounds that hold each partition key once at most: a record is in a later round than the ones of its key
/// before it.
fn rounds(records: Vec<PutRecord>) -> Vec<Vec<PutRecord>> {
    let mut seen: HashMap<String, usize> = HashMap::new();
    let mut rounds: Vec<Vec<PutRecord>> = Vec::new();
    for record in records {
        let next = seen.entry(record.partition_key.clone()).or_default();
        if *next == rounds.len() {
            rounds.push(Vec::new());
        }
        if let Some(round) = rounds.get_mut(*next) {
            round.push(record);
        }
        *next += 1;
    }
    rounds
}

/// `records` in requests within the service's limits.
fn requests(records: Vec<PutRecord>) -> Vec<Vec<PutRecord>> {
    let mut requests = Vec::new();
    let mut request = Vec::new();
    let mut bytes = 0;
    for record in records {
        let more = size(&record);
        if request.len() == MAX_PUT_RECORDS || (!request.is_empty() && bytes + more > REQUEST_BYTES)
        {
            requests.push(std::mem::take(&mut request));
            bytes = 0;
        }
        bytes += more;
        request.push(record);
    }
    if !request.is_empty() {
        requests.push(request);
    }
    requests
}

/// The columns the sink writes.
struct Columns {
    data: BinaryViewArray,
    partition_key: StringViewArray,
    explicit_hash_key: Option<StringViewArray>,
}

impl Columns {
    fn of(batch: &RecordBatch) -> Result<Self> {
        let data = column(batch, "data")?.ok_or_else(|| bad_rows("there is no column `data`"))?;
        let key = column(batch, "partitionKey")?
            .ok_or_else(|| bad_rows("there is no column `partitionKey`"))?;
        Ok(Self {
            data: binary(data)?,
            partition_key: text(key, "partitionKey")?,
            explicit_hash_key: column(batch, "explicitHashKey")?
                // An untyped NULL column names no hash key.
                .filter(|c| *c.data_type() != DataType::Null)
                .map(|c| text(c, "explicitHashKey"))
                .transpose()?,
        })
    }

    /// One row; an error names the column and never what is in it.
    fn record(&self, row: usize, limit: RecordLimit) -> Result<PutRecord> {
        if self.data.is_null(row) {
            return Err(bad_rows("a value of the column `data` is NULL"));
        }
        if self.partition_key.is_null(row) {
            return Err(bad_rows("a value of the column `partitionKey` is NULL"));
        }
        let key = self.partition_key.value(row);
        if key.is_empty() || key.chars().nth(MAX_KEY_CHARS).is_some() {
            return Err(bad_rows(
                "a value of the column `partitionKey` does not have 1 to 256 characters",
            ));
        }
        let hash = self.explicit_hash_key.as_ref();
        let explicit_hash_key = hash
            .filter(|c| c.is_valid(row))
            .map(|c| c.value(row).parse::<u128>())
            .transpose()
            .map_err(|_| {
                bad_rows(
                    "a value of the column `explicitHashKey` is not a decimal number below 2^128",
                )
            })?;
        let data = self.data.value(row);
        // Checked before the copy.
        let bytes = data.len() + key.len();
        if bytes > limit.bytes {
            let most = limit.bytes;
            let advice = if limit.assumed {
                "that is the default, taken because the credentials lack `kinesis:DescribeStreamSummary`"
            } else {
                "its maximum record size can be raised in Kinesis"
            };
            return Err(bad_rows(&format!(
                "a record has {bytes} bytes with its partition key, and the stream takes {most}; {advice}"
            )));
        }
        Ok(PutRecord {
            data: Bytes::copy_from_slice(data),
            partition_key: key.to_owned(),
            explicit_hash_key,
        })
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

fn binary(column: &ArrayRef) -> Result<BinaryViewArray> {
    if is_text(column.data_type()) {
        return Ok(text(column, "data")?.to_binary_view());
    }
    let cast = is_binary(column.data_type())
        .then(|| arrow_cast::cast(column, &DataType::BinaryView).ok())
        .flatten();
    cast.as_ref()
        .and_then(|c| c.as_any().downcast_ref::<BinaryViewArray>())
        .cloned()
        .ok_or_else(|| bad_rows("the column `data` is not BINARY or STRING"))
}

fn bad_rows(reason: &str) -> KrishivError {
    KrishivKinesisClientError {
        operation: "turn rows into records".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
