// SPDX-License-Identifier: Apache-2.0
//! The streaming source: which buckets there are, where a query begins in each and where a micro-batch ends.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_array::{ArrayRef, RecordBatch, new_null_array};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{Schema, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready, try_join_all};
use krishiv_common::error::KrishivStreamSourceDataLoss;
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitReader, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::client::{Bucket, Client, Lookup, Table};
use crate::error::{
    FlussError, INVALID_TIMESTAMP, PARTITION_NOT_EXISTS, TABLE_NOT_EXIST, UNKNOWN_TABLE_OR_BUCKET,
};
use crate::log::LogBatch;
use crate::offset::{Position, unit};
use crate::options::{FORMAT, FlussOptions, Start, Starting, client_error, internal, invalid};
use crate::reader::BucketReader;
use crate::schema::{Columns, Description};

/// How many buckets are asked about at the same time.
pub(crate) const PARALLEL: usize = 16;

/// How to get the rows the query sees from batches of one version of the table's schema.
#[derive(Debug)]
struct Version {
    /// The schema of the batches in the log.
    stored: SchemaRef,
    /// The stored columns that the query sees.
    projection: Vec<usize>,
    /// For each column of the query, its place in `projection`; `None` when this version does not have it.
    places: Vec<Option<usize>>,
}

/// What the source and its readers have in common.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) client: Client,
    pub(crate) options: FlussOptions,
    /// Replaced when the table is made again and the query may lose rows.
    table: Mutex<Arc<Table>>,
    partitioned: bool,
    /// The columns when the query opened the table. Later ones are not read.
    columns: Columns,
    pub(crate) schema: SchemaRef,
    versions: Mutex<BTreeMap<i32, Arc<Version>>>,
    lost: AtomicBool,
    /// The buckets as last listed, by the names of their splits.
    listed: Mutex<BTreeMap<String, Bucket>>,
}

/// The name of the split that reads `bucket`.
fn split_name(bucket: &Bucket) -> String {
    match &bucket.partition {
        Some((_, partition)) => format!("{partition}/{}", bucket.number),
        None => bucket.number.to_string(),
    }
}

/// Whether the error says that the bucket's partition was dropped.
pub(crate) fn is_gone(bucket: &Bucket, error: &FlussError) -> bool {
    bucket.partition.is_some()
        && matches!(
            error.code(),
            Some(PARTITION_NOT_EXISTS | UNKNOWN_TABLE_OR_BUCKET)
        )
}

/// The buckets of `table` as they are now.
pub(crate) async fn buckets(client: &Client, table: &Table) -> Result<Vec<Bucket>, FlussError> {
    let info = client.table(&table.path).await?;
    if info.table_id != table.id {
        return Err(FlussError::service(TABLE_NOT_EXIST, ""));
    }
    let description = Description::parse(&info.table_json)?;
    if description.partition_key.is_empty() {
        let numbers = 0..description.buckets;
        return Ok(numbers
            .map(|number| Bucket {
                partition: None,
                number,
            })
            .collect());
    }
    let mut buckets = Vec::new();
    for partition in client.partitions(&table.path).await? {
        // The servers join the values the same way.
        let values = partition.partition_spec.partition_key_values;
        let name = values
            .into_iter()
            .map(|v| v.value)
            .collect::<Vec<_>>()
            .join("$");
        for number in 0..partition.bucket_count.unwrap_or(description.buckets) {
            buckets.push(Bucket {
                partition: Some((partition.partition_id, name.clone())),
                number,
            });
        }
    }
    Ok(buckets)
}

impl Shared {
    /// Looks the table up and fixes the columns the query sees.
    pub(crate) async fn open(options: FlussOptions, scope: EgressScope) -> Result<Self> {
        let client = Client::new(options.connection.clone(), scope)
            .map_err(|e| client_error("read the certificates", &e))?;
        let opened = async {
            let info = client.table(&options.table).await?;
            Ok((info.table_id, Description::parse(&info.table_json)?))
        };
        let (id, description) = opened
            .await
            .map_err(|e| client_error("open the table", &e))?;
        let fields: Vec<_> = description
            .columns
            .columns
            .iter()
            .map(|c| c.shown.to_arrow_field(&c.name, c.nullable))
            .collect();
        Ok(Self {
            client,
            table: Mutex::new(Arc::new(Table {
                path: options.table.clone(),
                id,
            })),
            options,
            partitioned: !description.partition_key.is_empty(),
            columns: description.columns,
            schema: Arc::new(Schema::new(fields)),
            versions: Mutex::default(),
            lost: AtomicBool::new(false),
            listed: Mutex::default(),
        })
    }

    /// The table the query reads now.
    pub(crate) fn table(&self) -> Arc<Table> {
        Arc::clone(&lock(&self.table))
    }

    /// Goes over to the table that has the name of the one the query reads and another id, when the query may lose
    /// rows. `error` is what stays wrong when there is no such table.
    async fn made_again(&self, error: FlussError) -> Result<()> {
        let old = self.table();
        let look = async {
            let info = self.client.table(&old.path).await?;
            Ok::<_, FlussError>((info.table_id, Description::parse(&info.table_json)?))
        };
        let failed = |e| client_error("list the buckets of the table", &e);
        let (id, description) = look.await.map_err(failed)?;
        if id == old.id {
            return Err(failed(error));
        }
        let split = lock(&self.listed).keys().next().cloned();
        let wanted = format!("the table with the id {}", old.id);
        let available = format!("the table was made again and has the id {id}");
        self.data_loss(split.as_deref().unwrap_or("0"), &wanted, &available)?;
        let partitioned = !description.partition_key.is_empty();
        if description.columns != self.columns || partitioned != self.partitioned {
            return Err(failed(FlussError::Unsupported(
                "the table was made again with other columns; restart the query".to_owned(),
            )));
        }
        lock(&self.versions).clear();
        lock(&self.listed).clear();
        *lock(&self.table) = Arc::new(Table {
            path: old.path.clone(),
            id,
        });
        Ok(())
    }

    /// Lists the buckets of the table.
    pub(crate) async fn list(&self) -> Result<Vec<String>> {
        let mut found = buckets(&self.client, &self.table()).await;
        if let Err(e) = &found
            && e.code() == Some(TABLE_NOT_EXIST)
        {
            self.made_again(e.clone()).await?;
            found = buckets(&self.client, &self.table()).await;
        }
        let found = found.map_err(|e| client_error("list the buckets of the table", &e))?;
        let found: BTreeMap<_, _> = found.into_iter().map(|b| (split_name(&b), b)).collect();
        let names = found.keys().cloned().collect();
        *lock(&self.listed) = found;
        Ok(names)
    }

    /// The bucket of `split`; `None` when its partition is gone.
    pub(crate) async fn bucket(&self, split: &str) -> Result<Option<Bucket>> {
        let known = lock(&self.listed).get(split).cloned();
        if known.is_some() {
            return Ok(known);
        }
        self.list().await?;
        Ok(lock(&self.listed).get(split).cloned())
    }

    /// The id that positions in `bucket` have.
    pub(crate) fn log_id(&self, bucket: &Bucket) -> i64 {
        bucket
            .partition
            .as_ref()
            .map_or_else(|| self.table().id, |(id, _)| *id)
    }

    pub(crate) fn data_lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }

    /// Fails the query, or notes that it goes on without some rows.
    pub(crate) fn data_loss(&self, split: &str, wanted: &str, available: &str) -> Result<()> {
        if self.options.fail_on_data_loss {
            return Err(KrishivStreamSourceDataLoss {
                format: FORMAT.to_owned(),
                split: split.to_owned(),
                wanted: wanted.to_owned(),
                available: available.to_owned(),
            }
            .into());
        }
        tracing::warn!(
            split,
            "Fluss: some data may have been lost: the query needs {wanted}, but {available}"
        );
        self.lost.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// The position `start` stands for in `split`. `option` is where the user wrote it.
    pub(crate) async fn resolve(
        &self,
        option: &str,
        split: &str,
        start: &Start,
    ) -> Result<Position> {
        let bucket = self.bucket(split).await?;
        let bucket = bucket.ok_or_else(|| internal("a Fluss split has no bucket"))?;
        let table = self.table();
        let find = async |lookup| {
            let found = self.client.offset(&table, &bucket, lookup).await;
            found.map_err(|e| client_error("look up an offset", &e))
        };
        let offset = match start {
            Start::Earliest => find(Lookup::Earliest).await?,
            Start::Latest => find(Lookup::Latest).await?,
            Start::Time(ms) => {
                let since = Lookup::Since(*ms);
                match self.client.offset(&table, &bucket, since).await {
                    Ok(offset) => offset,
                    // The server refuses a time that has not come yet.
                    Err(e) if e.code() == Some(INVALID_TIMESTAMP) => find(Lookup::Latest).await?,
                    Err(e) => return Err(client_error("look up a time", &e)),
                }
            }
            Start::At(offset) => {
                let end = find(Lookup::Latest).await?;
                if *offset > end {
                    let reason = format!("the bucket {split} ends at the offset {end}");
                    return Err(invalid(option, &offset.to_string(), &reason));
                }
                *offset
            }
        };
        Ok(Position {
            log: self.log_id(&bucket),
            offset,
        })
    }

    /// Where a micro-batch that begins at `from` ends, with at most `share` rows.
    async fn cut(&self, split: &str, from: Position, share: Option<u64>) -> Result<Position> {
        let wanted = || from.to_string();
        let Some(bucket) = self.bucket(split).await? else {
            self.data_loss(split, &wanted(), "the partition was dropped")?;
            return Ok(from);
        };
        let table = self.table();
        let find = async |lookup| self.client.offset(&table, &bucket, lookup).await;
        let log = self.log_id(&bucket);
        let found = async {
            // The reader reports a log that was made again, and begins it at its first row.
            let begin = if log == from.log {
                from.offset
            } else {
                find(Lookup::Earliest).await?
            };
            Ok((begin, find(Lookup::Latest).await?))
        };
        let (begin, end) = match found.await {
            Ok(found) => found,
            Err(e) if is_gone(&bucket, &e) => {
                lock(&self.listed).remove(split);
                self.data_loss(split, &wanted(), "the partition was dropped")?;
                return Ok(from);
            }
            Err(e) => return Err(client_error("look up the end of a bucket", &e)),
        };
        if end < begin {
            let available = format!("the log ends at the offset {end}");
            self.data_loss(split, &wanted(), &available)?;
            return Ok(Position { log, offset: end });
        }
        let most = share.map_or(i64::MAX, |rows| i64::try_from(rows).unwrap_or(i64::MAX));
        Ok(Position {
            log,
            offset: end.min(begin.saturating_add(most)),
        })
    }

    /// What `option` says about `split`. A list must name each bucket there is, and no other.
    pub(crate) fn named(&self, option: &str, starting: &Starting, split: &str) -> Result<Start> {
        let splits = match starting {
            Starting::All(start) => return Ok(start.clone()),
            Starting::Splits(splits) => splits,
        };
        let listed = lock(&self.listed);
        if let Some(other) = splits.keys().find(|name| !listed.contains_key(*name)) {
            let reason = if self.partitioned {
                "the table has no such bucket; a bucket is `<partition>/<number>`"
            } else {
                "the table has no such bucket; a bucket is a number from 0 on"
            };
            return Err(invalid(option, other, reason));
        }
        splits.get(split).cloned().ok_or_else(|| {
            invalid(
                option,
                split,
                "the table has this bucket, but the option does not name it",
            )
        })
    }

    /// The rows of `batch`, with the columns the query sees.
    pub(crate) async fn rows(&self, batch: &LogBatch) -> Result<RecordBatch> {
        let version = self.version(batch.schema_id).await;
        let rows = version.and_then(|version| self.decode(&version, batch));
        rows.map_err(|e| client_error("read the table's log", &e))
    }

    async fn version(&self, id: i32) -> Result<Arc<Version>, FlussError> {
        if let Some(version) = lock(&self.versions).get(&id) {
            return Ok(Arc::clone(version));
        }
        let columns = Columns::parse(&self.client.schema(&self.table().path, id).await?)?;
        let version = Arc::new(Version::new(&self.columns, &columns)?);
        lock(&self.versions).insert(id, Arc::clone(&version));
        Ok(version)
    }

    fn decode(&self, version: &Version, batch: &LogBatch) -> Result<RecordBatch, FlussError> {
        let stored = batch.decode(&version.stored, &version.projection)?;
        // A value that does not fit is an error, not a NULL.
        let options = CastOptions {
            safe: false,
            ..CastOptions::default()
        };
        let bad = |e: arrow_schema::ArrowError| FlussError::Client {
            reason: "the log has a value that Krishiv cannot represent",
            detail: e.to_string(),
        };
        let columns = version.places.iter().zip(self.schema.fields());
        let columns = columns
            .map(
                |(place, field)| match place.and_then(|at| stored.columns().get(at)) {
                    Some(column) => cast_with_options(column, field.data_type(), &options),
                    None => Ok(new_null_array(field.data_type(), stored.num_rows())),
                },
            )
            .collect::<Result<Vec<ArrayRef>, _>>()
            .map_err(bad)?;
        RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(bad)
    }
}

impl Version {
    /// Finds the columns `wanted` in the version `there`. Ids stay the same when a column gets another name.
    fn new(wanted: &Columns, there: &Columns) -> Result<Self, FlussError> {
        let mut projection = Vec::new();
        let mut places = Vec::with_capacity(wanted.columns.len());
        for column in &wanted.columns {
            let changed = |what: &str| {
                FlussError::Unsupported(format!("the column `{}` {what}", column.name))
            };
            let found = there
                .columns
                .iter()
                .enumerate()
                .find(|(_, c)| c.id == column.id);
            let Some((at, found)) = found else {
                if !column.nullable {
                    return Err(changed(
                        "is not in all of the table's log and cannot be NULL",
                    ));
                }
                places.push(None);
                continue;
            };
            if found.shown != column.shown {
                return Err(changed("has another type in a part of the table's log"));
            }
            places.push(Some(projection.len()));
            projection.push(at);
        }
        Ok(Self {
            stored: there.stored(),
            projection,
            places,
        })
    }
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn row_limit(limit: &ReadLimit, option: Option<u64>) -> Option<u64> {
    fn rows(limit: &ReadLimit) -> Option<u64> {
        match limit {
            ReadLimit::MaxRows(rows) => Some(*rows),
            ReadLimit::Composite(limits) => limits.iter().filter_map(rows).min(),
            ReadLimit::SourceDefault
            | ReadLimit::All
            | ReadLimit::MaxFiles(_)
            | ReadLimit::MaxBytes(_) => None,
        }
    }
    if limit.reads_all() {
        return None;
    }
    rows(limit).into_iter().chain(option).min()
}

/// Reads a Fluss log table as a stream.
///
/// The position is only in the query's checkpoint: the servers keep nothing for the query, and delete rows by the
/// table's own retention.
#[derive(Debug)]
pub struct FlussSource {
    id: SourceId,
    shared: Arc<Shared>,
}

impl FlussSource {
    /// Opens the table that `options`, those of `readStream.format("fluss")`, name. Its columns stay as they are now
    /// until the query starts again.
    ///
    /// # Errors
    /// When an option is unknown, missing or not valid, the servers cannot be reached, or the table does not exist or
    /// is not a log table in the Arrow format.
    pub async fn open(
        id: SourceId,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let shared = Shared::open(FlussOptions::parse(options)?, scope).await?;
        Ok(Self {
            id,
            shared: Arc::new(shared),
        })
    }

    /// Whether the source went on past data that the table no longer had (`failOnDataLoss` = `false`).
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.shared.data_lost()
    }

    async fn initial(&self, split: &SplitId, at_query_start: bool) -> Result<SourceOffset> {
        const OPTION: &str = "startingOffsets";
        let split = split.as_str();
        let start = if at_query_start {
            // `named` needs the list.
            self.shared.bucket(split).await?;
            let starting = &self.shared.options.starting;
            self.shared.named(OPTION, starting, split)?
        } else {
            Start::Earliest
        };
        Ok(self.shared.resolve(OPTION, split, &start).await?.encode())
    }

    async fn latest(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
        limit: &ReadLimit,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let splits = u64::try_from(start.len().max(1)).unwrap_or(u64::MAX);
        let share = row_limit(limit, self.shared.options.max_offsets_per_trigger)
            .map(|rows| (rows / splits).max(1));
        let start: Vec<_> = start.iter().collect();
        let mut ends = BTreeMap::new();
        for some in start.chunks(PARALLEL) {
            let mut cuts: Vec<BoxFuture<'_, Result<(SplitId, SourceOffset)>>> = Vec::new();
            for &(split, from) in some {
                let cut = async move {
                    let from = Position::decode(from)?;
                    let to = self.shared.cut(split.as_str(), from, share).await?;
                    Ok((split.clone(), to.encode()))
                };
                cuts.push(cut.boxed());
            }
            ends.extend(try_join_all(cuts).await?);
        }
        Ok(ends)
    }
}

impl StreamSource for FlussSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.shared.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn may_lose(&self) -> bool {
        !self.shared.options.fail_on_data_loss
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        async move {
            let splits = self.shared.list().await?;
            Ok(splits.iter().map(|split| SplitId::new(split)).collect())
        }
        .boxed()
    }

    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        async move { self.initial(&split, at_query_start).await }.boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        self.latest(start, limit).boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        ready(unit(split, &from, to.as_ref()).map(|unit| unit.into_iter().collect())).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        let reader = BucketReader::open(Arc::clone(&self.shared), &unit);
        ready(reader.map(|reader| Box::new(reader) as Box<dyn SplitReader>)).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        match units {
            [(_, position)] => Ok(position.clone()),
            _ => Err(internal("a Fluss bucket is read by one unit")),
        }
    }

    fn committed<'a>(
        &'a self,
        _offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests;
