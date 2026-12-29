// SPDX-License-Identifier: Apache-2.0
//! A Postgres table as an engine table: the one module of this crate that names engine types.
//!
//! The session opens a [`Reader`], describes the columns and hands them here with the partition
//! clauses. Each partition of the read is one connection, taken by whichever driver is free.
//! No filter is pushed to the server yet; a projection is applied to the decoded batches.

use std::any::Any;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_schema::{Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::{
    FailedJdbcConnection, FailedJdbcUnclassified, InternalError,
    JdbcExternalEngineSyntaxErrorDuringOutputSchemaResolution, KrishivError,
    KrishivJdbcMessageTooLarge,
};
use krishiv_common::redact::redact;
use krishiv_exec::{
    FilterPushdown, GlobalState, LocalState, PushedFilter, RuntimeFilters, ScanPushdown,
    ScanPushdowns, Source, SourceRows, TaskContext,
};
use krishiv_io::{ColumnPath, MetadataCols};
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use crate::array;
use crate::batch::ReadAs;
use crate::clock::{Clock, SparkLine};
use crate::connect::{ConnectError, Target};
use crate::limits::{LimitError, Memory};
use crate::options::Options;
use crate::partition::Partitions;
use crate::read::{Described, ReadError, Reader, Rows};
use crate::sql::{Select, Statement};
use crate::types::Decoder;

/// The most bytes of values one batch holds before it ends.
const BATCH_BYTES: usize = 8 << 20;

/// Says whether an address the host name resolved to may be dialled.
pub type AddressRule = Arc<dyn Fn(IpAddr) -> bool + Send + Sync>;

/// One column of the table: how it is asked for and how it is read.
#[derive(Debug, Clone)]
struct Column {
    name: String,
    read: ReadAs,
}

/// What every partition of a read needs. It holds the password, so `Debug` shows none of it.
struct Shared {
    target: Target,
    allowed: AddressRule,
    options: Options,
    schema: SchemaRef,
    columns: Vec<Column>,
    partitions: Partitions,
    zone: Arc<dyn TimeZoneRules>,
    line: SparkLine,
}

/// A Postgres table or query, ready to be scanned.
#[derive(Clone)]
pub struct JdbcTable {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for JdbcTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JdbcTable")
            .field("schema", &self.shared.schema)
            .finish_non_exhaustive()
    }
}

/// The schema Spark gives the columns the server described.
#[must_use]
pub fn schema_of(described: &[Described], options: &Options, line: SparkLine) -> SchemaRef {
    let fields: Vec<Field> = described
        .iter()
        .map(|column| {
            let decoder = column.decoder();
            let ntz = decoder.is_ntz(options.prefer_timestamp_ntz, line, column.dimensions > 0);
            let data_type = if column.dimensions == 0 {
                decoder.arrow_type(ntz)
            } else {
                array::arrow_type(decoder, ntz, column.dimensions)
            };
            Field::new(&column.name, data_type, true)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

impl JdbcTable {
    /// The table with the columns in `described`, read in `partitions`.
    #[must_use]
    pub fn new(
        target: Target,
        allowed: AddressRule,
        options: Options,
        described: &[Described],
        partitions: Partitions,
        zone: Arc<dyn TimeZoneRules>,
        line: SparkLine,
    ) -> Self {
        let schema = schema_of(described, &options, line);
        let columns = described
            .iter()
            .map(|column| Column {
                name: column.name.clone(),
                read: ReadAs {
                    decoder: column.decoder(),
                    dimensions: column.dimensions,
                },
            })
            .collect();
        Self {
            shared: Arc::new(Shared {
                target,
                allowed,
                options,
                schema,
                columns,
                partitions,
                zone,
                line,
            }),
        }
    }
}

impl krishiv_exec::planner::TableProvider for JdbcTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(self.clone()))
    }
}

impl ScanPushdown for JdbcTable {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.shared.schema)
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Unsupported
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        if pushdowns.selection.is_some()
            || pushdowns.row_id
            || pushdowns.metadata != MetadataCols::default()
        {
            return Err(internal("a JDBC scan was given a pushdown it does not take").into());
        }
        let table = Arc::clone(&self.shared.schema);
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&table, paths)?,
            None => table,
        };
        Ok(Arc::new(Scan {
            shared: Arc::clone(&self.shared),
            projection: pushdowns.projection,
            output,
            runtime: pushdowns.dynamic,
        }))
    }
}

struct Scan {
    shared: Arc<Shared>,
    projection: Option<Vec<ColumnPath>>,
    output: SchemaRef,
    runtime: RuntimeFilters,
}

struct Global {
    /// The next partition no driver has taken.
    next: AtomicUsize,
}

struct Local {
    partition: Option<Rows>,
    memory: Reservation,
    batch_rows: usize,
    rows: SourceRows,
}

/// The connection's receive memory, charged to the query.
struct Receive(Reservation);

impl Memory for Receive {
    fn grow(&mut self, bytes: usize) -> bool {
        self.0.try_grow(bytes).is_ok()
    }
}

impl Scan {
    /// How many partitions the read has, at least one.
    fn partition_count(&self) -> usize {
        usize::try_from(self.shared.partitions.count()).map_or(1, |count| count.max(1))
    }

    async fn open(
        &self,
        index: usize,
        receive: Reservation,
        batch_rows: usize,
    ) -> krishiv_exec::Result<Rows> {
        let shared = &*self.shared;
        let allowed = Arc::clone(&shared.allowed);
        let reader = Reader::open(
            &shared.target,
            move |address| allowed(address),
            Receive(receive),
        )
        .await
        .map_err(|error| failed(&shared.target, &error))?;
        let chosen = chosen(&shared.schema, self.projection.as_deref())?;
        let schema = Arc::new(
            shared
                .schema
                .project(&chosen)
                .map_err(|error| internal(&error.to_string()))?,
        );
        let read: Vec<&Column> = chosen
            .iter()
            .filter_map(|&index| shared.columns.get(index))
            .collect();
        let selects: Vec<Select<'_>> = read.iter().map(|column| select(column)).collect();
        let clause = i32::try_from(index)
            .ok()
            .and_then(|index| shared.partitions.clause(index, shared.zone.as_ref()));
        let filters: Vec<&str> = clause.as_deref().into_iter().collect();
        let statement = Statement::rows(&shared.options, &selects, &filters);
        let columns: Vec<ReadAs> = read.iter().map(|column| column.read).collect();
        reader
            .rows(
                &shared.options,
                &statement,
                schema,
                &columns,
                batch_rows,
                BATCH_BYTES,
            )
            .await
            .map_err(|error| failed(&shared.target, &error))
    }
}

/// The table's columns a scan reads and decodes: the projection's, or every one.
fn chosen(schema: &Schema, projection: Option<&[ColumnPath]>) -> krishiv_exec::Result<Vec<usize>> {
    let Some(paths) = projection else {
        return Ok((0..schema.fields().len()).collect());
    };
    let mut chosen = Vec::new();
    for path in paths {
        let index = schema
            .index_of(path.root())
            .map_err(|error| internal(&error.to_string()))?;
        if !chosen.contains(&index) {
            chosen.push(index);
        }
    }
    Ok(chosen)
}

fn select(column: &Column) -> Select<'_> {
    let server_text = matches!(column.read.decoder, Decoder::ServerText);
    match (server_text, column.read.dimensions) {
        (false, _) => Select::Column(&column.name),
        (true, 0) => Select::ServerText(&column.name),
        (true, _) => Select::ArrayText(&column.name),
    }
}

/// The error of asking the server for the columns of `statement`, the schema statement. As in Spark,
/// what the server refuses with a SQLSTATE of class 42 is a syntax error that names the statement.
#[must_use]
pub fn describe_error(target: &Target, statement: &str, error: &ReadError) -> KrishivError {
    let ReadError::Session(ConnectError::Server(server)) = error else {
        return failed(target, error);
    };
    let message = redact(&error.to_string()).into_owned();
    if server
        .code()
        .is_some_and(|code| code.code().starts_with("42"))
    {
        return JdbcExternalEngineSyntaxErrorDuringOutputSchemaResolution {
            jdbc_query: redact(statement).into_owned(),
            external_engine_error: message.trim_end_matches('.').to_owned(),
        }
        .into();
    }
    FailedJdbcUnclassified {
        url: url(target),
        message,
    }
    .into()
}

fn url(target: &Target) -> String {
    let host = if target.host.contains(':') {
        format!("[{}]", target.host)
    } else {
        target.host.clone()
    };
    format!(
        "jdbc:postgresql://{host}:{}/{}",
        target.port,
        target.database.as_deref().unwrap_or_default()
    )
}

/// The error Spark's class names, without the URL's parameters and with the server's text redacted.
#[must_use]
pub fn failed(target: &Target, error: &ReadError) -> KrishivError {
    let url = url(target);
    let message = redact(&error.to_string()).into_owned();
    match error {
        ReadError::Session(ConnectError::Limit(LimitError::TooLarge { length, limit })) => {
            KrishivJdbcMessageTooLarge {
                length: length.to_string(),
                limit: limit.to_string(),
            }
            .into()
        }
        ReadError::Session(_) => {
            KrishivError::from(FailedJdbcConnection { url }).with_cause(internal(&message).into())
        }
        _ => FailedJdbcUnclassified { url, message }.into(),
    }
}

fn internal(message: &str) -> InternalError {
    InternalError {
        message: message.to_owned(),
    }
}

impl Source for Scan {
    fn name(&self) -> &'static str {
        "JdbcScan"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, _ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(Global {
            next: AtomicUsize::new(0),
        }))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        self.partition_count()
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        _global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        let mut rows = self.runtime.source_rows(&self.output, ctx.partition());
        rows.start_partition();
        Ok(Box::new(Local {
            partition: None,
            memory: ctx.consumer().reservation(),
            batch_rows: ctx.query().config().batch_size,
            rows,
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(async move {
            let global = (global.as_ref() as &dyn Any)
                .downcast_ref::<Global>()
                .ok_or_else(|| internal("a JDBC scan was given another source's state"))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("a JDBC scan was given another source's state"))?;
            local.memory.shrink(local.memory.size());
            loop {
                if local.partition.is_none() {
                    let index = global.next.fetch_add(1, Ordering::Relaxed);
                    if index >= self.partition_count() {
                        return Ok(None);
                    }
                    // The same consumer, charged apart from the batches.
                    let receive = local.memory.split(0);
                    local.partition = Some(self.open(index, receive, local.batch_rows).await?);
                }
                let Some(partition) = local.partition.as_mut() else {
                    return Ok(None);
                };
                let clock = Clock::new(self.shared.zone.as_ref(), self.shared.line);
                let next = partition
                    .next_batch(&clock)
                    .await
                    .map_err(|error| failed(&self.shared.target, &error))?;
                let Some(batch) = next else {
                    local.partition = None;
                    continue;
                };
                local.memory.try_grow(batch.get_array_memory_size())?;
                let batch = match &self.projection {
                    Some(paths) => krishiv_io::project_batch(&batch, paths)?,
                    None => batch,
                };
                return Ok(Some(Batch::new(local.rows.apply(batch)?)));
            }
        })
    }
}

#[cfg(test)]
#[path = "table_tests.rs"]
mod tests;
