// SPDX-License-Identifier: Apache-2.0
//! The dynamic sink as the engine holds it: one object that makes the tasks' writers and commits
//! what they prepared.
//!
//! The writers of one process share one [`Combiner`], so a table that several tasks miss is created
//! once, and one [`CatalogGate`]. Their calls to the catalog run on the I/O runtime, as the
//! [`Coordinator`]'s do: iceberg-rust must never run on a compute worker.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_schema::Schema;
use async_trait::async_trait;
use futures::future::BoxFuture;
use iceberg::spec::TableMetadata;
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::files::LocatedPath;
use krishiv_exec::mv_table::{SinkFence, SinkMark};
use krishiv_io::IoContext;
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::json::JsonOptions;
use krishiv_memory::{ConsumerHandle, SpillScope};
use krishiv_plan::WriteBranchRequest;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter,
};
use krishiv_stream::sink_run::{Settle, SinkFolder, SinkRun};
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use krishiv_types::{DataType, StructType, TypeGrammar};
use serde_json::Value;
use tokio::runtime::Handle;

use super::super::commit::{CommitClock, CommitOutcome, CommitTable};
use super::super::sink::{clock_of, internal};
use super::catalog::{LoadRules, SinkCatalog};
use super::clean::TouchedId;
use super::committer;
use super::coordinator::{Coordinator, spawned};
use super::create::{Policy, TableChanger};
use super::evolve::Rules;
use super::folders::Folders;
use super::limits::{CatalogGate, Creates};
use super::options::{DynamicOptions, wrong};
use super::payload::{PayloadKind, PayloadReader};
use super::prepared::{self, Preparer};
use super::records::Records;
use super::requests::{Changer, Combiner, Refusal};
use super::resolve::{Found, Loader, Resolver};
use super::route::Target;
use super::runs::SpillRuns;
use super::sink_writer::{Parts, SinkWriter};
use super::table::ClosedGroups;
use super::task::{Input, Settings};
use crate::plan::version::ReadDialect;
use crate::sink_tables::{CreateOutcome, NamedTable, SinkTables};

type Result<T> = std::result::Result<T, KrishivError>;

/// What the start of a query knows about its sink.
pub(crate) struct Start {
    /// The query.
    pub(crate) query: QueryId,
    /// The sink's name in the query.
    pub(crate) id: SinkId,
    pub(crate) options: DynamicOptions,
    /// The columns of the query's result.
    pub(crate) schema: Arc<Schema>,
    /// The tables of the catalog that `dynamicNamespace` names.
    pub(crate) tables: Arc<dyn SinkTables>,
    /// The I/O of the checkpoint, with the runtime that the sink works on.
    pub(crate) io: IoContext,
    /// `sinks/<sink id>` below the checkpoint root.
    pub(crate) folder: LocatedPath,
    /// `spark.sql.caseSensitive`.
    pub(crate) case_sensitive: bool,
    /// The Spark version whose rules choose a table's branch.
    pub(crate) dialect: ReadDialect,
    /// The session's write-audit-publish settings (`spark.wap.*`).
    pub(crate) wap: WriteBranchRequest,
    /// The types that the session's Spark version can name.
    pub(crate) grammar: TypeGrammar,
    /// The session's time zone.
    pub(crate) zone: Arc<dyn TimeZoneRules>,
    /// Where the writers hold rows back; `None` when the process cannot spill.
    pub(crate) spill: Option<SpillScope>,
    /// The run's writer token (`krishiv.stream.writerToken`).
    pub(crate) token: Option<u64>,
    /// What tokens are compared in (`krishiv.stream.writerScope`); the query's id when unset.
    pub(crate) scope: Option<String>,
}

/// The places of the sink's columns in the query's result.
#[derive(Debug, Clone, Copy)]
struct Columns {
    name: usize,
    payload: Option<PayloadColumns>,
}

#[derive(Debug, Clone, Copy)]
struct PayloadColumns {
    at: usize,
    kind: PayloadKind,
    schemas: usize,
}

/// See the module's text.
pub(crate) struct DynamicSink {
    start: Start,
    spill: SpillScope,
    runtime: Handle,
    clock: Arc<dyn CommitClock>,
    columns: Columns,
    records: Records,
    /// The catalog behind its gate, for the commits.
    tables: Arc<dyn SinkTables>,
    catalog: Arc<SinkCatalog>,
    changer: Arc<Combiner<TableChanger<SinkCatalog>>>,
    coordinator: Coordinator,
}

impl fmt::Debug for DynamicSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicSink")
            .field("query", &self.start.query)
            .field("id", &self.start.id)
            .field("options", &self.start.options)
            .field("coordinator", &self.coordinator)
            .finish_non_exhaustive()
    }
}

impl DynamicSink {
    /// The sink of one run. Makes no request.
    ///
    /// # Errors
    /// When the query's result does not have the columns that the options name, or not with a type
    /// that the sink reads. When the process cannot spill.
    pub(crate) fn new(start: Start) -> Result<Self> {
        let columns = Columns::find(&start)?;
        let Some(spill) = start.spill.clone() else {
            return Err(KrishivUnsupportedFeature {
                feature: "a streaming write to tables named by a column, without a local spill \
                          directory (`krishiv.spill.dir`)"
                    .to_owned(),
            }
            .into());
        };
        let clock = clock_of(&start.io)?;
        let runtime = start.io.scheduler().runtime().cloned();
        let runtime = runtime.ok_or_else(|| internal("the sink has no I/O runtime".to_owned()))?;
        let options = &start.options;
        let tables: Arc<dyn SinkTables> = Arc::new(Gated {
            tables: Arc::clone(&start.tables),
            gate: Arc::new(CatalogGate::new(options.catalog_max_in_flight)),
        });
        let catalog = SinkCatalog::new(
            Arc::clone(&tables),
            None,
            LoadRules {
                required: options.require_property.clone(),
                dialect: start.dialect,
                branch: WriteBranchRequest {
                    option: options.branch.clone(),
                    ..start.wap.clone()
                },
            },
        );
        let policy = Policy {
            namespace: options.namespace.clone(),
            dead_letter: options.dead_letter.clone(),
            create_tables: options.create_tables,
            evolve: options.evolve,
            partition_by: options.partition_by.clone(),
            properties: options.table_properties.clone(),
            required: options.require_property.clone(),
            rules: rules(&start),
        };
        let creates = Creates::new(options.max_creates_per_minute, options.max_tables);
        let changer = TableChanger::new(
            catalog.clone(),
            Arc::clone(&clock),
            Arc::new(creates),
            policy,
        );
        Ok(Self {
            columns,
            records: Records::new(start.io.clone(), start.folder.clone()),
            tables,
            catalog: Arc::new(catalog),
            changer: Arc::new(Combiner::new(changer, start.case_sensitive)),
            coordinator: Coordinator::new(runtime.clone()),
            spill,
            runtime,
            clock,
            start,
        })
    }

    /// Takes over what earlier runs left, before the first commit. `known`: a manifest may have an
    /// entry for this sink.
    pub(crate) async fn open_run(
        &self,
        generation: u32,
        closed: Arc<dyn ClosedGroups>,
        known: bool,
    ) -> Result<()> {
        let start = &self.start;
        let options = &start.options;
        let query_id = start.query.to_string();
        // Without a token the fence still refuses an older generation of this query.
        let fence = SinkFence::new(
            SinkMark::new(query_id.clone(), start.id.as_str())?,
            start.scope.as_deref(),
            start.token,
            u64::from(generation),
        )?;
        let parts = committer::Parts {
            catalog: Arc::clone(&self.tables),
            closed,
            clock: Arc::clone(&self.clock),
            records: self.records.clone(),
            query_id,
            sink_id: start.id.as_str().to_owned(),
            generation,
            rules: options.commit_rules(),
            on_lost: options.on_lost,
            max_age: options.max_defer_age,
            fence: Some(fence),
        };
        self.coordinator.open(parts, known).await
    }

    /// The commit's side between two groups and at the end of a run.
    pub(crate) fn coordinator(&self) -> &Coordinator {
        &self.coordinator
    }

    /// The writer of one task.
    pub(crate) fn task_writer(
        &self,
        ctx: &StreamTaskContext,
    ) -> Result<SinkWriter<OnIo<SinkCatalog>, OnIo<Changes>, SpillRuns>> {
        let start = &self.start;
        if ctx.query != start.query {
            let (query, other) = (start.query, ctx.query);
            let text = format!("the sink of query {query} got a task of query {other}");
            return Err(internal(text));
        }
        let options = &start.options;
        let pool = Arc::clone(ctx.exec.query().pool());
        let consumer = ConsumerHandle::register(pool, "iceberg-dynamic", None);
        let touched = TouchedId {
            generation: ctx.generation.into(),
            task: ctx.task.partition.into(),
            // A task that failed runs again in a new generation.
            attempt: 0,
            n: 0,
        };
        let folders = Folders::new(
            self.records.clone(),
            start.query,
            &start.id,
            ctx.writer,
            touched,
        );
        let settings = Settings {
            router: options.router(),
            dead_letter: options.dead_letter.clone(),
            in_flight: options.catalog_max_in_flight,
            partition_id: ctx.task.partition,
            attempt_id: 0,
            write_id: format!("{}-{}", ctx.writer.hex(), start.id),
            folders,
            json: JsonOptions::default(),
            zone: Arc::clone(&start.zone),
        };
        let resolver = Resolver::new(
            OnIo::new(&self.runtime, &self.catalog),
            OnIo::new(&self.runtime, &self.changer),
            rules(start),
            options.dead_letter.clone(),
            options.table_refresh,
        );
        let runs = SpillRuns::new(
            ctx.exec.blocking(),
            self.spill.clone(),
            Arc::clone(&consumer),
        );
        let parts = Parts {
            resolver: Arc::new(resolver),
            settings: Arc::new(settings),
            runs,
            max_open: options.max_open_files,
            consumer,
            records: self.records.clone(),
            preparer: Preparer {
                sink: start.id.clone(),
                generation: ctx.generation,
                task: ctx.task.partition,
                attempt: 0,
            },
        };
        Ok(SinkWriter::new(parts, self.input()?))
    }

    fn input(&self) -> Result<Input> {
        let start = &self.start;
        let Some(payload) = self.columns.payload else {
            return Input::typed(&start.schema, self.columns.name);
        };
        let reader = PayloadReader::new(
            payload.kind,
            rules(start),
            start.grammar,
            Arc::clone(&start.zone),
        );
        Input::payload(
            &start.schema,
            self.columns.name,
            payload.at,
            payload.schemas,
            reader,
        )
    }
}

type Changes = Combiner<TableChanger<SinkCatalog>>;

impl StreamSink for DynamicSink {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(Box::new(self.task_writer(ctx)?))
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        Box::pin(self.coordinator.commit(key, txns))
    }

    fn recover<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged>> {
        Box::pin(self.coordinator.recover(query_id, sink_id, cleanup))
    }

    fn abort<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.coordinator.abort(query_id, sink_id, txns))
    }

    fn enforces_writer_token(&self) -> bool {
        true
    }

    fn stages_as(&self, txn: &PreparedTxn) -> bool {
        prepared::is_own(txn)
    }

    fn defers_rows(&self) -> bool {
        true
    }

    fn open(&self, run: SinkRun) -> BoxFuture<'_, Result<()>> {
        let closed = Arc::new(Closed(run.folder));
        Box::pin(self.open_run(run.generation, closed, run.known))
    }

    fn closed<'a>(
        &'a self,
        key: &'a StreamCommit,
        oldest_manifest: EpochId,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.coordinator.closed(key, oldest_manifest))
    }

    fn background(&self) -> Option<BoxFuture<'static, Result<()>>> {
        self.coordinator.background()
    }

    fn settle(&self, how: Settle) -> BoxFuture<'_, Result<Vec<String>>> {
        Box::pin(self.coordinator.settle(how))
    }

    fn metrics(&self) -> BTreeMap<String, String> {
        self.coordinator.metrics()
    }
}

/// The commit markers of the checkpoint.
struct Closed(SinkFolder);

#[async_trait]
impl ClosedGroups for Closed {
    async fn closed(&self, group: u64) -> Result<bool> {
        self.0.is_closed(EpochId(group)).await
    }
}

fn rules(start: &Start) -> Rules {
    Rules {
        case_sensitive: start.case_sensitive,
        max_columns: start.options.max_columns,
    }
}

impl Columns {
    fn find(start: &Start) -> Result<Self> {
        let options = &start.options;
        let text = "it is not a string column";
        let (name, found) = column(start, "dynamicTableColumn", &options.table_column)?;
        if found != DataType::String {
            return Err(wrong("dynamicTableColumn", &options.table_column, text));
        }
        let Some(names) = &options.payload else {
            return Ok(Self {
                name,
                payload: None,
            });
        };
        let (at, found) = column(start, "dynamicPayloadColumn", &names.payload)?;
        let kind = PayloadKind::of(&found).ok_or_else(|| {
            let reason = "it is neither a string nor a VARIANT column";
            wrong("dynamicPayloadColumn", &names.payload, reason)
        })?;
        let (schemas, found) = column(start, "dynamicSchemaColumn", &names.schema)?;
        if found != DataType::String {
            return Err(wrong("dynamicSchemaColumn", &names.schema, text));
        }
        // Compared by place: names that differ in letter case can be one column.
        let twice = [
            (at == name, "dynamicPayloadColumn", &names.payload),
            (schemas == name, "dynamicSchemaColumn", &names.schema),
            (schemas == at, "dynamicSchemaColumn", &names.schema),
        ];
        if let Some((_, option, given)) = twice.into_iter().find(|(same, ..)| *same) {
            return Err(wrong(option, given, "another option names the same column"));
        }
        Ok(Self {
            name,
            payload: Some(PayloadColumns { at, kind, schemas }),
        })
    }
}

/// The place and the type of the one column called `name`, which `option` gives.
fn column(start: &Start, option: &str, name: &str) -> Result<(usize, DataType)> {
    let same = |other: &str| {
        if start.case_sensitive {
            other == name
        } else {
            other.to_lowercase() == name.to_lowercase()
        }
    };
    let fields = start.schema.fields().iter().enumerate();
    let mut found = fields.filter(|(_, field)| same(field.name()));
    let (at, field) = found
        .next()
        .ok_or_else(|| wrong(option, name, "the query's result has no such column"))?;
    if found.next().is_some() {
        let reason = "the query's result has more than one such column";
        return Err(wrong(option, name, reason));
    }
    Ok((at, DataType::from_arrow_field(field)?))
}

/// The catalog, asked no more often at once than `dynamicCatalogMaxInFlight` allows.
#[derive(Debug)]
struct Gated {
    tables: Arc<dyn SinkTables>,
    gate: Arc<CatalogGate>,
}

/// A table's endpoint behind the gate of its catalog: a commit and a load are calls too.
struct GatedTable {
    table: Arc<dyn CommitTable>,
    gate: Arc<CatalogGate>,
}

#[async_trait]
impl CommitTable for GatedTable {
    fn name(&self) -> String {
        self.table.name()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        let _call = self.gate.enter().await;
        self.table.commit(requirements, updates).await
    }

    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata> {
        let _call = self.gate.enter().await;
        self.table.load(all_snapshots).await
    }

    async fn load_located(&self, all_snapshots: bool) -> Result<(TableMetadata, Option<String>)> {
        let _call = self.gate.enter().await;
        self.table.load_located(all_snapshots).await
    }
}

#[async_trait]
impl SinkTables for Gated {
    async fn open(&self, namespace: &[String], name: &str) -> Result<NamedTable> {
        let _call = self.gate.enter().await;
        let mut found = self.tables.open(namespace, name).await?;
        if let NamedTable::Table(table) = &mut found {
            table.committer = table.committer.take().map(|table| {
                let gate = Arc::clone(&self.gate);
                Arc::new(GatedTable { table, gate }) as Arc<dyn CommitTable>
            });
        }
        Ok(found)
    }

    async fn create_table(
        &self,
        namespace: &[String],
        name: &str,
        request: &Value,
    ) -> Result<CreateOutcome> {
        let _call = self.gate.enter().await;
        self.tables.create_table(namespace, name, request).await
    }

    async fn create_namespace(&self, namespace: &[String]) -> Result<CreateOutcome> {
        let _call = self.gate.enter().await;
        self.tables.create_namespace(namespace).await
    }
}

/// `T` with its calls on the I/O runtime. A call ends when its future is dropped.
pub(crate) struct OnIo<T> {
    runtime: Handle,
    of: Arc<T>,
}

impl<T> OnIo<T> {
    fn new(runtime: &Handle, of: &Arc<T>) -> Self {
        Self {
            runtime: runtime.clone(),
            of: Arc::clone(of),
        }
    }
}

#[async_trait]
impl<T: Loader + 'static> Loader for OnIo<T> {
    type Table = T::Table;

    async fn load(&self, name: &Target) -> Result<Option<Found<T::Table>>> {
        let (of, name) = (Arc::clone(&self.of), name.clone());
        spawned(&self.runtime, async move { of.load(&name).await }).await
    }
}

#[async_trait]
impl<T: Changer + 'static> Changer for OnIo<T> {
    async fn change(&self, table: &Target, rows: &StructType) -> std::result::Result<(), Refusal> {
        let (of, table, rows) = (Arc::clone(&self.of), table.clone(), rows.clone());
        let work = async move { Ok(of.change(&table, &rows).await) };
        spawned(&self.runtime, work)
            .await
            .map_err(Refusal::Failed)?
    }
}

#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod tests;
