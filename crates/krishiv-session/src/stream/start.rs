// SPDX-License-Identifier: Apache-2.0
//! `DataStreamWriter::start` past its checks: from the analyzed frame to a running query.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use krishiv_common::config::STREAM_DELIVERY;
use krishiv_common::error::{KrishivError, KrishivStreamDeliveryUnsupported, LegacyErrorTemp1299};
use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::StreamSourcePlan;
use krishiv_plan::analyzer::{OutputMode, Privilege, Securable, SecurableUse, authorize};
use krishiv_plan::{Plan, ReadSource, plan_is_deterministic};
use krishiv_stream::checkpoint_log::CheckpointLog;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::coordinator::drive::SourceFacts;
use krishiv_stream::delivery::{SINK_DELIVERY_OPTION, requested_delivery, requested_delivery_key};
use krishiv_stream::guarantee::{Guarantee, effective, resolve, source_may_lose};
use krishiv_stream::lower::{SourceBinding, lower};
use krishiv_stream::sink::Delivery;
use krishiv_stream::sinks::console::ConsoleSink;
use krishiv_stream::sinks::foreach::{
    ForeachBatchFn, ForeachBatchSink, ForeachFactory, ForeachSink, ForeachWriter,
};
use krishiv_stream::sinks::memory::{MemorySink, OutputMode as MemoryMode};
use krishiv_stream::sources::rate::RateMicroBatchSource;
use krishiv_stream::sources::rate_per_second::RateSource;
use krishiv_stream::sources::socket::SocketSource;
use krishiv_stream::trigger::StreamTrigger;
use krishiv_stream::{ReadLimit, StreamSink, StreamSource, WriterId};
use krishiv_types::stream::{SinkId, SourceId};
use krishiv_types::{DataType, StructType};

use super::StreamingQuery;
use super::dynamic_target;
use super::env::Reported;
use super::registry::Launch;
use super::rights::{Recheck, Rights};
use super::run::{self, Checkpoint, SinkFactory, Starting};
use super::table_target::{self, TableTarget};
use crate::stream_sinks::StreamSinkFactory;
use crate::stream_target::StreamWrite;
use crate::table_commands::auto_compact::stream::CompactionPlan;
use crate::{DataFrame, Session};

/// Where a query writes. All but a connector's sink take a temporary checkpoint folder when the query names none.
#[derive(Clone)]
pub(crate) enum Target {
    Memory,
    Console,
    Noop,
    Foreach(ForeachFactory),
    ForeachBatch(BatchFunction),
    /// `to_table`, resolved when the query starts.
    Table(String),
    /// `format("iceberg")` with `dynamicTableColumn`: the tables a column of the rows names.
    DynamicTables,
    /// `format("postgresql")`, until the start checked it and made it a [`Self::Connector`].
    #[cfg(feature = "jdbc")]
    Postgres,
    /// The sink of a registered connector.
    Connector(Arc<dyn StreamSinkFactory>),
}

/// The caller's `foreach_batch` function.
pub(crate) type BatchFunction =
    Arc<dyn Fn(DataFrame, u64) -> Result<(), KrishivError> + Send + Sync>;

impl Target {
    /// Spark's name of the sink.
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Memory => "memory",
            Self::Console => "console",
            Self::Noop => "noop",
            Self::Foreach(_) => "foreach",
            Self::ForeachBatch(_) => "foreachBatch",
            Self::Table(_) => "table",
            Self::DynamicTables => "iceberg",
            #[cfg(feature = "jdbc")]
            Self::Postgres => crate::jdbc_stream::POSTGRESQL,
            Self::Connector(factory) => factory.name(),
        }
    }
}

impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// What the writer asks for, after Spark's own checks passed.
pub(crate) struct Request {
    pub(crate) name: Option<String>,
    pub(crate) mode: OutputMode,
    pub(crate) target: Target,
    pub(crate) options: BTreeMap<String, OptionValue>,
    pub(crate) trigger: StreamTrigger,
    /// The checkpoint folder the user named.
    pub(crate) checkpoint: Option<String>,
    /// Whether the query compacts its Iceberg table when `krishiv.stream.sink.autoCompact.enabled`
    /// is unset: a pipeline's does, one of the Spark API does not.
    pub(crate) auto_compact_by_default: bool,
}

/// Starts the query of `df`. Runs on the session's executor.
pub(crate) async fn start(df: DataFrame, request: Request) -> Result<StreamingQuery, KrishivError> {
    #[cfg(feature = "jdbc")]
    let mut request = request;
    let session = df.session.clone();
    let reads: Arc<OnceLock<Vec<SecurableUse>>> = Arc::default();
    // The policy version is recorded before the analysis asks the policy, so a change in between is seen.
    let rights = Rights::of(&session.state, recheck(&df, &reads));
    let mut table = match &request.target {
        Target::Table(name) => {
            Some(table_target::open(&session, &df, name, &request.options).await?)
        }
        _ => None,
    };
    let df = table.as_ref().map_or(df, |table| table.rows.clone());
    let analysis = df.analysis().await?;
    let mut uses = analysis.analyzed.securables.clone();
    if let Some(table) = &mut table {
        uses.append(&mut table.uses);
    }

    let plan = session.physical_stream(&analysis.analyzed, &analysis.env)?;
    let (requested, asked_by) = requested(&session, &request.options)?;
    let exactly_once = requested == Some(Guarantee::ExactlyOnce);
    if exactly_once {
        check_exactly_once(&analysis.analyzed.plan, &request.trigger, asked_by)?;
    }
    let mut facts = None;
    let mut may_lose = false;
    let lowered = lower(&plan, &session.stream_worker(&analysis.env), |scan| {
        let (binding, found, description) = source(&session, scan)?;
        facts = Some((found, description));
        may_lose = source_may_lose(&*binding.source);
        Ok(binding)
    })?;
    let (facts, described) =
        facts.ok_or_else(|| crate::partitions::internal("a lowered query has no source".into()))?;
    let schema = Arc::clone(lowered.schema());
    let shown = matches!(request.target, Target::Memory)
        .then(|| request.name.clone())
        .flatten();
    // Made before the query runs: a view that is refused must not leave a query behind that the caller cannot stop.
    let shown = shown
        .map(|name| memory_view(&session, name, &schema))
        .transpose()?;
    let mut restoring = None;
    let mut dynamic = None;
    let compactions = Arc::default();
    // A complete output replaces the table's rows each epoch: nothing small is left over.
    let compaction = (request.mode != OutputMode::Complete)
        .then(|| CompactionPlan::of(&session, request.auto_compact_by_default, &compactions))
        .flatten();
    let (compaction, dynamic_compaction) = match request.target {
        Target::DynamicTables => (None, compaction),
        _ => (compaction, None),
    };
    let checkpoint = match &request.checkpoint {
        Some(text) => {
            let also = checkpoint_reads(&request.target);
            let (root, location) = session.checkpoint_root(text, also, &analysis.env).await?;
            uses.extend(location_uses(&location, also));
            if matches!(request.target, Target::Memory) {
                restoring = memory_restart(&session, &root, &location, request.mode).await?;
            }
            if matches!(request.target, Target::DynamicTables) {
                let mut tables =
                    dynamic_target::open(&session, &analysis, &request.options).await?;
                uses.append(&mut tables.uses);
                dynamic = Some(tables.sink(
                    &session,
                    &root,
                    &location,
                    Arc::clone(&schema),
                    dynamic_compaction,
                ));
            }
            Checkpoint::At(root)
        }
        None => Checkpoint::Temporary,
    };
    #[cfg(feature = "jdbc")]
    if matches!(request.target, Target::Postgres) {
        let root = match &checkpoint {
            Checkpoint::At(root) => Some(root),
            Checkpoint::Temporary => None,
        };
        let (target, used) =
            crate::jdbc_stream::prepare(&session, &analysis, request.mode, &request.options, root)
                .await?;
        request.target = target;
        uses.extend(used);
    }
    // Set once: `reads` was made above and nothing else fills it.
    let _ = reads.set(uses);
    let (sink_name, sink_counts) = described_sink(&request.target);
    let reported = Reported::new(described, sink_name.to_owned(), sink_counts, compactions);
    let (sink, delivery) = match (table, dynamic) {
        // A replayed epoch finds its mark in the table.
        (Some(table), _) => (table_sink(table, compaction), Delivery::ExactlyOnce),
        (None, Some(tables)) => (tables, Delivery::ExactlyOnce),
        (None, None) => sink(&session, &request, &schema, exactly_once, restoring)?,
    };
    let guarantee = resolve(requested, &effective([may_lose], delivery))
        .map_err(|unmet| unmet.into_error(asked_by))?;
    let plan_identity = match &request.target {
        // A replay writes the same rows only from the same plan.
        Target::Connector(_) => krishiv_plan_codec::identity(&plan)
            .map_err(|e| crate::partitions::internal(e.to_string()))?,
        _ => Vec::new(),
    };
    let query = run::start(
        &session.state,
        Starting {
            name: request.name,
            lowered,
            source: facts,
            limit: ReadLimit::SourceDefault,
            sink,
            guarantee: guarantee.into(),
            trigger: request.trigger,
            plan: plan.to_string(),
            plan_identity,
            checkpoint,
            rights,
            reported,
        },
    )
    .await?;
    if let Some((name, table)) = shown {
        // As Spark: the view is made once the query runs, and replaces one of the same name.
        let case_sensitive = session.query_env().analysis.conf.case_sensitive;
        session.state.catalog.put(&name, table, case_sensitive);
        session.state.cache.forget_view(&name, case_sensitive);
    }
    Ok(query)
}

/// The query's columns, as a connector's sink checks them.
fn struct_type(schema: &SchemaRef) -> Result<StructType, KrishivError> {
    match DataType::from_arrow(&arrow_schema::DataType::Struct(schema.fields().clone()))? {
        DataType::Struct(columns) => Ok(columns),
        other => Err(crate::partitions::internal(format!(
            "a query's columns read as the type {other}"
        ))),
    }
}

/// The guarantee the query is asked for (none is `auto`), and the option or key that asks.
fn requested(
    session: &Session,
    options: &BTreeMap<String, OptionValue>,
) -> Result<(Option<Guarantee>, &'static str), KrishivError> {
    let option: BTreeMap<String, OptionValue> = options
        .iter()
        .filter(|(key, _)| key.eq_ignore_ascii_case(SINK_DELIVERY_OPTION))
        .map(|(_, value)| (SINK_DELIVERY_OPTION.to_owned(), value.clone()))
        .collect();
    let option = plain(&option)?;
    let conf: BTreeMap<String, String> = session
        .conf()
        .get(STREAM_DELIVERY.key)
        .map(|value| (STREAM_DELIVERY.key.to_owned(), value))
        .into_iter()
        .collect();
    Ok((
        requested_delivery(&conf, &option)?.map(Guarantee::from),
        requested_delivery_key(&conf, &option),
    ))
}

/// A plan or trigger whose replay may write other rows cannot be exactly once. `asked_by` is the option or key that
/// asks for it.
fn check_exactly_once(
    plan: &Plan,
    trigger: &StreamTrigger,
    asked_by: &str,
) -> Result<(), KrishivError> {
    let cause = if matches!(trigger, StreamTrigger::Continuous { .. }) {
        "a continuous trigger commits rows before the epoch's end is recorded"
    } else if !plan_is_deterministic(plan.root()) {
        "the query has a nondeterministic expression, so a replay can give other rows"
    } else {
        return Ok(());
    };
    Err(KrishivStreamDeliveryUnsupported {
        effective: format!("`{}`", Guarantee::AtLeastOnce.name()),
        expected: format!("`{}`", Guarantee::ExactlyOnce.name()),
        reason: format!("`{asked_by}` asks for it; {cause}"),
        fix: format!("Change the query, or set `{asked_by}` to `at_least_once`."),
    }
    .into())
}

/// The temporary view a memory query's rows are read by, with every refusal
/// [`Session::register_batch_source`] has. It is in the catalog only once the query runs.
fn memory_view(
    session: &Session,
    name: String,
    schema: &SchemaRef,
) -> Result<(String, crate::catalog::TempTable), KrishivError> {
    if session.state.mode.restricted() {
        return Err(session.refuse_read_only(krishiv_sql::StatementClass::Session));
    }
    if crate::catalog::is_unwritable_view_name(&name) {
        return Err(crate::catalog::reserved_temp_view_name(&name));
    }
    let tables = Arc::clone(&session.state.streams.tables);
    let rows = name.clone();
    let table = session.source_table(
        "memory",
        Arc::clone(schema),
        crate::SourceRead::Whole(Arc::new(move || Ok(tables.rows(&rows)))),
        None,
        crate::catalog::SourceCode::Engine,
    )?;
    Ok((name, table))
}

/// The folder of epoch records a memory query goes on from, `None` for a new query. Only a complete result can go on
/// from a checkpoint: the rows of the other modes were in the memory of the earlier run. Asked before the query is
/// registered, so a refused start leaves a running query of the same checkpoint alone.
async fn memory_restart(
    session: &Session,
    root: &CheckpointRoot,
    location: &str,
    mode: OutputMode,
) -> Result<Option<String>, KrishivError> {
    let log = CheckpointLog::new(root.clone(), WriterId::random());
    let recorded = session
        .state
        .runtime
        .executor()
        .io_handle()
        .spawn(async move { log.has_epoch_records().await })
        .await
        .map_err(|e| {
            crate::partitions::internal(format!("reading a checkpoint did not end: {e}"))
        })??;
    if !recorded {
        return Ok(None);
    }
    let checkpoint_path = format!("{location}/offsets");
    if mode == OutputMode::Complete {
        return Ok(Some(checkpoint_path));
    }
    Err(LegacyErrorTemp1299 { checkpoint_path }.into())
}

/// What a query into `target` needs on its checkpoint folder besides the write. A PostgreSQL sink, and one whose
/// tables a column names, keep rows themselves there, and a restart copies them into the tables its caller names.
fn checkpoint_reads(target: &Target) -> &'static [Privilege] {
    match target {
        #[cfg(feature = "jdbc")]
        Target::Postgres => &[Privilege::Select],
        Target::DynamicTables => &[Privilege::Select],
        _ => &[],
    }
}

/// The rights a query needs on its checkpoint folder for as long as it runs: those its start asked for.
fn location_uses<'a>(
    location: &'a str,
    also: &'a [Privilege],
) -> impl Iterator<Item = SecurableUse> + 'a {
    let write = [Privilege::Modify, Privilege::Create];
    write
        .into_iter()
        .chain(also.iter().copied())
        .map(move |privilege| SecurableUse {
            securable: Securable::Path(OptionValue::from_user("path", location)),
            privilege,
            columns: BTreeSet::new(),
        })
}

/// Asks the policy again for what the query's analysis read and for its checkpoint folder. The query is not analyzed again: that would follow a
/// temporary view replaced since the start. Holds no session, and keeps what the frame must keep alive.
fn recheck(df: &DataFrame, reads: &Arc<OnceLock<Vec<SecurableUse>>>) -> Recheck {
    let policy = Arc::clone(&df.session.state.policy);
    let principal = Arc::clone(&df.session.state.principal);
    let reads = Arc::clone(reads);
    let keep = df.keep.clone();
    Box::new(move || {
        let _alive = &keep;
        let (policy, principal, reads) = (
            Arc::clone(&policy),
            Arc::clone(&principal),
            Arc::clone(&reads),
        );
        Box::pin(async move {
            for read in reads.get().into_iter().flatten() {
                authorize(&*policy, &principal, &read.securable, read.privilege).await?;
            }
            Ok(())
        })
    })
}

/// The running source of a scan. A source this build cannot run is refused by its name.
fn source(
    session: &Session,
    scan: &StreamSourcePlan,
) -> Result<(SourceBinding, SourceFacts, String), KrishivError> {
    let id = SourceId(0);
    let bound = |source: Arc<dyn StreamSource>, format: &str, description: String| {
        (
            SourceBinding {
                source,
                columns: (0..scan.output.len()).collect(),
            },
            SourceFacts {
                id,
                name: format.to_owned(),
                supports_available_now: false,
                read_limit: None,
            },
            description,
        )
    };
    match &scan.source {
        ReadSource::Files {
            format, options, ..
        } if format == "rate-micro-batch" => {
            let source = RateMicroBatchSource::try_new(id, &plain(options)?)?;
            let description = source.description();
            Ok(bound(Arc::new(source), format, description))
        }
        ReadSource::Files {
            format, options, ..
        } if format == "rate" => {
            let source = RateSource::try_new(id, &plain(options)?)?;
            let description = source.description();
            Ok(bound(Arc::new(source), format, description))
        }
        ReadSource::Files {
            format, options, ..
        } if format == "socket" => {
            // The source opens a plain TCP connection, which the policy's connector never sees.
            if session.state.runtime.egress_policy().enforced() {
                return Err(crate::streaming::unsupported(
                    "the `socket` source while an egress policy (krishiv.io.egress.*) is enforced: it connects to \
                     its host directly and cannot follow the policy"
                        .into(),
                ));
            }
            let source = SocketSource::try_new(id, &plain(options)?)?;
            let description = source.description();
            Ok(bound(Arc::new(source), format, description))
        }
        ReadSource::Files { format, .. } => Err(crate::streaming::unsupported(format!(
            "running a streaming query over the `{format}` source"
        ))),
        ReadSource::Table { .. } => Err(crate::streaming::unsupported(
            "running a streaming query over a table".into(),
        )),
        ReadSource::Connector { name, options, .. } => {
            let sources = &session.runtime().stream_sources;
            let factory = sources.get(name).ok_or_else(|| {
                crate::streaming::unsupported(format!(
                    "running a streaming query over the `{name}` source"
                ))
            })?;
            let built = factory.build(id, options, sources.deps())?;
            let columns = columns(name, &built.source.schema(), scan)?;
            let facts = SourceFacts {
                id,
                name: name.clone(),
                supports_available_now: built.source.supports_available_now(),
                read_limit: built.read_limit,
            };
            let source = built.source;
            Ok((SourceBinding { source, columns }, facts, built.description))
        }
        _ => Err(crate::streaming::unsupported(
            "running a streaming query over this source".into(),
        )),
    }
}

/// The place of each scanned column in the schema of the connector `name`'s source.
fn columns(
    name: &str,
    schema: &SchemaRef,
    scan: &StreamSourcePlan,
) -> Result<Vec<usize>, KrishivError> {
    scan.output
        .iter()
        .map(|column| {
            let found = schema
                .fields()
                .iter()
                .position(|f| f.name() == &*column.name);
            found.ok_or_else(|| {
                crate::partitions::internal(format!(
                    "the `{name}` source has no column `{}` it declared",
                    column.name
                ))
            })
        })
        .collect()
}

/// Spark's name for the sink of a request, and whether progress reports count its rows.
fn described_sink(target: &Target) -> (&str, bool) {
    match target {
        Target::Memory => ("MemorySink", true),
        // Spark prints these two with a JVM object hash or the writer, which have no meaning here.
        Target::Console => ("ConsoleTable", true),
        Target::Foreach(_) => ("ForeachWriterTable", true),
        Target::Noop => ("NoopTable", true),
        Target::ForeachBatch(_) => ("ForeachBatchSink", false),
        Target::Table { .. } => ("Table", true),
        Target::DynamicTables => (target.name(), true),
        #[cfg(feature = "jdbc")]
        Target::Postgres => (target.name(), true),
        Target::Connector(factory) => (factory.description(), true),
    }
}

/// The sink of a request, made when the query has its id: a fresh memory sink replaces the table of its name.
fn sink(
    session: &Session,
    request: &Request,
    schema: &SchemaRef,
    exactly_once: bool,
    restoring: Option<String>,
) -> Result<(SinkFactory, Delivery), KrishivError> {
    let id = SinkId::default_single();
    // The built-in sinks have a temporary checkpoint, so none promises more than this.
    let mut delivery = Delivery::AtLeastOnceBatch;
    let factory: SinkFactory = match request.target.clone() {
        Target::Memory => {
            let tables = Arc::clone(&session.state.streams.tables);
            let name = request.name.clone().unwrap_or_default();
            let mode = match request.mode {
                OutputMode::Append => MemoryMode::Append,
                OutputMode::Update => MemoryMode::Update,
                OutputMode::Complete => MemoryMode::Complete,
            };
            Box::new(move |_, _| {
                let sink = MemorySink::open(&tables, &name, id, mode, restoring.as_deref())?;
                Ok(Arc::new(sink) as Arc<dyn StreamSink>)
            })
        }
        Target::Console => {
            let options = plain(&request.options)?;
            let sink = ConsoleSink::try_new(id, &options, Arc::new(print))?;
            Box::new(move |_, _| Ok(Arc::new(sink) as Arc<dyn StreamSink>))
        }
        Target::Noop => batches(id, Arc::new(|_, _| Ok(()))),
        Target::Foreach(factory) => Box::new(move |launch, _| {
            let launch = launch.clone();
            let factory: ForeachFactory = Arc::new(move || {
                let _working = launch.enter();
                Box::new(OwnWriter {
                    writer: Some(factory()),
                    launch: launch.clone(),
                })
            });
            Ok(Arc::new(ForeachSink::new(id, factory)) as Arc<dyn StreamSink>)
        }),
        Target::ForeachBatch(function) => {
            let call = batch_call(session, Arc::clone(schema), function);
            Box::new(move |launch, _| {
                let launch = launch.clone();
                let function: ForeachBatchFn = Arc::new(move |epoch, rows| {
                    // Waits for this query inside the function are refused: they would never end.
                    let _working = launch.enter();
                    call(&launch, epoch, rows)
                });
                Ok(Arc::new(ForeachBatchSink::new(id, function)) as Arc<dyn StreamSink>)
            })
        }
        Target::Table(name) => {
            return Err(crate::partitions::internal(format!(
                "the table `{name}` of a streaming query was not opened"
            )));
        }
        Target::DynamicTables => {
            return Err(crate::partitions::internal(
                "the tables a column names were not opened: the query has no checkpoint folder"
                    .into(),
            ));
        }
        #[cfg(feature = "jdbc")]
        Target::Postgres => {
            return Err(crate::partitions::internal(
                "the postgresql sink was not checked before it was made".into(),
            ));
        }
        Target::Connector(factory) => {
            let mut options = request.options.clone();
            options.retain(|key, _| {
                !key.eq_ignore_ascii_case("checkpointLocation")
                    && !key.eq_ignore_ascii_case(SINK_DELIVERY_OPTION)
            });
            let columns = struct_type(schema)?;
            factory.check(&options, &columns)?;
            let deps = session.runtime().stream_sinks.deps();
            let sink = factory.build(id, &options, &columns, exactly_once, deps)?;
            delivery = sink.delivery();
            Box::new(move |_, _| Ok(sink))
        }
    };
    Ok((factory, delivery))
}

/// The sink of an opened table, for the run that has its id and its writer token.
fn table_sink(table: TableTarget, compaction: Option<CompactionPlan>) -> SinkFactory {
    let TableTarget {
        target,
        options,
        quoted,
        ..
    } = table;
    Box::new(move |launch, run| {
        let compaction = compaction.map(|c| c.of_query(quoted, run.query_id.to_string()));
        let mut write = StreamWrite::new(run.query_id, SinkId::default_single());
        write.token = run.token;
        write.scope = run.scope;
        write.on_lost_mark = options.on_lost_mark;
        write.skip_incompatible = options.skip_incompatible;
        if let Some(compaction) = compaction {
            launch.on_stop(compaction.stopper());
            write.observer = Some(Arc::new(compaction));
        }
        target.sink(write)
    })
}

/// The caller's `foreach` writer. The query's end waits for a call that runs, and for the writer to be dropped, so
/// waits for this query inside either are refused: they would never end.
struct OwnWriter {
    /// Empty only while this is dropped.
    writer: Option<Box<dyn ForeachWriter>>,
    launch: Launch,
}

impl OwnWriter {
    fn call<T>(
        &mut self,
        function: impl FnOnce(&mut dyn ForeachWriter) -> Result<T, String>,
    ) -> Result<T, String> {
        let _working = self.launch.enter();
        match &mut self.writer {
            Some(writer) => function(writer.as_mut()),
            None => Err("the `foreach` writer was dropped".to_owned()),
        }
    }
}

impl ForeachWriter for OwnWriter {
    fn open(&mut self, partition_id: u32, epoch_id: u64) -> Result<bool, String> {
        self.call(|writer| writer.open(partition_id, epoch_id))
    }

    fn process(&mut self, batch: &RecordBatch, row: usize) -> Result<(), String> {
        self.call(|writer| writer.process(batch, row))
    }

    fn close(&mut self, error: Option<&str>) -> Result<(), String> {
        self.call(|writer| writer.close(error))
    }
}

impl Drop for OwnWriter {
    fn drop(&mut self) {
        let _working = self.launch.enter();
        drop(self.writer.take());
    }
}

/// Calls `function` with an epoch's rows as a batch frame of `session`. Holds the session weakly: a query that held
/// it would keep a session its owner dropped, which has to stop its queries. A batch between that drop and the stop is
/// not run and not committed; [`Launch::session_gone`] makes its error the stop.
fn batch_call(
    session: &Session,
    schema: SchemaRef,
    function: BatchFunction,
) -> impl Fn(&Launch, u64, &[RecordBatch]) -> Result<(), String> + Send + Sync + 'static {
    let state = Arc::downgrade(&session.state);
    move |launch, epoch, rows| {
        let Some(state) = state.upgrade() else {
            launch.session_gone();
            return Err("the session of the query was closed".to_owned());
        };
        let session = Session::of_state(state);
        futures::executor::block_on(session.script_result(Arc::clone(&schema), rows.to_vec()))
            .and_then(|frame| function(frame, epoch))
            .map_err(|e| e.to_string())
    }
}

fn batches(id: SinkId, function: ForeachBatchFn) -> SinkFactory {
    Box::new(move |_, _| Ok(Arc::new(ForeachBatchSink::new(id, function)) as Arc<dyn StreamSink>))
}

/// The console sink's output. A closed standard output does not end the query.
fn print(text: &str) {
    let mut out = std::io::stdout().lock();
    let _ = out.write_all(text.as_bytes()).and_then(|()| out.flush());
}

/// Options as text. No source or sink here takes a secret, so one is refused, not shown.
pub(crate) fn plain(
    options: &BTreeMap<String, OptionValue>,
) -> Result<BTreeMap<String, String>, KrishivError> {
    options
        .iter()
        .map(|(key, value)| match value.as_plain() {
            Some(text) => Ok((key.clone(), text.to_owned())),
            None => Err(crate::streaming::unsupported(format!(
                "a secret in the streaming option `{key}`"
            ))),
        })
        .collect()
}
