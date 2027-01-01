// SPDX-License-Identifier: Apache-2.0
//! `DataStreamWriter::start` past its checks: from the analyzed frame to a running query.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use krishiv_common::error::{KrishivError, LegacyErrorTemp1299};
use krishiv_common::secret::OptionValue;
#[cfg(feature = "lance")]
use krishiv_connectors_lance::{LanceStreamSource, LanceWriteOptions};
#[cfg(feature = "lance")]
use krishiv_exec::physical::PhysNode;
use krishiv_exec::physical::StreamSourcePlan;
use krishiv_plan::ReadSource;
use krishiv_plan::analyzer::{OutputMode, Privilege, Securable, SecurableUse, authorize};
use krishiv_stream::checkpoint_log::CheckpointLog;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::coordinator::drive::SourceFacts;
use krishiv_stream::lower::{SourceBinding, lower};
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

use super::StreamingQuery;
use super::env::Reported;
use super::registry::Launch;
use super::rights::{Recheck, Rights};
use super::run::{self, Checkpoint, SinkFactory, Starting};
use crate::streams::DeliveryGuarantee;
#[cfg(feature = "lance")]
use crate::table_commands::LanceStreamTarget;
use crate::{DataFrame, Session};

/// Where a query writes. Each of these takes a temporary checkpoint folder when the query names none.
#[derive(Clone)]
pub(crate) enum Target {
    Memory,
    Console,
    Noop,
    Foreach(ForeachFactory),
    ForeachBatch(BatchFunction),
    /// `to_table`: a catalog table. Only a Lance table can be written.
    Table(String),
    /// `format("lance")`: the table in the folder the `path` option names.
    #[cfg(feature = "lance")]
    LancePath,
}

/// The caller's `foreach_batch` function.
pub(crate) type BatchFunction =
    Arc<dyn Fn(DataFrame, u64) -> Result<(), KrishivError> + Send + Sync>;

impl Target {
    /// Spark's name of the sink.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Console => "console",
            Self::Noop => "noop",
            Self::Foreach(_) => "foreach",
            Self::ForeachBatch(_) => "foreachBatch",
            Self::Table(_) => "table",
            #[cfg(feature = "lance")]
            Self::LancePath => "lance",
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
}

/// Starts the query of `df`. Runs on the session's executor.
pub(crate) async fn start(df: DataFrame, request: Request) -> Result<StreamingQuery, KrishivError> {
    let session = df.session.clone();
    let reads: Arc<OnceLock<Vec<SecurableUse>>> = Arc::default();
    // The policy version is recorded before the analysis asks the policy, so a change in between is seen.
    let rights = Rights::of(&session.state, recheck(&df, &reads));
    #[cfg(feature = "lance")]
    let (df, table) = match lance_table(&session, &df, &request).await? {
        Some((rows, source, used)) => (rows, Some((source, used))),
        None => (df, None),
    };
    let analysis = df.analysis().await?;
    let mut uses = analysis.analyzed.securables.clone();

    let plan = session.physical_stream(&analysis.analyzed, &analysis.env)?;
    #[cfg(feature = "lance")]
    let lance = lance_source(plan.root(), &analysis.env).await?;
    let mut facts = None;
    let lowered = lower(&plan, &session.stream_worker(&analysis.env), |scan| {
        #[cfg(feature = "lance")]
        let (binding, found, description) = match lance {
            Some(opened) => {
                let (binding, found) = lance_binding(scan, opened)?;
                (binding, found, "LanceSource".to_owned())
            }
            None => source(&session, scan)?,
        };
        #[cfg(not(feature = "lance"))]
        let (binding, found, description) = source(&session, scan)?;
        facts = Some((found, description));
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
    let checkpoint = match &request.checkpoint {
        Some(text) => {
            let (root, location) = session.checkpoint_root(text, &analysis.env).await?;
            uses.extend(location_uses(&location));
            if matches!(request.target, Target::Memory) {
                restoring = memory_restart(&session, &root, &location, request.mode).await?;
            }
            Checkpoint::At(root)
        }
        None => Checkpoint::Temporary,
    };
    #[cfg(feature = "lance")]
    uses.extend(table.iter().map(|(_, used)| used.clone()));
    // Set once: `reads` was made above and nothing else fills it.
    let _ = reads.set(uses);
    let (sink_name, sink_counts) = described_sink(&request.target);
    let reported = Reported::new(described, sink_name.to_owned(), sink_counts);
    #[cfg(feature = "lance")]
    let table = match table {
        Some((source, _)) => Some(lance_sink(&session, &source, &request)?),
        None => None,
    };
    #[cfg(not(feature = "lance"))]
    let table: Option<SinkFactory> = None;
    // A Lance sink commits each epoch once: it skips an epoch the table already has.
    let guarantee = if table.is_some() {
        DeliveryGuarantee::ExactlyOnce
    } else {
        DeliveryGuarantee::AtLeastOnce
    };
    let sink = match table {
        Some(sink) => sink,
        None => sink(&session, &request, &schema, restoring)?,
    };
    let query = run::start(
        &session.state,
        Starting {
            name: request.name,
            lowered,
            source: facts,
            limit: ReadLimit::SourceDefault,
            sink,
            guarantee,
            trigger: request.trigger,
            plan: plan.to_string(),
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

/// The rights a query needs on its checkpoint folder for as long as it runs: those its start asked for.
fn location_uses(location: &str) -> [SecurableUse; 2] {
    [Privilege::Modify, Privilege::Create].map(|privilege| SecurableUse {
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

/// The opened source of a plan over a Lance table; `None` for a plan over any other source.
/// Opened before the plan is lowered, which cannot wait.
#[cfg(feature = "lance")]
async fn lance_source(
    root: &PhysNode,
    env: &crate::session::QueryEnv,
) -> Result<Option<LanceStreamSource>, KrishivError> {
    let mut nodes = vec![root];
    while let Some(node) = nodes.pop() {
        if let PhysNode::StreamSource(scan) = node
            && crate::lance::is_lance(&scan.source)
        {
            let opened = env.catalog.lance();
            return opened
                .stream_source(SourceId(0), &scan.source)
                .await
                .map(Some);
        }
        nodes.extend(node.children());
    }
    Ok(None)
}

/// Binds the columns of `scan`, read when the frame was made, to those `source` has now.
#[cfg(feature = "lance")]
fn lance_binding(
    scan: &StreamSourcePlan,
    source: LanceStreamSource,
) -> Result<(SourceBinding, SourceFacts), KrishivError> {
    let now = crate::table_root::fields_columns(&source.schema())?;
    let columns = scan
        .output
        .iter()
        .map(|c| {
            now.iter()
                .position(|n| *n.name == *c.name && n.data_type == c.data_type)
                .ok_or_else(|| {
                    crate::table_root::unsupported(&format!(
                        "a stream of a Lance table whose column `{}` changed after `load`; \
                         load it again",
                        c.name
                    ))
                })
        })
        .collect::<Result<_, _>>()?;
    Ok((
        SourceBinding {
            source: Arc::new(source),
            columns,
        },
        SourceFacts {
            id: SourceId(0),
            name: crate::lance::LANCE.to_owned(),
            supports_available_now: false,
            read_limit: None,
        },
    ))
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
fn described_sink(target: &Target) -> (&'static str, bool) {
    match target {
        Target::Memory => ("MemorySink", true),
        // Spark prints these two with a JVM object hash or the writer, which have no meaning here.
        Target::Console => ("ConsoleTable", true),
        Target::Foreach(_) => ("ForeachWriterTable", true),
        Target::Noop => ("NoopTable", true),
        Target::ForeachBatch(_) => ("ForeachBatchSink", false),
        Target::Table { .. } => ("Table", true),
        // A Lance table by path is a table sink too.
        #[cfg(feature = "lance")]
        Target::LancePath => ("Table", true),
    }
}

/// The sink of a request, made when the query has its id: a fresh memory sink replaces the table of its name.
fn sink(
    session: &Session,
    request: &Request,
    schema: &SchemaRef,
    restoring: Option<String>,
) -> Result<SinkFactory, KrishivError> {
    let id = SinkId::default_single();
    Ok(match request.target.clone() {
        Target::Memory => {
            let tables = Arc::clone(&session.state.streams.tables);
            let name = request.name.clone().unwrap_or_default();
            let mode = match request.mode {
                OutputMode::Append => MemoryMode::Append,
                OutputMode::Update => MemoryMode::Update,
                OutputMode::Complete => MemoryMode::Complete,
            };
            Box::new(move |_| {
                let sink = MemorySink::open(&tables, &name, id, mode, restoring.as_deref())?;
                Ok(Arc::new(sink) as Arc<dyn StreamSink>)
            })
        }
        Target::Console => {
            let options = plain(&request.options)?;
            let sink = ConsoleSink::try_new(id, &options, Arc::new(print))?;
            Box::new(move |_| Ok(Arc::new(sink) as Arc<dyn StreamSink>))
        }
        Target::Noop => batches(id, Arc::new(|_, _| Ok(()))),
        Target::Foreach(factory) => Box::new(move |launch| {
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
            Box::new(move |launch| {
                let launch = launch.clone();
                let function: ForeachBatchFn = Arc::new(move |epoch, rows| {
                    // Waits for this query inside the function are refused: they would never end.
                    let _working = launch.enter();
                    call(&launch, epoch, rows)
                });
                Ok(Arc::new(ForeachBatchSink::new(id, function)) as Arc<dyn StreamSink>)
            })
        }
        #[cfg(feature = "lance")]
        Target::LancePath => {
            return Err(crate::streaming::unsupported(
                "running a streaming query into a Lance folder without its table".to_owned(),
            ));
        }
        Target::Table(name) => {
            return Err(crate::streaming::unsupported(format!(
                "running a streaming query into the table `{name}`"
            )));
        }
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

/// The Lance table `request` writes, when it writes one: see `Session::lance_stream_target`.
#[cfg(feature = "lance")]
async fn lance_table(
    session: &Session,
    df: &DataFrame,
    request: &Request,
) -> Result<Option<(DataFrame, ReadSource, SecurableUse)>, KrishivError> {
    let target = match &request.target {
        Target::Table(name) => LanceStreamTarget::Table(name),
        Target::LancePath => {
            let path = request.options.get("path").and_then(OptionValue::as_plain);
            let path = path.ok_or_else(|| {
                crate::streaming::unsupported("a Lance streaming sink without a path".to_owned())
            })?;
            LanceStreamTarget::Path(path, &request.options)
        }
        _ => return Ok(None),
    };
    session.lance_stream_target(df, target).await.map(Some)
}

/// The sink of the Lance table `source` names. A secret option reaches the table's location only.
#[cfg(feature = "lance")]
fn lance_sink(
    session: &Session,
    source: &ReadSource,
    request: &Request,
) -> Result<SinkFactory, KrishivError> {
    let options = request
        .options
        .iter()
        .filter_map(|(key, value)| Some((key.clone(), value.as_plain()?.to_owned())))
        .collect();
    let options = LanceWriteOptions::parse(&options)?;
    let env = session.query_env();
    let sink = env
        .catalog
        .lance()
        .stream_sink(source, options, SinkId::default_single())?;
    Ok(Box::new(move |_| Ok(Arc::new(sink) as Arc<dyn StreamSink>)))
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
    Box::new(move |_| Ok(Arc::new(ForeachBatchSink::new(id, function)) as Arc<dyn StreamSink>))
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
