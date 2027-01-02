// SPDX-License-Identifier: Apache-2.0
//! `DataStreamWriter::start` past its checks: from the analyzed frame to a running query.

use std::collections::{BTreeMap, HashSet};
use std::io::Write as _;
use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use krishiv_common::error::{KrishivError, LegacyErrorTemp1299};
use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::StreamSourcePlan;
use krishiv_plan::analyzer::{OutputMode, Principal, Privilege, Securable, SecurableUse};
use krishiv_plan::event_time::EventTimes;
use krishiv_plan::{Grouping, LogicalPlan, PlanNode, ReadSource};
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
use super::statics;
use crate::access::{Allowed, RecordingPolicy};
use crate::session::ReleaseFooters;
use crate::streams::DeliveryGuarantee;
use crate::{DataFrame, Session};

/// Where a query writes. Each of these takes a temporary checkpoint folder when the query names none.
#[derive(Clone)]
pub(crate) enum Target {
    Memory,
    Console,
    Noop,
    Foreach(ForeachFactory),
    ForeachBatch(BatchFunction),
    /// `to_table`, refused before the start.
    Table(String),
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
    let needed: Arc<OnceLock<Needed>> = Arc::default();
    // The policy version is recorded before the analysis asks the policy, so a change in between is seen.
    let rights = Rights::of(&session.state, recheck(&df, &needed));
    let policy = Arc::new(RecordingPolicy::new(Arc::clone(&session.state.policy)));
    let analysis = df.recorded_analysis(&policy).await?;
    let mut held = policy.allowed();
    let views = &analysis.analyzed.views;
    let mut named = views.iter().any(|view| view.owner.is_some()).then(|| {
        let of_owners = |used: &SecurableUse| {
            let mut reads = views.iter().flat_map(|view| &view.owner_reads);
            reads.any(|read| read.securable == used.securable)
        };
        let uses = analysis.analyzed.securables.iter();
        let named = uses.filter(|used| !of_owners(used));
        named.map(|used| used.securable.clone()).collect::<Vec<_>>()
    });
    if request.mode == OutputMode::Update && groups_by_event_time(analysis.analyzed.plan.root()) {
        return Err(crate::streaming::unsupported(
            "a streaming aggregation in update output mode grouped by an event time with a watermark (drop the \
             watermark, which keeps every group, or use the complete output mode)"
                .to_owned(),
        ));
    }

    let planner = session.stream_planner(&analysis.analyzed, &analysis.env)?;
    let catalog = &analysis.env.catalog;
    catalog.refuse_unfollowed(analysis.analyzed.plan.root())?;
    // The tables the streams are joined with; a stream is no scan.
    let plan = {
        let _release = ReleaseFooters(catalog);
        catalog
            .open_files_unsampled(analysis.analyzed.plan.root())
            .await?;
        planner.plan(catalog, planner.start)?
    };
    let worker = session.stream_worker(&analysis.env);
    let mut facts = Vec::new();
    let mut described = Vec::new();
    let mut lowered = lower(&plan, &worker, sink_mode(request.mode), |scan| {
        // As in Spark, a source's id is its place among the plan's sources.
        let id = u32::try_from(facts.len()).map(SourceId).map_err(|_| {
            crate::partitions::internal("a query has too many sources to number".into())
        })?;
        let (binding, found, description) = source(&session, id, scan)?;
        facts.push(found);
        described.push((id, description));
        Ok(binding)
    })?;
    let sees_views = session.may_see_definer_reads(views).await;
    let tables = statics::Tables {
        planner,
        worker,
        catalog: Arc::clone(catalog),
        may_name: sees_views,
    };
    statics::follow(&mut lowered, tables, &plan)?;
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
            let (root, location, place) = session.checkpoint_root(text, &analysis.env).await?;
            let rights = location_rights(&session.state.principal, &location);
            if let Some(named) = &mut named {
                named.extend(rights.iter().map(|right| right.securable.clone()));
            }
            held.extend(rights);
            if matches!(request.target, Target::Memory) {
                restoring = memory_restart(&session, &root, &location, request.mode).await?;
            }
            Checkpoint::At(root, place)
        }
        None => Checkpoint::Temporary,
    };
    // Set once: `needed` was made above and nothing else fills it.
    let _ = needed.set(Needed {
        rights: held,
        named,
    });
    // As a batch query's profile: the plan shows what a view's owner reads only to a reader who may read that too.
    let shown_plan = if sees_views {
        plan.to_string()
    } else {
        WITHHELD_PLAN.to_owned()
    };
    let (sink_name, sink_counts) = described_sink(&request.target);
    let reported = Reported::new(described, sink_name.to_owned(), sink_counts);
    let sink = sink(&session, &request, &schema, restoring)?;
    let query = run::start(
        &session.state,
        Starting {
            name: request.name,
            lowered,
            sources: facts,
            limit: ReadLimit::SourceDefault,
            sink,
            guarantee: DeliveryGuarantee::AtLeastOnce,
            trigger: request.trigger,
            plan: shown_plan,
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

/// Whether an aggregation of `root` groups by an event time with a watermark, or by a window of one. In update mode
/// Spark then drops late rows and removes the groups the watermark has passed, which the aggregate does not do yet: it
/// would update a group from a late row and keep every group for ever. In complete mode Spark does neither.
fn groups_by_event_time(root: &LogicalPlan) -> bool {
    let times = EventTimes::of(root);
    let mut seen = HashSet::new();
    let mut left = vec![root];
    while let Some(p) = left.pop() {
        if !seen.insert(std::ptr::from_ref(p)) {
            continue;
        }
        if let PlanNode::Aggregate {
            input,
            grouping: Grouping::GroupBy(keys),
            ..
        } = &p.node
            && keys.iter().any(|key| times.marks_expr(input, key))
        {
            return true;
        }
        p.for_each_child(&mut |child| left.push(&**child));
    }
    false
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
fn location_rights(principal: &Principal, location: &str) -> [Allowed; 2] {
    [Privilege::Modify, Privilege::Create].map(|privilege| Allowed {
        principal: principal.clone(),
        securable: Securable::Path(OptionValue::from_user("path", location)),
        privilege,
        rows: None,
    })
}

/// What the plan of a query says to a reader who may not see what the views it reads are made of.
const WITHHELD_PLAN: &str = "(not shown: the query reads a view with its owner's rights, and you may not read all that the view reads)";

/// What a query needs the right to for as long as it runs.
struct Needed {
    rights: Vec<Allowed>,
    /// What the query itself names, when it also reads what only a view of another author names.
    named: Option<Vec<Securable>>,
}

impl Needed {
    /// Whether the caller may be told of `right`. Of what a view's owner reads, and of what only the view's text names,
    /// the caller learns no more than that a right is gone, as at the start.
    /// A function is always named: the caller is never asked for one that only a view's text calls.
    fn may_name(&self, right: &Allowed) -> bool {
        right.principal.definer_for.is_none()
            && self.named.as_ref().is_none_or(|named| {
                named.iter().any(|used| match (used, &right.securable) {
                    // A view's name is asked as a table's too, before it is known to be a view.
                    (
                        Securable::Table(read) | Securable::View(read),
                        Securable::Table(asked)
                        | Securable::View(asked)
                        | Securable::Column { table: asked, .. },
                    ) => read == asked,
                    (read, asked) => read == asked,
                }) || matches!(right.securable, Securable::Function(_))
            })
    }
}

/// Asks the policy again for every right that the start's analysis had, each as the principal it was asked for, and
/// for the checkpoint folder. The query is not analyzed again: that would follow a temporary view replaced since the
/// start. Holds no session, and keeps what the frame must keep alive.
fn recheck(df: &DataFrame, needed: &Arc<OnceLock<Needed>>) -> Recheck {
    let policy = Arc::clone(&df.session.state.policy);
    let needed = Arc::clone(needed);
    let keep = df.keep.clone();
    Box::new(move || {
        let _alive = &keep;
        let (policy, needed) = (Arc::clone(&policy), Arc::clone(&needed));
        Box::pin(async move {
            let Some(needed) = needed.get() else {
                return Ok(());
            };
            for right in &needed.rights {
                if let Err(e) = right.ask_again(&*policy).await {
                    return Err(if needed.may_name(right) {
                        e
                    } else {
                        withheld(&e)
                    });
                }
            }
            Ok(())
        })
    })
}

/// `e` as told to a reader who may not know what it is about: its class and nothing else.
pub(super) fn withheld(e: &KrishivError) -> KrishivError {
    e.redacted().without_pending_site()
}

/// The running source of a scan. A source this build cannot run is refused by its name.
fn source(
    session: &Session,
    id: SourceId,
    scan: &StreamSourcePlan,
) -> Result<(SourceBinding, SourceFacts, String), KrishivError> {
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
    }
}

/// The output mode as the runtime names it.
fn sink_mode(mode: OutputMode) -> MemoryMode {
    match mode {
        OutputMode::Append => MemoryMode::Append,
        OutputMode::Update => MemoryMode::Update,
        OutputMode::Complete => MemoryMode::Complete,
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
            let mode = sink_mode(request.mode);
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
