// SPDX-License-Identifier: Apache-2.0
//! `DataStreamWriter::start` past its checks: from the analyzed frame to a running query.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::sync::{Arc, OnceLock};

use arrow_schema::SchemaRef;
use krishiv_common::error::{KrishivError, KrishivStreamDeliveryUnsupported};
use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::StreamSourcePlan;
use krishiv_plan::analyzer::{OutputMode, SecurableUse, authorize};
use krishiv_plan::{Plan, ReadSource, plan_is_deterministic};
use krishiv_stream::coordinator::drive::SourceFacts;
use krishiv_stream::delivery::{Guarantee, effective, resolve, source_may_lose};
use krishiv_stream::lower::{SourceBinding, lower};
use krishiv_stream::sink::Delivery;
use krishiv_stream::sinks::console::ConsoleSink;
use krishiv_stream::sinks::foreach::{
    ForeachBatchFn, ForeachBatchSink, ForeachFactory, ForeachSink,
};
use krishiv_stream::sinks::memory::{MemorySink, OutputMode as MemoryMode};
use krishiv_stream::sources::rate::RateMicroBatchSource;
use krishiv_stream::sources::rate_per_second::RateSource;
use krishiv_stream::sources::socket::SocketSource;
use krishiv_stream::trigger::StreamTrigger;
use krishiv_stream::{ReadLimit, StreamSink, StreamSource};
use krishiv_types::stream::{SinkId, SourceId};
use krishiv_types::{DataType, StructType};

use super::StreamingQuery;
use super::rights::{Recheck, Rights};
use super::run::{self, Checkpoint, SinkFactory, Starting};
use crate::stream_sinks::StreamSinkFactory;
use crate::{DataFrame, Session};

/// Where a query writes. All but a connector's sink take a temporary checkpoint folder.
#[derive(Clone)]
pub(crate) enum Target {
    Memory,
    Console,
    Noop,
    Foreach(ForeachFactory),
    ForeachBatch(BatchFunction),
    /// `to_table`, refused before the start.
    Table(String),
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
    /// The checkpoint folder as given; only for a connector's sink.
    pub(crate) checkpoint: Option<String>,
}

/// Starts the query of `df`. Runs on the session's executor.
pub(crate) async fn start(df: DataFrame, request: Request) -> Result<StreamingQuery, KrishivError> {
    let session = df.session.clone();
    let reads: Arc<OnceLock<Vec<SecurableUse>>> = Arc::default();
    // The policy version is recorded before the analysis asks the policy, so a change in between is seen.
    let rights = Rights::of(&session.state, recheck(&df, &reads));
    let analysis = df.analysis().await?;
    // Set once: `reads` was made above and nothing else fills it.
    let _ = reads.set(analysis.analyzed.securables.clone());

    let plan = session.physical_stream(&analysis.analyzed, &analysis.env)?;
    let requested = session
        .conf()
        .get("krishiv.streaming.delivery")
        .and_then(|name| Guarantee::from_name(&name));
    let exactly_once = requested == Some(Guarantee::ExactlyOnce);
    if exactly_once {
        check_exactly_once(&analysis.analyzed.plan, &request.trigger)?;
    }
    let mut facts = None;
    let mut may_lose = false;
    let lowered = lower(&plan, &session.stream_worker(&analysis.env), |scan| {
        let (binding, found) = source(&session, scan)?;
        facts = Some(found);
        may_lose = source_may_lose(&*binding.source);
        Ok(binding)
    })?;
    let facts =
        facts.ok_or_else(|| crate::partitions::internal("a lowered query has no source".into()))?;
    let schema = Arc::clone(lowered.schema());
    let shown = matches!(request.target, Target::Memory)
        .then(|| request.name.clone())
        .flatten();
    let (sink, delivery) = sink(&session, &request, &schema, exactly_once)?;
    let guarantee = resolve(requested, &effective([may_lose], delivery))?;
    let plan_identity = match &request.target {
        // A replay writes the same rows only from the same plan.
        Target::Connector(_) => krishiv_plan_codec::identity(&plan)
            .map_err(|e| crate::partitions::internal(e.to_string()))?,
        _ => Vec::new(),
    };
    let checkpoint = match &request.checkpoint {
        Some(text) => Checkpoint::At(session.checkpoint_root(text, &analysis.env).await?),
        None => Checkpoint::Temporary,
    };
    let query = run::start(
        &session.state,
        Starting {
            name: request.name,
            lowered,
            source: facts,
            limit: ReadLimit::All,
            sink,
            guarantee: guarantee.into(),
            trigger: request.trigger,
            plan: plan.to_string(),
            plan_identity,
            checkpoint,
            rights,
        },
    )
    .await?;
    if let Some(name) = shown {
        // As Spark: the view is made once the query runs, and replaces one of the same name.
        let tables = Arc::clone(&session.state.streams.tables);
        let table = name.clone();
        let made = session.register_batch_source(
            &name,
            "memory",
            schema,
            Arc::new(move || Ok(tables.rows(&table))),
        );
        if let Err(refused) = made {
            // The caller gets no handle, so the query must not go on without one.
            query.stop().await?;
            return Err(refused);
        }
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

/// A plan or trigger whose replay may write other rows cannot be exactly once.
fn check_exactly_once(plan: &Plan, trigger: &StreamTrigger) -> Result<(), KrishivError> {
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
        reason: format!("`krishiv.streaming.delivery` asks for it; {cause}"),
        fix: "Change the query, or set `krishiv.streaming.delivery` to `at_least_once`.".to_owned(),
    }
    .into())
}

/// Asks the policy again for what the query's analysis read. The query is not analyzed again: that would follow a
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
) -> Result<(SourceBinding, SourceFacts), KrishivError> {
    let id = SourceId(0);
    let bound = |source: Arc<dyn StreamSource>, format: &str| {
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
        )
    };
    match &scan.source {
        ReadSource::Files {
            format, options, ..
        } if format == "rate-micro-batch" => {
            let source = RateMicroBatchSource::try_new(id, &plain(options)?)?;
            Ok(bound(Arc::new(source), format))
        }
        ReadSource::Files {
            format, options, ..
        } if format == "rate" => {
            let source = RateSource::try_new(id, &plain(options)?)?;
            Ok(bound(Arc::new(source), format))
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
            Ok(bound(Arc::new(source), format))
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
                name: built.description,
                supports_available_now: built.source.supports_available_now(),
                read_limit: built.read_limit,
            };
            let source = built.source;
            Ok((SourceBinding { source, columns }, facts))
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

/// The sink of a request, made when the query has its id: a fresh memory sink replaces the table of its name.
fn sink(
    session: &Session,
    request: &Request,
    schema: &SchemaRef,
    exactly_once: bool,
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
            Box::new(move |_| {
                let sink = MemorySink::open(&tables, &name, id, mode, None)?;
                Ok(Arc::new(sink) as Arc<dyn StreamSink>)
            })
        }
        Target::Console => {
            let options = plain(&request.options)?;
            let sink = ConsoleSink::try_new(id, &options, Arc::new(print))?;
            Box::new(move |_| Ok(Arc::new(sink) as Arc<dyn StreamSink>))
        }
        Target::Noop => batches(id, Arc::new(|_, _| Ok(()))),
        Target::Foreach(factory) => {
            Box::new(move |_| Ok(Arc::new(ForeachSink::new(id, factory)) as Arc<dyn StreamSink>))
        }
        Target::ForeachBatch(function) => {
            let call = batch_call(session, Arc::clone(schema), function);
            Box::new(move |launch| {
                let launch = launch.clone();
                let function: ForeachBatchFn = Arc::new(move |epoch, rows| {
                    // Waits for this query inside the function are refused: they would never end.
                    let _working = launch.enter();
                    call(epoch, rows)
                });
                Ok(Arc::new(ForeachBatchSink::new(id, function)) as Arc<dyn StreamSink>)
            })
        }
        Target::Table(name) => {
            return Err(crate::streaming::unsupported(format!(
                "running a streaming query into the table `{name}`"
            )));
        }
        Target::Connector(factory) => {
            let mut options = request.options.clone();
            options.retain(|key, _| !key.eq_ignore_ascii_case("checkpointLocation"));
            let columns = struct_type(schema)?;
            factory.check(&options, &columns)?;
            let deps = session.runtime().stream_sinks.deps();
            let sink = factory.build(id, &options, &columns, exactly_once, deps)?;
            delivery = sink.delivery();
            Box::new(move |_| Ok(sink))
        }
    };
    Ok((factory, delivery))
}

/// Calls `function` with an epoch's rows as a batch frame of `session`. Holds the session weakly: a query that held
/// it would keep a session its owner dropped, which has to stop its queries.
fn batch_call(session: &Session, schema: SchemaRef, function: BatchFunction) -> ForeachBatchFn {
    let state = Arc::downgrade(&session.state);
    Arc::new(move |epoch, rows| {
        let Some(state) = state.upgrade() else {
            return Err("the session of the query was closed".to_owned());
        };
        let session = Session::of_state(state);
        futures::executor::block_on(session.script_result(Arc::clone(&schema), rows.to_vec()))
            .and_then(|frame| function(frame, epoch))
            .map_err(|e| e.to_string())
    })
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
