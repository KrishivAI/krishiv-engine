// SPDX-License-Identifier: Apache-2.0
//! Declarative pipelines: the deploy and run entry points every surface shares.
//!
//! [`Pipelines::deploy`] records a graph as the next version of a pipeline;
//! [`Pipelines::run`] refreshes its members.
//!
//! Every type is `#[non_exhaustive]`, because parts of the design are still to come: flow
//! `AUTO CDC` details, the `incremental` option of a member, the cause of a change and whether
//! client code was accepted, artifact bytes on a deploy, a key for a run without `storage`, and
//! a `storage` of its own for a named pipeline. Build a request with its `new` or `default` and
//! set the fields.
//!
//! The caller of a deploy or a run is always the session's own principal, so a request never names
//! somebody else.

use std::collections::BTreeMap;
use std::fmt;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_types::StructType;

use crate::pipeline_graph::{AutoCdcSpec, CdcExpr, NameScope, RunSelection, ScdType, parse_name};
use crate::{DataFrame, PrincipalKind, Session};

use store::runs::StateChange;

pub(crate) use diff::quoted;
pub(crate) use lifecycle::{VisiblePipeline, visible_pipelines};
pub(crate) use record::OwnerIdentity;
pub(crate) use run_record::{MemberOutcome, RunRecord as StoredRun};

pub use lifecycle::{LifecycleState, MemberRun, PipelineStatus, RunRecord};
pub use roots::RootState;
pub use run::RefreshKind;
pub use run_record::{EndedBy, EntryWrite};
pub use run_state::{AtWork, FlowState, RunRef, RunState};
pub use writer::{FirstSent, RunWriter};

mod analysis;
mod assemble;
#[cfg(feature = "streaming")]
pub(crate) mod auto_cdc;
pub(crate) mod catalog_file;
mod conf;
mod deploy;
mod diff;
pub(crate) mod durable;
#[cfg(feature = "streaming")]
mod flow_plan;
#[cfg(feature = "streaming")]
pub(crate) mod flow_start;
#[cfg(feature = "streaming")]
mod flows;
mod json;
mod lifecycle;
mod marker;
mod names;
mod plan_fields;
mod plans;
mod policy;
mod record;
mod refresh;
mod resume;
mod roots;
pub(crate) mod run;
pub(crate) mod run_record;
mod run_state;
mod storage;

pub(crate) use analysis::{case_sensitivity, folded};
pub(crate) use storage::{canonical_storage, located, managed_root};
pub(crate) mod store;
mod system_tests;
mod work;
mod writer;

/// The parts of a dataset's name, catalog first.
pub type DatasetName = Vec<String>;

/// What identifies a pipeline, by the surface that deploys it.
///
/// It has no equality: two spellings of one `storage` URI name one pipeline,
/// so keys are compared only in their parsed form.
///
/// `Debug` writes the scheme and length of a `storage` URI, which can hold a
/// password or a signature.
#[derive(Clone)]
#[non_exhaustive]
pub enum PipelineKey {
    /// The `storage` URI of a Spark Declarative Pipelines run, as sent.
    Storage(String),
    /// An explicit name, unique in its catalog namespace.
    Name(String),
    /// The id of a pipeline that exists, as its status shows it. A deploy takes one of the others.
    Id(String),
}

impl fmt::Debug for PipelineKey {
    // A storage URI may hold a credential, so only its scheme and length are printed.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(uri) => {
                let scheme = uri
                    .split_once("://")
                    .map(|(scheme, _)| scheme)
                    .filter(|s| {
                        s.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"+-.".contains(&b))
                    })
                    .unwrap_or("?");
                write!(f, "Storage({scheme}, {} bytes)", uri.len())
            }
            Self::Name(name) => f.debug_tuple("Name").field(name).finish(),
            Self::Id(id) => f.debug_tuple("Id").field(id).finish(),
        }
    }
}

/// The surface a deploy came from. It selects the default for a changed member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Surface {
    /// Spark Declarative Pipelines over Spark Connect.
    Sdp,
    /// A Krishiv API.
    Api,
    /// A SQL statement.
    Sql,
}

/// The kind of a pipeline member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MemberKind {
    /// A materialized view.
    MaterializedView,
    /// A streaming table.
    StreamingTable,
    /// A temporary view, visible only inside the pipeline.
    TemporaryView,
    /// An external sink.
    Sink,
}

/// Where a member or flow is declared in the client's project, for error texts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SourceLocation {
    /// The file.
    pub file: Option<String>,
    /// The line in it, counted from 1.
    pub line: Option<u32>,
}

/// The source of a member or flow, as the client sent it.
///
/// `Debug` writes lengths, not the query, which can hold secrets.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Definition {
    /// SQL text.
    Sql(String),
    /// A Spark Connect `Relation`.
    Connect {
        /// The encoded `Relation`.
        relation: Vec<u8>,
        /// The Spark protocol version it was sent under.
        spark_version: String,
    },
    /// The changes of a source, applied to the target by key (`AUTO CDC INTO`).
    AutoCdc(Box<AutoCdcSpec>),
}

impl fmt::Debug for Definition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(text) => write!(f, "Sql({} bytes)", text.len()),
            Self::Connect {
                relation,
                spark_version,
            } => f
                .debug_struct("Connect")
                .field("relation_bytes", &relation.len())
                .field("spark_version", spark_version)
                .finish(),
            Self::AutoCdc(spec) => spec.fmt(f),
        }
    }
}

/// The keys of a map whose values can hold secrets, for `Debug`.
struct Keys<'a>(&'a BTreeMap<String, String>);

impl fmt::Debug for Keys<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

/// A flow that writes into a streaming table or sink.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FlowSpec {
    /// The flow's name.
    pub name: DatasetName,
    /// Whether the flow runs once.
    pub once: bool,
    /// The query the flow runs.
    pub source: Definition,
    /// What this flow is analyzed with, `None` for the request's inputs.
    pub analysis: Option<AnalysisInputs>,
    /// Where the flow is declared.
    pub location: Option<SourceLocation>,
}

impl FlowSpec {
    /// A flow that runs `source` continuously, with the request's analysis inputs.
    #[must_use]
    pub fn new(name: DatasetName, source: Definition) -> Self {
        Self {
            name,
            once: false,
            source,
            analysis: None,
            location: None,
        }
    }
}

/// One dataset of a pipeline graph.
///
/// `Debug` writes the keys of `table_properties` and `sink_options`, not
/// their values.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemberSpec {
    /// The dataset's name.
    pub name: DatasetName,
    /// Its kind.
    pub kind: MemberKind,
    /// The defining query of a member that has exactly one.
    pub source: Option<Definition>,
    /// What `source` is analyzed with, `None` for the request's inputs.
    pub analysis: Option<AnalysisInputs>,
    /// The flows of a streaming table or sink.
    pub flows: Vec<FlowSpec>,
    /// The declared `PRIMARY KEY` columns.
    pub primary_key: Vec<String>,
    /// The declared schema.
    pub schema: Option<StructType>,
    /// The partition columns.
    pub partition_columns: Vec<String>,
    /// The clustering columns.
    pub clustering_columns: Vec<String>,
    /// The table format, `None` for the default.
    pub format: Option<String>,
    /// Table properties.
    pub table_properties: BTreeMap<String, String>,
    /// The options of a sink, whose format is `format`.
    pub sink_options: BTreeMap<String, String>,
    /// The comment.
    pub comment: Option<String>,
    /// The refresh schedule.
    pub schedule: Option<String>,
    /// Where the member is declared.
    pub location: Option<SourceLocation>,
}

impl MemberSpec {
    /// A dataset with a name and a kind, everything else unset.
    #[must_use]
    pub fn new(name: DatasetName, kind: MemberKind) -> Self {
        Self {
            name,
            kind,
            source: None,
            analysis: None,
            flows: Vec::new(),
            primary_key: Vec::new(),
            schema: None,
            partition_columns: Vec::new(),
            clustering_columns: Vec::new(),
            format: None,
            table_properties: BTreeMap::new(),
            sink_options: BTreeMap::new(),
            comment: None,
            schedule: None,
            location: None,
        }
    }
}

impl fmt::Debug for MemberSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Destructured, so that a new field must say how it is written.
        let Self {
            name,
            kind,
            source,
            analysis,
            flows,
            primary_key,
            schema,
            partition_columns,
            clustering_columns,
            format,
            table_properties,
            sink_options,
            comment,
            schedule,
            location,
        } = self;
        f.debug_struct("MemberSpec")
            .field("name", name)
            .field("kind", kind)
            .field("source", source)
            .field("analysis", analysis)
            .field("flows", flows)
            .field("primary_key", primary_key)
            .field("schema", schema)
            .field("partition_columns", partition_columns)
            .field("clustering_columns", clustering_columns)
            .field("format", format)
            .field("table_properties", &Keys(table_properties))
            .field("sink_options", &Keys(sink_options))
            .field("comment", comment)
            .field("schedule", schedule)
            .field("location", location)
            .finish()
    }
}

/// The datasets of a pipeline.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PipelineGraph {
    /// The members, in any order; dependencies come from their queries.
    pub members: Vec<MemberSpec>,
}

/// The inputs a definition is analyzed with.
///
/// `Debug` writes the keys of `conf`, not their values.
#[derive(Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct AnalysisInputs {
    /// The default catalog.
    pub default_catalog: Option<String>,
    /// The default database.
    pub default_database: Option<String>,
    /// Configuration set for the pipeline.
    pub conf: BTreeMap<String, String>,
}

impl fmt::Debug for AnalysisInputs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            default_catalog,
            default_database,
            conf,
        } = self;
        f.debug_struct("AnalysisInputs")
            .field("default_catalog", default_catalog)
            .field("default_database", default_database)
            .field("conf", &Keys(conf))
            .finish()
    }
}

/// What to do with a member whose definition changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Decision {
    /// Continue from the existing state.
    Keep,
    /// Recompute the member from its sources.
    FullRefresh,
}

/// A request to deploy a pipeline.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DeployRequest {
    /// Which pipeline.
    pub key: PipelineKey,
    /// The name shown for it, when the key is not a name.
    pub display_name: Option<String>,
    /// The surface the request came from.
    pub surface: Surface,
    /// The new graph.
    pub graph: PipelineGraph,
    /// How to analyze it.
    pub analysis: AnalysisInputs,
    /// Explicit decisions for changed members.
    pub decisions: BTreeMap<DatasetName, Decision>,
    /// The datasets the run after this deploy is asked to refresh, fully or not; empty means all. It
    /// only marks the plan ([`MemberPlan::downstream`]): the run takes its own from [`RunRequest`].
    pub selection: Vec<DatasetName>,
    /// Return the plan and write nothing.
    pub dry_run: bool,
    /// Allow a full refresh that can lose data.
    pub force: bool,
    /// Adopt a storage location that already holds Krishiv content.
    pub adopt: bool,
    /// The writer of the run this deploy is made for: its scope is the pipeline's id, which a first deploy takes.
    pub(crate) writer: Option<RunWriter>,
    /// When the start this deploy is made for was first sent, for a caller that may send it again.
    pub(crate) first_sent: Option<FirstSent>,
}

impl DeployRequest {
    /// A deploy of `graph`: not a dry run, with no decisions, `force` or `adopt`.
    #[must_use]
    pub fn new(key: PipelineKey, surface: Surface, graph: PipelineGraph) -> Self {
        Self {
            key,
            display_name: None,
            surface,
            graph,
            analysis: AnalysisInputs::default(),
            decisions: BTreeMap::new(),
            selection: Vec::new(),
            dry_run: false,
            force: false,
            adopt: false,
            writer: None,
            first_sent: None,
        }
    }
}

/// How a member differs from the current deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MemberClass {
    /// Nothing differs.
    Unchanged,
    /// Only options differ.
    OptionsChanged,
    /// The table format differs; refused.
    FormatChanged,
    /// A new dataset.
    Added,
    /// The dataset is gone from the graph.
    Removed,
    /// The definition differs.
    DefinitionChanged,
    /// The `PRIMARY KEY` differs.
    KeyChanged,
}

/// What the next run does to a member because of this deploy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Effect {
    /// Nothing.
    None,
    /// A first refresh.
    Initial,
    /// A full refresh.
    Full,
    /// The state is kept.
    Keep,
}

/// What a plan says of the AUTO CDC flow that writes a member.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AutoCdcPlan {
    /// Whether the table keeps the newest state of each key or its history.
    pub scd_type: ScdType,
    /// The second table the flow makes and writes, in the member's namespace.
    pub helper_table: DatasetName,
    /// The key columns, as the flow names them.
    pub keys: Vec<String>,
    /// What orders the changes of a key.
    pub sequence_by: CdcExpr,
}

/// The plan for one member.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemberPlan {
    /// The dataset's name.
    pub name: DatasetName,
    /// Its kind; for a removed member, the kind it was deployed as.
    pub kind: MemberKind,
    /// The datasets its queries name in the new graph, qualified, a temporary view of the graph by
    /// its name alone. Empty for a removed member.
    pub reads: Vec<DatasetName>,
    /// How it differs.
    pub class: MemberClass,
    /// The decision that applies, for a changed member.
    pub decision: Option<Decision>,
    /// The effect on the next run.
    pub effect: Effect,
    /// Why the next refresh is expected to be full, if it is.
    pub refresh_reasons: Vec<String>,
    /// Lint findings.
    pub lints: Vec<String>,
    /// The schema of the dataset in the new graph, `None` when it is removed.
    pub schema: Option<StructType>,
    /// Whether the run refreshes it only because it reads a selected dataset, directly or not.
    /// Always false without a [selection](DeployRequest::selection).
    pub downstream: bool,
    /// Whether it runs code a user wrote: a Python, native or WebAssembly function, or a Python
    /// data source, directly or in a view it reads. For a removed member, whether client code was
    /// deployed with it.
    pub user_code: bool,
    /// Whether an AUTO CDC flow writes it.
    pub auto_cdc: bool,
    /// That flow. `None` without one, and when nothing is known of the member: `auto_cdc` is then true.
    pub auto_cdc_flow: Option<AutoCdcPlan>,
    /// The actions of the checks its table properties declare (`krishiv.check.<name>.action`),
    /// each once, in lower case. The checks are not evaluated yet, which a lint says.
    pub check_actions: Vec<String>,
    /// What it uses outside the catalog, each name once: the format of a source read by path or of
    /// a sink, in lower case, and the scope of each secret the options of a read refer to. Never
    /// the value of a secret. For a removed member, the format of its sink.
    pub connections: Vec<String>,
}

/// What a deploy did, or would do.
///
/// A deploy sent again with the `krishiv.pipelines.deployId` of a kept version changes nothing:
/// the answer names that version and has no members. An id is forgotten when retention removes
/// its version. The id of a deploy that changed nothing is also forgotten after 1,000 later
/// such ids of the pipeline. `krishiv.pipelines.expectedParentVersion` refuses a late repeat
/// of a forgotten id.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeployPlan {
    /// The pipeline's id, `None` for a dry run of a new pipeline.
    pub pipeline_id: Option<String>,
    /// The deployment version now current, `None` when nothing is deployed.
    pub version: Option<u64>,
    /// The fingerprint of the requested graph: its definitions and who reads whom.
    pub graph_fingerprint: String,
    /// The deployment version the graph was compared with, `None` when nothing was deployed.
    pub compared_version: Option<u64>,
    /// Every member of the old and new graphs.
    pub members: Vec<MemberPlan>,
}

/// What started a run. It is recorded only: a run always executes as the pipeline's owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RunTrigger {
    /// The pipeline's schedule.
    Schedule,
    /// A person or a program asked for it.
    Manual,
    /// A Spark Declarative Pipelines client.
    Sdp,
    /// An administrator who is not the pipeline's owner asked for it.
    Admin,
}

/// A request to run a deployed pipeline.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunRequest {
    /// Which pipeline.
    pub key: PipelineKey,
    /// Members to refresh; empty with no other selection means all. A run
    /// also refreshes the members downstream of a selected one, so that readers see one state;
    /// Spark runs only the named datasets.
    pub refresh_selection: Vec<DatasetName>,
    /// Members to fully refresh.
    pub full_refresh_selection: Vec<DatasetName>,
    /// Fully refresh every member.
    pub full_refresh_all: bool,
    /// What started the run. Recorded with it; the run itself executes as the pipeline's owner.
    pub trigger: RunTrigger,
    /// The writer the run is started for, or `None` for a start that names none.
    pub writer: Option<RunWriter>,
    /// Keep the flows of the streaming tables and sinks running until the run is stopped, instead of ending once they
    /// have read what their sources have now.
    ///
    /// Such a run needs `krishiv.pipeline.catalogLocation` and refuses materialized views. It holds the pipeline: other
    /// runs wait until it is stopped, except one with a higher writer token, for which it stops by itself.
    pub continuous: bool,
    /// When the start was first sent, for a caller that may send it again.
    pub(crate) first_sent: Option<FirstSent>,
    /// Whether the writer's request id was also named by someone who may act for the user ([`RunRecord::vouched`]).
    pub(crate) vouched: bool,
}

impl RunRequest {
    /// A run of every member.
    #[must_use]
    pub fn new(key: PipelineKey, trigger: RunTrigger) -> Self {
        Self {
            key,
            refresh_selection: Vec::new(),
            full_refresh_selection: Vec::new(),
            full_refresh_all: false,
            trigger,
            writer: None,
            continuous: false,
            first_sent: None,
            vouched: false,
        }
    }
}

/// The state of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RunStatus {
    /// Waiting for the run before it.
    Queued,
    /// In progress.
    Running,
    /// Every member refreshed.
    Succeeded,
    /// A member failed.
    Failed,
    /// Stopped before the end.
    Cancelled,
}

/// Progress of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunEvent {
    /// The member it is about, `None` for the run as a whole.
    pub member: Option<DatasetName>,
    /// The text shown to the user.
    pub message: String,
    /// How the member is refreshed, on the events of its refresh.
    pub refresh_kind: Option<RefreshKind>,
    /// Why, as on [`MemberRun::refresh_reasons`].
    pub refresh_reasons: Vec<String>,
}

/// A finished run.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PipelineRun {
    /// The run's id.
    pub run_id: String,
    /// How it ended.
    pub status: RunStatus,
}

/// The pipelines of a session. Build it with [`Session::pipelines`].
#[derive(Debug)]
pub struct Pipelines<'s> {
    session: &'s Session,
}

impl Session {
    /// The pipelines this session can deploy and run.
    #[must_use]
    pub fn pipelines(&self) -> Pipelines<'_> {
        Pipelines { session: self }
    }
}

impl Session {
    /// `ALTER PIPELINE name OWNER TO owner`.
    pub(crate) async fn exec_alter_pipeline(
        &self,
        a: &krishiv_sql::ast::AlterPipeline,
    ) -> Result<DataFrame, KrishivError> {
        let kind = if a.service {
            PrincipalKind::Service
        } else {
            PrincipalKind::User
        };
        let key = PipelineKey::Name(a.name.clone());
        self.pipelines().transfer(&key, kind, &a.owner).await?;
        self.empty_frame().await
    }
}

impl Pipelines<'_> {
    /// The request with the datasets a client named as text. A name may leave out its catalog and schema when
    /// one member has it; the run refuses a name that is no member or fits more than one.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_SELECTION_INVALID` for a named dataset beside `full_refresh_all` or one named in both
    /// lists, and the parser's error for a name that is no identifier.
    pub fn select(
        &self,
        mut request: RunRequest,
        full_refresh_all: bool,
        refresh: &[String],
        full_refresh: &[String],
    ) -> Result<RunRequest, KrishivError> {
        let parser = self.session.parser_options();
        let catalog = self.session.catalog();
        let scope = NameScope {
            catalog: catalog.current_catalog(),
            database: catalog.current_database(),
        };
        // Spark's checks of the two lists; the names stay as written for the run to resolve.
        RunSelection::new(full_refresh_all, refresh, full_refresh, &scope, &parser)?;
        let names = |list: &[String]| -> Result<Vec<DatasetName>, KrishivError> {
            list.iter().map(|name| parse_name(name, &parser)).collect()
        };
        request.refresh_selection = names(refresh)?;
        request.full_refresh_selection = names(full_refresh)?;
        request.full_refresh_all = full_refresh_all;
        Ok(request)
    }

    /// Deploys a pipeline, or plans it when `dry_run` is set.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_*` for a graph, a location or a change that is refused, the errors of the analysis
    /// of its definitions, `INSUFFICIENT_PERMISSIONS`, and `KRISHIV_UNSUPPORTED_FEATURE` for definitions
    /// given as Spark Connect relations or with client code. A dry run fails as the deploy would.
    pub async fn deploy(&self, request: DeployRequest) -> Result<DeployPlan, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        deploy::deploy(self.session, request).await
    }

    /// Runs a deployed pipeline to its end as its owner, reporting progress to `events`.
    ///
    /// A pipeline has one run at a time. A call made while another waits for its turn joins that run and
    /// returns its recorded end, a failure included. Dropping the future of the call that drives a run cancels it.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_NOT_FOUND`, `KRISHIV_PIPELINE_PAUSED`, `KRISHIV_PIPELINE_AWAITING_OWNER`,
    /// `KRISHIV_PIPELINE_DEFINITION_CHANGED` for a changed member without a decision,
    /// `KRISHIV_PIPELINE_STORAGE_*`, and the first error of a member's refresh. A refresh computes a
    /// materialized view again in full and replaces its Iceberg table in a declared catalog. The flows of a
    /// streaming table or a sink read what their sources have and go on from their checkpoints; in a
    /// [continuous](RunRequest::continuous) run they go on until the run ends. What cannot run fails with
    /// `KRISHIV_UNSUPPORTED_FEATURE`.
    pub async fn run(
        &self,
        request: RunRequest,
        events: &mut (dyn FnMut(RunEvent) + Send),
    ) -> Result<PipelineRun, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        run::run(self.session, request, events).await
    }

    /// Queues a run and returns its id at once; [`Self::runs`] tells how it goes.
    ///
    /// The run goes on after this call and holds the session's state until it ended, so the session may be
    /// dropped. Only [`Self::stop`] ends it early. A call made while another run waits for its turn returns
    /// the id of that run.
    ///
    /// # Errors
    /// Everything [`Self::run`] refuses before a run exists: an unknown, paused or stopped pipeline, one that
    /// awaits its owner, an unknown dataset in the selection and a read-only session. A later failure is in
    /// the run's record.
    pub async fn start(&self, request: RunRequest) -> Result<String, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        run::start(self.session, request).await
    }

    /// Starts the continuous runs again that the end of a server cut off, and returns the ids of the new runs.
    ///
    /// A server calls this once it serves. It looks at the newest run of each active pipeline that the caller owns or
    /// manages. A run somebody stopped stays stopped, and a run with a [`RunWriter`] is left to the orchestrator that
    /// started it. Calling it again starts nothing twice. The new runs go on as with [`Self::start`]; one that cannot
    /// be queued is logged.
    ///
    /// # Errors
    /// A read-only session, and a pipeline catalog that cannot be reached.
    pub async fn resume_continuous(&self) -> Result<Vec<String>, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        resume::resume_continuous(self.session).await
    }

    /// [`run`](Self::run), returning a run that failed with what failed it instead of the error
    /// alone.
    pub(crate) async fn run_to_end(
        &self,
        request: RunRequest,
        events: &mut (dyn FnMut(RunEvent) + Send),
    ) -> Result<run::Ran, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        run::start_to_end(self.session, request, events).await
    }

    /// For a request whose writer started a run before: the deployment of that run, with no member
    /// changed. `None` when the request is new or has no writer.
    pub(crate) async fn repeated(
        &self,
        request: &RunRequest,
    ) -> Result<Option<DeployPlan>, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        run::repeated(self.session, request).await
    }

    /// Stops a pipeline: no run starts, and one at work ends before its next member.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_NOT_FOUND`, also for a pipeline the caller neither owns nor manages.
    pub async fn stop(&self, key: &PipelineKey) -> Result<PipelineStatus, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        lifecycle::change(self.session, key, StateChange::Stop).await
    }

    /// Pauses a pipeline: no run starts, and one at work goes on to its end.
    ///
    /// # Errors
    /// As [`Self::stop`].
    pub async fn pause(&self, key: &PipelineKey) -> Result<PipelineStatus, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        lifecycle::change(self.session, key, StateChange::Pause).await
    }

    /// Lets a paused or stopped pipeline run again. After a transfer only the new owner can.
    ///
    /// # Errors
    /// As [`Self::stop`]; `KRISHIV_PIPELINE_AWAITING_OWNER` for anyone but the new owner, and
    /// `KRISHIV_PIPELINE_USER_CODE_REQUIRES_OWNER` while a member runs code the new owner did not deploy.
    pub async fn resume(&self, key: &PipelineKey) -> Result<PipelineStatus, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        lifecycle::change(self.session, key, StateChange::Resume).await
    }

    /// Gives the pipeline to another owner: it stops, and no run starts until the new owner
    /// resumes it. The new owner keeps the tenant of the old one.
    ///
    /// # Errors
    /// As [`Self::stop`]; `INSUFFICIENT_PERMISSIONS` without `MANAGE` on the cluster.
    pub async fn transfer(
        &self,
        key: &PipelineKey,
        kind: PrincipalKind,
        owner: &str,
    ) -> Result<PipelineStatus, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        lifecycle::transfer(self.session, key, kind, owner).await
    }

    /// The state of one pipeline.
    ///
    /// # Errors
    /// As [`Self::stop`].
    pub async fn status(&self, key: &PipelineKey) -> Result<PipelineStatus, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        lifecycle::status(self.session, key).await
    }

    /// Whether the caller is the pipeline's owner: the same name, kind and tenant. The name in
    /// [`PipelineStatus::owner`] alone does not tell a user from a service of that name.
    ///
    /// # Errors
    /// As [`Self::stop`].
    pub async fn is_owner(&self, key: &PipelineKey) -> Result<bool, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        Ok(lifecycle::resolve(self.session, key).await?.owned)
    }

    /// The pipelines the caller owns or manages.
    ///
    /// # Errors
    /// A failure of the access policy.
    pub async fn list(&self) -> Result<Vec<PipelineStatus>, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        lifecycle::list(self.session).await
    }

    /// The last `limit` runs of a pipeline, newest first.
    ///
    /// # Errors
    /// As [`Self::stop`].
    pub async fn runs(
        &self,
        key: &PipelineKey,
        limit: usize,
    ) -> Result<Vec<RunRecord>, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        lifecycle::runs(self.session, key, limit).await
    }

    /// One run of a pipeline, open or ended, with its writer and what its streaming flows recorded. `None` when the
    /// catalog has no such run, or no longer keeps it: that says nothing about whether it still writes.
    ///
    /// # Errors
    /// As [`Self::stop`].
    pub async fn run_state(
        &self,
        key: &PipelineKey,
        run: &RunRef,
    ) -> Result<Option<RunState>, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        run_state::run_state(self.session, key, run).await
    }

    /// The checkpoint of each streaming flow that a kept run recorded, ordered by flow, with the newest slot, the
    /// highest writer token and the seal its log has now. Works while no run is active. A checkpoint that cannot be
    /// read is listed with its error class.
    ///
    /// # Errors
    /// As [`Self::stop`].
    pub async fn roots(&self, key: &PipelineKey) -> Result<Vec<RootState>, KrishivError> {
        self.session.runtime().catalog_store.check_pipelines()?;
        roots::roots(self.session, key).await
    }
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod shared_tests;
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_of_a_request_writes_no_query_or_value() {
        let secret = || BTreeMap::from([("token".to_owned(), "hunter2".to_owned())]);
        let analysis = AnalysisInputs {
            conf: secret(),
            ..AnalysisInputs::default()
        };
        let mut flow = FlowSpec::new(
            vec!["flow".to_owned()],
            Definition::Connect {
                relation: b"hunter2".to_vec(),
                spark_version: "4.2.0".to_owned(),
            },
        );
        flow.analysis = Some(analysis.clone());
        let mut member = MemberSpec::new(vec!["sink".to_owned()], MemberKind::Sink);
        member.source = Some(Definition::Sql("SELECT 'hunter2'".to_owned()));
        member.analysis = Some(analysis.clone());
        member.flows = vec![flow];
        member.table_properties = secret();
        member.sink_options = secret();
        let mut request = DeployRequest::new(
            PipelineKey::Name("p".to_owned()),
            Surface::Api,
            PipelineGraph {
                members: vec![member],
            },
        );
        request.analysis = analysis;
        let text = format!("{request:?}");
        assert!(!text.contains("hunter2"), "{text}");
        // The bytes of the relation, as a derived `Debug` would list them.
        assert!(!text.contains("104, 117"), "{text}");
        assert!(text.contains("token"), "{text}");
    }

    #[test]
    fn debug_of_a_storage_key_writes_only_the_scheme() {
        for (uri, scheme) in [
            ("s3://user:hunter2@bucket/p", "s3"),
            ("abfss://c@a.dfs.core.windows.net/p?sig=hunter2", "abfss"),
            ("user:hunter2@bucket/p", "?"),
            ("hunter2@x://bucket", "?"),
        ] {
            let request = RunRequest::new(PipelineKey::Storage(uri.to_owned()), RunTrigger::Manual);
            let text = format!("{request:?}");
            assert!(!text.contains("hunter2"), "{text}");
            assert!(
                text.contains(&format!("Storage({scheme}, {} bytes)", uri.len())),
                "{text}"
            );
        }
    }
}
