// SPDX-License-Identifier: Apache-2.0
//! Declarative pipelines: the deploy and run entry points every surface shares.
//!
//! The types and signatures are fixed here so that the surfaces can be built on
//! them; [`Pipelines::deploy`] and [`Pipelines::run`] do not work yet and return
//! `KRISHIV_UNSUPPORTED_FEATURE`, writing nothing.

use std::collections::BTreeMap;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};

use crate::{Principal, Session};

/// The parts of a dataset's name, catalog first.
pub type DatasetName = Vec<String>;

/// What identifies a pipeline, by the surface that deploys it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineKey {
    /// The `storage` URI of a Spark Declarative Pipelines run.
    Storage(String),
    /// An explicit name, unique in its catalog namespace.
    Name(String),
}

/// The surface a deploy came from. It selects the default for a changed member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

/// The source of a member or flow, as the client sent it.
#[derive(Debug, Clone, PartialEq, Eq)]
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
}

/// A flow that writes into a streaming table or sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowSpec {
    /// The flow's name.
    pub name: String,
    /// Whether the flow runs once.
    pub once: bool,
    /// The query the flow runs.
    pub source: Definition,
}

/// One dataset of a pipeline graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberSpec {
    /// The dataset's name.
    pub name: DatasetName,
    /// Its kind.
    pub kind: MemberKind,
    /// The defining query of a member that has exactly one.
    pub source: Option<Definition>,
    /// The flows of a streaming table or sink.
    pub flows: Vec<FlowSpec>,
    /// The declared `PRIMARY KEY` columns.
    pub primary_key: Vec<String>,
    /// The table format, `None` for the default.
    pub format: Option<String>,
    /// Table properties.
    pub table_properties: BTreeMap<String, String>,
    /// The comment.
    pub comment: Option<String>,
    /// The refresh schedule.
    pub schedule: Option<String>,
}

/// The datasets of a pipeline.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PipelineGraph {
    /// The members, in any order; dependencies come from their queries.
    pub members: Vec<MemberSpec>,
}

/// The inputs every member is analyzed with.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AnalysisInputs {
    /// The default catalog.
    pub default_catalog: Option<String>,
    /// The default database.
    pub default_database: Option<String>,
    /// Configuration set for the pipeline.
    pub conf: BTreeMap<String, String>,
}

/// What to do with a member whose definition changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Continue from the existing state.
    Keep,
    /// Recompute the member from its sources.
    FullRefresh,
}

/// A request to deploy a pipeline.
#[derive(Debug, Clone)]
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
    /// Return the plan and write nothing.
    pub dry_run: bool,
    /// Allow a full refresh that can lose data.
    pub force: bool,
    /// Adopt a storage location that already holds Krishiv content.
    pub adopt: bool,
    /// Who asks.
    pub caller: Principal,
}

/// How a member differs from the current deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

/// The plan for one member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberPlan {
    /// The dataset's name.
    pub name: DatasetName,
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
}

/// What a deploy did, or would do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeployPlan {
    /// The pipeline's id, `None` for a dry run of a new pipeline.
    pub pipeline_id: Option<String>,
    /// The deployment version now current, `None` when nothing is deployed.
    pub version: Option<u64>,
    /// Every member of the old and new graphs.
    pub members: Vec<MemberPlan>,
}

/// A request to run a deployed pipeline.
#[derive(Debug, Clone)]
pub struct RunRequest {
    /// Which pipeline.
    pub key: PipelineKey,
    /// Members to refresh; empty with no other selection means all.
    pub refresh_selection: Vec<DatasetName>,
    /// Members to fully refresh.
    pub full_refresh_selection: Vec<DatasetName>,
    /// Fully refresh every member.
    pub full_refresh_all: bool,
    /// Who asks. The run itself executes as the pipeline's owner.
    pub caller: Principal,
}

/// The state of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
pub struct RunEvent {
    /// The member it is about, `None` for the run as a whole.
    pub member: Option<DatasetName>,
    /// The text shown to the user.
    pub message: String,
}

/// A finished run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineRun {
    /// The run's id.
    pub run_id: String,
    /// How it ended.
    pub status: RunStatus,
}

/// The pipelines of a session. Build it with [`Session::pipelines`].
#[derive(Debug)]
pub struct Pipelines<'s> {
    #[expect(dead_code, reason = "read once deploy and run are implemented")]
    session: &'s Session,
}

impl Session {
    /// The pipelines this session can deploy and run.
    #[must_use]
    pub fn pipelines(&self) -> Pipelines<'_> {
        Pipelines { session: self }
    }
}

impl Pipelines<'_> {
    /// Deploys a pipeline, or plans it when `dry_run` is set.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE`: not implemented yet.
    #[expect(
        clippy::unused_async,
        reason = "the deploy reads and writes the catalog"
    )]
    pub async fn deploy(&self, _request: DeployRequest) -> Result<DeployPlan, KrishivError> {
        Err(unsupported("deploying a declarative pipeline"))
    }

    /// Runs a deployed pipeline to its end, reporting progress to `events`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE`: not implemented yet.
    #[expect(clippy::unused_async, reason = "the run awaits its members' refreshes")]
    pub async fn run(
        &self,
        _request: RunRequest,
        _events: &mut (dyn FnMut(RunEvent) + Send),
    ) -> Result<PipelineRun, KrishivError> {
        Err(unsupported("running a declarative pipeline"))
    }
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}
