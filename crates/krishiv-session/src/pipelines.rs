// SPDX-License-Identifier: Apache-2.0
//! Declarative pipelines: the deploy and run entry points every surface shares.
//!
//! The types and signatures are fixed here so that the surfaces can be built on
//! them; [`Pipelines::deploy`] and [`Pipelines::run`] do not work yet and return
//! `KRISHIV_UNSUPPORTED_FEATURE`, writing nothing.
//!
//! Every type is `#[non_exhaustive]`, because parts of the design are still to come: flow
//! `AUTO CDC` details, the `incremental` option of a member, the cause of a change and whether
//! client code was accepted, artifact bytes on a deploy, a key for a run without `storage`, and
//! a `storage` of its own for a named pipeline. Build a request with its `new` or `default` and
//! set the fields.
//!
//! The `caller` of a request must be the session's own principal: `deploy` and `run` will refuse
//! any other, so that building a request never names somebody else.

use std::collections::BTreeMap;
use std::fmt;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_types::StructType;

use crate::{Principal, Session};

pub mod checks;

/// The parts of a dataset's name, catalog first.
pub type DatasetName = Vec<String>;

/// What identifies a pipeline, by the surface that deploys it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PipelineKey {
    /// The `storage` URI of a Spark Declarative Pipelines run.
    Storage(String),
    /// An explicit name, unique in its catalog namespace.
    Name(String),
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
    /// Return the plan and write nothing.
    pub dry_run: bool,
    /// Allow a full refresh that can lose data.
    pub force: bool,
    /// Adopt a storage location that already holds Krishiv content.
    pub adopt: bool,
    /// Who asks.
    pub caller: Principal,
}

impl DeployRequest {
    /// A deploy of `graph`: not a dry run, with no decisions, `force` or `adopt`.
    #[must_use]
    pub fn new(
        key: PipelineKey,
        surface: Surface,
        graph: PipelineGraph,
        caller: Principal,
    ) -> Self {
        Self {
            key,
            display_name: None,
            surface,
            graph,
            analysis: AnalysisInputs::default(),
            decisions: BTreeMap::new(),
            dry_run: false,
            force: false,
            adopt: false,
            caller,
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

/// The plan for one member.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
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
    /// The schema of the dataset in the new graph, `None` when it is removed.
    pub schema: Option<StructType>,
}

/// What a deploy did, or would do.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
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
#[non_exhaustive]
pub struct RunRequest {
    /// Which pipeline.
    pub key: PipelineKey,
    /// Members to refresh; empty with no other selection means all. A
    /// selection runs exactly the datasets it names, as in Spark.
    pub refresh_selection: Vec<DatasetName>,
    /// Members to fully refresh.
    pub full_refresh_selection: Vec<DatasetName>,
    /// Fully refresh every member.
    pub full_refresh_all: bool,
    /// Who asks. The run itself executes as the pipeline's owner.
    pub caller: Principal,
}

impl RunRequest {
    /// A run of every member.
    #[must_use]
    pub fn new(key: PipelineKey, caller: Principal) -> Self {
        Self {
            key,
            refresh_selection: Vec::new(),
            full_refresh_selection: Vec::new(),
            full_refresh_all: false,
            caller,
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
    /// `KRISHIV_PIPELINE_CHECK_INVALID`: a member declares a check that is not valid.
    /// `KRISHIV_UNSUPPORTED_FEATURE`: deploying is not implemented yet.
    #[expect(
        clippy::unused_async,
        reason = "the deploy reads and writes the catalog"
    )]
    pub async fn deploy(&self, request: DeployRequest) -> Result<DeployPlan, KrishivError> {
        check_member_checks(&request.graph)?;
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

/// Refuses a member whose `krishiv.check.*` properties are not valid.
fn check_member_checks(graph: &PipelineGraph) -> Result<(), KrishivError> {
    for member in &graph.members {
        let dataset = member.name.join(".");
        let found = checks::checks_from_properties(&dataset, &member.table_properties, false)?;
        if let (MemberKind::TemporaryView | MemberKind::Sink, Some(check)) =
            (member.kind, found.first())
        {
            return Err(krishiv_common::error::KrishivPipelineCheckInvalid {
                check: check.name.clone(),
                dataset,
                reason: "only materialized views and streaming tables take checks".to_owned(),
            }
            .into());
        }
    }
    Ok(())
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use krishiv_common::principal::PrincipalKind;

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
            Principal::new("ann", PrincipalKind::User),
        );
        request.analysis = analysis;
        let text = format!("{request:?}");
        assert!(!text.contains("hunter2"), "{text}");
        // The bytes of the relation, as a derived `Debug` would list them.
        assert!(!text.contains("104, 117"), "{text}");
        assert!(text.contains("token"), "{text}");
    }

    #[test]
    fn a_member_check_that_is_not_valid_is_refused() {
        let graph = |kind, action: &str| {
            let mut member = MemberSpec::new(vec!["d".to_owned()], kind);
            member.table_properties = BTreeMap::from([
                ("krishiv.check.c.expr".to_owned(), "id > 0".to_owned()),
                ("krishiv.check.c.action".to_owned(), action.to_owned()),
            ]);
            PipelineGraph {
                members: vec![member],
            }
        };
        for (kind, action) in [
            (MemberKind::MaterializedView, "ignore"),
            (MemberKind::TemporaryView, "warn"),
            (MemberKind::Sink, "warn"),
        ] {
            let error = check_member_checks(&graph(kind, action)).unwrap_err();
            assert_eq!(
                error.error_class(),
                krishiv_common::error::ErrorClass::KrishivPipelineCheckInvalid
            );
        }
        check_member_checks(&graph(MemberKind::StreamingTable, "warn")).unwrap();
    }
}
