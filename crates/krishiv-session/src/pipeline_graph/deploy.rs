// SPDX-License-Identifier: Apache-2.0
//! From a registered graph to a run: the graph as the engine's [`PipelineGraph`], deployed through
//! [`Pipelines::deploy`](crate::pipelines::Pipelines::deploy) and then run through
//! [`Pipelines::run`](crate::pipelines::Pipelines::run), the one path every surface takes.

use std::collections::BTreeMap;

use krishiv_common::error::{
    KrishivError, KrishivPipelineWriterInvalidRequestMismatch, KrishivUnsupportedFeature,
    MaterializedViewWithMultipleQueries, PipelineDatasetWithoutFlow, PipelineRunFailed,
    PipelineStorageRootInvalid,
};
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_types::DataType;

use super::{
    FlowQuery, GraphFlow, GraphName, GraphTableKind, RegisteredGraph, RunSelection, SourceLocation,
};
use crate::Session;
use crate::pipelines::{
    self, AnalysisInputs, AutoCdcPlan, Decision, Definition, DeployPlan, DeployRequest, FirstSent,
    FlowSpec, MemberKind, MemberPlan, MemberSpec, PipelineGraph, PipelineKey, PipelineRun,
    RunEvent, RunRequest, RunStatus, RunTrigger, RunWriter, Surface,
};

/// A checked start of a graph's run. Building it changes nothing; [`execute`](Self::execute) deploys
/// the graph and runs it.
#[derive(Debug)]
pub struct PipelineStart {
    deploy: DeployRequest,
    /// `None` for a dry run.
    run: Option<RunRequest>,
}

impl PipelineStart {
    /// Checks that `graph` can be deployed to `storage`. A `dry` start
    /// validates the graph and writes nothing.
    ///
    /// # Errors
    /// `PIPELINE_STORAGE_ROOT_INVALID` for a storage root that is no absolute path with a URI scheme;
    /// `PIPELINE_DATASET_WITHOUT_FLOW` and `MATERIALIZED_VIEW_WITH_MULTIPLE_QUERIES` for a dataset
    /// with too few or too many flows; `KRISHIV_UNSUPPORTED_FEATURE` for a persisted view and for a
    /// flow into something the graph does not define.
    pub fn new(
        graph: &RegisteredGraph,
        storage: String,
        selection: RunSelection,
        dry: bool,
    ) -> Result<Self, KrishivError> {
        if !is_absolute_uri(&storage) {
            return Err(PipelineStorageRootInvalid {
                storage_root: storage,
            }
            .into());
        }
        let key = PipelineKey::Storage(storage);
        let mut deploy = DeployRequest::new(key.clone(), Surface::Sdp, members(graph)?);
        deploy.dry_run = dry;
        deploy.analysis.conf = graph.sql_conf.clone();
        let mut run = RunRequest::new(key, RunTrigger::Sdp);
        match selection {
            RunSelection::Refresh => {}
            RunSelection::FullRefresh => run.full_refresh_all = true,
            RunSelection::Datasets {
                refresh,
                full_refresh,
            } => {
                run.refresh_selection = refresh.iter().map(dataset).collect();
                run.full_refresh_selection = full_refresh.iter().map(dataset).collect();
            }
        }
        deploy.selection = run
            .refresh_selection
            .iter()
            .chain(&run.full_refresh_selection)
            .cloned()
            .collect();
        // Asking to recompute a table is also the answer to a changed definition of it.
        // Kept in the caller's spelling: the deploy folds it as the session reads names, and so
        // refuses one whose case does not match in a case-sensitive session.
        let same = |a: &pipelines::DatasetName, b: &pipelines::DatasetName| {
            let lower = |part: &String| part.to_lowercase();
            a.iter().map(lower).eq(b.iter().map(lower))
        };
        let tables: Vec<_> = graph.tables.iter().map(|t| dataset(&t.name)).collect();
        let decided = if run.full_refresh_all {
            tables
        } else {
            let asked = run.full_refresh_selection.iter();
            asked
                .filter(|wanted| tables.iter().any(|table| same(table, wanted)))
                .cloned()
                .collect()
        };
        deploy.decisions = decided
            .into_iter()
            .map(|name| (name, Decision::FullRefresh))
            .collect();
        Ok(Self {
            deploy,
            run: (!dry).then_some(run),
        })
    }

    /// The start of a client in this process: a deploy of the surface [`Surface::Api`] and a run
    /// started by hand, where [`new`](Self::new) records Spark's pipelines client for both.
    #[must_use]
    pub fn by_hand(mut self) -> Self {
        self.deploy.surface = Surface::Api;
        if let Some(run) = &mut self.run {
            run.trigger = RunTrigger::Manual;
        }
        self
    }

    /// The name the pipeline is listed under.
    #[must_use]
    pub fn named(mut self, name: Option<String>) -> Self {
        self.deploy.display_name = name;
        self
    }

    /// Whether the deploy goes on where it would refuse without `force`.
    #[must_use]
    pub fn forced(mut self, force: bool) -> Self {
        self.deploy.force = force;
        self
    }

    /// The writer the run is started for. A dry run has no run and keeps none.
    ///
    /// The writer's scope is the pipeline's id. The first start of a pipeline chooses it: a UUID in lower
    /// case that no pipeline has. A request that started a run before deploys nothing: it gets that run, or an
    /// error when the run has left the history.
    #[must_use]
    pub fn written_by(mut self, writer: Option<RunWriter>) -> Self {
        if let Some(run) = &mut self.run {
            self.deploy.writer.clone_from(&writer);
            run.writer = writer;
        }
        self
    }

    /// [`written_by`](Self::written_by) for a run that someone who may act for the user named as `named`, outside what
    /// the user's session says. The run then names itself to the catalogs that take the user's name.
    ///
    /// Never pass text that the session's client chose.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_WRITER_INVALID.REQUEST_MISMATCH` when `named` is not the writer's request id, or there is no
    /// writer; also for a dry run.
    pub fn written_by_named(
        self,
        writer: Option<RunWriter>,
        named: &str,
    ) -> Result<Self, KrishivError> {
        if writer.as_ref().is_none_or(|w| w.request_id != named) {
            return Err(KrishivPipelineWriterInvalidRequestMismatch {}.into());
        }
        let mut start = self.written_by(writer);
        if let Some(run) = &mut start.run {
            run.vouched = true;
        }
        Ok(start)
    }

    /// For a caller that may send this start again and must not get a second run: `first` belongs to all its sends. One
    /// so late that the catalog may have forgotten its request id is refused as `REQUEST_EXPIRED`.
    #[must_use]
    pub fn sent_again(mut self, first: &FirstSent) -> Self {
        if let Some(run) = &mut self.run {
            self.deploy.first_sent = Some(first.clone());
            run.first_sent = Some(first.clone());
        }
        self
    }

    /// Deploys the graph and runs it, reporting the run's events to `events`. A dry run has no run
    /// and reports nothing.
    ///
    /// # Errors
    /// What the deploy or the run fails with. A run that ended without success is no error here: its
    /// status says so.
    pub async fn run(
        self,
        session: &Session,
        events: &mut (dyn FnMut(RunEvent) + Send),
    ) -> Result<(DeployPlan, Option<PipelineRun>), KrishivError> {
        let (plan, run, failed) = self.start(session, events).await?;
        if let Some(error) = failed {
            events(RunEvent {
                member: None,
                message: format!("Run FAILED: {error}"),
                refresh_kind: None,
                refresh_reasons: Vec::new(),
            });
        }
        Ok((plan, run))
    }

    /// The plan, the run and what failed it.
    async fn start(
        self,
        session: &Session,
        events: &mut (dyn FnMut(RunEvent) + Send),
    ) -> Result<(DeployPlan, Option<PipelineRun>, Option<KrishivError>), KrishivError> {
        let pipelines = session.pipelines();
        let repeated = match &self.run {
            Some(run) => pipelines.repeated(run).await?,
            None => None,
        };
        let plan = match repeated {
            Some(plan) => plan,
            None => pipelines.deploy(self.deploy).await?,
        };
        let Some(run) = self.run else {
            return Ok((plan, None, None));
        };
        let ran = pipelines.run_to_end(run, events).await?;
        Ok((plan, Some(ran.run), ran.failed))
    }

    /// [`run`](Self::run) as Spark reports it: a run that ended without success is an error. A dry run
    /// reports its plan, one event per member (`plan_message`), and then that it completed.
    ///
    /// # Errors
    /// What the deploy or the run fails with; `PIPELINE_RUN_FAILED` for a run that ended without
    /// success.
    pub async fn execute(
        self,
        session: &Session,
        events: &mut (dyn FnMut(RunEvent) + Send),
    ) -> Result<(), KrishivError> {
        let (plan, run, failed) = self.start(session, events).await?;
        if let Some(error) = failed {
            return Err(error);
        }
        let Some(run) = run else {
            for member in &plan.members {
                events(RunEvent {
                    member: Some(member.name.clone()),
                    message: plan_message(&plan, member),
                    refresh_kind: None,
                    refresh_reasons: Vec::new(),
                });
            }
            events(RunEvent {
                member: None,
                message: "Run is COMPLETED.".to_owned(),
                refresh_kind: None,
                refresh_reasons: Vec::new(),
            });
            return Ok(());
        };
        outcome(&run)
    }
}

/// The event text of one member of a dry run's plan: `Plan: ` and a JSON object with `name`,
/// `kind`, `reads` (full names), `graph_fingerprint` and `compared_version` (both the same on
/// every member; the version is null on a first deploy), `change`, `decision` (null unless the member changed), `effect`, `refresh_reasons`, `lints`,
/// `schema` (Spark's schema JSON, null for a removed member), `downstream`, `user_code`, `auto_cdc`,
/// `auto_cdc_flow` (null without one), `check_actions` and `connections`. A surface that only carries event text, as Spark Connect
/// does, reads the plan from these. Every member has every field.
fn plan_message(deploy: &DeployPlan, member: &MemberPlan) -> String {
    let quoted = |name: &[String]| {
        let parts: Vec<_> = name
            .iter()
            .map(|part| quote_if_needed(part, NameRule::Spark4))
            .collect();
        parts.join(".")
    };
    let kind = match member.kind {
        MemberKind::MaterializedView => "materialized_view",
        MemberKind::StreamingTable => "streaming_table",
        MemberKind::TemporaryView => "temporary_view",
        MemberKind::Sink => "sink",
    };
    let reads: Vec<String> = member.reads.iter().map(|name| quoted(name)).collect();
    let schema = member.schema.clone().map(|schema| {
        let json = DataType::Struct(schema).json();
        // The type writes its own JSON, so the text stands in only if that ever fails to parse.
        serde_json::from_str(&json).unwrap_or(serde_json::Value::String(json))
    });
    let plan = serde_json::json!({
        "name": quoted(&member.name),
        "kind": kind,
        "reads": reads,
        "graph_fingerprint": deploy.graph_fingerprint,
        "compared_version": deploy.compared_version,
        "change": member.class.as_str(),
        "decision": member.decision.map(Decision::as_str),
        "effect": member.effect.as_str(),
        "refresh_reasons": member.refresh_reasons,
        "lints": member.lints,
        "schema": schema,
        "downstream": member.downstream,
        "user_code": member.user_code,
        "auto_cdc": member.auto_cdc,
        "auto_cdc_flow": member.auto_cdc_flow.as_ref().map(AutoCdcPlan::to_json),
        "check_actions": member.check_actions,
        "connections": member.connections,
    });
    format!("Plan: {plan}")
}

/// `PIPELINE_RUN_FAILED` for a run that ended in any way but success.
fn outcome(run: &PipelineRun) -> Result<(), KrishivError> {
    match run.status {
        RunStatus::Succeeded => Ok(()),
        status => Err(PipelineRunFailed {
            message: format!("The pipeline run {} ended as {status:?}.", run.run_id),
        }
        .into()),
    }
}

/// Whether `root` has a URI scheme and an absolute path, as Hadoop's `Path` reads them.
fn is_absolute_uri(root: &str) -> bool {
    let Some((scheme, rest)) = root.split_once(':') else {
        return false;
    };
    let path = match rest.strip_prefix("//") {
        Some(rest) => rest.find('/').map_or("", |at| &rest[at..]),
        None => rest,
    };
    scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        && path.starts_with('/')
}

fn dataset(name: &GraphName) -> pipelines::DatasetName {
    name.parts().to_vec()
}

fn location(location: &SourceLocation) -> Option<pipelines::SourceLocation> {
    (location.file.is_some() || location.line.is_some()).then(|| pipelines::SourceLocation {
        file: location.file.clone(),
        line: location.line,
    })
}

/// What the flow's query is analyzed under.
fn inputs(flow: &GraphFlow) -> AnalysisInputs {
    AnalysisInputs {
        default_catalog: Some(flow.scope.catalog.clone()),
        default_database: Some(flow.scope.database.clone()),
        conf: flow.sql_conf.clone(),
    }
}

fn definition(flow: &GraphFlow) -> Definition {
    match &flow.query {
        FlowQuery::Sql(text) => Definition::Sql(text.clone()),
        FlowQuery::Connect {
            relation,
            spark_version,
        } => Definition::Connect {
            relation: relation.clone(),
            spark_version: spark_version.clone(),
        },
        FlowQuery::AutoCdc(spec) => Definition::AutoCdc(spec.clone()),
    }
}

/// The flows of a graph by target; each dataset takes its own out, so what is left has no dataset.
struct Flows<'g>(BTreeMap<&'g GraphName, Vec<&'g GraphFlow>>);

impl<'g> Flows<'g> {
    fn of(graph: &'g RegisteredGraph) -> Self {
        let mut flows: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for flow in &graph.flows {
            flows.entry(&flow.target).or_default().push(flow);
        }
        Self(flows)
    }

    fn take(&mut self, target: &GraphName) -> Result<Vec<&'g GraphFlow>, KrishivError> {
        self.0.remove(target).ok_or_else(|| {
            PipelineDatasetWithoutFlow {
                identifier: target.quoted(),
            }
            .into()
        })
    }

    /// Defines `member` by its one flow.
    fn define(&mut self, target: &GraphName, member: &mut MemberSpec) -> Result<(), KrishivError> {
        let flows = self.take(target)?;
        let [flow] = flows.as_slice() else {
            let names: Vec<String> = flows.iter().map(|flow| flow.name.quoted()).collect();
            return Err(MaterializedViewWithMultipleQueries {
                table_name: target.quoted(),
                flows: names.join(", "),
            }
            .into());
        };
        member.source = Some(definition(flow));
        member.analysis = Some(inputs(flow));
        Ok(())
    }

    /// Gives `member` its flows, in definition order.
    fn append(&mut self, target: &GraphName, member: &mut MemberSpec) -> Result<(), KrishivError> {
        member.flows = self
            .take(target)?
            .into_iter()
            .map(|flow| {
                let mut spec = FlowSpec::new(dataset(&flow.name), definition(flow));
                spec.analysis = Some(inputs(flow));
                spec.location = location(&flow.location);
                Ok(spec)
            })
            .collect::<Result<_, KrishivError>>()?;
        Ok(())
    }
}

fn members(graph: &RegisteredGraph) -> Result<PipelineGraph, KrishivError> {
    let mut flows = Flows::of(graph);
    let mut members = Vec::new();
    for table in &graph.tables {
        let kind = match table.kind {
            GraphTableKind::MaterializedView => MemberKind::MaterializedView,
            GraphTableKind::StreamingTable => MemberKind::StreamingTable,
        };
        let mut member = MemberSpec::new(dataset(&table.name), kind);
        match table.kind {
            GraphTableKind::MaterializedView => flows.define(&table.name, &mut member)?,
            GraphTableKind::StreamingTable => flows.append(&table.name, &mut member)?,
        }
        member.schema.clone_from(&table.schema);
        member.format.clone_from(&table.format);
        member.partition_columns.clone_from(&table.partition_cols);
        member
            .clustering_columns
            .clone_from(&table.clustering_columns);
        member.primary_key.clone_from(&table.primary_key);
        member.table_properties.clone_from(&table.properties);
        member.comment.clone_from(&table.comment);
        member.location = location(&table.location);
        members.push(member);
    }
    for view in &graph.views {
        if view.persisted {
            return Err(KrishivUnsupportedFeature {
                feature: format!("the persisted view {} in a pipeline", view.name.quoted()),
            }
            .into());
        }
        let mut member = MemberSpec::new(dataset(&view.name), MemberKind::TemporaryView);
        flows.define(&view.name, &mut member)?;
        member.table_properties.clone_from(&view.properties);
        member.comment.clone_from(&view.comment);
        member.location = location(&view.location);
        members.push(member);
    }
    for sink in &graph.sinks {
        let mut member = MemberSpec::new(dataset(&sink.name), MemberKind::Sink);
        flows.append(&sink.name, &mut member)?;
        member.format = Some(sink.format.clone());
        member.sink_options.clone_from(&sink.options);
        member.location = location(&sink.location);
        members.push(member);
    }
    if let Some((target, _)) = flows.0.first_key_value() {
        return Err(KrishivUnsupportedFeature {
            feature: format!(
                "a flow into {}, which this pipeline does not define",
                target.quoted()
            ),
        }
        .into());
    }
    Ok(PipelineGraph { members })
}

#[cfg(test)]
mod tests {
    use krishiv_sql::ParserOptions;

    use std::collections::BTreeSet;

    use super::super::{NameScope, PipelineGraphBuilder, register_sql};
    use super::*;

    const STORAGE: &str = "file:///tmp/pipeline";

    fn graph(text: &str) -> RegisteredGraph {
        let scope = NameScope {
            catalog: "spark_catalog".to_owned(),
            database: "default".to_owned(),
        };
        let conf = BTreeMap::from([("k".to_owned(), "v".to_owned())]);
        let mut builder = PipelineGraphBuilder::new(scope, conf);
        register_sql(&mut builder, "f.sql", text, &ParserOptions::default()).unwrap();
        builder.finish().unwrap()
    }

    fn start(
        text: &str,
        selection: RunSelection,
        dry: bool,
    ) -> Result<PipelineStart, KrishivError> {
        PipelineStart::new(&graph(text), STORAGE.to_owned(), selection, dry)
    }

    fn class(result: Result<PipelineStart, KrishivError>) -> String {
        result.unwrap_err().error_class().name().to_owned()
    }

    #[test]
    fn a_run_that_did_not_succeed_fails_the_start() {
        let ended = |status| {
            outcome(&PipelineRun {
                run_id: "r1".to_owned(),
                status,
            })
        };
        ended(RunStatus::Succeeded).unwrap();
        for status in [RunStatus::Failed, RunStatus::Cancelled] {
            let error = ended(status).unwrap_err();
            assert_eq!(error.error_class().name(), "PIPELINE_RUN_FAILED");
            assert!(error.to_string().contains("r1"), "{error}");
        }
    }

    const MV: &str = "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a;";

    fn writer(scope: &str) -> Option<RunWriter> {
        RunWriter::from_parts(Some(1), Some(scope.to_owned()), Some("q1".to_owned())).unwrap()
    }

    #[test]
    fn a_writer_is_the_runs_and_a_dry_run_has_none() {
        let started = |dry| {
            let start = start(MV, RunSelection::Refresh, dry).unwrap();
            start.written_by(writer("p")).run.map(|run| run.writer)
        };
        assert_eq!(started(false), Some(writer("p")));
        assert_eq!(started(true), None);
    }

    #[tokio::test]
    async fn a_writer_whose_scope_is_no_uuid_deploys_nothing() {
        let session = crate::Session::new().unwrap();
        let start = start(MV, RunSelection::Refresh, false)
            .unwrap()
            .written_by(writer("p"));
        let error = start.start(&session, &mut |_| {}).await.unwrap_err();
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_PIPELINE_WRITER_INVALID.SCOPE_NOT_USABLE",
            "{error}"
        );
        assert!(session.pipelines().list().await.unwrap().is_empty());
    }

    #[test]
    fn a_graph_becomes_members_with_their_flows() {
        let start = start(
            "CREATE MATERIALIZED VIEW mv COMMENT 'c' AS SELECT 1 AS a;
             CREATE TEMPORARY VIEW tv AS SELECT 2 AS b;
             CREATE STREAMING TABLE st;
             CREATE FLOW f1 AS INSERT INTO st BY NAME SELECT * FROM STREAM mv;
             CREATE FLOW f2 AS INSERT INTO st BY NAME SELECT * FROM STREAM mv;",
            RunSelection::Refresh,
            false,
        )
        .unwrap();
        assert!(matches!(&start.deploy.key, PipelineKey::Storage(uri) if uri == STORAGE));
        assert!(!start.deploy.dry_run);
        let [mv, st, tv] = start.deploy.graph.members.as_slice() else {
            panic!("three members: {:?}", start.deploy.graph.members);
        };
        assert_eq!(mv.name, ["spark_catalog", "default", "mv"]);
        assert_eq!(mv.kind, MemberKind::MaterializedView);
        assert_eq!(mv.comment.as_deref(), Some("c"));
        assert!(matches!(&mv.source, Some(Definition::Sql(text)) if text.contains("SELECT 1")));
        let analysis = mv.analysis.as_ref().unwrap();
        assert_eq!(analysis.default_database.as_deref(), Some("default"));
        assert_eq!(analysis.conf.get("k").map(String::as_str), Some("v"));
        assert!(mv.flows.is_empty());

        assert_eq!(st.kind, MemberKind::StreamingTable);
        assert!(st.source.is_none());
        let flows: Vec<_> = st.flows.iter().filter_map(|f| f.name.last()).collect();
        assert_eq!(flows, ["f1", "f2"]);

        assert_eq!(tv.kind, MemberKind::TemporaryView);
        assert!(tv.source.is_some());
    }

    #[test]
    fn a_flow_target_matches_its_table_without_case_unless_names_are_case_sensitive() {
        let build = |case_sensitive: bool| {
            let scope = NameScope {
                catalog: "spark_catalog".to_owned(),
                database: "default".to_owned(),
            };
            let mut builder =
                PipelineGraphBuilder::new(scope, BTreeMap::new()).case_sensitive(case_sensitive);
            let text = "CREATE STREAMING TABLE events; \
                        CREATE FLOW f AS INSERT INTO EVENTS BY NAME SELECT * FROM STREAM(src);";
            register_sql(&mut builder, "f.sql", text, &ParserOptions::default()).unwrap();
            builder.finish().unwrap()
        };
        let graph = build(false);
        assert_eq!(graph.flows[0].target, graph.tables[0].name);
        let graph = build(true);
        assert_ne!(graph.flows[0].target, graph.tables[0].name);
    }

    #[test]
    fn a_selection_names_the_datasets_and_a_dry_start_has_no_run() {
        let text = "CREATE MATERIALIZED VIEW a AS SELECT 1 AS x;";
        let name = graph(text).tables[0].name.clone();
        let datasets = RunSelection::Datasets {
            refresh: [name.clone()].into(),
            full_refresh: [].into(),
        };
        let run = start(text, datasets, false).unwrap().run.unwrap();
        assert_eq!(run.refresh_selection, [name.parts().to_vec()]);
        assert!(run.full_refresh_selection.is_empty() && !run.full_refresh_all);

        let run = start(text, RunSelection::FullRefresh, false).unwrap().run;
        assert!(run.unwrap().full_refresh_all);

        let dry = start(text, RunSelection::Refresh, true).unwrap();
        assert!(dry.run.is_none() && dry.deploy.dry_run);
    }

    #[test]
    fn a_start_is_the_pipelines_clients_unless_made_by_hand() {
        let text = "CREATE MATERIALIZED VIEW a AS SELECT 1 AS x;";
        let client = start(text, RunSelection::Refresh, false).unwrap();
        assert_eq!(client.deploy.surface, Surface::Sdp);
        assert_eq!(client.deploy.display_name, None);
        assert!(!client.deploy.force);
        assert_eq!(client.run.unwrap().trigger, RunTrigger::Sdp);

        let by_hand = start(text, RunSelection::Refresh, false)
            .unwrap()
            .by_hand()
            .named(Some("daily".to_owned()))
            .forced(true);
        assert_eq!(by_hand.deploy.surface, Surface::Api);
        assert_eq!(by_hand.deploy.display_name.as_deref(), Some("daily"));
        assert!(by_hand.deploy.force);
        assert_eq!(by_hand.run.unwrap().trigger, RunTrigger::Manual);

        let dry = start(text, RunSelection::Refresh, true).unwrap().by_hand();
        assert_eq!(dry.deploy.surface, Surface::Api);
        assert!(dry.run.is_none());
    }

    #[test]
    fn the_graphs_configuration_and_full_refreshes_reach_the_deployment() {
        let text = "CREATE MATERIALIZED VIEW a AS SELECT 1 AS x;
                    CREATE MATERIALIZED VIEW b AS SELECT 2 AS x;";
        let refreshed = |selection| {
            let start = start(text, selection, false).unwrap();
            assert_eq!(
                start.deploy.analysis.conf.get("k").map(String::as_str),
                Some("v")
            );
            start.deploy.decisions.len()
        };
        assert_eq!(refreshed(RunSelection::Refresh), 0);
        assert_eq!(refreshed(RunSelection::FullRefresh), 2);
        let one = RunSelection::Datasets {
            refresh: BTreeSet::new(),
            full_refresh: BTreeSet::from([graph(text).tables[0].name.clone()]),
        };
        assert_eq!(refreshed(one), 1);
        // A client may spell a selected name in another case than the graph does.
        let shouted = graph("CREATE MATERIALIZED VIEW A AS SELECT 1 AS x;");
        let other_case = RunSelection::Datasets {
            refresh: BTreeSet::new(),
            full_refresh: BTreeSet::from([shouted.tables[0].name.clone()]),
        };
        assert_eq!(refreshed(other_case), 1);
    }

    #[test]
    fn a_graph_that_cannot_run_is_refused() {
        let refused = |text| class(start(text, RunSelection::Refresh, true));
        assert_eq!(
            refused("CREATE STREAMING TABLE st;"),
            "PIPELINE_DATASET_WITHOUT_FLOW"
        );
        assert_eq!(
            refused(
                "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a;
                 CREATE FLOW f AS INSERT INTO mv BY NAME SELECT 2 AS a;"
            ),
            "MATERIALIZED_VIEW_WITH_MULTIPLE_QUERIES"
        );
        assert_eq!(
            refused("CREATE VIEW v AS SELECT 1 AS a;"),
            "KRISHIV_UNSUPPORTED_FEATURE"
        );
        assert_eq!(
            refused(
                "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a;
                 CREATE FLOW f AS INSERT INTO nowhere BY NAME SELECT 2 AS a;"
            ),
            "KRISHIV_UNSUPPORTED_FEATURE"
        );
    }

    #[test]
    fn storage_is_an_absolute_path_with_a_scheme() {
        for good in ["file:///tmp/p", "file:/tmp/p", "s3a://bucket/p"] {
            assert!(is_absolute_uri(good), "{good}");
        }
        for bad in [
            "",
            "rel/path",
            "/tmp/p",
            "file:rel",
            "s3://bucket",
            "a/b:/c",
            ":/c",
        ] {
            assert!(!is_absolute_uri(bad), "{bad}");
        }
    }
}
