// SPDX-License-Identifier: Apache-2.0
//! Lowering and analysing the definitions of a pipeline graph for a deploy.
//!
//! Each definition is analysed in a clean session of its own, over the catalog as it is plus the
//! members analysed before it. Nothing is executed and no table is created.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use krishiv_common::config::{Config, lookup, resolve_alternative};
use krishiv_common::error::{
    AutocdcMultipleFlowsToTarget, KrishivError, KrishivPipelineGraphInvalid,
};
use krishiv_common::principal::Principal;
use krishiv_common::redact::RedactedSql;
use krishiv_plan::analyzer::{AccessPolicy, SecurableUse, SparkProfile};
use krishiv_plan::{LogicalPlan, Origin, SourceId, SqlArgs, key_fingerprint, plan_fingerprint};
use krishiv_sql::ParserOptions;
use krishiv_types::{StructField, StructType};

use super::conf::check_plan;
use super::diff::quoted;
use super::plan_fields::connections;
use super::plans::{names, order};
use super::policy::AddedMembers;
use super::record::Fp128;
use super::{AnalysisInputs, DatasetName, Definition, DeployRequest, MemberKind, MemberSpec};
use crate::Session;
use crate::dataframe::DataFrame;
use crate::partitions::quote_identifier;
use crate::pipeline_graph::{AutoCdcSpec, CdcColumns, CdcExpr, ScdType};
use crate::run_site::sql_context;
use crate::store::{CatalogTable, InMemoryCatalogStore, StoreColumn, TableLayout};

/// The column of an Auto CDC target that holds the sequence of the change each row comes from.
pub(super) const METADATA: &str = "__spark_autocdc_metadata";
/// The columns of an Auto CDC target of type 2 that hold when the interval of a row starts and ends.
pub(super) const START_AT: &str = "__START_AT";
pub(super) const END_AT: &str = "__END_AT";

pub(super) fn graph_invalid(reason: impl Into<String>) -> KrishivError {
    KrishivPipelineGraphInvalid {
        reason: reason.into(),
    }
    .into()
}

/// The registered name of a configuration key, so that a Spark alias and its `krishiv.*` key are one.
fn registered(key: &str) -> &str {
    lookup(resolve_alternative(key)).map_or(key, |entry| entry.key)
}

/// Whether `conf` says that names are case sensitive, if it says.
pub(crate) fn case_sensitivity(conf: &BTreeMap<String, String>) -> Option<bool> {
    let wanted = registered(CASE_SENSITIVE);
    conf.iter()
        .find(|(key, _)| registered(key) == wanted || key.eq_ignore_ascii_case(CASE_SENSITIVE))
        .map(|(_, value)| value.trim().eq_ignore_ascii_case("true"))
}

/// Whether names are case sensitive in the server's `config`.
pub(super) fn configured_case(config: &Config) -> bool {
    crate::conf::get(config, CASE_SENSITIVE).is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

const CASE_SENSITIVE: &str = "spark.sql.caseSensitive";

/// The inputs a definition with inputs of its own (`own`) is analysed with: what it leaves out
/// comes from the request.
pub(super) fn effective_inputs(
    request: &AnalysisInputs,
    own: Option<&AnalysisInputs>,
) -> AnalysisInputs {
    let renamed = |conf: &BTreeMap<String, String>| {
        conf.iter()
            .map(|(k, v)| (registered(k).to_owned(), v.clone()))
            .collect::<BTreeMap<_, _>>()
    };
    let mut inputs = request.clone();
    inputs.conf = renamed(&request.conf);
    if let Some(own) = own {
        if own.default_catalog.is_some() {
            inputs.default_catalog.clone_from(&own.default_catalog);
        }
        if own.default_database.is_some() {
            inputs.default_database.clone_from(&own.default_database);
        }
        inputs.conf.extend(renamed(&own.conf));
    }
    inputs
}

/// One definition of the graph, parsed and lowered but not analysed.
pub(super) struct Lowered {
    /// The index of its member in the graph.
    pub(super) member: usize,
    pub(super) inputs: AnalysisInputs,
    plan: Arc<LogicalPlan>,
    /// The relations it reads through `STREAM`.
    #[cfg_attr(
        not(feature = "streaming"),
        expect(dead_code, reason = "only a streaming build reads a stream")
    )]
    streams: Vec<Origin>,
    text: RedactedSql,
    /// The datasets it names, qualified.
    pub(super) reads: BTreeSet<DatasetName>,
    /// The names it gives without a qualifier that are no temporary view of the graph.
    pub(super) unqualified: BTreeSet<String>,
    /// The client code it calls.
    pub(super) code: BTreeSet<String>,
    /// What an Auto CDC flow applies to the target; the plan then reads its source.
    pub(super) cdc: Option<Box<AutoCdcSpec>>,
}

/// The graph with its definitions lowered.
pub(super) struct Graph {
    /// In the order of the members, and within one its source before its flows.
    pub(super) definitions: Vec<Lowered>,
    /// The members, each after those it reads.
    pub(super) order: Vec<usize>,
}

impl Graph {
    pub(super) fn of_member(&self, member: usize) -> impl Iterator<Item = (usize, &Lowered)> {
        self.definitions
            .iter()
            .enumerate()
            .filter(move |(_, d)| d.member == member)
    }
}

/// What the analysis of one definition found.
pub(super) struct Found {
    pub(super) schema: StructType,
    pub(super) plan_fp: Fp128,
    pub(super) securables: Vec<SecurableUse>,
    /// Whether it runs a function or a data source a user wrote.
    pub(super) user_code: bool,
    /// What it reads outside the catalog.
    pub(super) connections: BTreeSet<String>,
}

/// What the analysis of the graph found.
pub(super) struct GraphFound {
    /// One per definition, in the order of [`Graph::definitions`].
    pub(super) definitions: Vec<Found>,
    /// One per member; none for a sink.
    pub(super) schemas: Vec<Option<StructType>>,
}

/// An error of the analysis of one member.
pub(super) struct MemberError {
    pub(super) member: usize,
    pub(super) error: KrishivError,
}

/// `name` as the catalog spells it.
pub(crate) fn folded(name: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        name.to_owned()
    } else {
        name.to_lowercase()
    }
}

/// Applies `next` to a session that holds `previous`.
async fn apply(
    session: &Session,
    previous: Option<&AnalysisInputs>,
    next: &AnalysisInputs,
) -> Result<(), KrishivError> {
    if let Some(previous) = previous {
        for key in previous.conf.keys().filter(|k| !next.conf.contains_key(*k)) {
            session.conf().unset(key)?;
        }
    }
    for (key, value) in &next.conf {
        session.conf().set(key, value)?;
    }
    if let Some(catalog) = &next.default_catalog {
        session.catalog().set_current_catalog(catalog).await?;
    }
    if let Some(database) = &next.default_database {
        session.catalog().set_current_database(database).await?;
    }
    Ok(())
}

/// One query as the parser read it.
struct Query {
    plan: Arc<LogicalPlan>,
    /// The relations it reads through `STREAM`.
    streams: Vec<Origin>,
    text: RedactedSql,
}

/// The one query `sql` is, parsed with `parser`.
fn lower_text(parser: &ParserOptions, sql: &str) -> Result<Query, KrishivError> {
    let redacted = krishiv_sql::redact_sql(sql);
    let context =
        |e: krishiv_sql::ParseError| sql_context(e.error, &redacted, e.span.start, e.span.end);
    let statement = krishiv_sql::parse_statement(sql, parser).map_err(context)?;
    let queries = krishiv_sql::statement_reads(&statement).unwrap_or_default();
    // A command that reads (`INSERT INTO .. SELECT`) lists its query too, and is no definition.
    let [query] = queries.as_slice() else {
        return Err(super::unsupported(
            "a pipeline definition that is not one query",
        ));
    };
    if !matches!(statement, krishiv_sql::ast::Statement::Query(_)) {
        return Err(super::unsupported(
            "a pipeline definition that is not a query",
        ));
    }
    let (plan, streams) =
        krishiv_sql::lower_definition_streams(query, SourceId(0)).map_err(context)?;
    Ok(Query {
        plan: Arc::clone(plan.root()),
        streams,
        text: redacted,
    })
}

/// Parses and lowers every definition, refuses literal credentials in them, and orders the
/// members. `session` is a clean session of the caller; what it reads is not looked up.
pub(super) async fn lower_graph(
    session: &Session,
    request: &DeployRequest,
    case_sensitive: bool,
) -> Result<Graph, KrishivError> {
    let mut definitions = Vec::new();
    let mut applied: Option<AnalysisInputs> = None;
    for (index, member) in request.graph.members.iter().enumerate() {
        for (definition, own) in member_definitions(member) {
            let inputs = effective_inputs(&request.analysis, own);
            apply(session, applied.as_ref(), &inputs).await?;
            applied = Some(inputs.clone());
            let parser = session.query_env().parser;
            definitions.push(lower_one(
                &parser,
                request,
                (index, member),
                definition,
                inputs,
                case_sensitive,
            )?);
        }
    }
    ordered(request, definitions)
}

/// The graph of a stored request without a session: what the definitions read, under the server's `config` and their own
/// settings. For a start of the server, which has no caller yet.
pub(super) fn stored_graph(
    config: &Config,
    request: &DeployRequest,
    case_sensitive: bool,
) -> Result<Graph, KrishivError> {
    let mut definitions = Vec::new();
    for (index, member) in request.graph.members.iter().enumerate() {
        for (definition, own) in member_definitions(member) {
            let inputs = effective_inputs(&request.analysis, own);
            let mut config = config.clone();
            for (key, value) in &inputs.conf {
                config.set(key, value)?;
            }
            let parser = crate::session::parser_options(&config, SparkProfile::default());
            definitions.push(lower_one(
                &parser,
                request,
                (index, member),
                definition,
                inputs,
                case_sensitive,
            )?);
        }
    }
    ordered(request, definitions)
}

/// Lowers one definition of `member`, the one at `index`, parsed with `parser`.
fn lower_one(
    parser: &ParserOptions,
    request: &DeployRequest,
    (index, member): (usize, &MemberSpec),
    definition: &Definition,
    inputs: AnalysisInputs,
    case_sensitive: bool,
) -> Result<Lowered, KrishivError> {
    let members = &request.graph.members;
    let (sql, cdc) = match definition {
        Definition::Sql(sql) => (Cow::Borrowed(sql.as_str()), None),
        Definition::AutoCdc(spec) => {
            check_cdc(member, spec)?;
            let sql = format!("SELECT * FROM {}", spec.source);
            (Cow::Owned(sql), Some(spec.clone()))
        }
        Definition::Connect { .. } => {
            return Err(super::unsupported(
                "a pipeline definition given as a Spark Connect relation",
            ));
        }
    };
    let Query {
        plan,
        streams,
        text,
    } = lower_text(parser, &sql)?;
    let nested = |sql: &str, args: &SqlArgs| match args {
        SqlArgs::None => lower_text(parser, sql).map(|query| query.plan),
        _ => Err(super::unsupported(
            "SQL parameters in a pipeline definition",
        )),
    };
    check_plan(&quoted(&member.name), &plan, &nested)?;
    // A definition may name things by a case rule of its own.
    let sensitive = case_sensitivity(&inputs.conf).unwrap_or(case_sensitive);
    let mut found = names(&plan, sensitive, &nested)?;
    if let Some(spec) = &cdc {
        // The expressions may call functions, but what they read would be missing in the graph.
        let text = with_expressions(spec);
        let all = names(&lower_text(parser, &text)?.plan, sensitive, &nested)?;
        if all.tables.len() != found.tables.len() {
            return Err(super::unsupported("a subquery in an AUTO CDC flow"));
        }
        found.code = all.code;
    }
    let mut reads = BTreeSet::new();
    let mut unqualified = BTreeSet::new();
    for table in &found.tables {
        let parts: Vec<String> = table.iter().map(|p| folded(p, sensitive)).collect();
        if let [name] = parts.as_slice() {
            let view = members
                .iter()
                .filter(|m| m.kind == MemberKind::TemporaryView)
                .filter_map(|m| m.name.first())
                .find(|view| same(view, name, sensitive));
            if let Some(view) = view {
                reads.insert(vec![view.clone()]);
                continue;
            }
            unqualified.insert(name.clone());
        }
        let name = qualified(parts, &inputs, sensitive);
        // Cycles and order are found by the members' own spelling.
        let member = members.iter().map(|m| &m.name).find(|member| {
            member.len() == name.len()
                && member.iter().zip(&name).all(|(a, b)| same(a, b, sensitive))
        });
        reads.insert(member.cloned().unwrap_or(name));
    }
    Ok(Lowered {
        member: index,
        inputs,
        plan,
        streams,
        text,
        reads,
        unqualified,
        code: found.code,
        cdc,
    })
}

/// The graph of the lowered `definitions`, its members in the order they depend on each other.
fn ordered(request: &DeployRequest, definitions: Vec<Lowered>) -> Result<Graph, KrishivError> {
    let members = &request.graph.members;
    let mut reads = vec![BTreeSet::new(); members.len()];
    for definition in &definitions {
        if let Some(all) = reads.get_mut(definition.member) {
            all.extend(definition.reads.iter().cloned());
        }
    }
    let all: Vec<DatasetName> = members.iter().map(|m| m.name.clone()).collect();
    let order = order(&all, &reads).map_err(|cycle| {
        let cycle: Vec<String> = cycle.iter().map(quoted).collect();
        graph_invalid(format!(
            "these datasets read each other: {}",
            cycle.join(", ")
        ))
    })?;
    Ok(Graph { definitions, order })
}

fn same(a: &str, b: &str, case_sensitive: bool) -> bool {
    folded(a, case_sensitive) == folded(b, case_sensitive)
}

fn member_definitions(
    member: &MemberSpec,
) -> impl Iterator<Item = (&Definition, Option<&AnalysisInputs>)> {
    let source = member.source.iter().map(|s| (s, member.analysis.as_ref()));
    let flows = member
        .flows
        .iter()
        .map(|f| (&f.source, f.analysis.as_ref().or(member.analysis.as_ref())));
    source.chain(flows)
}

/// Refuses an Auto CDC flow that is not the only flow of a streaming table or of a kind nothing applies.
fn check_cdc(member: &MemberSpec, spec: &AutoCdcSpec) -> Result<(), KrishivError> {
    if member.kind != MemberKind::StreamingTable {
        return Err(super::unsupported(&format!(
            "an AUTO CDC flow into {}, which is not a streaming table",
            quoted(&member.name)
        )));
    }
    if member_definitions(member).count() > 1 {
        let own = member.source.iter().map(|_| &member.name);
        let flows = own.chain(member.flows.iter().map(|flow| &flow.name));
        return Err(AutocdcMultipleFlowsToTarget {
            table_name: quoted(&member.name),
            flows: flows.map(quoted).collect::<Vec<_>>().join(", "),
        }
        .into());
    }
    supported(spec)
}

#[cfg(feature = "streaming")]
fn supported(spec: &AutoCdcSpec) -> Result<(), KrishivError> {
    super::auto_cdc::supported(spec)
}

#[cfg(not(feature = "streaming"))]
fn supported(_: &AutoCdcSpec) -> Result<(), KrishivError> {
    Err(super::unsupported("AUTO CDC flows"))
}

/// A query over the source of `spec` with its expressions in it, to find what they name.
fn with_expressions(spec: &AutoCdcSpec) -> String {
    let mut text = "SELECT *".to_owned();
    for expression in std::iter::once(&spec.sequence_by).chain(&spec.delete_when) {
        if let CdcExpr::Sql(sql) = expression {
            // On a line of its own, so that a comment at its end stays its own.
            text.push_str(&format!(", (\n{sql}\n)"));
        }
    }
    text.push_str(&format!(" FROM {}", spec.source));
    text
}

/// `df`, or for an Auto CDC flow the columns of its target over `df`, its source.
#[cfg(feature = "streaming")]
async fn output_frame(definition: &Lowered, df: DataFrame) -> Result<DataFrame, KrishivError> {
    match &definition.cdc {
        Some(spec) => super::auto_cdc::target_frame(spec, &df).await,
        None => Ok(df),
    }
}

#[cfg(not(feature = "streaming"))]
#[expect(clippy::unused_async, reason = "the same form as with streaming")]
async fn output_frame(_: &Lowered, df: DataFrame) -> Result<DataFrame, KrishivError> {
    Ok(df)
}

/// The fingerprint `plan_fp` of a definition, with what an Auto CDC flow adds to its plan.
fn definition_fp(definition: &Lowered, plan_fp: Fp128) -> Fp128 {
    let Some(spec) = &definition.cdc else {
        return plan_fp;
    };
    let mut parts = vec![hex(plan_fp), format!("{:?}", spec.scd_type)];
    parts.extend(spec.keys.iter().map(|key| key.to_lowercase()));
    // The stored history is of the tracked columns: another selection makes other intervals.
    if let Some(history) = &spec.track_history {
        let (kind, names) = match history {
            CdcColumns::Only(names) => ("history of", names),
            CdcColumns::Except(names) => ("history of all but", names),
        };
        parts.push(kind.to_owned());
        parts.extend(names.iter().map(|name| name.to_lowercase()));
    }
    text_fingerprint(&parts)
}

/// The full name of a table written as `parts`.
fn qualified(parts: Vec<String>, inputs: &AnalysisInputs, case_sensitive: bool) -> DatasetName {
    let default =
        |name: &Option<String>| folded(name.as_deref().unwrap_or_default(), case_sensitive);
    let mut full = match parts.len() {
        1 => vec![
            default(&inputs.default_catalog),
            default(&inputs.default_database),
        ],
        2 => vec![default(&inputs.default_catalog)],
        _ => Vec::new(),
    };
    full.extend(parts);
    full
}

/// Analyses the graph as `principal`. `added` are the members with no catalog entry yet.
pub(super) async fn analyse_graph(
    session: &Session,
    request: &DeployRequest,
    graph: &Graph,
    principal: &Principal,
    added: &BTreeSet<DatasetName>,
    case_sensitive: bool,
) -> Result<GraphFound, MemberError> {
    let members = &request.graph.members;
    let policy: Arc<dyn AccessPolicy> = Arc::new(AddedMembers::new(
        Arc::clone(&session.state.policy),
        added.clone(),
    ));
    let mut store = Arc::clone(&session.state.runtime.catalog_store);
    let mut found: BTreeMap<usize, Found> = BTreeMap::new();
    let mut schemas: Vec<Option<StructType>> = vec![None; members.len()];
    for &index in &graph.order {
        let at = |error| MemberError {
            member: index,
            error,
        };
        let Some(member) = members.get(index) else {
            continue;
        };
        let mut outputs = Vec::new();
        for (position, definition) in graph.of_member(index) {
            let analysed = {
                let deploy = session.deploy_session(
                    Arc::clone(&store),
                    principal.clone(),
                    Arc::clone(&policy),
                );
                analyse(&deploy, members, graph, definition).await
            }
            .map_err(at)?;
            #[cfg(feature = "streaming")]
            if matches!(member.kind, MemberKind::StreamingTable | MemberKind::Sink) {
                let deploy = session.deploy_session(
                    Arc::clone(&store),
                    principal.clone(),
                    Arc::clone(&policy),
                );
                let flow = outputs.len();
                check_flow(&deploy, members, graph, definition, flow)
                    .await
                    .map_err(at)?;
            }
            outputs.push(analysed.schema.clone());
            found.insert(position, analysed);
        }
        if member.kind == MemberKind::Sink {
            continue;
        }
        let schema = member_schema(member, &outputs, case_sensitive).map_err(at)?;
        // A table of a declared catalog exists already (`deploy::check_targets`).
        let stored = member
            .name
            .first()
            .is_some_and(|c| c == crate::catalog::CATALOG);
        if member.kind != MemberKind::TemporaryView && stored {
            let entry = stand_in(&member.name, &schema).map_err(at)?;
            store = Arc::new(InMemoryCatalogStore::snapshot_with(&store, &[entry]));
        }
        if let Some(slot) = schemas.get_mut(index) {
            *slot = Some(schema);
        }
    }
    Ok(GraphFound {
        definitions: found.into_values().collect(),
        schemas,
    })
}

/// How the relations a definition reads through `STREAM` are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Form {
    /// As tables: what the definition's columns and fingerprint are found with.
    Batch,
    /// As streams: what a flow runs.
    #[cfg(feature = "streaming")]
    Stream,
}

impl Form {
    async fn plan(
        self,
        session: &Session,
        definition: &Lowered,
    ) -> Result<Arc<LogicalPlan>, KrishivError> {
        match self {
            Self::Batch => {
                let _ = session;
                Ok(Arc::clone(&definition.plan))
            }
            #[cfg(feature = "streaming")]
            Self::Stream => {
                super::flow_plan::streamed(session, &definition.plan, &definition.streams).await
            }
        }
    }
}

/// The query of one definition in the clean session `deploy`, with the temporary views it reads
/// created and its settings applied there.
pub(super) async fn prepare_definition(
    deploy: &Session,
    members: &[MemberSpec],
    graph: &Graph,
    definition: &Lowered,
    form: Form,
) -> Result<DataFrame, KrishivError> {
    // The temporary views of the graph it reads, directly or through another one.
    let mut needed = BTreeSet::new();
    let mut open = vec![definition];
    while let Some(next) = open.pop() {
        for (index, member) in members.iter().enumerate() {
            if member.kind == MemberKind::TemporaryView
                && next.reads.contains(&member.name)
                && needed.insert(index)
            {
                open.extend(graph.of_member(index).map(|(_, d)| d));
            }
        }
    }
    let mut applied: Option<&AnalysisInputs> = None;
    for &index in graph.order.iter().filter(|index| needed.contains(index)) {
        let Some(name) = members.get(index).and_then(|m| m.name.first()) else {
            continue;
        };
        for (_, view) in graph.of_member(index) {
            apply(deploy, applied, &view.inputs).await?;
            applied = Some(&view.inputs);
            let plan = form.plan(deploy, view).await?;
            DataFrame::new(deploy.clone(), plan)
                .create_or_replace_temp_view(&quote_identifier(name))
                .await?;
        }
    }
    apply(deploy, applied, &definition.inputs).await?;
    let plan = form.plan(deploy, definition).await?;
    Ok(DataFrame::new(deploy.clone(), plan))
}

/// Analyses one definition in the clean session `deploy`.
async fn analyse(
    deploy: &Session,
    members: &[MemberSpec],
    graph: &Graph,
    definition: &Lowered,
) -> Result<Found, KrishivError> {
    let df = prepare_definition(deploy, members, graph, definition, Form::Batch).await?;
    let df = output_frame(definition, df).await?;
    let env = deploy.query_env();
    let conf = env.analysis.conf;
    let catalog = Arc::clone(&env.catalog);
    let analysis = df
        .analyzed_in_with_text(env, Some(&definition.text))
        .await?;
    let analyzed = &analysis.analyzed;
    let plan_fp = plan_fingerprint(&analyzed.plan, deploy.state.profile, &conf).into();
    Ok(Found {
        schema: StructType::new(analyzed.output.iter().map(|c| {
            // The engine writes these columns; Spark adds them as nullable.
            let cdc = definition.cdc.as_ref();
            let of_engine = cdc.is_some_and(|spec| engine_column(spec, &c.name));
            let nullable = c.nullable || of_engine;
            StructField::new(c.name.clone(), c.data_type.clone(), nullable)
        })),
        plan_fp: definition_fp(definition, plan_fp),
        securables: analyzed.securables.clone(),
        user_code: !definition.code.is_empty()
            || krishiv_plan::user_function(analyzed.plan.root()).is_some()
            || catalog.loaded_user_code(),
        connections: connections(analyzed.plan.root(), &catalog.loaded_view_files()),
    })
}

/// The name and the `once` mark of the `flow`-th definition of `member`. Its own query is a flow of its name.
pub(super) fn flow_of(member: &MemberSpec, flow: usize) -> Option<(&DatasetName, bool)> {
    let own = member.source.iter().map(|_| (&member.name, false));
    own.chain(member.flows.iter().map(|f| (&f.name, f.once)))
        .nth(flow)
}

/// Refuses a flow that could not run as a stream, in the clean session `deploy`.
#[cfg(feature = "streaming")]
async fn check_flow(
    deploy: &Session,
    members: &[MemberSpec],
    graph: &Graph,
    definition: &Lowered,
    flow: usize,
) -> Result<(), KrishivError> {
    let member = members.get(definition.member);
    let Some((member, (name, once))) = member.and_then(|m| Some((m, flow_of(m, flow)?))) else {
        return Ok(());
    };
    let df = prepare_definition(deploy, members, graph, definition, Form::Stream).await?;
    // With the sequence and the delete condition of an Auto CDC flow: a replay has to give them again.
    let df = output_frame(definition, df).await?;
    let env = deploy.query_env();
    let analysis = df
        .analyzed_in_with_text(env, Some(&definition.text))
        .await?;
    super::flow_plan::check(analysis.analyzed.plan.root(), member, name, once)
}

pub(super) fn same_name(a: &str, b: &str, case_sensitive: bool) -> bool {
    a == b || (!case_sensitive && a.to_lowercase() == b.to_lowercase())
}

/// `field`, nullable too when `nullable`.
fn or_nullable(field: &StructField, nullable: bool) -> StructField {
    StructField::new(
        field.name(),
        field.data_type().clone(),
        field.nullable() || nullable,
    )
    .with_metadata(field.metadata().clone())
}

/// Whether the Auto CDC flow `cdc` adds the column `name` to the user's columns of its target.
fn engine_column(cdc: &AutoCdcSpec, name: &str) -> bool {
    let is = |column: &str| same_name(column, name, cdc.case_sensitive);
    is(METADATA) || (cdc.scd_type == ScdType::Type2 && (is(START_AT) || is(END_AT)))
}

/// Whether an Auto CDC flow into `member` adds the column `name` to it.
fn is_engine_column(member: &MemberSpec, name: &str) -> bool {
    cdc_flows(member).any(|cdc| engine_column(cdc, name))
}

/// The AUTO CDC flows of `member`.
pub(super) fn cdc_flows(member: &MemberSpec) -> impl Iterator<Item = &AutoCdcSpec> {
    member_definitions(member).filter_map(|(definition, _)| match definition {
        Definition::AutoCdc(spec) => Some(&**spec),
        _ => None,
    })
}

/// The schema of `member`: the declared one, which every flow must fit, else the columns of its
/// flows together.
fn member_schema(
    member: &MemberSpec,
    outputs: &[StructType],
    case_sensitive: bool,
) -> Result<StructType, KrishivError> {
    let mut fields: Vec<StructField> = Vec::new();
    for (index, output) in outputs.iter().enumerate() {
        let mut seen: Vec<&str> = Vec::new();
        for field in output.fields() {
            if seen
                .iter()
                .any(|n| same_name(n, field.name(), case_sensitive))
            {
                return Err(graph_invalid(format!(
                    "{} has two columns named {}",
                    quoted(&member.name),
                    quote_identifier(field.name())
                )));
            }
            seen.push(field.name());
            match fields
                .iter_mut()
                .find(|f| same_name(f.name(), field.name(), case_sensitive))
            {
                Some(known) if known.data_type() == field.data_type() => {
                    *known = or_nullable(known, field.nullable());
                }
                Some(known) => {
                    return Err(graph_invalid(format!(
                        "the flows of {} give column {} the types {} and {}",
                        quoted(&member.name),
                        quote_identifier(field.name()),
                        known.data_type(),
                        field.data_type()
                    )));
                }
                None => {
                    // The flows before this one do not write it.
                    fields.push(or_nullable(field, index > 0));
                }
            }
        }
        for known in &mut fields {
            // This flow does not write it.
            let written = seen
                .iter()
                .any(|n| same_name(n, known.name(), case_sensitive));
            *known = or_nullable(known, !written);
        }
    }
    let Some(declared) = &member.schema else {
        return Ok(StructType::new(fields));
    };
    let mut declared = declared.clone();
    for field in &fields {
        if is_engine_column(member, field.name()) {
            // Of the engine, not of the user's declaration. A declared one fails below when it does not fit.
            let mut known = declared.fields().iter();
            if !known.any(|d| same_name(d.name(), field.name(), case_sensitive)) {
                let all = declared.fields().iter().cloned();
                declared = StructType::new(all.chain([field.clone()]));
                continue;
            }
        }
        let fits = declared.fields().iter().any(|d| {
            same_name(d.name(), field.name(), case_sensitive) && d.data_type() == field.data_type()
        });
        if !fits {
            return Err(graph_invalid(format!(
                "the declared schema of {} has no column {} of type {}",
                quoted(&member.name),
                quote_identifier(field.name()),
                field.data_type()
            )));
        }
    }
    Ok(declared)
}

/// `columns` as `schema` spells them.
pub(super) fn schema_columns(
    member: &DatasetName,
    what: &str,
    columns: &[String],
    schema: &StructType,
    case_sensitive: bool,
) -> Result<Vec<String>, KrishivError> {
    let mut out: Vec<String> = Vec::new();
    for column in columns {
        let Some(field) = schema
            .fields()
            .iter()
            .find(|f| same_name(f.name(), column, case_sensitive))
        else {
            return Err(graph_invalid(format!(
                "the {what} column {} of {} is not in its schema",
                quote_identifier(column),
                quoted(member)
            )));
        };
        if out.iter().any(|n| n == field.name()) {
            return Err(graph_invalid(format!(
                "the {what} of {} names column {} twice",
                quoted(member),
                quote_identifier(column)
            )));
        }
        out.push(field.name().to_owned());
    }
    Ok(out)
}

/// The catalog entry the readers of a member are analysed against. It has columns and no files.
fn stand_in(name: &DatasetName, schema: &StructType) -> Result<CatalogTable, KrishivError> {
    let [_, namespace, table] = name.as_slice() else {
        return Err(super::unsupported(
            "a pipeline dataset in a nested namespace",
        ));
    };
    Ok(CatalogTable {
        namespace: namespace.clone(),
        name: table.clone(),
        managed: false,
        provider: "delta".to_owned(),
        provider_written: "delta".to_owned(),
        location: PathBuf::new(),
        columns: schema
            .fields()
            .iter()
            .map(|f| StoreColumn::plain(f.name().to_owned(), f.data_type().clone(), f.nullable()))
            .collect(),
        options: BTreeMap::new(),
        properties: BTreeMap::new(),
        comment: None,
        created_ms: 0,
        root: PathBuf::new(),
        view: None,
        layout: TableLayout::default(),
        column_stats: BTreeMap::new(),
        collation: None,
        created_with_path: None,
        incarnation: 0,
        data_version: 0,
        stamp: 0,
    })
}

/// A fingerprint over `parts` in their order.
pub(super) fn text_fingerprint(parts: &[String]) -> Fp128 {
    let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
    key_fingerprint(&parts).into()
}

/// `fingerprint` as text, for [`text_fingerprint`].
pub(super) fn hex(fingerprint: Fp128) -> String {
    format!("{:032x}", u128::from_be_bytes(fingerprint.0))
}
