// SPDX-License-Identifier: Apache-2.0
//! `EXPLAIN [EXTENDED | FORMATTED | COST | CODEGEN]` and
//! `DataFrame::explain`: the plans of a query as Spark 4.2 lays them out
//! (the section headers, which sections each mode prints, and Spark's
//! handling of a query that does not plan). The nodes themselves are
//! Krishiv's operators, not Spark's (ADR 0023).

mod incremental;

use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::planner::{
    ExplainNode, MemoryBasis, MemoryTarget, PhysicalPlan, ProviderStatistics,
    TableProviderResolver, operator_total,
};
use krishiv_optimizer::PlanStats;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_plan::{LogicalPlan, Plan, PlanNode, ReadSource};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::{Explain, SetKind, Statement, TimeZone};

use crate::cache::CacheScan;
use crate::dataframe::{Analysis, DataFrame, ExplainMode};
use crate::session::Session;

mod ordering;
pub(crate) mod withheld;

impl From<krishiv_sql::ast::ExplainMode> for ExplainMode {
    fn from(mode: krishiv_sql::ast::ExplainMode) -> Self {
        use krishiv_sql::ast::ExplainMode as Sql;
        match mode {
            Sql::Extended => Self::Extended,
            Sql::Formatted => Self::Formatted,
            Sql::Codegen => Self::Codegen,
            Sql::Cost => Self::Cost,
            _ => Self::Simple,
        }
    }
}

/// The line Spark 4 prints above the reason a query does not plan under the
/// simple and formatted modes.
const PLANNING_ERROR: &str = "Error occurred during query planning: ";

/// The stages of a query that planned.
struct Planned {
    analysis: Arc<Analysis>,
    optimized: Plan,
    physical: ExplainNode,
}

impl Session {
    /// Answers `EXPLAIN` as `spark.sql` does: eagerly, as a one-row
    /// `plan STRING` frame. A command (`SET`, `RESET`, `CREATE TEMPORARY
    /// VIEW`, `DROP VIEW`) explains as its own plan text. A query that
    /// fails to analyze or plan is part of the text, not an error; a
    /// syntax error is an error.
    pub(crate) async fn explain_statement(
        &self,
        e: &Explain,
        env: crate::session::QueryEnv,
        text: &str,
        redacted: &krishiv_common::redact::RedactedSql,
    ) -> Result<DataFrame, KrishivError> {
        // Krishiv's `EXPLAIN FORMAT JSON` (P3-T063 N2): the explained
        // statement's analyze document. It is analyzed, never run; its
        // reads are checked as a run checks them.
        if e.mode == krishiv_sql::ast::ExplainMode::Json {
            let json = self
                .analyze_statement((*e.statement).clone(), text, redacted)
                .await?
                .to_json();
            return self.one_row(&json).await;
        }
        // `EXPLAIN INCREMENTAL` (P4-T046): how the query would refresh as a materialized view.
        if e.mode == krishiv_sql::ast::ExplainMode::Incremental {
            // Boxed: the analysis would otherwise deepen every EXPLAIN's future.
            let text = Box::pin(self.explain_incremental(&e.statement, env, redacted)).await?;
            return self.one_row(&text).await;
        }
        if !matches!(&*e.statement, Statement::Query(_)) {
            let text = command_plan(&e.statement)?;
            return self.one_row(&text).await;
        }
        let Statement::Query(q) = &*e.statement else {
            unreachable!("an explained query");
        };
        let plan = krishiv_sql::lower_identified(
            q,
            krishiv_plan::SourceId(0),
            env.parser.case_sensitive,
            &env.identifier_spans,
        )
        .map_err(|e| e.error)?;
        // The per-query store check (`check_store_options`: `MANAGE` on the cluster while the
        // session changed a server-scoped store setting) is asked by every analysis: the explained
        // query's (its trial, then a withheld fallback, which folds a refusal into the text) and
        // the result frame's. Asked once here, after lowering (a query that does not lower gets
        // its lowering error) and before either, so one statement gives one refusal report: one
        // `denied`, one audit record, one count. The same refusal the result frame gave, so the
        // caller sees the same error.
        let r = self
            .check_store_options(&*env.analysis.policy, &env.config, std::iter::empty())
            .await;
        crate::access::audit_read(self, &env, r)?;
        let explained = DataFrame::new(self.clone(), Arc::clone(plan.root()));
        let text = match e.mode {
            // Krishiv's extensions (ADR 0023): a query that fails to
            // analyze, plan or run is an error, not part of the text.
            krishiv_sql::ast::ExplainMode::Analyze => {
                // The query runs here, so its row shows the EXPLAIN statement and its class.
                // The profile asks what its definer views' queries read (`DataFrame::profiled`).
                explained.analyzed_in_with_text(env, Some(redacted)).await?;
                explained
                    .profiled(false)
                    .await?
                    .1
                    .to_text(krishiv_exec::profile::TextOptions::default())
            }
            krishiv_sql::ast::ExplainMode::Verbose => {
                let (verbose, tree) = explained.verbose_full().await?;
                let target = self.memory_target(&self.query_env());
                verbose.to_text() + &crate::profile::memory_section(&tree, target)
            }
            mode => {
                explained
                    .explain_for_metadata_text(mode.into(), true)
                    .await?
            }
        };
        // Spark's planning failure is one row per line of its text (`ExplainCommand`), as the
        // metric-view refusals give it (`failed`).
        if let Some(rest) = text.strip_prefix(PLANNING_ERROR)
            && rest.starts_with('\n')
        {
            let rows = std::iter::once(PLANNING_ERROR)
                .chain(rest.lines().skip(1))
                .map(|l| vec![Some(l.to_owned())])
                .collect();
            return self
                .string_frame(crate::analyze::command_schema::EXPLAIN, rows)
                .await;
        }
        self.one_row(&text).await
    }
}

/// The plan text of an explained command: the command itself, under the
/// physical-plan header Spark prints.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for an `EXPLAIN` of an `EXPLAIN`.
fn command_plan(statement: &Statement) -> Result<String, KrishivError> {
    let command = match statement {
        Statement::Set(s) => match &s.kind {
            SetKind::All => "SET".to_owned(),
            SetKind::Verbose => "SET -v".to_owned(),
            SetKind::Show { key, .. } => format!("SET {key}"),
            SetKind::Assign { key, value, .. } => format!("SET {key}={value}"),
            SetKind::Path { .. } => "SET PATH".to_owned(),
            SetKind::TimeZone { zone, .. } => match zone {
                TimeZone::Local => "SET TIME ZONE LOCAL".to_owned(),
                TimeZone::Named(zone) => format!("SET TIME ZONE '{zone}'"),
                _ => {
                    return Err(KrishivUnsupportedFeature {
                        feature: "EXPLAIN of this SET form in sessions".to_owned(),
                    }
                    .into());
                }
            },
            _ => {
                return Err(KrishivUnsupportedFeature {
                    feature: "EXPLAIN of this SET form in sessions".to_owned(),
                }
                .into());
            }
        },
        Statement::Reset(r) => match &r.key {
            None => "RESET".to_owned(),
            Some(key) => format!("RESET {key}"),
        },
        Statement::CreateView(v) => {
            let mut text = if v.or_replace {
                "CREATE OR REPLACE TEMPORARY VIEW ".to_owned()
            } else {
                "CREATE TEMPORARY VIEW ".to_owned()
            };
            text.push_str(&format!("`{}`", v.name.value.replace('`', "``")));
            if !v.columns.is_empty() {
                let columns: Vec<String> = v
                    .columns
                    .iter()
                    .map(|c| format!("`{}`", c.name.value.replace('`', "``")))
                    .collect();
                text.push_str(&format!(" ({})", columns.join(", ")));
            }
            text.push_str(" AS ...");
            text
        }
        Statement::DropView(v) => {
            if v.if_exists {
                format!("DROP VIEW IF EXISTS `{}`", v.name.value.replace('`', "``"))
            } else {
                format!("DROP VIEW `{}`", v.name.value.replace('`', "``"))
            }
        }
        Statement::DeclareVariable(v) => {
            let mut text = if v.or_replace {
                "DECLARE OR REPLACE ".to_owned()
            } else {
                "DECLARE ".to_owned()
            };
            text.push_str(
                &v.names
                    .iter()
                    .map(|n| {
                        n.parts
                            .iter()
                            .map(|p| format!("`{}`", p.value.replace('`', "``")))
                            .collect::<Vec<_>>()
                            .join(".")
                    })
                    .collect::<Vec<_>>()
                    .join(", "),
            );
            text.push_str(" AS ...");
            text
        }
        Statement::SetVariable(_) => "SET VARIABLE ...".to_owned(),
        Statement::DropVariable(v) => {
            let name = v
                .name
                .parts
                .iter()
                .map(|p| format!("`{}`", p.value.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(".");
            if v.if_exists {
                format!("DROP TEMPORARY VARIABLE IF EXISTS {name}")
            } else {
                format!("DROP TEMPORARY VARIABLE {name}")
            }
        }
        Statement::Explain(_) => {
            return Err(KrishivUnsupportedFeature {
                feature: "EXPLAIN of an EXPLAIN in sessions".to_owned(),
            }
            .into());
        }
        _ => {
            return Err(KrishivUnsupportedFeature {
                feature: "EXPLAIN of this statement in sessions".to_owned(),
            }
            .into());
        }
    };
    Ok(format!("== Physical Plan ==\n{command}\n"))
}

/// A frame of one row, the string column `plan`.
impl Session {
    async fn one_row(&self, text: &str) -> Result<DataFrame, KrishivError> {
        self.string_frame(
            crate::analyze::command_schema::EXPLAIN,
            vec![vec![Some(text.to_owned())]],
        )
        .await
    }
}

/// What a statement would cost, estimated before it runs (ADR 0041).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Estimate {
    /// The bytes its table scans would read, estimated from the tables' statistics (rows times Spark's default
    /// column widths, as `EXPLAIN COST`); `None` when a table has no statistics: unknown.
    pub scan_bytes: Option<u64>,
    /// The estimated rows of the result; `None` when unknown.
    pub rows: Option<u64>,
    /// The estimated peak memory of the operators if nothing spills, in bytes, for this process's compute threads
    /// (scan decoding and read-ahead are not in it); `None` when no operator has an estimate or a table below one
    /// has no statistics.
    pub peak_memory_bytes: Option<u64>,
    /// What those operators need to finish by spilling, in bytes; `None` as [`Self::peak_memory_bytes`].
    pub min_memory_bytes: Option<u64>,
    /// Some operator that holds memory has no estimate, so the two memory totals are lower bounds; `false` when
    /// there are no totals.
    pub memory_lower_bound: bool,
    /// The drivers per pipeline the memory totals are for.
    pub memory_drivers: usize,
    /// The query memory limit, in bytes, the memory totals are for; `None` without one.
    pub memory_limit: Option<u64>,
    /// The physical plan outline, one line per node (engine-generated text, no cell content).
    pub plan: Vec<String>,
}

impl Session {
    /// The estimate of what the SQL `query` would scan, before it runs anything (ADR 0041): for a query, the
    /// query; for `INSERT ... SELECT` and `CREATE TABLE ... AS`, the source query (the write itself is not planned, so
    /// nothing is written).
    /// For `EXECUTE IMMEDIATE` of a literal text, the statement in that text. `None` for any other statement
    /// (DDL, commands, other writes): there is nothing to estimate.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let e = futures::executor::block_on(s.estimate_sql("SELECT a FROM t"))?;
    /// assert!(e.is_some());
    /// assert!(futures::executor::block_on(s.estimate_sql("SET a.b = 1"))?.is_none());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Parse, analysis, access-policy and planning errors of the query, as for `sql`.
    pub async fn estimate_sql(&self, query: &str) -> Result<Option<Estimate>, KrishivError> {
        let (session, query) = (self.clone(), query.to_owned());
        self.on_executor(async move { session.estimate_sql_here(&query, None, None).await })
            .await
    }

    /// As [`Self::estimate_sql`], with the memory totals for a process of `drivers` compute
    /// threads and a query memory limit of `limit` bytes (design 4.3), for a caller that asks
    /// before the process that runs the query exists. `None` takes this session's.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let e = futures::executor::block_on(s.estimate_sql_for("SELECT 1", Some(4), Some(1 << 30)))?;
    /// assert_eq!(e.map(|e| (e.memory_drivers, e.memory_limit)), Some((4, Some(1 << 30))));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::estimate_sql`].
    pub async fn estimate_sql_for(
        &self,
        query: &str,
        drivers: Option<usize>,
        limit: Option<u64>,
    ) -> Result<Option<Estimate>, KrishivError> {
        let (session, query) = (self.clone(), query.to_owned());
        self.on_executor(async move { session.estimate_sql_here(&query, drivers, limit).await })
            .await
    }

    async fn estimate_sql_here(
        &self,
        query: &str,
        drivers: Option<usize>,
        limit: Option<u64>,
    ) -> Result<Option<Estimate>, KrishivError> {
        let env = self.query_env();
        let (mut session, mut text) = (self.clone(), self.substituted(query)?.into_owned());
        // The statement, and the two levels of `EXECUTE IMMEDIATE` text that can run.
        for _ in 0..3 {
            let resolved = (session.resolve_identifier_clauses(&text, &env.parser)).await?;
            let redacted = krishiv_sql::redact_sql(&resolved);
            let statement = krishiv_sql::parse_statement(&resolved, &env.parser).map_err(|e| {
                crate::session::sql_context(e.error, &redacted, e.span.start, e.span.end)
            })?;
            // `EXPLAIN ANALYZE` runs its statement: what it reads is what the
            // statement reads.
            let mut statement = &statement;
            while let Statement::Explain(e) = statement
                && e.mode == krishiv_sql::ast::ExplainMode::Analyze
            {
                statement = &e.statement;
            }
            let (source, reads) = match statement {
                Statement::Query(q) => (q, true),
                Statement::Insert(i) if i.source.is_none() && i.clauses.len() == 1 => {
                    (&i.clauses[0].query, false)
                }
                Statement::CreateTable(t) if let Some(q) = &t.as_query => (q, false),
                // Its text runs without variable substitution and without the script's variables.
                Statement::ExecuteImmediate(e) if e.using.is_empty() => {
                    let Some(inner) = krishiv_sql::immediate_text(e) else {
                        return Ok(None);
                    };
                    text = inner.to_owned();
                    session = self.with_locals(Vec::new());
                    continue;
                }
                _ => return Ok(None),
            };
            let plan = krishiv_sql::lower(source, krishiv_plan::SourceId(0)).map_err(|e| {
                crate::session::sql_context(e.error, &redacted, e.span.start, e.span.end)
            })?;
            return DataFrame::new(session, Arc::clone(plan.root()))
                .estimate_inner(drivers, limit, reads)
                .await
                .map(Some);
        }
        Ok(None)
    }
}

impl DataFrame {
    /// Plans this statement as an action would and estimates what it reads, without running it.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let e = futures::executor::block_on(s.table("t").estimate())?;
    /// assert!(!e.plan.is_empty());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis, access-policy and planning errors, as for an action.
    pub async fn estimate(&self) -> Result<Estimate, KrishivError> {
        self.estimate_for(None, None).await
    }

    /// As [`Self::estimate`], with the memory totals for `drivers` compute threads and a query
    /// memory limit of `limit` bytes, as [`Session::estimate_sql_for`].
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # s.register_batches("t", schema, vec![])?;
    /// let e = futures::executor::block_on(s.table("t").estimate_for(Some(4), None))?;
    /// assert_eq!(e.memory_drivers, 4);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::estimate`].
    pub async fn estimate_for(
        &self,
        drivers: Option<usize>,
        limit: Option<u64>,
    ) -> Result<Estimate, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move { df.estimate_inner(drivers, limit, true).await })
            .await
    }

    /// `reads` is false for the source of a write, which scans where a read may be answered from
    /// table metadata.
    async fn estimate_inner(
        &self,
        drivers: Option<usize>,
        limit: Option<u64>,
        reads: bool,
    ) -> Result<Estimate, KrishivError> {
        let analysis = self.analysis().await?;
        let mut env = crate::session::QueryEnv::clone(&analysis.env);
        let own = self.session.memory_target(&env);
        let target = MemoryTarget::new(drivers.unwrap_or(own.drivers), limit.or(own.limit));
        env.memory_target = Some(target);
        let (optimized, physical) = self
            .session
            .physical_counted(&analysis.analyzed, &env, reads)
            .await?;
        Ok(estimate_of(&optimized, &physical, &env.catalog, target))
    }
}

/// The estimate of an optimized plan and its physical plan, from the statistics `catalog` gives.
pub(crate) fn estimate_of(
    optimized: &Plan,
    physical: &PhysicalPlan,
    catalog: &Arc<crate::catalog::QueryCatalog>,
    target: MemoryTarget,
) -> Estimate {
    let stats = ProviderStatistics(Arc::clone(catalog) as Arc<dyn TableProviderResolver>);
    let estimates = PlanStats::compute(optimized.root(), &stats);
    // Each scan counts once per path that reaches it: the two sides of a self-join share one subtree and read
    // it twice.
    let mut order: Vec<Arc<LogicalPlan>> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut stack = vec![(Arc::clone(optimized.root()), false)];
    while let Some((p, expanded)) = stack.pop() {
        if expanded {
            order.push(p);
            continue;
        }
        if !seen.insert(Arc::as_ptr(&p)) {
            continue;
        }
        stack.push((Arc::clone(&p), true));
        for c in plan_children(&p) {
            stack.push((c, false));
        }
    }
    let mut paths: std::collections::HashMap<*const LogicalPlan, u64> =
        std::collections::HashMap::new();
    paths.insert(Arc::as_ptr(optimized.root()), 1);
    let mut scan_bytes = Some(0.0_f64);
    for p in order.iter().rev() {
        let n = paths.get(&Arc::as_ptr(p)).copied().unwrap_or(0);
        if matches!(p.node, krishiv_plan::PlanNode::Scan(_)) {
            scan_bytes = match (
                scan_bytes,
                estimates.has_statistics(p),
                estimates.size_bytes(p),
            ) {
                (Some(total), true, Some(size)) => Some(total + size * (n as f64)),
                _ => None,
            };
        }
        for c in plan_children(p) {
            let slot = paths.entry(Arc::as_ptr(&c)).or_insert(0);
            *slot = slot.saturating_add(n);
        }
    }
    let root = optimized.root();
    // Neither number for a read through a policy: both count the rows it hides (E14).
    let guarded = root.reads_through_barrier();
    if guarded {
        scan_bytes = None;
    }
    let rows = (!guarded && estimates.has_statistics(root))
        .then(|| estimates.rows(root))
        .map(f64_to_u64);
    let tree = physical.explain_all();
    let memory = operator_total(&tree, target).filter(|m| m.basis == MemoryBasis::Statistics);
    let plan = tree.to_string().lines().map(str::to_owned).collect();
    Estimate {
        scan_bytes: scan_bytes.map(f64_to_u64),
        rows,
        peak_memory_bytes: memory.map(|m| m.peak_bytes),
        min_memory_bytes: memory.map(|m| m.min_bytes),
        memory_lower_bound: memory.is_some_and(|m| m.lower_bound),
        memory_drivers: target.drivers,
        memory_limit: target.limit,
        plan,
    }
}

impl DataFrame {
    /// The text of `mode`. With `lenient` (SQL `EXPLAIN`) a query that does
    /// not analyze or plan is described in the text, as Spark does;
    /// otherwise (`DataFrame.explain`) it is the error.
    pub(crate) async fn explain_text(
        &self,
        mode: ExplainMode,
        lenient: bool,
    ) -> Result<String, KrishivError> {
        let parsed = self.plan.to_string();
        let analysis = match self.analysis().await {
            Ok(a) => a,
            Err(e) if lenient && !self.session.refused_user_code(&e) => {
                return Ok(failed(
                    mode,
                    &parsed,
                    None,
                    &e,
                    Some(self.session.state.profile),
                ));
            }
            Err(e) => return Err(e),
        };
        // Before any section shows the analyzed plan: it holds the queries of its definer views
        // (P3-T062 §2.4).
        match self
            .session
            .authorize_shown_definer_reads(&analysis.analyzed)
            .await
        {
            Ok(()) => {}
            Err(e) if lenient => {
                return Ok(failed(
                    mode,
                    &parsed,
                    None,
                    &e,
                    Some(self.session.state.profile),
                ));
            }
            Err(e) => return Err(e),
        }
        // A cached relation shows as Spark's `InMemoryTableScan` (PY-036): the plan that would
        // run, its cached subplans replaced by scans of their snapshots, filled or not.
        self.session.register_pending_caches().await;
        let (substituted, lease) = match self.cache_shown(&analysis) {
            Ok(s) => s,
            Err(e) if lenient => {
                return Ok(failed(
                    mode,
                    &parsed,
                    Some(&analysis),
                    &e,
                    Some(self.session.state.profile),
                ));
            }
            Err(e) => return Err(e),
        };
        let shown = substituted.as_ref().unwrap_or(&analysis.analyzed);
        let (optimized, physical, scanned) =
            match self.session.physical_inspected(shown, &analysis.env).await {
                Ok((optimized, physical)) => {
                    let scanned: Vec<String> =
                        krishiv_exec::profile::profile_scans(&physical, &|_| None)
                            .into_iter()
                            .map(|s| s.table)
                            .collect();
                    let mut tree = physical.explain_all();
                    if substituted.is_some() {
                        let relations = self.cache_relations(&analysis, &lease.scans, mode).await;
                        in_memory_scans(&mut tree, &relations);
                    }
                    (optimized, tree, scanned)
                }
                // Spark's extended and cost texts hold the refusal of a stream in the sections of the
                // plans it stops; its other modes raise it.
                Err(e)
                    if lenient
                        || (matches!(mode, ExplainMode::Extended | ExplainMode::Cost)
                            && shown.plan.root().is_streaming()) =>
                {
                    return Ok(failed(
                        mode,
                        &parsed,
                        Some(&analysis),
                        &e,
                        Some(self.session.state.profile),
                    ));
                }
                Err(e) => return Err(e),
            };
        let planned = Planned {
            analysis,
            optimized,
            physical,
        };
        let stats = ProviderStatistics(
            Arc::clone(&planned.analysis.env.catalog) as Arc<dyn TableProviderResolver>
        );
        // A cached relation is a plain scan in the plan that runs; what its own plan reads decides.
        let guarded_scans: HashSet<&str> = lease
            .scans
            .iter()
            .filter(|s| s.node.reads_through_barrier())
            .map(|s| s.name.as_str())
            .collect();
        let mut text = krishiv_exec::profile::dense_ids(&render(
            mode,
            &parsed,
            &planned,
            (&stats, &guarded_scans),
        ));
        if substituted.is_some() {
            text = in_memory_nodes(&text);
        }
        // Which estimates came from distinct-value samples and which stayed
        // the defaults (only when a table was sampled, so a query that
        // samples nothing prints Spark's text).
        // A table read through a policy shows neither them nor the advice of other queries (E14).
        let guarded = planned
            .analysis
            .analyzed
            .plan
            .root()
            .reads_through_barrier();
        let samples = if guarded {
            Vec::new()
        } else {
            planned.analysis.env.catalog.sample_notes(false)
        };
        if mode == ExplainMode::Cost && !samples.is_empty() {
            let _ = write!(
                text,
                "\n== Distinct-Value Samples ==\n{}\n",
                samples.join("\n")
            );
        }
        // Only when the cache is on for the query, so the plan text stays Spark's by default.
        if let Some(note) = self.session.result_cache_note(&planned.analysis).await {
            let _ = write!(text, "\n== Result Cache ==\n{note}\n");
        }
        // Only with a history that has advice for a table the query reads (P3-T025); read here, after
        // planning, so no query's planning pays for it.
        if !guarded && let Some(section) = self.session.partition_advice_section(&scanned).await {
            let _ = write!(text, "\n{section}");
        }
        Ok(text)
    }
}

impl DataFrame {
    /// The text of `mode` for a caller that may hold only `Browse` on what the plan reads (Connect
    /// `AnalyzePlan.explain`, SQL `EXPLAIN`; ADR 0046 §3b, design P3 PR-14d D1). A principal whose
    /// ordinary (`Select`) analysis passes gets [`Self::explain_text`], unchanged. Otherwise the
    /// plan is shown with the data withheld ([`Self::explain_withheld`]). The trial analysis logs
    /// no audit record: its denial is an answer, not a refusal. On the read-only copy
    /// ([`Session::clone_read_only`](crate::Session::clone_read_only)) it is a refusal, and leaves the
    /// record the query itself would leave: that session runs what a program or a model wrote, and
    /// the audit log must show what it probed (ADR 0071 point 3). `cost` keeps `Select`: its numbers
    /// are the data.
    pub(crate) async fn explain_for_metadata_text(
        &self,
        mode: ExplainMode,
        lenient: bool,
    ) -> Result<String, KrishivError> {
        if mode == ExplainMode::Cost {
            return self.explain_text(mode, lenient).await;
        }
        match self.trial_analysis_for_record().await {
            // An access refusal (a denial, a policy error, a row filter or mask on `Select`):
            // the withheld plan. Any other failure is the ordinary explain's to show.
            Err(refusal)
                if matches!(
                    refusal.0.error_class(),
                    ErrorClass::KrishivInsufficientPermissions
                        | ErrorClass::KrishivUnsupportedFeature
                ) =>
            {
                let (e, whole) = *refusal;
                self.explain_withheld(mode, lenient, whole.unwrap_or(e))
                    .await
            }
            _ => self.explain_text(mode, lenient).await,
        }
    }

    /// The plan of a metadata analysis (catalog tables need `Browse`), planned with no table
    /// statistics, no planning hints and no distinct-value samples, and without the result-cache
    /// note; a note line says so. A plan that reads a permanent view still needs `Select` on it:
    /// the plan shows the inlined body, and a view's text is data (ADR 0046, update 2026-11-12).
    /// A file listing or footer failure is shown without its
    /// paths, which can carry partition values. `refusal` is why the data is withheld,
    /// unredacted and so never shown: the audit log of the read-only copy gets it once the checks
    /// here, which log their own denials, have passed.
    async fn explain_withheld(
        &self,
        mode: ExplainMode,
        lenient: bool,
        refusal: KrishivError,
    ) -> Result<String, KrishivError> {
        let parsed = self.plan.to_string();
        // A check below that fails for another reason than a refusal (a column that does not
        // exist) logs nothing, so the refusal's record is written here.
        let record = |e: &KrishivError| {
            if self.session.state.hides_history
                && !matches!(
                    e.error_class(),
                    ErrorClass::KrishivInsufficientPermissions
                        | ErrorClass::KrishivUnsupportedFeature
                        | ErrorClass::KrishivMcpStatementNotAllowed
                )
            {
                crate::access::log_denial(&self.session.state, StatementClass::Read, &refusal);
            }
        };
        let analysis = match self.metadata_analysis().await {
            Ok(a) => a,
            Err(e) => {
                record(&e);
                return if lenient && !self.session.refused_user_code(&e) {
                    Ok(failed(mode, &parsed, None, &e, None))
                } else {
                    Err(e)
                };
            }
        };
        if let Err(e) = self.session.authorize_bodies(&analysis).await {
            record(&e);
            return if lenient {
                Ok(failed(mode, &parsed, None, &e, None))
            } else {
                Err(e)
            };
        }
        // Its definer views' queries too (P3-T062 §2.4), before any section shows the plan.
        if let Err(e) = self
            .session
            .authorize_shown_definer_reads(&analysis.analyzed)
            .await
        {
            record(&e);
            return if lenient {
                Ok(failed(mode, &parsed, None, &e, None))
            } else {
                Err(e)
            };
        }
        // And the client's functions it calls, before planning prepares them.
        if let Err(e) = self.session.authorize_planned_functions(&analysis).await {
            record(&e);
            return if lenient {
                Ok(failed(mode, &parsed, None, &e, None))
            } else {
                Err(e)
            };
        }
        if self.session.state.hides_history {
            // Logged for its record; the plan below is still the answer.
            crate::access::log_denial(&self.session.state, StatementClass::Read, &refusal);
        }
        let (optimized, physical) = match self
            .session
            .physical_withheld(&analysis.analyzed, &analysis.env)
            .await
        {
            Ok((optimized, physical)) => (optimized, physical.explain_all()),
            Err(e) => {
                let e = withheld_error(&e);
                return if lenient {
                    Ok(failed(mode, &parsed, Some(&analysis), &e, None))
                } else {
                    Err(e)
                };
            }
        };
        let stats = ProviderStatistics(withheld::resolver(
            Arc::clone(&analysis.env.catalog) as Arc<dyn TableProviderResolver>
        ));
        let planned = Planned {
            analysis,
            optimized,
            physical,
        };
        // Nothing was replaced by a cached relation here.
        let mut text = render(mode, &parsed, &planned, (&stats, &HashSet::new()));
        let _ = write!(text, "\n{WITHHELD_NOTE}\n");
        Ok(text)
    }
}

impl Session {
    /// Whether `e` refuses a query of a built-ins-only session. `EXPLAIN` gives it as the error,
    /// as running the query does, not as a line of the plan text.
    fn refused_user_code(&self, e: &KrishivError) -> bool {
        self.state.mode.builtins_only()
            && matches!(e.error_class(), ErrorClass::KrishivMcpStatementNotAllowed)
    }
}

/// The last section of a withheld explain.
pub(crate) const WITHHELD_NOTE: &str =
    "== Note ==\nStatistics withheld: the plan is the one chosen with no table statistics.";

/// A planning failure of a withheld explain, without its text: listing a table's files or reading
/// their footers can fail with a path, and a path can carry partition values (`country=US`). Its
/// class and SQLSTATE stay; every message parameter is redacted.
fn withheld_error(e: &KrishivError) -> KrishivError {
    e.redacted()
}

fn physical_section(physical: &ExplainNode) -> String {
    format!("== Physical Plan ==\n{physical}\n")
}

fn analyzed_section(parsed_analysis: &Analysis) -> String {
    let schema = parsed_analysis
        .analyzed
        .output
        .iter()
        .map(|c| format!("{}: {}", c.name, c.data_type.simple_string()))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "== Analyzed Logical Plan ==\n{schema}\n{}",
        parsed_analysis.analyzed.plan.root()
    )
}

/// The optimized plan with `Statistics(sizeInBytes=.., rowCount=..)` after
/// each node, as Spark's `EXPLAIN COST` prints it: the estimates of one
/// pass over the plan (`PlanStats`), rows scaled by the optimizer's
/// selectivities and sizes by Spark's default column widths.
///
/// `guarded` names the cached relations whose own plan reads through a security barrier.
fn costed(optimized: &Plan, stats: &ProviderStatistics, guarded: &HashSet<&str>) -> String {
    let estimates = PlanStats::compute(optimized.root(), stats);
    // At and above a security barrier the numbers come from the rows its policy hides (E14).
    let note = |p: &LogicalPlan| {
        (!p.reads_through_barrier() && !scans_guarded(p, guarded))
            .then(|| estimates.describe(p))
            .flatten()
    };
    optimized.root().display_with(&note).to_string()
}

/// Whether `plan`, subquery plans included, scans a relation in `guarded`.
fn scans_guarded(plan: &LogicalPlan, guarded: &HashSet<&str>) -> bool {
    if guarded.is_empty() {
        return false;
    }
    let is_guarded = |p: &LogicalPlan| {
        matches!(&p.node, PlanNode::Scan(s)
            if matches!(&s.source, ReadSource::Table { name, .. }
                if name.last().is_some_and(|n| guarded.contains(n.as_str()))))
    };
    let below = |p: &LogicalPlan, out: &mut Vec<Arc<LogicalPlan>>| {
        p.for_each_child(&mut |c| out.push(Arc::clone(c)));
        p.for_each_expr(&mut |e| crate::recursion::subquery_plans(e, out));
    };
    if is_guarded(plan) {
        return true;
    }
    let mut stack = Vec::new();
    below(plan, &mut stack);
    let mut seen = HashSet::new();
    while let Some(p) = stack.pop() {
        if is_guarded(&p) {
            return true;
        }
        if seen.insert(Arc::as_ptr(&p)) {
            below(&p, &mut stack);
        }
    }
    false
}

fn render(
    mode: ExplainMode,
    parsed: &str,
    p: &Planned,
    (stats, guarded): (&ProviderStatistics, &HashSet<&str>),
) -> String {
    match mode {
        ExplainMode::Extended => [
            format!("== Parsed Logical Plan ==\n{parsed}"),
            analyzed_section(&p.analysis),
            format!("== Optimized Logical Plan ==\n{}", p.optimized.root()),
            format!("== Physical Plan ==\n{}", p.physical),
        ]
        .join("\n"),
        ExplainMode::Cost => format!(
            "== Optimized Logical Plan ==\n{}\n{}",
            costed(&p.optimized, stats, guarded),
            physical_section(&p.physical)
        ),
        ExplainMode::Formatted => formatted(&p.physical),
        ExplainMode::Codegen => "Found 0 WholeStageCodegen subtrees.\n".to_owned(),
        _ => physical_section(&p.physical),
    }
}

/// Spark's `FORMATTED`: the outline with operator ids (children first),
/// then `(id) Name` with the node's arguments.
fn formatted(root: &ExplainNode) -> String {
    let mut ids = Vec::new();
    number(root, &mut ids);
    let mut out = String::from("== Physical Plan ==\n");
    outline(root, &mut String::new(), 0, &mut out);
    out.push_str("\n\n");
    for (id, node) in ids.iter().enumerate() {
        let _ = write!(out, "({}) {}", id + 1, node.name);
        if !node.detail.is_empty() {
            let _ = write!(out, "\nArguments: {}", node.detail);
        }
        out.push_str("\n\n");
    }
    out
}

/// The nodes in id order: children before their parent.
fn number<'a>(node: &'a ExplainNode, ids: &mut Vec<&'a ExplainNode>) {
    for child in &node.children {
        number(child, ids);
    }
    ids.push(node);
}

/// Writes the tree of `node` as `Name (id)`; `before` nodes precede its
/// subtree in id order.
fn outline(node: &ExplainNode, prefix: &mut String, before: usize, out: &mut String) {
    let _ = writeln!(out, "{} ({})", node.name, before + subtree_size(node));
    let last = node.children.len().saturating_sub(1);
    let mut start = before;
    for (i, child) in node.children.iter().enumerate() {
        let (head, tail) = if i == last {
            ("+- ", "   ")
        } else {
            (":- ", ":  ")
        };
        out.push_str(prefix);
        out.push_str(head);
        let len = prefix.len();
        prefix.push_str(tail);
        outline(child, prefix, start, out);
        prefix.truncate(len);
        start += subtree_size(child);
    }
}

fn subtree_size(node: &ExplainNode) -> usize {
    1 + node.children.iter().map(subtree_size).sum::<usize>()
}

/// What Spark prints for a query that failed: `analysis` is `Some` when
/// the failure came after analysis. `reason` is the profile to tell the
/// failure as; `None` for a withheld explain, whose simple and formatted
/// texts do not say why.
fn failed(
    mode: ExplainMode,
    parsed: &str,
    analysis: Option<&Arc<Analysis>>,
    error: &KrishivError,
    reason: Option<SparkProfile>,
) -> String {
    // A metric-view read or `measure(..)` left in the plan: Spark's planner fails before any
    // section prints, and `ExplainCommand` gives the failure's lines whatever the mode.
    if krishiv_plan::analyzer::is_unplannable(error) {
        return format!("{PLANNING_ERROR}\n{error}");
    }
    match mode {
        ExplainMode::Extended => {
            let mut out = format!("== Parsed Logical Plan ==\n{parsed}\n");
            match analysis {
                None => {
                    let _ = writeln!(out, "== Analyzed Logical Plan ==\n{error}");
                }
                Some(a) => {
                    let _ = write!(
                        out,
                        "{}\n== Optimized Logical Plan ==\n{error}\n\n== Physical Plan ==\n{error}\n",
                        analyzed_section(a)
                    );
                }
            }
            out
        }
        ExplainMode::Cost => format!(
            "{error}\n\n== Optimized Logical Plan ==\n{error}\n\n== Physical Plan ==\n{error}\n\n"
        ),
        ExplainMode::Codegen => format!("{error}\n"),
        // An access refusal (its parameters already redacted where they are a definer's) is told
        // as the other forms tell it, never as an empty line (review r7 n6).
        // So is what a read-only session refuses, such as the query history on its copy.
        _ if matches!(
            error.error_class(),
            ErrorClass::KrishivInsufficientPermissions | ErrorClass::KrishivMcpStatementNotAllowed
        ) =>
        {
            format!("{PLANNING_ERROR}\n{error}")
        }
        // Spark 3.5 prints the exception under the plan's header; 4.0 on, under its own line.
        _ => match reason {
            Some(SparkProfile::V3_5) => {
                format!("== Physical Plan ==\norg.apache.spark.sql.AnalysisException: {error}\n")
            }
            Some(_) => format!("{PLANNING_ERROR}\n{error}"),
            None => PLANNING_ERROR.to_owned(),
        },
    }
}

/// The relations under `p`: its inputs and the plans of the subquery expressions it holds (scalar, `EXISTS`, `IN`),
/// which `for_each_child` does not visit.
fn plan_children(p: &Arc<LogicalPlan>) -> Vec<Arc<LogicalPlan>> {
    let mut out = Vec::new();
    p.for_each_child(&mut |c| out.push(Arc::clone(c)));
    let mut exprs = Vec::new();
    p.for_each_expr(&mut |e| exprs.push(Arc::clone(e)));
    let mut seen = std::collections::HashSet::new();
    while let Some(e) = exprs.pop() {
        if !seen.insert(Arc::as_ptr(&e)) {
            continue;
        }
        if let krishiv_plan::ExprNode::Subquery { plan, .. } = &e.node {
            out.push(Arc::clone(plan));
        }
        e.for_each_child(&mut |c| exprs.push(Arc::clone(c)));
    }
    out
}

/// `v` as a whole number of at least 0 (saturating).
fn f64_to_u64(v: f64) -> u64 {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "clamped to the u64 range first"
    )]
    let n = v.max(0.0).min(u64::MAX as f64) as u64;
    n
}

impl DataFrame {
    /// The `InMemoryRelation` of each cached subplan in `scans`, the caches it reads nested in
    /// it. A cached plan that no longer plans shows as the relation alone.
    fn cache_relations<'a>(
        &'a self,
        analysis: &'a Analysis,
        scans: &'a [CacheScan],
        mode: ExplainMode,
    ) -> BoxFuture<'a, Vec<CacheRelation>> {
        Box::pin(async move {
            let mut out = Vec::with_capacity(scans.len());
            for cached in scans {
                let tree = self.cached_tree(analysis, cached, mode).await;
                let columns: Vec<String> = cached
                    .output
                    .iter()
                    .map(|c| format!("{}#{}", c.name, c.id.0))
                    .collect();
                // Spark prints the cached plan's whole output before the level, whatever the
                // query reads: `InMemoryRelation [a#0, b#1], StorageLevel(..)`.
                let mut detail = format!("[{}], {}", columns.join(", "), cached.level.spark_text());
                // Only `FORMATTED`'s arguments list the order the cached rows are in.
                let keys = ordering::output_ordering(&cached.node);
                if mode == ExplainMode::Formatted && !keys.is_empty() {
                    let keys: Vec<String> = keys.iter().map(ToString::to_string).collect();
                    let _ = write!(detail, ", [{}]", keys.join(", "));
                }
                out.push(CacheRelation {
                    hidden: cached.name.clone(),
                    columns,
                    table: cached
                        .label
                        .as_deref()
                        .unwrap_or("InMemoryTableScan")
                        .to_owned(),
                    scan: match &cached.label {
                        Some(label) => format!("Scan In-memory table {label}"),
                        None => "InMemoryTableScan".to_owned(),
                    },
                    relation: ExplainNode::new(
                        "InMemoryRelation",
                        detail,
                        tree.into_iter().collect(),
                    ),
                });
            }
            out
        })
    }

    /// The physical plan of one cached subplan, reading the caches below it.
    async fn cached_tree(
        &self,
        analysis: &Analysis,
        cached: &CacheScan,
        mode: ExplainMode,
    ) -> Option<ExplainNode> {
        let plan = Plan::try_new(Arc::clone(&cached.node)).ok()?;
        let own = (*analysis.analyzed).clone().with_plan(plan);
        let (substituted, lease) = self.cache_substituted_below(analysis, &own).ok()?;
        let shown = substituted.as_ref().unwrap_or(&own);
        let (_, physical) = self
            .session
            .physical_inspected(shown, &analysis.env)
            .await
            .ok()?;
        let mut tree = physical.explain_all();
        if substituted.is_some() {
            let relations = self.cache_relations(analysis, &lease.scans, mode).await;
            in_memory_scans(&mut tree, &relations);
        }
        Some(tree)
    }
}

/// What `EXPLAIN` shows for one cache scan: its node name and the `InMemoryRelation` under it.
struct CacheRelation {
    hidden: String,
    scan: String,
    /// How another node's detail names the cache.
    table: String,
    /// The cached plan's output, as `name#id`.
    columns: Vec<String>,
    relation: ExplainNode,
}

/// Names the physical scans of hidden cache snapshots as Spark does (`Scan In-memory table
/// <name>`, or `InMemoryTableScan` for a cache without a name), with what they read as their
/// detail and the cached plan under `InMemoryRelation`. Another node that names a snapshot (a
/// join, in the runtime filter it sends into a cached side) keeps its name and shows the cache's.
fn in_memory_scans(node: &mut ExplainNode, relations: &[CacheRelation]) {
    node.children
        .iter_mut()
        .for_each(|child| in_memory_scans(child, relations));
    // A scan's detail starts with the table it reads.
    if let Some((0, end)) = hidden_name(&node.detail) {
        let name = node.detail[..end].to_owned();
        node.detail = node.detail[end..].trim_start().to_owned();
        let mut named = relations
            .iter()
            .filter(|r| r.hidden.eq_ignore_ascii_case(&name));
        // One snapshot read twice has an entry per read: take the one whose columns the scan reads.
        let first = named.clone().next();
        let found = named
            .find(|r| r.columns.iter().any(|c| lists(&node.detail, c)))
            .or(first);
        match found {
            Some(found) => {
                node.name.clone_from(&found.scan);
                node.children.push(found.relation.clone());
            }
            None => "InMemoryTableScan".clone_into(&mut node.name),
        }
        return;
    }
    name_caches(&mut node.detail, |hidden| {
        relations
            .iter()
            .find(|r| r.hidden.eq_ignore_ascii_case(hidden))
            .map_or("InMemoryTableScan", |r| r.table.as_str())
    });
}

/// Replaces each hidden cache name in `detail` by what `table_of` calls that cache. An inserted
/// name is not read again: it may itself hold such a text.
fn name_caches<'a>(detail: &mut String, table_of: impl Fn(&str) -> &'a str) {
    let mut from = 0;
    while let Some((at, end)) = hidden_name(&detail[from..]) {
        let (at, end) = (from + at, from + end);
        let table = table_of(&detail[at..end]);
        detail.replace_range(at..end, table);
        from = at + table.len();
    }
}

/// Where the first hidden cache name of `detail` starts and ends. A plan writes one at the start,
/// after a space or a comma, or in brackets: no user name starts with the reserved prefix, but
/// one may hold it (`v__krishiv_cache_1`, `v-__krishiv_cache_1`).
fn hidden_name(detail: &str) -> Option<(usize, usize)> {
    let lower = detail.to_ascii_lowercase();
    let (at, _) = lower
        .match_indices(crate::cache::CACHE_PREFIX)
        .find(|(at, _)| {
            let before = lower[..*at].chars().next_back();
            before.is_none_or(|c| matches!(c, ' ' | '[' | '(' | ','))
        })?;
    let end = detail[at..]
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .map_or(detail.len(), |n| at + n);
    Some((at, end))
}

/// Whether `detail` lists the whole column `name#id`: `b#4` is neither `b#41` nor `ab#4`.
fn lists(detail: &str, column: &str) -> bool {
    detail.match_indices(column).any(|(at, _)| {
        let before = detail[..at].chars().next_back();
        let after = detail[at + column.len()..].chars().next();
        before.is_none_or(|c| matches!(c, '[' | ' ')) && after.is_none_or(|c| !c.is_ascii_digit())
    })
}

/// Renames the scans of hidden cache snapshots (`__krishiv_cache_<n>`) in a rendered plan to
/// Spark's node names: `InMemoryRelation` in a logical plan section, `InMemoryTableScan` elsewhere.
fn in_memory_nodes(text: &str) -> String {
    let mut logical = false;
    text.lines()
        .map(|line| {
            if line.starts_with("== ") {
                logical = line.ends_with("Logical Plan ==");
            }
            let node = if logical {
                "InMemoryRelation"
            } else {
                "InMemoryTableScan"
            };
            match hidden_name(line) {
                Some((at, end)) => {
                    let head = &line[..at];
                    // `... Scan <provider> __krishiv_cache_1` -> `... <node>`.
                    let cut = head.rfind("Scan").unwrap_or(head.len());
                    format!("{}{node}{}", &line[..cut], &line[end..])
                }
                None => line.to_owned(),
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
        + if text.ends_with('\n') { "\n" } else { "" }
}

#[cfg(test)]
mod tests {
    use super::{in_memory_nodes, name_caches};

    #[test]
    fn a_cache_label_holding_a_hidden_name_is_read_once() {
        let mut detail = "filter __krishiv_cache_1.a, __krishiv_cache_2.b".to_owned();
        name_caches(&mut detail, |hidden| match hidden {
            "__krishiv_cache_1" => "v__krishiv_cache_1",
            _ => "w",
        });
        assert_eq!(detail, "filter v__krishiv_cache_1.a, w.b");
    }

    #[test]
    fn a_name_holding_the_cache_prefix_is_kept_in_every_section() {
        let text = "== Optimized Logical Plan ==\n\
                    SubqueryAlias v__krishiv_cache_1\n\
                    +- SubqueryAlias v-__krishiv_cache_1\n\
                    +- Scan memory __krishiv_cache_2\n\
                    == Physical Plan ==\n\
                    Scan In-memory table v__krishiv_cache_1\n";
        assert_eq!(
            in_memory_nodes(text),
            "== Optimized Logical Plan ==\n\
             SubqueryAlias v__krishiv_cache_1\n\
             +- SubqueryAlias v-__krishiv_cache_1\n\
             +- InMemoryRelation\n\
             == Physical Plan ==\n\
             Scan In-memory table v__krishiv_cache_1\n"
        );
    }
}
