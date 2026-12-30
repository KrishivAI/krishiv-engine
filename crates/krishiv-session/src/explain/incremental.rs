// SPDX-License-Identifier: Apache-2.0
//! `EXPLAIN INCREMENTAL` (P4-T046): a query, or the query of a `CREATE MATERIALIZED VIEW`, analyzed,
//! optimized with the incremental pass subset and handed to M1's classifier and rewrite. Nothing runs.
//! The same classification refuses `INCREMENTAL ALWAYS` at `CREATE`.

use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_optimizer::ivm::{
    IvmOptions, Rewrite, incrementalize, refresh_reasons_with, unique_keys,
};
use krishiv_optimizer::{NoStatistics, Options, optimize_with_udfs_options};
use krishiv_plan::ivm::reason::{
    IncrementalMode, OperatorAnnotation, RefreshReason, RefreshReasons,
};
use krishiv_plan::ivm::{IvmOp, IvmPlan};
use krishiv_plan::{Expr, ExprNode, Plan};
use krishiv_sql::ast::{
    self, CreatePipelineDataset, PipelineDatasetKind, Query, Statement, ViewMaintenance,
};
use krishiv_sql::explain_incremental::{
    IncrementalExplain, JoinKey, Lint, lint_all_columns_key, lint_implicit_cast_join_keys,
};

use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};

impl Session {
    /// The text of `EXPLAIN INCREMENTAL <statement>`.
    ///
    /// The plan text shows expressions, so the analysis is the ordinary one (`Select` on what the
    /// query reads, and the check on definer views' bodies); there is no `Browse`-only form.
    pub(super) async fn explain_incremental(
        &self,
        statement: &Statement,
        env: QueryEnv,
        redacted: &krishiv_common::redact::RedactedSql,
    ) -> Result<String, KrishivError> {
        let (query, maintenance) = match statement {
            Statement::Query(q) => (&**q, None),
            Statement::CreatePipelineDataset(c) => match view_query(c) {
                Some(q) => (q, c.maintenance.as_ref()),
                None => return Err(not_a_view()),
            },
            _ => return Err(not_a_view()),
        };
        let case_sensitive = env.parser.case_sensitive;
        let (plan, columns) = self.incremental_input(query, env, redacted).await?;
        let options = ivm_options(&plan, &columns, maintenance, case_sensitive);
        let mut reasons = refresh_reasons_with(&plan, &options).as_slice().to_vec();
        if mode_of(maintenance) == IncrementalMode::Never {
            reasons.push(RefreshReason::IncrementalNever);
        }
        let mut explain = IncrementalExplain::default();
        let mut lints: Vec<Lint> = Vec::new();
        let rewrite = incrementalize(&plan, &options)?;
        if let Rewrite::Full(reason) = &rewrite
            && !reasons.contains(reason)
        {
            reasons.push(reason.clone());
        }
        match rewrite {
            // A NEVER view recomputes on every refresh and keeps no state (ADR 0018).
            Rewrite::Incremental(incremental) if mode_of(maintenance) != IncrementalMode::Never => {
                let delta = incremental.delta();
                explain.plan = delta.to_string().lines().map(str::to_owned).collect();
                explain.state = state_lines(delta, &incremental.retention().to_string())?;
                explain.annotations = incremental
                    .annotations()
                    .iter()
                    .map(|a| {
                        let OperatorAnnotation::RecomputeTouchedGroups(cause) = a.annotation;
                        format!(
                            "{}: recomputes only the groups a change touches, because {}",
                            a.annotation,
                            cause.plain_text()
                        )
                    })
                    .collect();
                if let Some(key) = incremental.output_key() {
                    let key: Vec<String> = key
                        .iter()
                        .filter_map(|&i| columns.get(i).cloned())
                        .collect();
                    let pk: Vec<String> = maintenance
                        .map(|m| m.primary_key.iter().map(|p| p.value.clone()).collect())
                        .unwrap_or_default();
                    lints.extend(lint_all_columns_key(&columns, &key, &pk));
                }
                lints.extend(lint_implicit_cast_join_keys(&cast_join_keys(delta)));
                explain.lints = Some(lints);
            }
            Rewrite::Incremental(_) | Rewrite::Full(_) => {
                let none = vec!["(none: every refresh recomputes the whole result)".to_owned()];
                explain.plan.clone_from(&none);
                explain.state.clone_from(&none);
                explain.annotations = vec!["(none)".to_owned()];
            }
        }
        if explain.annotations.is_empty() {
            explain.annotations = vec!["(none)".to_owned()];
        }
        if explain.state.is_empty() {
            explain.state = vec!["(none)".to_owned()];
        }
        let reasons = RefreshReasons::new(reasons);
        explain.reasons = if reasons.is_empty() {
            vec!["(none)".to_owned()]
        } else {
            reasons
                .as_slice()
                .iter()
                .map(|r| format!("{r}: {}", r.plain_text()))
                .collect()
        };
        Ok(explain.render())
    }

    /// Refuses `c` when it is a materialized view declared `INCREMENTAL ALWAYS` over a query that
    /// cannot refresh incrementally.
    pub(crate) async fn check_incremental_always(
        &self,
        c: &CreatePipelineDataset,
        env: &QueryEnv,
        redacted: &krishiv_common::redact::RedactedSql,
    ) -> Result<(), KrishivError> {
        let mode = mode_of(c.maintenance.as_ref());
        let Some(query) = view_query(c).filter(|_| mode == IncrementalMode::Always) else {
            return Ok(());
        };
        let (plan, columns) = self.incremental_input(query, env.clone(), redacted).await?;
        let options = ivm_options(
            &plan,
            &columns,
            c.maintenance.as_ref(),
            env.parser.case_sensitive,
        );
        let name = match &c.table.name {
            ast::DdlName::Parts(n) => n
                .parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join("."),
            _ => String::from("IDENTIFIER(...)"),
        };
        // The rewrite can refuse a plan the classification accepts; EXPLAIN shows both.
        let mut reasons = refresh_reasons_with(&plan, &options).as_slice().to_vec();
        if let Rewrite::Full(reason) = incrementalize(&plan, &options)?
            && !reasons.contains(&reason)
        {
            reasons.push(reason);
        }
        match RefreshReasons::new(reasons).mode_error(&name, mode) {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// `query` analyzed and optimized as the incrementalization pass takes it, with its output
    /// column names.
    async fn incremental_input(
        &self,
        query: &Query,
        env: QueryEnv,
        redacted: &krishiv_common::redact::RedactedSql,
    ) -> Result<(Plan, Vec<String>), KrishivError> {
        let lowered = krishiv_sql::lower_identified(
            query,
            krishiv_plan::SourceId(0),
            env.parser.case_sensitive,
            &env.identifier_spans,
        )
        .map_err(|e| e.error)?;
        let df = DataFrame::new(self.clone(), Arc::clone(lowered.root()));
        let analysis = df.analyzed_in_with_text(env, Some(redacted)).await?;
        self.authorize_shown_definer_reads(&analysis.analyzed)
            .await?;
        // No statistics: the answer must not change with the data.
        let plan = optimize_with_udfs_options(
            &analysis.analyzed.plan,
            &NoStatistics,
            &self.state.udfs,
            &analysis.env.config,
            &Options::for_incremental(),
        )?;
        let columns = analysis
            .analyzed
            .output
            .iter()
            .map(|c| c.name.clone())
            .collect();
        Ok((plan, columns))
    }
}

/// What the view's declaration tells the incrementalization pass: its `PRIMARY KEY`, as positions in `columns`, when
/// every name is one output column and the key holds one the plan proves unique. Any other key is left out: the
/// answer is then the one for a view without a key, and refusing the key is the job of the check at `CREATE`.
fn ivm_options(
    plan: &Plan,
    columns: &[String],
    maintenance: Option<&ViewMaintenance>,
    case_sensitive: bool,
) -> IvmOptions {
    let names = maintenance.map_or(&[][..], |m| &m.primary_key[..]);
    let position = |name: &str| {
        let mut at = columns.iter().enumerate().filter(|(_, c)| {
            if case_sensitive {
                c.as_str() == name
            } else {
                c.to_lowercase() == name.to_lowercase()
            }
        });
        match (at.next(), at.next()) {
            (Some((i, _)), None) => Some(i),
            _ => None,
        }
    };
    let pk: Option<Vec<usize>> = names.iter().map(|n| position(&n.value)).collect();
    match pk {
        Some(pk)
            if !pk.is_empty()
                && unique_keys(plan.root())
                    .iter()
                    .any(|k| k.iter().all(|c| pk.contains(c))) =>
        {
            IvmOptions::default().with_primary_key(pk)
        }
        _ => IvmOptions::default(),
    }
}

fn view_query(c: &CreatePipelineDataset) -> Option<&Query> {
    (c.kind == PipelineDatasetKind::MaterializedView)
        .then_some(c.table.as_query.as_deref())
        .flatten()
}

fn mode_of(maintenance: Option<&ViewMaintenance>) -> IncrementalMode {
    match maintenance.and_then(|m| m.incremental) {
        Some(ast::IncrementalMode::Always) => IncrementalMode::Always,
        Some(ast::IncrementalMode::Never) => IncrementalMode::Never,
        _ => IncrementalMode::Auto,
    }
}

fn not_a_view() -> KrishivError {
    KrishivUnsupportedFeature {
        feature: "EXPLAIN INCREMENTAL of a statement other than a query or a \
                  CREATE MATERIALIZED VIEW ... AS query"
            .to_owned(),
    }
    .into()
}

/// One line per stateful operator of `delta`, by operator id.
fn state_lines(delta: &IvmPlan, retention: &str) -> Result<Vec<String>, KrishivError> {
    Ok(delta
        .operator_ids()?
        .into_iter()
        .filter(|(_, node)| node.op().is_stateful())
        .map(|(id, node)| format!("#{id} {}: {retention}", node.op().name()))
        .collect())
}

/// The equi-join keys of `delta` that the analyzer cast on one side.
fn cast_join_keys(delta: &IvmPlan) -> Vec<JoinKey> {
    let side = |e: &Expr| {
        let inner = match &e.node {
            ExprNode::Cast { expr, .. } => &**expr,
            _ => e,
        };
        let name = inner.resolved_type().map(|t| t.simple_string());
        (inner.to_string(), name.unwrap_or_default())
    };
    let mut out = Vec::new();
    delta.walk(&mut |node: &IvmPlan| {
        if !matches!(node.op(), IvmOp::DeltaJoin) {
            return;
        }
        let keys: Vec<_> = node
            .inputs()
            .iter()
            .filter_map(|i| match i.op() {
                IvmOp::Arrange { keys } => Some(keys),
                _ => None,
            })
            .collect();
        let Some((first, rest)) = keys.split_first() else {
            return;
        };
        for other in rest {
            for (l, r) in first.iter().zip(other.iter()) {
                let ((left, left_type), (right, right_type)) = (side(l), side(r));
                out.push(JoinKey {
                    left,
                    left_type,
                    right,
                    right_type,
                });
            }
        }
    });
    out
}
