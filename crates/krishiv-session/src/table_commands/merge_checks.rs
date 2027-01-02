// SPDX-License-Identifier: Apache-2.0
//! The analysis of a `MERGE INTO` before anything runs (`merge.rs`), following Spark 4.2's
//! parser checks and delta-spark 4.4.1's `ResolveDeltaMergeInto` and `PreprocessTableMerge`
//! (`tests/fixtures/delta-4.4.1/merge/MERGE.json` records each class):
//!
//! - Only the last clause of a kind may omit its condition: Spark's
//!   `NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION`, `NON_LAST_NOT_MATCHED_BY_TARGET_CLAUSE_OMIT_CONDITION`
//!   and `NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION` (42613).
//! - The `ON` condition and `MATCHED` clauses resolve over the target and the source, `NOT
//!   MATCHED` clauses over the source only, `NOT MATCHED BY SOURCE` clauses over the target only
//!   (`ResolveDeltaMergeInto.scala:417-440`); an assignment key over the target. A name that does
//!   not resolve is the analyzer's error, which the table may raise as its own
//!   ([`RowLevelProblem::Unresolved`]: a Delta table raises delta-spark 4.4.1's `INTERNAL_ERROR`
//!   "Cannot find main error class 'DELTA_MERGE_UNRESOLVED_EXPRESSION'").
//! - `UPDATE SET *` and `INSERT *` assign every target column the source column of its name
//!   (`ResolveDeltaMergeInto.scala:285-305`); an extra source column is ignored.
//! - Conditions are deterministic (`DELTA_NON_DETERMINISTIC_FUNCTION_NOT_SUPPORTED`) and hold no
//!   subquery (`DELTA_UNSUPPORTED_SUBQUERY`; `PreprocessTableMerge.scala:66-85`).
//! - An `UPDATE` sets a column once (Spark's `DUPLICATE_ASSIGNMENTS`; a Delta table raises
//!   `DELTA_CONFLICT_SET_COLUMN`), an `INSERT` names it once (refused; a Delta table raises
//!   `DELTA_DUPLICATE_COLUMNS_ON_INSERT`, `PreprocessTableMerge.scala:136-162`); a column an
//!   `INSERT` omits is `NULL`.
//! - Each new value's type may be stored in its column (Spark's ANSI store assignment, as an
//!   `UPDATE` checks it).
//!
//! - Under schema evolution (`spark.databricks.delta.schema.autoMerge.enabled`, `MERGE WITH SCHEMA
//!   EVOLUTION`) `*` takes the target columns the source has and adds the source's others to a
//!   Delta table (another table: refused, `merge.rs`); a column named in a `SET` or an `INSERT`
//!   list is never added.
//!
//! The table raises its own classes for these ([`RowLevelTable::error`]); without one the
//! planner raises Spark's (the analyzer's) or refuses. The conditions' text in the messages is as written, where delta-spark
//! prints the resolved expression.

use std::sync::Arc;

use krishiv_common::error::{
    DuplicateAssignments, IncompatibleDataForTableCannotSafelyCast, KrishivError,
    KrishivUnsupportedFeature, NonLastMatchedClauseOmitCondition,
    NonLastNotMatchedBySourceClauseOmitCondition, NonLastNotMatchedByTargetClauseOmitCondition,
};
use krishiv_exec::planner::{RowLevelOperation, RowLevelProblem, RowLevelTable};
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::DataType;

use super::merge::{ClauseAction, ClauseKind, MergeClause, MergeExpr, Resolved};
use super::row_level::{Assignment, ConflictFilter, ident};
use crate::dataframe::{DataFrame, JoinType};
use crate::functions::expr;

/// delta-spark's `usageReference` of `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`.
pub(super) const USAGE_REFERENCE: &str =
    "https://docs.delta.io/latest/delta-update.html#upsert-into-a-table-using-merge";

/// Only the last clause of each kind may omit its condition.
pub(super) fn clause_order(clauses: &[MergeClause]) -> Result<(), KrishivError> {
    for kind in [
        ClauseKind::Matched,
        ClauseKind::NotMatched,
        ClauseKind::NotMatchedBySource,
    ] {
        let of: Vec<&MergeClause> = clauses.iter().filter(|c| c.kind == kind).collect();
        let early = of
            .iter()
            .take(of.len().saturating_sub(1))
            .any(|c| c.condition.is_none());
        if early {
            return Err(match kind {
                ClauseKind::Matched => NonLastMatchedClauseOmitCondition {}.into(),
                ClauseKind::NotMatched => NonLastNotMatchedByTargetClauseOmitCondition {}.into(),
                ClauseKind::NotMatchedBySource => {
                    NonLastNotMatchedBySourceClauseOmitCondition {}.into()
                }
            });
        }
    }
    Ok(())
}

/// What the checks read.
pub(super) struct Checks<'a> {
    pub(super) target: &'a str,
    pub(super) source_alias: &'a str,
    /// The name the target is read under in the find and rewrite queries.
    pub(super) target_alias: &'a str,
    pub(super) columns: &'a [TableColumn],
    /// What a clause can read of the target: `columns`, then the hidden ones (`with_row_id`).
    pub(super) target_columns: &'a [TableColumn],
    /// The columns the statement writes: `columns`, then those schema evolution adds.
    pub(super) evolved: &'a [TableColumn],
    pub(super) source_columns: &'a [String],
    /// The target, which raises its own classes ([`RowLevelTable::error`]).
    pub(super) table: &'a Arc<dyn RowLevelTable>,
    /// Schema evolution is on (`spark.databricks.delta.schema.autoMerge.enabled` or `MERGE WITH
    /// SCHEMA EVOLUTION`).
    pub(super) evolve: bool,
    /// The statement's parser options: every text the statement wrote is read again under them.
    pub(super) parser: &'a krishiv_sql::ParserOptions,
}

/// The new values' types per assigned column, for the store-assignment overflow error.
pub(super) type ValueTypes = Vec<super::row_level::ValueType>;

impl Checks<'_> {
    /// An analysis error of a clause's names as the table raises it.
    fn unresolved(&self, e: KrishivError) -> KrishivError {
        if !e.error_class().name().starts_with("UNRESOLVED_COLUMN") {
            return e;
        }
        self.table
            .error(RowLevelOperation::Merge, &RowLevelProblem::Unresolved(&e))
            .unwrap_or(e)
    }

    /// A name that is no target column.
    fn no_column(&self, name: &str) -> KrishivError {
        self.unresolved(KrishivError::from(
            krishiv_common::error::UnresolvedColumnWithSuggestion {
                object_name: ident(name),
                proposal: self
                    .columns
                    .iter()
                    .map(|c| ident(&c.name))
                    .collect::<Vec<_>>()
                    .join(", "),
            },
        ))
    }

    /// A column an `INSERT` names twice, or an `UPDATE` sets twice, as the table raises it
    /// (else Spark's `DUPLICATE_ASSIGNMENTS`, or a refusal for an `INSERT`).
    fn duplicate(&self, insert: bool, assignments: &[Assignment<MergeExpr>]) -> KrishivError {
        if insert {
            return self
                .table
                .error(
                    RowLevelOperation::Merge,
                    &RowLevelProblem::DuplicateInsertColumn,
                )
                .unwrap_or_else(|| {
                    KrishivUnsupportedFeature {
                        feature: "MERGE INTO with an INSERT naming a column twice".to_owned(),
                    }
                    .into()
                });
        }
        let repeated: Vec<String> = assignments
            .iter()
            .filter(|b| {
                assignments
                    .iter()
                    .filter(|c| c.column.eq_ignore_ascii_case(&b.column))
                    .count()
                    > 1
            })
            .map(|b| b.column.clone())
            .collect();
        let mut names: Vec<String> = Vec::new();
        for c in &repeated {
            if !names.iter().any(|n| n.eq_ignore_ascii_case(c)) {
                names.push(c.to_owned());
            }
        }
        self.table
            .error(
                RowLevelOperation::Merge,
                &RowLevelProblem::DuplicateAssignment { columns: &repeated },
            )
            .unwrap_or_else(|| {
                DuplicateAssignments {
                    name_list: names
                        .iter()
                        .map(|n| ident(n))
                        .collect::<Vec<_>>()
                        .join(", "),
                }
                .into()
            })
    }

    /// The deterministic and subquery checks of a condition (`what`: delta-spark's name of it).
    fn condition(
        &self,
        e: &MergeExpr,
        analysed: &krishiv_plan::Expr,
        what: &str,
    ) -> Result<(), KrishivError> {
        let text = e.text();
        let refuse = |problem: RowLevelProblem<'_>, feature: &str| -> KrishivError {
            self.table
                .error(RowLevelOperation::Merge, &problem)
                .unwrap_or_else(|| {
                    KrishivUnsupportedFeature {
                        feature: feature.to_owned(),
                    }
                    .into()
                })
        };
        if !krishiv_plan::is_deterministic(analysed) {
            return Err(refuse(
                RowLevelProblem::NonDeterministic {
                    what,
                    condition: text,
                },
                "MERGE INTO with a non-deterministic condition",
            ));
        }
        if has_subquery(&e.column(self.parser)?.expr) {
            return Err(refuse(
                RowLevelProblem::Subquery {
                    what,
                    condition: text,
                },
                "MERGE INTO with a subquery in a condition",
            ));
        }
        Ok(())
    }

    /// The analysed expressions of `texts` over `frame`.
    async fn analyse(
        &self,
        frame: &DataFrame,
        texts: &[MergeExpr],
    ) -> Result<(Vec<krishiv_plan::Expr>, Vec<DataType>), KrishivError> {
        if texts.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let analysis = self.analyse_plan(frame, texts).await?;
        let analyzed = &analysis.analyzed;
        let exprs = match &analyzed.plan.root().node {
            krishiv_plan::PlanNode::Project { exprs, .. } => {
                exprs.iter().map(|e| (**e).clone()).collect()
            }
            _ => Vec::new(),
        };
        let types = analyzed
            .output
            .iter()
            .map(|c| c.data_type.clone())
            .collect();
        Ok((exprs, types))
    }

    /// The analysed projection of `texts` over `frame`.
    async fn analyse_plan(
        &self,
        frame: &DataFrame,
        texts: &[MergeExpr],
    ) -> Result<Arc<crate::dataframe::Analysis>, KrishivError> {
        let columns = texts
            .iter()
            .map(|t| t.column(self.parser))
            .collect::<Result<Vec<_>, _>>()?;
        let probe = frame.select(columns);
        probe
            .action_analysis()
            .await
            .map_err(|e| self.unresolved(e))
    }

    /// The `ON` condition over the target and the source: the join the clauses of both read, and
    /// the condition as the table's conflict check takes it (its conjuncts over the target).
    pub(super) async fn on(
        &self,
        target: &DataFrame,
        source: &DataFrame,
        on: &MergeExpr,
    ) -> Result<(DataFrame, ConflictFilter), KrishivError> {
        let both = target.join(source, expr("true")?, JoinType::Inner);
        let analysis = self.analyse_plan(&both, std::slice::from_ref(on)).await?;
        let plan = analysis.analyzed.plan.root();
        if let krishiv_plan::PlanNode::Project { exprs, .. } = &plan.node
            && let Some(e) = exprs.first()
        {
            self.condition(on, e, "search condition")?;
        }
        Ok((
            target.join(source, on.column(self.parser)?, JoinType::Inner),
            ConflictFilter::of(plan, self.columns),
        ))
    }

    /// Each clause resolved: its condition checked, its values per target column.
    pub(super) async fn clauses(
        &self,
        clauses: &[MergeClause],
        target: &DataFrame,
        source: &DataFrame,
        both: &DataFrame,
    ) -> Result<(Vec<Resolved>, ValueTypes), KrishivError> {
        let mut out = Vec::with_capacity(clauses.len());
        let mut value_types: ValueTypes = Vec::new();
        let run_time_casts = self.table.capabilities().run_time_store_casts;
        for clause in clauses {
            let frame = match clause.kind {
                ClauseKind::Matched => both,
                ClauseKind::NotMatched => source,
                ClauseKind::NotMatchedBySource => target,
            };
            let mut values: Vec<Option<MergeExpr>> = vec![None; self.evolved.len()];
            let mut defaults = vec![false; self.evolved.len()];
            // `*`: each target column from the source column of its name. Under schema evolution
            // a target column the source lacks keeps its value (`UPDATE`) or is `NULL`
            // (`INSERT`), and a source column the target lacks is one of `evolved`
            // (`ResolveDeltaMergeInto.scala:285-345`).
            // The columns the table writes itself are not part of it.
            let own = self.table.own_columns();
            let star = || -> Result<Vec<Option<MergeExpr>>, KrishivError> {
                self.evolved
                    .iter()
                    .map(|c| {
                        if own.iter().any(|o| o.eq_ignore_ascii_case(&c.name)) {
                            return Ok(None);
                        }
                        match self
                            .source_columns
                            .iter()
                            .find(|s| s.eq_ignore_ascii_case(&c.name))
                        {
                            Some(name) => Ok(Some(
                                format!("{}.{}", ident(self.source_alias), ident(name)).into(),
                            )),
                            None if self.evolve => Ok(None),
                            None => Err(self.no_column(&c.name)),
                        }
                    })
                    .collect()
            };
            let (delete, insert) = match &clause.action {
                ClauseAction::Delete => (true, false),
                ClauseAction::UpdateStar => {
                    values = star()?;
                    (false, false)
                }
                ClauseAction::InsertStar => {
                    values = star()?;
                    (false, true)
                }
                ClauseAction::Update(assignments) | ClauseAction::Insert(assignments) => {
                    let insert = matches!(clause.action, ClauseAction::Insert(_));
                    for a in assignments {
                        if a.nested() {
                            // `s.id` (a qualifier that is not the target's) names no column of
                            // the target: delta-spark's unresolved name, not a nested field.
                            let first = a.column.split('.').next().unwrap_or_default();
                            if !self
                                .columns
                                .iter()
                                .any(|c| c.name.eq_ignore_ascii_case(first))
                            {
                                return Err(self.no_column(&a.column));
                            }
                            return Err(KrishivUnsupportedFeature {
                                feature: format!("MERGE INTO of the nested field {}", a.column),
                            }
                            .into());
                        }
                        let Some(i) = self
                            .columns
                            .iter()
                            .position(|c| c.name.eq_ignore_ascii_case(&a.column))
                        else {
                            // Schema evolution adds no column for it: only `*` does
                            // (`SCHEMA-EVOLUTION.json`).
                            return Err(self.no_column(&a.column));
                        };
                        if own.iter().any(|o| o.eq_ignore_ascii_case(&a.column)) {
                            return Err(krishiv_common::error::UnsupportedFeatureTableOperation {
                                table_name: self.target.to_owned(),
                                operation: format!(
                                    "MERGE INTO that sets the column {}, which the table writes itself",
                                    a.column
                                ),
                            }
                            .into());
                        }
                        let Some(value) = &a.value else {
                            return Err(KrishivUnsupportedFeature {
                                feature: format!("MERGE INTO with {} = DEFAULT", a.column),
                            }
                            .into());
                        };
                        if values[i].is_some() {
                            return Err(self.duplicate(insert, assignments));
                        }
                        values[i] = Some(value.clone());
                        defaults[i] = a.declared_default;
                    }
                    (false, insert)
                }
            };
            let mut texts: Vec<MergeExpr> = values.iter().flatten().cloned().collect();
            if let Some(c) = &clause.condition {
                texts.push(c.clone());
            }
            let (exprs, types) = self.analyse(frame, &texts).await?;
            // One analysed type per value present; the condition's comes last.
            let mut next = types.iter();
            let resolved_types: Vec<Option<DataType>> = values
                .iter()
                .map(|v| v.as_ref().and_then(|_| next.next()))
                .map(|t| t.filter(|_| self.evolve).cloned())
                .collect();
            if let (Some(c), Some(e)) = (&clause.condition, exprs.last()) {
                let what = match clause.action {
                    ClauseAction::Delete => "DELETE condition",
                    ClauseAction::Update(_) | ClauseAction::UpdateStar => "UPDATE condition",
                    _ => "INSERT condition",
                };
                self.condition(c, e, what)?;
            }
            let assigned = self
                .evolved
                .iter()
                .zip(&values)
                .filter(|(_, v)| v.is_some())
                .map(|(c, _)| c);
            for (column, out_type) in assigned.zip(&types) {
                value_types.push(super::row_level::ValueType {
                    column: column.name.clone(),
                    field: column.name.clone(),
                    from: out_type.clone(),
                    to: column.data_type.clone(),
                });
                if !storable(self.evolve, run_time_casts, out_type, &column.data_type) {
                    return Err(IncompatibleDataForTableCannotSafelyCast {
                        table_name: self.target.to_owned(),
                        col_name: ident(&column.name),
                        src_type: format!("\"{}\"", out_type.catalog_string().to_uppercase()),
                        target_type: format!(
                            "\"{}\"",
                            column.data_type.catalog_string().to_uppercase()
                        ),
                    }
                    .into());
                }
            }
            // A one-sided clause reads its side alone; the find and rewrite queries read the join
            // of both, so its unqualified references are qualified by that side's alias here
            // (else a column both sides have is ambiguous there). `MATCHED` clauses see both.
            let side: Option<(&str, Vec<&str>)> = match clause.kind {
                ClauseKind::Matched => None,
                ClauseKind::NotMatched => Some((
                    self.source_alias,
                    self.source_columns.iter().map(String::as_str).collect(),
                )),
                ClauseKind::NotMatchedBySource => Some((
                    self.target_alias,
                    self.target_columns
                        .iter()
                        .map(|c| c.name.as_str())
                        .collect(),
                )),
            };
            let parse = |value: &MergeExpr| -> Result<krishiv_plan::Expr, KrishivError> {
                let e = Arc::new(value.column(self.parser)?.expr);
                Ok(match &side {
                    Some((alias, names)) => (*qualify(&e, alias, names)).clone(),
                    None => (*e).clone(),
                })
            };
            let cond = clause.condition.as_ref().map(parse).transpose()?;
            let exprs = values
                .iter()
                .map(|v| v.as_ref().map(parse).transpose())
                .collect::<Result<_, _>>()?;
            out.push(Resolved {
                kind: clause.kind,
                condition: clause.condition.as_ref().map(|c| c.text().to_owned()),
                cond,
                delete,
                insert,
                star_update: matches!(clause.action, ClauseAction::UpdateStar),
                exprs,
                types: resolved_types,
                defaults,
            });
        }
        Ok((out, value_types))
    }
}

/// `e` with each column reference whose first name part is one of `names` (and not `alias`
/// before a further part) qualified by `alias`. A lambda variable keeps its name inside the lambda
/// that binds it only: `id = 1 AND exists(arr, id -> id > 0)` qualifies the first `id` and leaves
/// the variable. Subquery plans are not entered (they resolve in their own scope).
fn qualify(e: &Arc<krishiv_plan::Expr>, alias: &str, names: &[&str]) -> Arc<krishiv_plan::Expr> {
    qualify_in(Arc::clone(e), alias, names, &mut Vec::new())
}

/// [`qualify`] with `bound` the lambda variables in scope at `e`.
fn qualify_in(
    e: Arc<krishiv_plan::Expr>,
    alias: &str,
    names: &[&str],
    bound: &mut Vec<String>,
) -> Arc<krishiv_plan::Expr> {
    use krishiv_plan::ExprNode;
    match &e.node {
        ExprNode::Column(c)
            if c.plan_id.is_none()
                && c.name.first().is_some_and(|first| {
                    // `alias.column` is qualified already; a column named as the alias is not.
                    !(c.name.len() > 1 && first.eq_ignore_ascii_case(alias))
                        && names.iter().any(|n| n.eq_ignore_ascii_case(first))
                        && !bound.iter().any(|b| b.eq_ignore_ascii_case(first))
                }) =>
        {
            let mut c = c.clone();
            c.name.insert(0, alias.to_owned());
            let mut out = (*e).clone();
            out.node = ExprNode::Column(c);
            Arc::new(out)
        }
        ExprNode::Lambda { params, .. } => {
            let outer = bound.len();
            bound.extend(params.iter().map(|p| p.name.clone()));
            let out = e
                .map_children(|c| {
                    Ok::<_, std::convert::Infallible>(qualify_in(c, alias, names, bound))
                })
                .unwrap_or_else(|e| match e {});
            bound.truncate(outer);
            out
        }
        _ => e
            .map_children(|c| Ok::<_, std::convert::Infallible>(qualify_in(c, alias, names, bound)))
            .unwrap_or_else(|e| match e {}),
    }
}

/// Whether `e` holds a subquery anywhere.
fn has_subquery(e: &krishiv_plan::Expr) -> bool {
    let mut stack: Vec<&krishiv_plan::Expr> = vec![e];
    while let Some(x) = stack.pop() {
        if matches!(x.node, krishiv_plan::ExprNode::Subquery { .. }) {
            return true;
        }
        x.for_each_child(&mut |c| stack.push(c));
    }
    false
}

/// Whether a value of type `from` may be stored in `to`.
#[cfg(not(feature = "delta"))]
fn storable(_evolve: bool, run_time_casts: bool, from: &DataType, to: &DataType) -> bool {
    super::row_level::assignable(run_time_casts, from, to)
}

/// Whether a value of type `from` may be stored in `to`. Under schema evolution struct fields are
/// paired by name, and a field only the target has is stored as `NULL`.
#[cfg(feature = "delta")]
fn storable(evolve: bool, run_time_casts: bool, from: &DataType, to: &DataType) -> bool {
    if !evolve {
        return super::row_level::assignable(run_time_casts, from, to);
    }
    match (from, to) {
        (DataType::Struct(from), DataType::Struct(to)) => from.fields().iter().all(|f| {
            super::delta_evolution::field(to, f.name())
                .is_some_and(|t| storable(evolve, run_time_casts, f.data_type(), t.data_type()))
        }),
        (DataType::Array(from), DataType::Array(to)) => storable(
            evolve,
            run_time_casts,
            from.element_type(),
            to.element_type(),
        ),
        (DataType::Map(from), DataType::Map(to)) => {
            storable(evolve, run_time_casts, from.key_type(), to.key_type())
                && storable(evolve, run_time_casts, from.value_type(), to.value_type())
        }
        _ => super::row_level::assignable(run_time_casts, from, to),
    }
}
