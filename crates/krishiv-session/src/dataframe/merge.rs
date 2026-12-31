// SPDX-License-Identifier: Apache-2.0
//! `df.mergeInto(table, condition)`: the builder of a `MERGE INTO` whose source is a DataFrame
//! (PySpark's `MergeIntoWriter`). It collects the clauses; `merge` runs them through the code
//! path of the `MERGE INTO` statement, so both have the same checks and the same result.

use super::*;

use krishiv_common::error::NoMergeActionSpecified;
use krishiv_plan::{ColumnRef, ExprNode};

use crate::table_commands::{ClauseKind, MergeFrameAction, MergeFrameClause, MergeFrameParts};

/// The source's name when its DataFrame has none (Spark's name of an unnamed subquery).
const UNNAMED: &str = "__auto_generated_subquery_name";

/// Collects the clauses of a merge of a DataFrame into a table, as PySpark's
/// `MergeIntoWriter`; [`DataFrame::merge_into`] makes it. Clauses are tried in
/// the order they were added.
#[derive(Debug, Clone)]
#[must_use = "a merge runs only when `merge` is called"]
pub struct MergeIntoWriter {
    df: DataFrame,
    table: String,
    on: Column,
    clauses: Vec<Clause>,
    schema_evolution: bool,
}

#[derive(Debug, Clone)]
struct Clause {
    kind: ClauseKind,
    condition: Option<Column>,
    action: Action,
}

/// An action, its target columns not parsed yet.
#[derive(Debug, Clone)]
enum Action {
    Update(Vec<(String, Column)>),
    UpdateStar,
    Delete,
    Insert(Vec<(String, Column)>),
    InsertStar,
}

fn named<K: Into<String>>(
    assignments: impl IntoIterator<Item = (K, Column)>,
) -> Vec<(String, Column)> {
    let pairs = assignments.into_iter();
    pairs.map(|(name, value)| (name.into(), value)).collect()
}

/// The action of the target rows a source row matches; see [`MergeIntoWriter::when_matched`].
#[derive(Debug, Clone)]
#[must_use = "the clause is added by its action"]
pub struct WhenMatched {
    writer: MergeIntoWriter,
    condition: Option<Column>,
}

impl WhenMatched {
    /// Sets every target column to the source column of its name (`UPDATE SET *`).
    pub fn update_all(self) -> MergeIntoWriter {
        self.add(Action::UpdateStar)
    }

    /// Sets the named target columns (`UPDATE SET c = v, ...`).
    pub fn update<K: Into<String>>(
        self,
        assignments: impl IntoIterator<Item = (K, Column)>,
    ) -> MergeIntoWriter {
        self.add(Action::Update(named(assignments)))
    }

    /// Deletes the row.
    pub fn delete(self) -> MergeIntoWriter {
        self.add(Action::Delete)
    }

    fn add(self, action: Action) -> MergeIntoWriter {
        self.writer
            .with(ClauseKind::Matched, self.condition, action)
    }
}

/// The action of the source rows that match no target row; see
/// [`MergeIntoWriter::when_not_matched`].
#[derive(Debug, Clone)]
#[must_use = "the clause is added by its action"]
pub struct WhenNotMatched {
    writer: MergeIntoWriter,
    condition: Option<Column>,
}

impl WhenNotMatched {
    /// Inserts the source row, columns matched by name (`INSERT *`).
    pub fn insert_all(self) -> MergeIntoWriter {
        self.add(Action::InsertStar)
    }

    /// Inserts a row of the named columns (`INSERT (c, ...) VALUES (v, ...)`).
    pub fn insert<K: Into<String>>(
        self,
        assignments: impl IntoIterator<Item = (K, Column)>,
    ) -> MergeIntoWriter {
        self.add(Action::Insert(named(assignments)))
    }

    fn add(self, action: Action) -> MergeIntoWriter {
        self.writer
            .with(ClauseKind::NotMatched, self.condition, action)
    }
}

/// The action of the target rows no source row matches; see
/// [`MergeIntoWriter::when_not_matched_by_source`].
#[derive(Debug, Clone)]
#[must_use = "the clause is added by its action"]
pub struct WhenNotMatchedBySource {
    writer: MergeIntoWriter,
    condition: Option<Column>,
}

impl WhenNotMatchedBySource {
    /// As PySpark's `updateAll` here: there is no source row to take values
    /// from, so [`MergeIntoWriter::merge`] refuses it.
    pub fn update_all(self) -> MergeIntoWriter {
        self.add(Action::UpdateStar)
    }

    /// Sets the named target columns.
    pub fn update<K: Into<String>>(
        self,
        assignments: impl IntoIterator<Item = (K, Column)>,
    ) -> MergeIntoWriter {
        self.add(Action::Update(named(assignments)))
    }

    /// Deletes the row.
    pub fn delete(self) -> MergeIntoWriter {
        self.add(Action::Delete)
    }

    fn add(self, action: Action) -> MergeIntoWriter {
        self.writer
            .with(ClauseKind::NotMatchedBySource, self.condition, action)
    }
}

impl MergeIntoWriter {
    fn with(mut self, kind: ClauseKind, condition: Option<Column>, action: Action) -> Self {
        self.clauses.push(Clause {
            kind,
            condition,
            action,
        });
        self
    }

    /// A clause for the target rows a source row matches, all of them or
    /// those `condition` holds for.
    pub fn when_matched(self, condition: Option<Column>) -> WhenMatched {
        WhenMatched {
            writer: self,
            condition,
        }
    }

    /// A clause for the source rows that match no target row.
    pub fn when_not_matched(self, condition: Option<Column>) -> WhenNotMatched {
        WhenNotMatched {
            writer: self,
            condition,
        }
    }

    /// A clause for the target rows no source row matches.
    pub fn when_not_matched_by_source(self, condition: Option<Column>) -> WhenNotMatchedBySource {
        WhenNotMatchedBySource {
            writer: self,
            condition,
        }
    }

    /// Asks for new source columns to be added to the table. Not supported:
    /// [`Self::merge`] refuses it.
    pub fn with_schema_evolution(mut self) -> Self {
        self.schema_evolution = true;
        self
    }

    /// Runs the merge, as one commit of the target table.
    ///
    /// # Errors
    /// `NO_MERGE_ACTION_SPECIFIED` without a clause; `KRISHIV_UNSUPPORTED_FEATURE`
    /// for schema evolution and `update_all` of rows not matched by the source;
    /// what `MERGE INTO` reports.
    pub async fn merge(self) -> Result<(), KrishivError> {
        if let Some(error) = &self.df.invalid {
            return Err(error.clone());
        }
        if self.clauses.is_empty() {
            return Err(NoMergeActionSpecified {}.into());
        }
        if self.schema_evolution {
            return Err(unsupported("mergeInto with withSchemaEvolution()"));
        }
        let session = self.df.session.clone();
        session
            .on_executor(async move {
                let session = self.df.session.clone();
                let (target, parts) = self.into_parts(&session)?;
                // The frame of the counts the statement returns: PySpark's `merge()` returns none.
                Box::pin(session.exec_merge_frame(&target, parts))
                    .await
                    .map(drop)
            })
            .await
    }

    /// The target as SQL text and the merge's parts, columns of the source frame bound to its name.
    fn into_parts(self, session: &Session) -> Result<(String, MergeFrameParts), KrishivError> {
        let target = session.writer_parts(&self.table)?;
        let mut source = SourceName::of(&self.df.plan);
        // The target is read under its last name part. A source of the same name (a table merged
        // into itself) keeps only its own `df["c"]` references apart from it.
        if let Some(own) = target.last()
            && own.eq_ignore_ascii_case(&source.alias)
        {
            source.ambiguous = Some(std::mem::replace(&mut source.alias, UNNAMED.to_owned()));
        }
        let assignments = |pairs: Vec<(String, Column)>| {
            pairs
                .into_iter()
                .map(|(name, value)| Ok((session.writer_parts(&name)?, source.bind(value)?)))
                .collect::<Result<Vec<_>, KrishivError>>()
        };
        let clauses = self
            .clauses
            .into_iter()
            .map(|clause| {
                let action = match clause.action {
                    Action::UpdateStar if clause.kind == ClauseKind::NotMatchedBySource => {
                        return Err(unsupported("whenNotMatchedBySource().updateAll()"));
                    }
                    Action::Update(pairs) => MergeFrameAction::Update(assignments(pairs)?),
                    Action::UpdateStar => MergeFrameAction::UpdateStar,
                    Action::Delete => MergeFrameAction::Delete,
                    Action::Insert(pairs) => MergeFrameAction::Insert(assignments(pairs)?),
                    Action::InsertStar => MergeFrameAction::InsertStar,
                };
                Ok(MergeFrameClause {
                    kind: clause.kind,
                    condition: clause.condition.map(|c| source.bind(c)).transpose()?,
                    action,
                })
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let on = source.bind(self.on)?;
        let quoted: Vec<String> = target
            .iter()
            .map(|part| format!("`{}`", part.replace('`', "``")))
            .collect();
        let parts = MergeFrameParts {
            source: self.df,
            source_alias: source.alias,
            on,
            clauses,
        };
        Ok((quoted.join("."), parts))
    }
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// The name the merge reads its source under, and the frames whose columns that name stands for.
struct SourceName {
    alias: String,
    /// The source frame and the frames below it, each with the columns of it the source still has
    /// under the same name (`None`: all of them).
    frames: Vec<(PlanId, Option<Vec<String>>)>,
    /// The source's own name when the target has it too: a reference by it is ambiguous.
    ambiguous: Option<String>,
}

impl SourceName {
    /// The alias or table name the frame's columns can be qualified by, followed from its root
    /// through the operators that keep their input's columns. A projection keeps the columns it
    /// passes through, and no name below it qualifies the source. A join has several such names and
    /// none stands for all its columns: it gets the unnamed one, and its columns are reached by
    /// name alone or as `df["c"]`.
    fn of(root: &LogicalPlan) -> Self {
        let mut frames = Vec::new();
        let mut alias = None;
        let mut kept: Option<Vec<String>> = None;
        let mut plan = root;
        loop {
            frames.extend(plan.origin.plan_id.map(|id| (id, kept.clone())));
            plan = match &plan.node {
                PlanNode::Filter { input, .. }
                | PlanNode::Sort { input, .. }
                | PlanNode::Limit { input, .. }
                | PlanNode::Offset { input, .. }
                | PlanNode::Tail { input, .. }
                | PlanNode::Hint { input, .. }
                | PlanNode::Repartition { input, .. }
                | PlanNode::Sample { input, .. }
                | PlanNode::Distinct { input } => input,
                // `*` keeps every column.
                PlanNode::Project { input, exprs } if exprs.iter().any(|e| is_bare_star(e)) => {
                    input
                }
                PlanNode::Project { input, exprs } => {
                    let passed = exprs
                        .iter()
                        .filter_map(|e| passed_through(e, input))
                        .filter(|name| has(kept.as_deref(), name))
                        .map(str::to_owned)
                        .collect();
                    kept = Some(passed);
                    alias.get_or_insert_with(|| UNNAMED.to_owned());
                    input
                }
                PlanNode::SubqueryAlias {
                    input,
                    alias: name,
                    columns,
                } => {
                    alias.get_or_insert_with(|| name.clone());
                    // New column names: the frames below have others.
                    if !columns.is_empty() {
                        break;
                    }
                    input
                }
                PlanNode::Read(ReadSource::Table { name, .. }) => {
                    alias = alias.or_else(|| name.last().cloned());
                    break;
                }
                _ => break,
            };
        }
        let alias = alias.unwrap_or_else(|| UNNAMED.to_owned());
        Self {
            alias,
            frames,
            ambiguous: None,
        }
    }

    /// `column` with the source frame's own references (`df["c"]`) qualified by the source's name:
    /// the merge reads the source more than once, under that name and not as the frame.
    fn bind(&self, mut column: Column) -> Result<Column, KrishivError> {
        let bound = Arc::new(column.expr).transform_up(&mut |e: Arc<Expr>| {
            let ExprNode::Column(reference) = &e.node else {
                return Ok(e);
            };
            match reference.plan_id {
                Some(id)
                    if self.frames.iter().any(|(frame, kept)| {
                        *frame == id
                            && reference
                                .name
                                .first()
                                .is_some_and(|name| has(kept.as_deref(), name))
                    }) =>
                {
                    let mut name = vec![self.alias.clone()];
                    name.extend(reference.name.iter().cloned());
                    Ok(Arc::new(Expr {
                        node: ExprNode::Column(ColumnRef::new(name)),
                        origin: e.origin,
                    }))
                }
                None if self.is_ambiguous(&reference.name) => Err(unsupported(&format!(
                    "mergeInto with the column {}, whose qualifier names both the source and the \
                     target: give the source another name with alias()",
                    reference.name.join(".")
                ))),
                _ => Ok(e),
            }
        })?;
        column.expr = Arc::unwrap_or_clone(bound);
        Ok(column)
    }

    fn is_ambiguous(&self, name: &[String]) -> bool {
        match (&self.ambiguous, name) {
            (Some(own), [first, _, ..]) => first.eq_ignore_ascii_case(own),
            _ => false,
        }
    }
}

/// Whether a projection item is `*` with nothing left out or replaced.
fn is_bare_star(expr: &Expr) -> bool {
    matches!(&expr.node, ExprNode::Star(star)
        if star.qualifier.is_empty() && star.except.is_empty() && star.replace.is_empty()
            && star.position.is_none() && star.regex.is_none())
}

/// The input column a projection item outputs under the same name.
fn passed_through<'a>(expr: &'a Expr, input: &LogicalPlan) -> Option<&'a str> {
    match &expr.node {
        ExprNode::Column(reference) => match reference.name.split_last() {
            Some((column, qualifier)) if qualifier.is_empty() || qualifies(input, qualifier) => {
                Some(column)
            }
            _ => None,
        },
        ExprNode::Alias { expr, name } => {
            passed_through(expr, input).filter(|column| column == name)
        }
        _ => None,
    }
}

/// Whether `qualifier` names a relation of `plan`, and is not a struct column a field is read from.
fn qualifies(plan: &LogicalPlan, qualifier: &[String]) -> bool {
    match &plan.node {
        PlanNode::SubqueryAlias { alias, .. } => {
            matches!(qualifier, [one] if one.eq_ignore_ascii_case(alias))
        }
        PlanNode::Read(ReadSource::Table { name, .. }) => qualifier
            .iter()
            .rev()
            .zip(name.iter().rev())
            .all(|(a, b)| a.eq_ignore_ascii_case(b)),
        PlanNode::Join { left, right, .. } | PlanNode::AsOfJoin { left, right, .. } => {
            qualifies(left, qualifier) || qualifies(right, qualifier)
        }
        PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Offset { input, .. }
        | PlanNode::Tail { input, .. }
        | PlanNode::Hint { input, .. }
        | PlanNode::Repartition { input, .. }
        | PlanNode::Sample { input, .. }
        | PlanNode::Distinct { input }
        | PlanNode::Project { input, .. } => qualifies(input, qualifier),
        _ => false,
    }
}

/// Whether `name` is among the columns `kept` (`None`: every column).
fn has(kept: Option<&[String]>, name: &str) -> bool {
    kept.is_none_or(|kept| kept.iter().any(|k| k.eq_ignore_ascii_case(name)))
}

/// A clause of [`DataFrame::merge_into_with`]: kind, condition, action, assignments.
type MergeClauseParts = (String, Option<Column>, String, Vec<(String, Column)>);

impl DataFrame {
    /// Merges this DataFrame's rows into the table `table` (PySpark's
    /// `df.mergeInto`): `condition` says when a source row matches a target
    /// row, the clauses of the returned [`MergeIntoWriter`] what then happens.
    /// Target columns are named by the table's name, source columns by the
    /// DataFrame's alias.
    ///
    /// ```
    /// use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let merge = s
    ///     .table("changes")
    ///     .alias("c")
    ///     .merge_into("events", col("events.id").eq(col("c.id")))
    ///     .when_matched(None)
    ///     .update_all()
    ///     .when_not_matched(None)
    ///     .insert_all();
    /// // `merge.merge().await?` runs it.
    /// # drop(merge);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn merge_into(&self, table: &str, condition: Column) -> MergeIntoWriter {
        MergeIntoWriter {
            df: self.clone(),
            table: table.to_owned(),
            on: condition,
            clauses: Vec::new(),
            schema_evolution: false,
        }
    }

    /// The whole request of a [`MergeIntoWriter`] in one call, for language
    /// bindings: each clause is its kind (`matched`, `notMatched`,
    /// `notMatchedBySource`), condition, action (`update`, `updateAll`,
    /// `delete`, `insert`, `insertAll`) and assignments.
    ///
    /// # Errors
    /// Those of [`MergeIntoWriter::merge`].
    #[doc(hidden)]
    pub async fn merge_into_with(
        &self,
        table: &str,
        condition: Column,
        clauses: Vec<MergeClauseParts>,
        schema_evolution: bool,
    ) -> Result<(), KrishivError> {
        let mut writer = self.merge_into(table, condition);
        writer.schema_evolution = schema_evolution;
        for (kind, condition, action, assignments) in clauses {
            let kind = match kind.as_str() {
                "matched" => ClauseKind::Matched,
                "notMatched" => ClauseKind::NotMatched,
                "notMatchedBySource" => ClauseKind::NotMatchedBySource,
                _ => {
                    return Err(crate::session::internal(format!(
                        "unknown merge clause {kind}"
                    )));
                }
            };
            let action = match action.as_str() {
                "update" => Action::Update(assignments),
                "updateAll" => Action::UpdateStar,
                "delete" => Action::Delete,
                "insert" => Action::Insert(assignments),
                "insertAll" => Action::InsertStar,
                _ => {
                    return Err(crate::session::internal(format!(
                        "unknown merge action {action}"
                    )));
                }
            };
            writer = writer.with(kind, condition, action);
        }
        writer.merge().await
    }
}
