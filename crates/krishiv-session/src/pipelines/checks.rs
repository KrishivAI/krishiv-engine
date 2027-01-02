// SPDX-License-Identifier: Apache-2.0

//! Pipeline data checks (P4-FEB-3): the `krishiv.check.<name>.*` table properties and the operator
//! that applies them to the rows a run is about to write.
//!
//! A row passes a check only when the expression is TRUE: FALSE and NULL do not pass. [`apply`]
//! runs the query once, holds its rows in memory and counts passed and failed rows per check over
//! all of them, then:
//! - any failed `fail` check: nothing is written; [`Checked::Failed`] has the error, the counts and
//!   a sample of failing rows;
//! - otherwise rows failing a `quarantine` check are appended to `<dataset>__quarantine`, rows
//!   failing a `drop` check are left out, and [`Checked::Passed`] has the rows to write.
//!
//! The quarantine table is committed before the caller writes the dataset, under an idempotency key
//! made of the run and the dataset, so a retried run appends the quarantined rows once.
//!
//! [`resolve`] analyses each expression over the dataset's columns before any row is read: a deploy
//! calls it as the deployer and as the owner, a refresh as the owner. It admits an expression over
//! the columns of one row and nothing else, so a check reads no table of its own.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use futures::StreamExt as _;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivPipelineCheckFailed, KrishivPipelineCheckInvalid,
};
use krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION;
use krishiv_plan::analyzer::SecurableUse;
use krishiv_plan::{Expr, ExprNode, LogicalPlan, PlanNode, ResolvedExpr};
use krishiv_sql::ParserOptions;
use krishiv_types::DataType;

use super::plan_fields::check_property;
use crate::functions::{array, array_compact, coalesce, count, count_if, expr_with, lit, when};
use crate::rows_reservation::RowsReservation;
use crate::{Column, DataFrame};

/// The prefix of the table properties that declare checks.
pub const CHECK_PROPERTY_PREFIX: &str = "krishiv.check.";
/// The suffix of a dataset's quarantine table.
pub const QUARANTINE_SUFFIX: &str = "__quarantine";
/// The quarantine table's column with the names of the checks a row failed.
pub const FAILED_CHECKS_COLUMN: &str = "_failed_checks";
/// The quarantine table's column with the run that quarantined a row.
pub const RUN_ID_COLUMN: &str = "_run_id";
/// The largest number of failing rows kept for a failed `fail` check.
pub const FAILING_SAMPLE_ROWS: i32 = 20;

/// Functions whose value can differ between two evaluations of the same row.
const NON_DETERMINISTIC: &[&str] = &[
    "curdate",
    "current_date",
    "current_time",
    "current_timestamp",
    "input_file_block_length",
    "input_file_block_start",
    "input_file_name",
    "java_method",
    "localtimestamp",
    "monotonically_increasing_id",
    "now",
    "rand",
    "randn",
    "random",
    "randstr",
    "reflect",
    "shuffle",
    "spark_partition_id",
    "try_reflect",
    "uniform",
    "uuid",
];

/// What happens to a row that does not pass a check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CheckAction {
    /// The row is written and counted.
    Warn,
    /// The row is not written.
    Drop,
    /// The dataset is not written.
    Fail,
    /// The row is written to the quarantine table instead of the dataset.
    Quarantine,
}

/// One declared check.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CheckDef {
    /// The check's name.
    pub name: String,
    /// The SQL expression a passing row makes TRUE.
    pub expr: String,
    /// What happens to the other rows.
    pub action: CheckAction,
}

impl CheckDef {
    /// A check of `expr` named `name`.
    #[must_use]
    pub fn new(name: &str, expr: &str, action: CheckAction) -> Self {
        Self {
            name: name.to_owned(),
            expr: expr.to_owned(),
            action,
        }
    }
}

/// The counts of one check over one write.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CheckRun {
    /// The check's name.
    pub name: String,
    /// The check's action.
    pub action: CheckAction,
    /// The rows that passed.
    pub passed: u64,
    /// The rows that did not.
    pub failed: u64,
}

impl CheckRun {
    /// Whether rows that failed the check are kept out of the dataset.
    pub(super) fn leaves_rows_out(&self) -> bool {
        self.failed > 0 && matches!(self.action, CheckAction::Drop | CheckAction::Quarantine)
    }
}

/// What a write is checked for.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct CheckContext<'a> {
    /// The dataset's table name; the quarantine table is this name with [`QUARANTINE_SUFFIX`].
    pub dataset: &'a str,
    /// The run, the same for a retry of the run.
    pub run_id: &'a str,
}

impl<'a> CheckContext<'a> {
    /// The context of the write of `dataset` by the run `run_id`.
    #[must_use]
    pub fn new(dataset: &'a str, run_id: &'a str) -> Self {
        Self { dataset, run_id }
    }
}

/// The result of [`apply`].
#[derive(Debug)]
#[non_exhaustive]
pub enum Checked {
    /// The dataset is to be written.
    Passed(Box<PassedRows>),
    /// A `fail` check failed: the dataset must keep its last committed version.
    Failed(FailedChecks),
}

/// The rows to write after the checks.
#[derive(Debug)]
#[non_exhaustive]
pub struct PassedRows {
    /// The rows to write to the dataset.
    pub rows: DataFrame,
    /// The counts per check, in declaration order.
    pub checks: Vec<CheckRun>,
    /// The charge of the input [`apply`] holds in memory, which `rows` reads.
    held: Option<RowsReservation>,
}

impl PassedRows {
    /// Frees the input [`apply`] holds in memory. Call it after writing [`rows`](Self::rows). What
    /// the caller cached stays cached.
    ///
    /// # Errors
    /// None at present.
    pub async fn release(self) -> Result<(), KrishivError> {
        let Self { rows, held, .. } = self;
        // The rows go before their charge does.
        drop(rows);
        drop(held);
        Ok(())
    }
}

/// Why nothing is to be written.
#[derive(Debug)]
#[non_exhaustive]
pub struct FailedChecks {
    /// `KRISHIV_PIPELINE_CHECK_FAILED` for the first failed `fail` check. It holds no row values.
    pub error: KrishivError,
    /// The counts per check, in declaration order.
    pub checks: Vec<CheckRun>,
    /// Up to [`FAILING_SAMPLE_ROWS`] rows that fail a `fail` check.
    pub sample: Vec<RecordBatch>,
}

fn invalid(dataset: &str, check: &str, reason: impl Into<String>) -> KrishivError {
    KrishivPipelineCheckInvalid {
        check: check.to_owned(),
        dataset: dataset.to_owned(),
        reason: reason.into(),
    }
    .into()
}

/// The checks `properties` declare, in name order.
///
/// `cdc` is set for an Auto CDC target, which takes only `warn` and `fail`.
///
/// # Errors
/// `KRISHIV_PIPELINE_CHECK_INVALID`: an unknown property or action, a check without an expression or
/// an action, an expression that does not parse or is not deterministic, or an action the target
/// does not take. The expression is parsed with the default settings and its columns are not
/// looked up: [`apply`] does that.
pub fn checks_from_properties(
    dataset: &str,
    properties: &BTreeMap<String, String>,
    cdc: bool,
) -> Result<Vec<CheckDef>, KrishivError> {
    let checks = declared(dataset, properties, cdc)?;
    for check in &checks {
        parsed(dataset, check, &ParserOptions::default())?;
    }
    Ok(checks)
}

/// [`checks_from_properties`] with the expressions as they are written. Their syntax depends on the
/// settings of the dataset's definition, which [`resolve`] parses them with.
pub(super) fn declared(
    dataset: &str,
    properties: &BTreeMap<String, String>,
    cdc: bool,
) -> Result<Vec<CheckDef>, KrishivError> {
    let mut names = BTreeSet::new();
    for key in properties.keys() {
        let Some((name, part)) = check_property(key) else {
            continue;
        };
        let known = key.starts_with(CHECK_PROPERTY_PREFIX) && matches!(part, "expr" | "action");
        if name.is_empty() || !known {
            return Err(invalid(
                dataset,
                name,
                format!(
                    "the property \"{key}\" is neither \"{CHECK_PROPERTY_PREFIX}<name>.expr\" nor \
                     \"{CHECK_PROPERTY_PREFIX}<name>.action\""
                ),
            ));
        }
        names.insert(name);
    }
    names
        .into_iter()
        .map(|name| {
            let part = |suffix: &str| {
                let key = format!("{CHECK_PROPERTY_PREFIX}{name}.{suffix}");
                properties
                    .get(&key)
                    .ok_or_else(|| invalid(dataset, name, format!("\"{key}\" is not set")))
            };
            let (text, action) = (part("expr")?, part("action")?);
            let action = match action.trim().to_ascii_lowercase().as_str() {
                "warn" => CheckAction::Warn,
                "drop" => CheckAction::Drop,
                "fail" => CheckAction::Fail,
                "quarantine" => CheckAction::Quarantine,
                _ => {
                    return Err(invalid(
                        dataset,
                        name,
                        "the action is not warn, drop, fail or quarantine",
                    ));
                }
            };
            if cdc && matches!(action, CheckAction::Drop | CheckAction::Quarantine) {
                return Err(invalid(
                    dataset,
                    name,
                    "an Auto CDC target takes only warn and fail",
                ));
            }
            Ok(CheckDef::new(name, text, action))
        })
        .collect()
}

/// Whether the function `name`, in lower case, called with `args` arguments can give another value
/// for the same row.
fn changes(name: &str, args: usize) -> bool {
    NON_DETERMINISTIC.contains(&name)
        || (args == 0 && matches!(name, "unix_timestamp" | "to_unix_timestamp"))
}

/// The name of a non-deterministic function or a subquery in `e`.
fn non_deterministic(e: &Expr) -> Option<String> {
    match &e.node {
        ExprNode::Function(f) => {
            let name = f.name.to_ascii_lowercase();
            if changes(&name, f.args.len()) {
                return Some(name);
            }
        }
        ExprNode::Subquery { .. } => return Some("a subquery".to_owned()),
        _ => {}
    }
    let mut found = None;
    e.for_each_child(&mut |child: &Arc<Expr>| {
        if found.is_none() {
            found = non_deterministic(child);
        }
    });
    found
}

/// The expression of `check`, parsed with `options`.
fn parsed(
    dataset: &str,
    check: &CheckDef,
    options: &ParserOptions,
) -> Result<Column, KrishivError> {
    let column = expr_with(&check.expr, options)
        .map_err(|_| invalid(dataset, &check.name, "the expression does not parse"))?;
    match non_deterministic(&column.expr) {
        Some(what) => Err(not_deterministic(dataset, check, &what)),
        None => Ok(column),
    }
}

fn not_deterministic(dataset: &str, check: &CheckDef, what: &str) -> KrishivError {
    invalid(
        dataset,
        &check.name,
        format!("the expression is not deterministic: {what}"),
    )
}

/// The checks of a dataset, analysed over its columns.
#[derive(Default)]
pub(super) struct Resolved<'a> {
    /// Each check with the expression that is TRUE for a passing row and FALSE for every other.
    pub(super) passing: Vec<(&'a CheckDef, Column)>,
    /// What the expressions use, such as the functions they call.
    pub(super) securables: Vec<SecurableUse>,
    /// Whether an expression runs code a user wrote.
    pub(super) user_code: bool,
}

/// Analyses `checks` over the columns of `input`, a frame over rows in memory, in its session: the
/// principal, settings and catalog are those of the session. No row is read.
///
/// # Errors
/// `KRISHIV_PIPELINE_CHECK_INVALID`: an expression that does not parse with `options`, does not
/// resolve, is not BOOLEAN, is not deterministic or is more than an expression over one row's
/// columns; a `quarantine` check of a dataset with a column of the quarantine table's own. The
/// denial of something an expression uses is returned as it is.
pub(super) async fn resolve<'a>(
    input: &DataFrame,
    dataset: &str,
    checks: &'a [CheckDef],
    options: &ParserOptions,
) -> Result<Resolved<'a>, KrishivError> {
    let mut found = Resolved::default();
    if let Some(check) = checks.iter().find(|c| c.action == CheckAction::Quarantine) {
        let schema = input.schema().await?;
        for column in [FAILED_CHECKS_COLUMN, RUN_ID_COLUMN] {
            if schema
                .fields()
                .iter()
                .any(|f| f.name().eq_ignore_ascii_case(column))
            {
                return Err(invalid(
                    dataset,
                    &check.name,
                    format!("the dataset has a column {column}, which the quarantine table adds"),
                ));
            }
        }
    }
    for check in checks {
        let refused = |reason: &str| invalid(dataset, &check.name, reason);
        let raw = parsed(dataset, check, options)?;
        let passes = coalesce([raw.clone(), lit(false)]);
        let analysis = input
            .select([raw, passes.clone()])
            .action_analysis()
            .await
            .map_err(|e| {
                if e.sql_state() == Some(INSUFFICIENT_PRIVILEGE) {
                    e
                } else {
                    refused(&format!("the expression cannot be analysed: {e}"))
                }
            })?;
        let analyzed = &analysis.analyzed;
        let [first, _] = analyzed.output.as_slice() else {
            return Err(refused("the expression is not one column"));
        };
        if first.data_type != DataType::Boolean {
            return Err(refused(&format!(
                "the expression is {} and not BOOLEAN",
                first.data_type
            )));
        }
        let plan = analyzed.plan.root();
        match not_of_one_row(plan) {
            Some(Found::Clock(what)) => return Err(not_deterministic(dataset, check, &what)),
            Some(Found::Relation) => {
                return Err(refused(
                    "the expression is not one over the columns of a single row",
                ));
            }
            None if !krishiv_plan::plan_is_deterministic(plan) => {
                return Err(refused("the expression is not deterministic"));
            }
            None => {}
        }
        found.securables.extend(analyzed.securables.iter().cloned());
        found.user_code |=
            krishiv_plan::user_function(plan).is_some() || analysis.env.catalog.loaded_user_code();
        found.passing.push((check, passes));
    }
    Ok(found)
}

/// The SQLSTATE of a refused privilege.
const INSUFFICIENT_PRIVILEGE: &str = "42501";

/// What an analysed check must not hold.
enum Found {
    /// A function whose value can differ between two runs over the same row.
    Clock(String),
    /// A subquery, an aggregate, a window, a generator or another relation.
    Relation,
}

/// What `plan`, an analysed projection of a check over its dataset, holds besides an expression
/// over one row's columns. Names are not enough: analysis turns `TIMESTAMP 'now'` and a bare
/// `CURRENT_TIMESTAMP` into clock calls and a SQL function into its body.
fn not_of_one_row(plan: &Arc<LogicalPlan>) -> Option<Found> {
    let mut exprs: Vec<&Arc<Expr>> = Vec::new();
    let mut plans = vec![plan];
    while let Some(p) = plans.pop() {
        // Each of these has at most one input, so the one leaf is the dataset itself.
        match &p.node {
            PlanNode::Project { .. } | PlanNode::SubqueryAlias { .. } => {}
            PlanNode::Read(_) | PlanNode::Scan(_) => continue,
            _ => return Some(Found::Relation),
        }
        p.for_each_expr(&mut |e| exprs.push(e));
        p.for_each_child(&mut |c| plans.push(c));
    }
    let mut seen = HashSet::new();
    while let Some(e) = exprs.pop() {
        if !seen.insert(Arc::as_ptr(e).addr()) {
            continue;
        }
        match &e.node {
            ExprNode::Subquery { .. } => return Some(Found::Relation),
            ExprNode::Resolved(ResolvedExpr::Function(f)) => {
                let name = f.id.name().to_ascii_lowercase();
                if changes(&name, f.args.len()) {
                    return Some(Found::Clock(name));
                }
            }
            _ => {}
        }
        e.for_each_child(&mut |c| exprs.push(c));
    }
    None
}

/// TRUE for a row that passes every one of `checks` with one of `actions`.
fn passes_all(checks: &[(&CheckDef, Column)], actions: &[CheckAction]) -> Option<Column> {
    checks
        .iter()
        .filter(|(c, _)| actions.contains(&c.action))
        .map(|(_, p)| p.clone())
        .reduce(Column::and)
}

/// The counts in the one row of the aggregate over the input.
fn counts(batches: &[RecordBatch], width: usize) -> Result<Vec<u64>, KrishivError> {
    let batch = batches.iter().find(|b| b.num_rows() > 0);
    (0..width)
        .map(|i| {
            batch
                .and_then(|b| b.columns().get(i))
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                .filter(|c| c.len() == 1)
                .and_then(|c| u64::try_from(c.value(0)).ok())
                .ok_or_else(|| {
                    InternalError {
                        message: "a pipeline check count is not a BIGINT".to_owned(),
                    }
                    .into()
                })
        })
        .collect()
}

/// Applies `checks` to `rows`, the rows a run is about to write to `context.dataset`. The query runs
/// once: its rows are held in memory, charged to the session's pool, until the result is dropped or
/// [released](PassedRows::release), and both the checks and [`PassedRows::rows`] read those. What a
/// source changes meanwhile is not seen. Without checks the rows are returned as they are.
///
/// # Errors
/// `KRISHIV_PIPELINE_CHECK_INVALID` for a check that cannot be applied, and the errors of running
/// the query, also at the memory limit, and of writing the quarantine table. A failed `fail` check
/// is not an error here: it is [`Checked::Failed`].
pub async fn apply(
    rows: DataFrame,
    context: CheckContext<'_>,
    checks: &[CheckDef],
) -> Result<Checked, KrishivError> {
    if checks.is_empty() {
        return Ok(Checked::Passed(Box::new(PassedRows {
            rows,
            checks: Vec::new(),
            held: None,
        })));
    }
    let schema = rows.schema().await?;
    let session = rows.session.clone();
    // Before the query runs, so that a check that cannot be applied costs nothing.
    resolve(
        &session.batches_frame(Arc::clone(&schema), &[])?,
        context.dataset,
        checks,
        &session.parser_options(),
    )
    .await?;
    let mut held = RowsReservation::new(&session.state.memory);
    let mut batches = Vec::new();
    let mut stream = rows.internal().execute_stream().await?;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        held.reserve(batch.get_array_memory_size())?;
        batches.push(batch);
    }
    drop(stream);
    let input = session.batches_frame(schema, &batches)?;
    // The frame has its own copy.
    drop(batches);
    let mut checked = apply_held(input, context, checks).await?;
    if let Checked::Passed(passed) = &mut checked {
        passed.held = Some(held);
    }
    Ok(checked)
}

/// [`apply`] for a frame over rows in memory, which every read gives the same. The caller holds
/// their charge.
pub(super) async fn apply_held(
    rows: DataFrame,
    context: CheckContext<'_>,
    checks: &[CheckDef],
) -> Result<Checked, KrishivError> {
    let options = rows.session.parser_options();
    let found = resolve(&rows, context.dataset, checks, &options).await?;
    apply_to(&rows, context, &found.passing).await
}

async fn apply_to(
    input: &DataFrame,
    context: CheckContext<'_>,
    passing: &[(&CheckDef, Column)],
) -> Result<Checked, KrishivError> {
    let (failure, checks) = run_checks(input, context, passing).await?;
    if let Some((error, sample)) = failure {
        return Ok(Checked::Failed(FailedChecks {
            error,
            checks,
            sample,
        }));
    }
    let rows = match passes_all(passing, &[CheckAction::Drop, CheckAction::Quarantine]) {
        Some(kept) => input.filter(kept),
        None => input.clone(),
    };
    Ok(Checked::Passed(Box::new(PassedRows {
        rows,
        checks,
        held: None,
    })))
}

type Failure = Option<(KrishivError, Vec<RecordBatch>)>;

/// Counts, then either takes the failing sample or writes the quarantine table.
async fn run_checks(
    input: &DataFrame,
    context: CheckContext<'_>,
    passing: &[(&CheckDef, Column)],
) -> Result<(Failure, Vec<CheckRun>), KrishivError> {
    if passing.is_empty() {
        return Ok((None, Vec::new()));
    }
    let mut aggregates = vec![count(lit(1))];
    aggregates.extend(passing.iter().map(|(_, p)| count_if(p.clone())));
    let width = aggregates.len();
    let counted = counts(&input.agg(aggregates).collect().await?, width)?;
    let total = counted.first().copied().unwrap_or(0);
    let runs: Vec<CheckRun> = passing
        .iter()
        .zip(counted.iter().skip(1))
        .map(|((check, _), &passed)| CheckRun {
            name: check.name.clone(),
            action: check.action,
            passed,
            failed: total.saturating_sub(passed),
        })
        .collect();

    if let Some(failed) = runs
        .iter()
        .find(|r| r.action == CheckAction::Fail && r.failed > 0)
    {
        let error = KrishivPipelineCheckFailed {
            check: failed.name.clone(),
            dataset: context.dataset.to_owned(),
            failed: failed.failed.to_string(),
            total: total.to_string(),
        }
        .into();
        let sample = match passes_all(passing, &[CheckAction::Fail]) {
            Some(all) => {
                input
                    .filter(!all)
                    .limit(FAILING_SAMPLE_ROWS)
                    .collect()
                    .await?
            }
            None => Vec::new(),
        };
        return Ok((Some((error, sample)), runs));
    }

    if let Some(kept) = passes_all(passing, &[CheckAction::Quarantine]) {
        let failed_names = array_compact(array(
            passing
                .iter()
                .map(|(check, p)| when(!p.clone(), lit(check.name.as_str()))),
        ));
        input
            .filter(!kept)
            .with_column(FAILED_CHECKS_COLUMN, failed_names)
            .with_column(RUN_ID_COLUMN, lit(context.run_id))
            .write()
            .format("delta")
            .mode("append")
            .option(
                IDEMPOTENCY_KEY_OPTION,
                &format!("{}/{}{QUARANTINE_SUFFIX}", context.run_id, context.dataset),
            )
            .save_as_table(&format!("{}{QUARANTINE_SUFFIX}", context.dataset))
            .await?;
    }
    Ok((None, runs))
}
