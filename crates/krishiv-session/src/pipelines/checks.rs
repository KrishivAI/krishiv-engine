// SPDX-License-Identifier: Apache-2.0

//! Pipeline data checks (P4-FEB-3): the `krishiv.check.<name>.*` table properties and the operator
//! that applies them to the rows a run is about to write.
//!
//! A row passes a check only when the expression is TRUE: FALSE and NULL do not pass. [`apply`]
//! counts passed and failed rows per check over the whole input, then:
//! - any failed `fail` check: nothing is written; [`Checked::Failed`] has the error, the counts and
//!   a sample of failing rows;
//! - otherwise rows failing a `quarantine` check are appended to `<dataset>__quarantine`, rows
//!   failing a `drop` check are left out, and [`Checked::Passed`] has the rows to write.
//!
//! The quarantine table is committed before the caller writes the dataset, under an idempotency key
//! made of the run and the dataset, so a retried run appends the quarantined rows once.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivPipelineCheckFailed, KrishivPipelineCheckInvalid,
};
use krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION;
use krishiv_plan::{Expr, ExprNode};

use super::DatasetName;
use super::plan_fields::check_property;
use crate::functions::{array, array_compact, coalesce, count, count_if, expr, lit, when};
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
    /// The input [`apply`] cached.
    cached: Option<DataFrame>,
    /// The rows that failed a `quarantine` check, with the quarantine table's two columns; `None`
    /// without such a check. [`apply`] has written them, after [`apply_held`] the caller does.
    pub(super) quarantined: Option<DataFrame>,
}

impl PassedRows {
    /// Releases the cached input. Call it after writing [`rows`](Self::rows).
    ///
    /// # Errors
    /// The error of releasing the cache.
    pub async fn release(self) -> Result<(), KrishivError> {
        match self.cached {
            Some(input) => input.unpersist().await.map(|_| ()),
            None => Ok(()),
        }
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
/// does not take.
pub fn checks_from_properties(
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
            let check = CheckDef::new(name, text, action);
            passes(dataset, &check)?;
            Ok(check)
        })
        .collect()
}

/// The quarantine table of the dataset `ident`, beside it, when one of its `checks` needs one.
pub(super) fn quarantine_table(ident: &DatasetName, checks: &[CheckDef]) -> Option<DatasetName> {
    if !checks.iter().any(|c| c.action == CheckAction::Quarantine) {
        return None;
    }
    let mut table = ident.clone();
    table.last_mut()?.push_str(QUARANTINE_SUFFIX);
    Some(table)
}

/// The name of a non-deterministic function or a subquery in `e`.
fn non_deterministic(e: &Expr) -> Option<String> {
    match &e.node {
        ExprNode::Function(f) => {
            let name = f.name.to_ascii_lowercase();
            if NON_DETERMINISTIC.contains(&name.as_str())
                || (name == "unix_timestamp" && f.args.is_empty())
            {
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

/// The expression of `check` that is TRUE for a passing row and FALSE for every other.
fn passes(dataset: &str, check: &CheckDef) -> Result<Column, KrishivError> {
    let column = expr(&check.expr)
        .map_err(|_| invalid(dataset, &check.name, "the expression does not parse"))?;
    if let Some(what) = non_deterministic(&column.expr) {
        return Err(invalid(
            dataset,
            &check.name,
            format!("the expression is not deterministic: {what}"),
        ));
    }
    Ok(coalesce([column, lit(false)]))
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

/// Applies `checks` to `rows`, the rows a run is about to write to `context.dataset`. The rows are
/// cached, so the query runs once.
///
/// # Errors
/// `KRISHIV_PIPELINE_CHECK_INVALID` for a check that cannot be applied, and the errors of running
/// the query and of writing the quarantine table. A failed `fail` check is not an error here: it is
/// [`Checked::Failed`].
pub async fn apply(
    rows: DataFrame,
    context: CheckContext<'_>,
    checks: &[CheckDef],
) -> Result<Checked, KrishivError> {
    let passing = passing(context, checks)?;
    let input = rows.persist(crate::StorageLevel::MEMORY_AND_DISK);
    match apply_to(&input, context, &passing).await {
        Ok(Checked::Passed(mut passed)) => {
            if let Some(rows) = &passed.quarantined
                && let Err(e) = append_quarantined(rows, context).await
            {
                let _ = input.unpersist().await;
                return Err(e);
            }
            passed.cached = Some(input);
            Ok(Checked::Passed(passed))
        }
        Ok(failed) => {
            input.unpersist().await?;
            Ok(failed)
        }
        Err(e) => {
            // The first error is the one to report.
            let _ = input.unpersist().await;
            Err(e)
        }
    }
}

/// [`apply`] for rows that every read gives the same, such as rows in memory: nothing is cached. A
/// frame that reads no cache ([`DataFrame::refreshing`]) needs this one. Nothing is written either:
/// the caller writes [`PassedRows::quarantined`] before the dataset.
pub(super) async fn apply_held(
    rows: DataFrame,
    context: CheckContext<'_>,
    checks: &[CheckDef],
) -> Result<Checked, KrishivError> {
    apply_to(&rows, context, &passing(context, checks)?).await
}

/// Each check with the expression that is TRUE for a passing row.
fn passing<'a>(
    context: CheckContext<'_>,
    checks: &'a [CheckDef],
) -> Result<Vec<(&'a CheckDef, Column)>, KrishivError> {
    checks
        .iter()
        .map(|c| Ok((c, passes(context.dataset, c)?)))
        .collect()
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
        cached: None,
        quarantined: quarantined(input, context, passing),
    })))
}

/// The rows of `input` that fail a `quarantine` check, with the checks they failed and the run.
fn quarantined(
    input: &DataFrame,
    context: CheckContext<'_>,
    passing: &[(&CheckDef, Column)],
) -> Option<DataFrame> {
    let kept = passes_all(passing, &[CheckAction::Quarantine])?;
    let failed_names = array_compact(array(
        passing
            .iter()
            .map(|(check, p)| when(!p.clone(), lit(check.name.as_str()))),
    ));
    Some(
        input
            .filter(!kept)
            .with_column(FAILED_CHECKS_COLUMN, failed_names)
            .with_column(RUN_ID_COLUMN, lit(context.run_id)),
    )
}

/// Appends `rows` to the Delta table `<dataset>__quarantine`, once per run.
async fn append_quarantined(
    rows: &DataFrame,
    context: CheckContext<'_>,
) -> Result<(), KrishivError> {
    rows.write()
        .format("delta")
        .mode("append")
        .option(
            IDEMPOTENCY_KEY_OPTION,
            &format!("{}/{}{QUARANTINE_SUFFIX}", context.run_id, context.dataset),
        )
        .save_as_table(&format!("{}{QUARANTINE_SUFFIX}", context.dataset))
        .await
        .map(|_| ())
}

type Failure = Option<(KrishivError, Vec<RecordBatch>)>;

/// Counts, and takes the failing sample when a `fail` check failed.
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
    Ok((None, runs))
}
