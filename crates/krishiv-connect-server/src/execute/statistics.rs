// SPDX-License-Identifier: Apache-2.0
//! `describe`, `summary` and `crosstab` (Spark's `StatFunctions`), run while the plan is
//! prepared (a schema request leaves `describe` and `summary` empty): their aggregates run over the input through the whole pre-pass, as the client's own
//! plan does, and the answer is a local relation of the result rows (Spark's `crosstab` is eager
//! the same way). The statistics and their text are those of `df.summary` in the Python package.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::builder::{Float64Builder, ListBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use krishiv_common::error::{
    AmbiguousReference, DatatypeMismatchValueOutOfRange, DuplicatedMapKey, InternalError,
    KrishivError, KrishivStatisticsPercentileOutOfRange, KrishivStatisticsRequirement,
    KrishivUnsupportedFeature, LegacyErrorTemp1324, UnrecognizedStatistic,
};
use krishiv_connect::Deep;
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::expression::{self, ExprType};
use krishiv_connect::proto::v4_3::relation::RelType;
use krishiv_connect::translate::{LocalRequest, StatisticsCall};
use krishiv_plan::LocalRelation;
use krishiv_session::{DataFrame, QueryOptions};
use krishiv_types::DataType as SparkType;
use prost::Message as _;

mod freq_items;

use super::{Input, Memo, arrow, build_local_relation, pivot_values, request_translated};
use crate::manager::SessionEntry;
use crate::udf::InlineUdfs;

/// The statistics of `describe`.
const DESCRIBE: [&str; 5] = ["count", "mean", "stddev", "min", "max"];
/// The statistics of `summary()` without arguments.
const SUMMARY: [&str; 8] = ["count", "mean", "stddev", "min", "25%", "50%", "75%", "max"];
/// The statistics that are not percentiles.
const NAMED: [&str; 7] = [
    "count",
    "count_distinct",
    "approx_count_distinct",
    "mean",
    "stddev",
    "min",
    "max",
];
/// Spark's `percentile_approx` accuracy of a summary percentile.
const ACCURACY: i32 = 10_000;
/// Spark's default `spark.sql.pivotMaxValues`, the most columns of a `crosstab`.
const DEFAULT_MAX_VALUES: i32 = 10_000;
/// The most count columns of a `crosstab`, whatever `spark.sql.pivotMaxValues` says: the server
/// builds one expression for each.
const MAX_CROSSTAB_COLUMNS: i32 = 100_000;
/// The most cells (a row's key and one count for each column) of a `crosstab` result, which is
/// held in memory while the plan is prepared.
const MAX_CROSSTAB_CELLS: usize = 10_000_000;

/// Most bytes of text (the distinct values of both columns) one `crosstab` result may hold: few
/// cells of long values are still a large result.
const MAX_CROSSTAB_TEXT: usize = 64 << 20;

/// What every query of one statistics call runs with.
struct Run<'a> {
    entry: &'a SessionEntry,
    options: &'a QueryOptions,
    memo: &'a mut Memo,
}

impl Run<'_> {
    /// The frame of the relation `build` makes (built, held and dropped on big-stack threads:
    /// it holds the client's input, which may be nested deeper than an async worker's stack).
    async fn frame(
        &mut self,
        build: impl FnOnce() -> pb::Relation + Send,
    ) -> Result<DataFrame, KrishivError> {
        let query = super::deep(|| Deep::new(build()))?;
        // The query always runs, so its host is an execution one whatever the request's kind:
        // its UDFs are client code, checked by `request_translated`.
        let mut udfs = InlineUdfs::execution(self.entry.python());
        let requested = request_translated(
            self.entry,
            Input::Relation(query.get().ok_or_else(gone)?),
            &mut udfs,
            self.options,
            self.memo,
        )
        .await?;
        drop(query);
        requested
            .frame(self.entry.session(), self.options.clone())
            .await
    }
}

/// The rows of `call` over `input`, as a local relation.
///
/// # Errors
/// Spark's errors of the statistics (`UNRECOGNIZED_STATISTIC`, `DUPLICATED_MAP_KEY`, a
/// percentile out of range, a `crosstab` past `spark.sql.pivotMaxValues`) and the errors of
/// translating and running the input.
///
/// A boxed future of a named type: its queries run through the pre-pass that calls it.
pub(super) fn run<'a>(
    entry: &'a SessionEntry,
    input: &'a Deep<pb::Relation>,
    call: &'a StatisticsCall,
    options: &'a QueryOptions,
    memo: &'a mut Memo,
) -> Pin<Box<dyn Future<Output = Result<LocalRelation, KrishivError>> + Send + 'a>> {
    Box::pin(compute(entry, input, call, options, memo))
}

async fn compute(
    entry: &SessionEntry,
    input: &Deep<pb::Relation>,
    call: &StatisticsCall,
    options: &QueryOptions,
    memo: &mut Memo,
) -> Result<LocalRelation, KrishivError> {
    let input = input.get().ok_or_else(gone)?;
    // An empty result of a schema request never stands in for the rows.
    let schema_only = memo.schema_only;
    let key = super::deep(|| (input.encode_to_vec(), format!("{call:?} {schema_only}")))?;
    // A statistics call over another translates its input for its schema and for each of its
    // queries: without the memo each layer would compute the ones below it again every time.
    if let Some(batch) = memo.statistics.get(&key) {
        return local(entry, batch).await;
    }
    let mut run = Run {
        entry,
        options,
        memo,
    };
    let batch = match call {
        StatisticsCall::Describe(columns) => {
            let selected;
            let input = if columns.is_empty() {
                input
            } else {
                selected = super::deep(|| {
                    Deep::new(project(
                        input.clone(),
                        columns
                            .iter()
                            .map(|c| match c.as_str() {
                                "*" => expr(ExprType::UnresolvedStar(
                                    expression::UnresolvedStar::default(),
                                )),
                                c => attribute(c),
                            })
                            .collect(),
                    ))
                })?;
                selected.get().ok_or_else(gone)?
            };
            let statistics: Vec<String> = DESCRIBE.iter().map(|&s| s.to_owned()).collect();
            summary(&mut run, input, &statistics, None).await?
        }
        StatisticsCall::Summary(statistics) => {
            let statistics: Vec<String> = if statistics.is_empty() {
                SUMMARY.iter().map(|&s| s.to_owned()).collect()
            } else {
                statistics.clone()
            };
            let last_wins = entry
                .session()
                .conf()
                .get("spark.sql.mapKeyDedupPolicy")
                .is_some_and(|p| p.eq_ignore_ascii_case("LAST_WIN"));
            check_percentiles(&statistics)?;
            summary(&mut run, input, &statistics, Some(last_wins)).await?
        }
        // Its columns are values of the input: eager in Spark too, over computed rows.
        StatisticsCall::Crosstab { col1, col2 } => {
            run.memo.schema_only = false;
            let batch = crosstab(&mut run, input, col1, col2).await;
            run.memo.schema_only = schema_only;
            batch?
        }
        StatisticsCall::ApproxQuantile {
            columns,
            probabilities,
            relative_error,
        } => {
            let probabilities: Vec<f64> =
                probabilities.iter().map(|&p| f64::from_bits(p)).collect();
            let error = f64::from_bits(*relative_error);
            approx_quantile(&mut run, input, columns, &probabilities, error).await?
        }
        StatisticsCall::FreqItems { columns, support } => {
            let support = support.map_or(0.01, f64::from_bits);
            freq_items::freq_items(&mut run, input, columns, support).await?
        }
    };
    let relation = local(entry, &batch).await?;
    memo.statistics.insert(key, batch);
    Ok(relation)
}

/// `batch` as a local relation of the session.
async fn local(entry: &SessionEntry, batch: &RecordBatch) -> Result<LocalRelation, KrishivError> {
    let data = arrow::ipc_stream_of(std::slice::from_ref(batch), None)?;
    build_local_relation(
        entry,
        LocalRequest::Inline {
            data: Some(data),
            schema: None,
        },
    )
    .await
}

/// The fraction a `<number>%` statistic names; `None` for any other name.
fn percentile(statistic: &str) -> Result<Option<f64>, KrishivError> {
    let Some(number) = statistic.strip_suffix('%') else {
        return Ok(None);
    };
    java_double(number)
        .map(|p| Some(p / 100.0))
        .ok_or_else(|| unrecognized(statistic))
}

/// `text` as Java's `Double.parseDouble` reads it (Spark's `toDouble` of a percentile):
/// surrounding blanks, a `d` or `f` suffix, `NaN` and `Infinity` spelled so, and hexadecimal
/// floating-point text such as `0x1.9p5`.
fn java_double(text: &str) -> Option<f64> {
    let text = text.trim_matches(|c| c <= ' ');
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    if unsigned == "NaN" {
        return Some(f64::NAN);
    }
    if unsigned == "Infinity" {
        return Some(if text.starts_with('-') {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        });
    }
    // Rust also reads `inf`, `nan` and `infinity` in any case; Java does not.
    if !unsigned.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
        return None;
    }
    let text = text.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(text);
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    match unsigned
        .strip_prefix("0x")
        .or_else(|| unsigned.strip_prefix("0X"))
    {
        Some(hex) => {
            let value = hex_double(hex)?;
            Some(if text.starts_with('-') { -value } else { value })
        }
        None => text.parse().ok(),
    }
}

/// The value of a hexadecimal floating-point number after its `0x`: hex digits with at most one
/// point, then a binary exponent, which Java requires.
fn hex_double(text: &str) -> Option<f64> {
    let (significand, exponent) = text.split_once(['p', 'P'])?;
    let (whole, fraction) = significand.split_once('.').unwrap_or((significand, ""));
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // Past these bounds every nonzero value is zero or infinity, whatever its digits.
    const FAR: i64 = 1 << 32;
    let magnitude = digits.parse::<i64>().map_or(FAR, |e| e.min(FAR));
    let mut scale = if exponent.starts_with('-') {
        -magnitude
    } else {
        magnitude
    };
    // The leading bits of the significand, and in the lowest one whether any later bit is set:
    // more bits than a double keeps, so the conversion rounds as the whole number would.
    let mut bits: u64 = 0;
    for (digit, after_point) in whole
        .chars()
        .map(|c| (c, false))
        .chain(fraction.chars().map(|c| (c, true)))
    {
        let digit = u64::from(digit.to_digit(16)?);
        if bits >> 60 == 0 {
            bits = (bits << 4) | digit;
            if after_point {
                scale = scale.saturating_sub(4);
            }
        } else {
            bits |= u64::from(digit != 0);
            if !after_point {
                scale = scale.saturating_add(4);
            }
        }
    }
    if bits == 0 {
        return Some(0.0);
    }
    // Round once, as Java does: to the bits a double keeps at this magnitude (53, fewer below
    // the normal range, whose last bit is 2^-1074), half to even, the sticky bit included.
    let top = 63 - i64::from(bits.leading_zeros());
    let keep = (scale + top + 1075).min(53);
    if keep < 0 {
        // Below half of the smallest subnormal.
        return Some(0.0);
    }
    let drop = top + 1 - keep;
    let (mut kept, rest, half) = match drop {
        ..=0 => (bits, 0, 1),
        64.. => (0, bits, 1 << 63),
        _ => (bits >> drop, bits & ((1 << drop) - 1), 1 << (drop - 1)),
    };
    if rest > half || (rest == half && kept & 1 == 1) {
        kept += 1;
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "at most 2^53 after rounding, so exact"
    )]
    let mut value = kept as f64;
    // In steps a double can hold: the whole power of two may not be one. Every step is exact
    // but the last, which lands on the already rounded value (or overflows).
    let mut left = scale.saturating_add(drop.max(0)).clamp(-2200, 2200);
    while left != 0 {
        let step = left.clamp(-1000, 1000);
        value *= 2f64.powi(i32::try_from(step).ok()?);
        left -= step;
    }
    Some(value)
}

/// Most cells (statistics times columns) one `describe` or `summary` result may have.
const MAX_SUMMARY_CELLS: usize = 1_000_000;

fn unrecognized(statistic: &str) -> KrishivError {
    UnrecognizedStatistic {
        stats: format!("'{statistic}'"),
    }
    .into()
}

/// Spark's checks of a statistics list that come before it looks at the input: every percentile
/// is a number, then in range.
fn check_percentiles(statistics: &[String]) -> Result<(), KrishivError> {
    let mut fractions = Vec::new();
    for s in statistics {
        fractions.extend(percentile(s)?);
    }
    if !fractions.iter().all(|p| (0.0..=1.0).contains(p)) {
        return Err(KrishivStatisticsPercentileOutOfRange {}.into());
    }
    Ok(())
}

/// Spark's checks of a statistics list over an input with a column to describe: the names, then
/// repeats (a duplicate key of the map Spark builds, unless the dedup policy keeps the last). An
/// input without one answers the names as they are written.
fn check_names(statistics: &[String], last_wins: bool) -> Result<(), KrishivError> {
    for s in statistics {
        if percentile(s)?.is_none() && !NAMED.contains(&s.to_lowercase().as_str()) {
            return Err(unrecognized(s));
        }
    }
    for (i, s) in statistics.iter().enumerate() {
        if !last_wins && statistics.iter().take(i).any(|t| t == s) {
            return Err(DuplicatedMapKey {
                key: s.clone(),
                map_key_dedup_policy: "\"spark.sql.mapKeyDedupPolicy\"".to_owned(),
            }
            .into());
        }
    }
    Ok(())
}

/// The aggregate of `statistic` over `column`, as a string. The moments and percentiles of a
/// string column read it as a double that is NULL where it is not a number.
fn aggregate(statistic: &str, column: &str, string: bool) -> Result<pb::Expression, KrishivError> {
    let value = attribute(&quoted(column));
    let number = if string {
        cast(value.clone(), "double", expression::cast::EvalMode::Try)
    } else {
        value.clone()
    };
    let result = if let Some(fraction) = percentile(statistic)? {
        function(
            "percentile_approx",
            vec![
                number,
                literal(expression::literal::LiteralType::Double(fraction)),
                literal(expression::literal::LiteralType::Integer(ACCURACY)),
            ],
            false,
        )
    } else {
        match statistic.to_lowercase().as_str() {
            "count" => function("count", vec![value], false),
            "count_distinct" => function("count", vec![value], true),
            "approx_count_distinct" => function(
                "approx_count_distinct",
                vec![
                    value,
                    literal(expression::literal::LiteralType::Double(0.05)),
                ],
                false,
            ),
            "mean" => function("avg", vec![number], false),
            "stddev" => function("stddev", vec![number], false),
            "min" => function("min", vec![value], false),
            _ => function("max", vec![value], false),
        }
    };
    Ok(cast(
        result,
        "string",
        expression::cast::EvalMode::Unspecified,
    ))
}

/// A column of a `describe` or `summary` result: a nullable string.
fn summary_field(name: &str) -> Field {
    Field::new(name, arrow_schema::DataType::Utf8, true)
}

/// A `summary` column of the statistic names and one string column for each numeric or string
/// column of `input`. `checked` is set when the names are the caller's (`summary`): whether a
/// repeated one keeps the last.
async fn summary(
    run: &mut Run<'_>,
    input: &pb::Relation,
    statistics: &[String],
    checked: Option<bool>,
) -> Result<RecordBatch, KrishivError> {
    let schema = run.frame(|| input.clone()).await?.schema_boxed().await?;
    let mut columns = Vec::new();
    for field in schema.fields() {
        let string = match SparkType::from_arrow_field(field)? {
            SparkType::String | SparkType::CollatedString(_) => true,
            SparkType::Byte
            | SparkType::Short
            | SparkType::Integer
            | SparkType::Long
            | SparkType::Float
            | SparkType::Double
            | SparkType::Decimal(_) => false,
            _ => continue,
        };
        columns.push((field.name().clone(), string));
    }
    if let Some(last_wins) = checked
        && !columns.is_empty()
    {
        check_names(statistics, last_wins)?;
    }
    let case_sensitive = run
        .entry
        .session()
        .conf()
        .get("spark.sql.caseSensitive")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    // Spark reads each column by name, so two of one name are ambiguous.
    let fold = |name: &str| {
        if case_sensitive {
            name.to_owned()
        } else {
            name.to_lowercase()
        }
    };
    let mut seen = HashSet::new();
    for (name, _) in &columns {
        if !seen.insert(fold(name)) {
            let part = quoted(name);
            return Err(AmbiguousReference {
                reference_names: format!("[{part}, {part}]"),
                name: part,
            }
            .into());
        }
    }
    if seen.contains(&fold("summary")) {
        return Err(unsupported(
            "describe or summary of a column named `summary` (the result would name two columns \
             alike)",
        ));
    }
    if run.memo.schema_only {
        let mut fields = vec![summary_field("summary")];
        fields.extend(columns.iter().map(|(name, _)| summary_field(name)));
        return Ok(RecordBatch::new_empty(Arc::new(Schema::new(fields))));
    }
    let width = columns.len();
    // The result has one cell per statistic and column; refuse a size no response could hold
    // before anything of that size is allocated.
    let Some(cell_count) = statistics
        .len()
        .checked_mul(width)
        .filter(|n| *n <= MAX_SUMMARY_CELLS)
    else {
        return Err(unsupported(
            "describe or summary with too many statistics and columns (the result is capped in cells)",
        ));
    };
    let mut cells: Vec<Option<String>> = vec![None; cell_count];
    // The engine takes no `approx_count_distinct` beside `DISTINCT` aggregates, so
    // `count_distinct` is aggregated on its own.
    for distinct in [false, true] {
        let mut places = Vec::new();
        let mut aggregates = Vec::new();
        for (i, statistic) in statistics.iter().enumerate() {
            if statistic.eq_ignore_ascii_case("count_distinct") != distinct {
                continue;
            }
            for (j, (name, string)) in columns.iter().enumerate() {
                let place = i * width + j;
                places.push(place);
                aggregates.push(alias(
                    aggregate(statistic, name, *string)?,
                    &format!("c{place}"),
                ));
            }
        }
        if aggregates.is_empty() {
            continue;
        }
        let batches = run
            .frame(|| grouped(input.clone(), Vec::new(), aggregates))
            .await?
            .collect_boxed()
            .await?;
        let Some(row) = batches.iter().find(|b| b.num_rows() > 0) else {
            return Err(InternalError {
                message: "a global aggregate returned no row".to_owned(),
            }
            .into());
        };
        for (array, place) in row.columns().iter().zip(places) {
            if let Some(cell) = cells.get_mut(place) {
                *cell = text(array, 0)?;
            }
        }
    }
    let mut fields = vec![summary_field("summary")];
    let mut arrays: Vec<ArrayRef> = vec![Arc::new(StringArray::from_iter_values(statistics))];
    for (j, (name, _)) in columns.iter().enumerate() {
        fields.push(summary_field(name));
        let column: StringArray = (0..statistics.len())
            .map(|i| cells.get(i * width + j).cloned().flatten())
            .collect();
        arrays.push(Arc::new(column));
    }
    batch_of(fields, arrays)
}

/// Spark's `crossTabulate`: one row for each value of `col1`, one count column for each value of
/// `col2` in the order of their text; NULL reads `null`, and backquotes leave a column name.
async fn crosstab(
    run: &mut Run<'_>,
    input: &pb::Relation,
    col1: &str,
    col2: &str,
) -> Result<RecordBatch, KrishivError> {
    const KEY: &str = "__krishiv_crosstab_key";
    const LABEL: &str = "__krishiv_crosstab_label";
    let max = run
        .entry
        .session()
        .conf()
        .get("spark.sql.pivotMaxValues")
        .and_then(|v| v.trim().parse::<i32>().ok())
        .unwrap_or(DEFAULT_MAX_VALUES);
    let or_null = |column: &str, value: pb::Expression| {
        function(
            "when",
            vec![
                function("isnull", vec![attribute(column)], false),
                string("null"),
                value,
            ],
            false,
        )
    };
    let as_text = |column: &str| {
        cast(
            attribute(column),
            "string",
            expression::cast::EvalMode::Unspecified,
        )
    };
    let key = or_null(col1, as_text(col1));
    let label = or_null(
        col2,
        function(
            "regexp_replace",
            vec![as_text(col2), string("`"), string("")],
            false,
        ),
    );
    let pairs = super::deep(|| {
        Deep::new(project(
            input.clone(),
            vec![alias(key, KEY), alias(label, LABEL)],
        ))
    })?;
    let pairs = pairs.get().ok_or_else(gone)?;
    let columns = max.min(MAX_CROSSTAB_COLUMNS);
    let labels = run
        .frame(|| {
            limit(
                distinct(project(pairs.clone(), vec![attribute(LABEL)])),
                columns.saturating_add(1),
            )
        })
        .await?
        .collect_boxed()
        .await?;
    let mut held = 0;
    let mut values = Vec::new();
    for batch in &labels {
        let Some(array) = batch.columns().first() else {
            continue;
        };
        for row in 0..array.len() {
            let value = text(array, row)?;
            hold(&mut held, value.as_deref())?;
            values.extend(value);
        }
    }
    if i64::try_from(values.len()).unwrap_or(i64::MAX) > i64::from(max) {
        return Err(LegacyErrorTemp1324 {
            pivot_column: col2.to_owned(),
            max_values: max.to_string(),
            config: "spark.sql.pivotMaxValues".to_owned(),
        }
        .into());
    }
    if i64::try_from(values.len()).unwrap_or(i64::MAX) > i64::from(columns) {
        return Err(unsupported(&format!(
            "a crosstab of more than {MAX_CROSSTAB_COLUMNS} distinct values of the second column"
        )));
    }
    // Spark sorts the values as their UTF-8 bytes.
    values.sort_unstable();
    let key_name = format!("{col1}_{col2}");
    if values.contains(&key_name) {
        return Err(unsupported(
            "a crosstab whose value of the second column is the name of the first column (the \
             result would name two columns alike)",
        ));
    }
    let counts: Vec<pb::Expression> = values
        .iter()
        .enumerate()
        .map(|(i, value)| {
            let matches = function("==", vec![attribute(LABEL), string(value)], false);
            let one = literal(expression::literal::LiteralType::Integer(1));
            alias(
                function(
                    "count",
                    vec![function("when", vec![matches, one], false)],
                    false,
                ),
                &format!("c{i}"),
            )
        })
        .collect();
    // One row past the most the cells allow tells a result that is too large.
    let max_rows = crosstab_rows(values.len());
    let one_more = i32::try_from(max_rows.saturating_add(1)).unwrap_or(i32::MAX);
    let batches = run
        .frame(|| {
            limit(
                grouped(pairs.clone(), vec![attribute(KEY)], counts),
                one_more,
            )
        })
        .await?
        .collect_boxed()
        .await?;
    if batches.iter().map(RecordBatch::num_rows).sum::<usize>() > max_rows {
        return Err(unsupported(&format!(
            "a crosstab of more than {MAX_CROSSTAB_CELLS} cells (distinct values of the first \
             column times one more than those of the second)"
        )));
    }
    let mut keys = Vec::new();
    let mut columns = vec![Vec::new(); values.len()];
    for batch in &batches {
        let Some((first, rest)) = batch.columns().split_first() else {
            continue;
        };
        for row in 0..batch.num_rows() {
            let key = text(first, row)?;
            hold(&mut held, key.as_deref())?;
            keys.push(key);
        }
        for (column, array) in columns.iter_mut().zip(rest) {
            let Some(array) = array.as_primitive_opt::<Int64Type>() else {
                return Err(InternalError {
                    message: "a crosstab count that is not a long".to_owned(),
                }
                .into());
            };
            column.extend(array.values().iter().copied());
        }
    }
    let mut fields = vec![Field::new(key_name, arrow_schema::DataType::Utf8, true)];
    let mut arrays: Vec<ArrayRef> = vec![Arc::new(StringArray::from(keys))];
    for (value, column) in values.into_iter().zip(columns) {
        fields.push(Field::new(value, arrow_schema::DataType::Int64, false));
        arrays.push(Arc::new(Int64Array::from(column)));
    }
    batch_of(fields, arrays)
}

/// The most probabilities times columns of one `approxQuantile`, which is held in memory.
const MAX_QUANTILES: usize = 1_000_000;

/// The `percentile_approx` accuracy of a relative error, as Spark 4.1 and 4.2 round it.
fn accuracy(relative_error: f64) -> i32 {
    if relative_error == 0.0 {
        return i32::MAX;
    }
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a float cast saturates, which is Spark's cap at Int.MaxValue"
    )]
    let accuracy = (1.0 / relative_error).ceil() as i32;
    accuracy
}

/// `value` as Java prints a double (for Spark's messages).
fn java_text(value: f64) -> String {
    if value.is_infinite() {
        let sign = if value < 0.0 { "-" } else { "" };
        return format!("{sign}Infinity");
    }
    let magnitude = value.abs();
    if magnitude != 0.0 && !(1e-3..1e7).contains(&magnitude) && value.is_finite() {
        // Java's `Double.toString` writes `9.0E-5` and `1.0E10`.
        let text = format!("{value:e}");
        let (mantissa, exponent) = text.split_once('e').unwrap_or((&text, "0"));
        let point = if mantissa.contains('.') { "" } else { ".0" };
        return format!("{mantissa}{point}E{exponent}");
    }
    format!("{value:?}")
}

fn requirement(message: String) -> KrishivError {
    KrishivStatisticsRequirement { message }.into()
}

/// `t` as Scala prints a Spark type (Spark's message for a column that is not numeric).
fn scala_type(t: &SparkType) -> String {
    match t {
        SparkType::YearMonthInterval { start, end } => {
            format!("YearMonthIntervalType({},{})", *start as u8, *end as u8)
        }
        SparkType::DayTimeInterval { start, end } => {
            format!("DayTimeIntervalType({},{})", *start as u8, *end as u8)
        }
        SparkType::Array(a) => {
            format!(
                "ArrayType({},{})",
                scala_type(a.element_type()),
                a.contains_null()
            )
        }
        SparkType::Struct(s) => {
            let fields: Vec<String> = s
                .fields()
                .iter()
                .map(|f| {
                    format!(
                        "StructField({},{},{})",
                        f.name(),
                        scala_type(f.data_type()),
                        f.nullable()
                    )
                })
                .collect();
            format!("StructType({})", fields.join(","))
        }
        SparkType::Null => "NullType".to_owned(),
        SparkType::TimestampNtz => "TimestampNTZType".to_owned(),
        SparkType::String | SparkType::CollatedString(_) => "StringType".to_owned(),
        other => format!("{other:?}Type"),
    }
}

/// Spark's `multipleApproxQuantiles` (4.1 and 4.2): one row holding, for each column, the
/// `approx_percentile` of its values as doubles without NULL and NaN; a column with no such
/// value answers an empty list.
async fn approx_quantile(
    run: &mut Run<'_>,
    input: &pb::Relation,
    columns: &[String],
    probabilities: &[f64],
    relative_error: f64,
) -> Result<RecordBatch, KrishivError> {
    // The columns resolve before anything else is checked.
    let types = if columns.is_empty() {
        Vec::new()
    } else {
        let selected = |names: &mut dyn Iterator<Item = &String>| {
            project(input.clone(), names.map(|c| attribute(c)).collect())
        };
        let schema = run
            .frame(|| selected(&mut columns.iter()))
            .await?
            .schema_boxed()
            .await?;
        // Spark reads each column again from the selected ones, by the name the client wrote:
        // a nested field (`st.x`, selected as `x`) does not resolve there.
        let mut seen = HashSet::new();
        let unique: Vec<&String> = columns.iter().filter(|c| seen.insert(*c)).collect();
        run.frame(|| {
            project(
                selected(&mut columns.iter()),
                unique.iter().map(|c| attribute(c)).collect(),
            )
        })
        .await?
        .schema_boxed()
        .await?;
        schema
            .fields()
            .iter()
            .map(|f| SparkType::from_arrow_field(f))
            .collect::<Result<Vec<_>, _>>()?
    };
    // NaN is refused too: Spark's `require(relativeError >= 0)` is false for it.
    if relative_error.is_nan() || relative_error < 0.0 {
        return Err(requirement(format!(
            "Relative Error must be non-negative but got {}",
            java_text(relative_error)
        )));
    }
    if !probabilities.iter().all(|p| (0.0..=1.0).contains(p)) {
        return Err(requirement(
            "percentile should be in the range [0.0, 1.0]".to_owned(),
        ));
    }
    for (name, t) in columns.iter().zip(&types) {
        if !matches!(
            t,
            SparkType::Byte
                | SparkType::Short
                | SparkType::Integer
                | SparkType::Long
                | SparkType::Float
                | SparkType::Double
                | SparkType::Decimal(_)
        ) {
            return Err(requirement(format!(
                "Quantile calculation for column {name} with data type {} is not supported.",
                scala_type(t)
            )));
        }
    }
    let accuracy = accuracy(relative_error);
    if accuracy <= 0 {
        let array: Vec<String> = probabilities
            .iter()
            .map(|p| format!("{}D", java_text(*p)))
            .collect();
        return Err(DatatypeMismatchValueOutOfRange {
            sql_expr: format!(
                "\"approx_percentile(value, ARRAY({}), {accuracy})\"",
                array.join(", ")
            ),
            expr_name: "accuracy".to_owned(),
            value_range: "(0, 2147483647]".to_owned(),
            current_value: format!("{accuracy}L"),
        }
        .into());
    }
    if probabilities
        .len()
        .checked_mul(columns.len())
        .is_none_or(|n| n > MAX_QUANTILES)
    {
        return Err(unsupported(
            "approxQuantile with too many probabilities and columns (the result is capped)",
        ));
    }
    let mut quantiles = ListBuilder::new(ListBuilder::new(Float64Builder::new()));
    if !run.memo.schema_only {
        // One aggregate over the input, one `percentile_approx` for each column (Spark's
        // `multipleApproxQuantiles`): the input is read once, so a non-deterministic source gives
        // every column the same rows. A column's null and NaN are made NULL on its own.
        let aggregates: Vec<pb::Expression> = columns
            .iter()
            .enumerate()
            .map(|(i, column)| {
                let value = cast(
                    attribute(column),
                    "double",
                    expression::cast::EvalMode::Unspecified,
                );
                let unusable = function(
                    "or",
                    vec![
                        function("isnull", vec![value.clone()], false),
                        function("isnan", vec![value.clone()], false),
                    ],
                    false,
                );
                let usable = function(
                    "when",
                    vec![
                        unusable,
                        cast(
                            literal(expression::literal::LiteralType::Null(pb::DataType {
                                kind: Some(pb::data_type::Kind::Null(
                                    pb::data_type::Null::default(),
                                )),
                            })),
                            "double",
                            expression::cast::EvalMode::Unspecified,
                        ),
                        value,
                    ],
                    false,
                );
                let aggregate = if probabilities.is_empty() {
                    function("count", vec![usable], false)
                } else {
                    function(
                        "percentile_approx",
                        vec![
                            usable,
                            function(
                                "array",
                                probabilities
                                    .iter()
                                    .map(|p| literal(expression::literal::LiteralType::Double(*p)))
                                    .collect(),
                                false,
                            ),
                            literal(expression::literal::LiteralType::Integer(accuracy)),
                        ],
                        false,
                    )
                };
                alias(aggregate, &format!("q{i}"))
            })
            .collect();
        let batches = run
            .frame(|| grouped(input.clone(), Vec::new(), aggregates))
            .await?
            .collect_boxed()
            .await?;
        let Some(result) = batches.iter().find(|b| b.num_rows() > 0) else {
            return Err(InternalError {
                message: "a global aggregate returned no row".to_owned(),
            }
            .into());
        };
        for result in result.columns() {
            if probabilities.is_empty() {
                let values = result.as_primitive_opt::<Int64Type>();
                if values.is_none_or(|v| v.iter().flatten().any(|n| n > 0)) {
                    return Err(requirement(
                        "approxQuantile needs at least one probability".to_owned(),
                    ));
                }
            } else if !result.is_null(0) {
                let Some(list) = result.as_list_opt::<i32>() else {
                    return Err(InternalError {
                        message: "an approx_percentile of an array that is not a list".to_owned(),
                    }
                    .into());
                };
                let row = list.value(0);
                let Some(row) = row.as_primitive_opt::<Float64Type>() else {
                    return Err(InternalError {
                        message: "an approx_percentile of doubles that is not a double".to_owned(),
                    }
                    .into());
                };
                quantiles.values().values().append_slice(row.values());
            }
            quantiles.values().append(true);
        }
    }
    quantiles.append(true);
    let array: ArrayRef = Arc::new(quantiles.finish());
    let field = Field::new("approx_quantile", array.data_type().clone(), false);
    batch_of(vec![field], vec![array])
}

/// Counts `value` into the text a `crosstab` holds, refusing it past [`MAX_CROSSTAB_TEXT`].
fn hold(held: &mut usize, value: Option<&str>) -> Result<(), KrishivError> {
    *held = held.saturating_add(value.map_or(0, str::len));
    if *held > MAX_CROSSTAB_TEXT {
        return Err(unsupported(&format!(
            "a crosstab whose distinct values take more than {MAX_CROSSTAB_TEXT} bytes"
        )));
    }
    Ok(())
}

/// The most rows of a `crosstab` with `columns` count columns.
fn crosstab_rows(columns: usize) -> usize {
    MAX_CROSSTAB_CELLS / columns.saturating_add(1)
}

/// The string in `row` of a `string` column, in whichever carrier it arrives; `None` for NULL.
fn text(array: &ArrayRef, row: usize) -> Result<Option<String>, KrishivError> {
    if array.is_null(row) {
        return Ok(None);
    }
    match pivot_values::string_at(array.as_ref(), row)? {
        krishiv_plan::Literal::String(s) => Ok(Some(s)),
        _ => Err(InternalError {
            message: "a statistics value that is not a string".to_owned(),
        }
        .into()),
    }
}

fn batch_of(fields: Vec<Field>, arrays: Vec<ArrayRef>) -> Result<RecordBatch, KrishivError> {
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|e| {
        InternalError {
            message: format!("a statistics result: {e}"),
        }
        .into()
    })
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

fn gone() -> KrishivError {
    InternalError {
        message: "a statistics request lost its input".to_owned(),
    }
    .into()
}

/// `name` as one identifier part.
fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn expr(expr_type: ExprType) -> pb::Expression {
    pb::Expression {
        common: None,
        expr_type: Some(expr_type),
    }
}

fn attribute(name: &str) -> pb::Expression {
    expr(ExprType::UnresolvedAttribute(
        expression::UnresolvedAttribute {
            unparsed_identifier: name.to_owned(),
            plan_id: None,
            is_metadata_column: None,
        },
    ))
}

fn literal(value: expression::literal::LiteralType) -> pb::Expression {
    expr(ExprType::Literal(expression::Literal {
        literal_type: Some(value),
        ..Default::default()
    }))
}

fn string(value: &str) -> pb::Expression {
    literal(expression::literal::LiteralType::String(value.to_owned()))
}

fn function(name: &str, arguments: Vec<pb::Expression>, distinct: bool) -> pb::Expression {
    expr(ExprType::UnresolvedFunction(
        expression::UnresolvedFunction {
            function_name: name.to_owned(),
            arguments,
            is_distinct: distinct,
            ..Default::default()
        },
    ))
}

fn cast(value: pb::Expression, to: &str, mode: expression::cast::EvalMode) -> pb::Expression {
    expr(ExprType::Cast(Box::new(expression::Cast {
        expr: Some(Box::new(value)),
        eval_mode: mode as i32,
        cast_to_type: Some(expression::cast::CastToType::TypeStr(to.to_owned())),
    })))
}

fn alias(value: pb::Expression, name: &str) -> pb::Expression {
    expr(ExprType::Alias(Box::new(expression::Alias {
        expr: Some(Box::new(value)),
        name: vec![name.to_owned()],
        metadata: None,
    })))
}

fn relation(rel_type: RelType) -> pb::Relation {
    pb::Relation {
        common: None,
        rel_type: Some(rel_type),
    }
}

fn project(input: pb::Relation, expressions: Vec<pb::Expression>) -> pb::Relation {
    relation(RelType::Project(Box::new(pb::Project {
        input: Some(Box::new(input)),
        expressions,
    })))
}

fn distinct(input: pb::Relation) -> pb::Relation {
    relation(RelType::Deduplicate(Box::new(pb::Deduplicate {
        input: Some(Box::new(input)),
        column_names: Vec::new(),
        all_columns_as_keys: Some(true),
        within_watermark: None,
    })))
}

fn limit(input: pb::Relation, rows: i32) -> pb::Relation {
    relation(RelType::Limit(Box::new(pb::Limit {
        input: Some(Box::new(input)),
        limit: rows,
    })))
}

/// `input.groupBy(keys).agg(aggregates)`.
fn grouped(
    input: pb::Relation,
    keys: Vec<pb::Expression>,
    aggregates: Vec<pb::Expression>,
) -> pb::Relation {
    relation(RelType::Aggregate(Box::new(pb::Aggregate {
        input: Some(Box::new(input)),
        group_type: pb::aggregate::GroupType::Groupby as i32,
        grouping_expressions: keys,
        aggregate_expressions: aggregates,
        ..Default::default()
    })))
}

#[cfg(test)]
mod tests {
    use super::{MAX_CROSSTAB_TEXT, accuracy, crosstab_rows, hex_double, hold, java_double};

    #[test]
    fn a_hexadecimal_double_is_rounded_once_as_java_rounds_it() {
        for (text, bits) in [
            ("1p0", 1f64.to_bits()),
            ("1.8p1", 3f64.to_bits()),
            ("0.0000000000001p-1022", 1),
            ("1p-1074", 1),
            // Ties go to the even neighbour, a sticky bit past the kept ones breaks them.
            ("1p-1075", 0),
            ("1.000000000000000001p-1075", 1),
            ("2.8p-1074", 2),
            ("3.8p-1074", 4),
            ("2.8000000000000004p-1074", 3),
            ("1p-1200", 0),
            ("1.fffffffffffff7p1023", f64::MAX.to_bits()),
            ("1.fffffffffffff8p1023", f64::INFINITY.to_bits()),
            ("1.00000000000008p0", 1f64.to_bits()),
            (
                "1.000000000000080000000001p0",
                (1.0 + f64::EPSILON).to_bits(),
            ),
        ] {
            assert_eq!(hex_double(text).map(f64::to_bits), Some(bits), "{text}");
        }
    }

    #[test]
    fn a_percentile_reads_the_numbers_java_reads() {
        for (text, value) in [
            (" 5 ", 5.0),
            ("1d", 1.0),
            ("0.5f", 0.5),
            ("5D ", 5.0),
            ("+5", 5.0),
            ("5.", 5.0),
            (".5e1", 5.0),
            // Hexadecimal text, as Spark 4.2.0 reads these in `summary`.
            ("0x1.9p5", 50.0),
            ("0X32P0", 50.0),
            ("0x32p+0d", 50.0),
            (" 0x32p0F ", 50.0),
            ("0x.64p7", 50.0),
            ("0x32.p0", 50.0),
            ("+0x32p0", 50.0),
            ("0x1.9P+5D", 50.0),
            ("-0x0p0", 0.0),
            ("0x0p99999999999999999999", 0.0),
            ("-0x1p-99999999999", 0.0),
            ("0x1p99999999999", f64::INFINITY),
            ("0x1p-1074", f64::from_bits(1)),
            ("0x20000000000001p0", 9_007_199_254_740_992.0),
            ("0x200000000000010000001p-28", 9_007_199_254_740_994.0),
            ("-Infinity", f64::NEG_INFINITY),
            ("Infinity", f64::INFINITY),
        ] {
            assert_eq!(java_double(text), Some(value), "{text:?}");
        }
        assert!(java_double("NaN").is_some_and(f64::is_nan));
        for text in [
            "",
            "x",
            "nan",
            "inf",
            "infinity",
            "1_0",
            "5 d",
            "--5",
            "0x32",
            "0x.p1",
            "0xp1",
            "0x32p",
            "0x32p0x",
            "0x_32p0",
            "0x1.2.3p0",
            "0x1p+",
            "0x1p1.0",
        ] {
            assert_eq!(java_double(text), None, "{text:?}");
        }
    }

    #[test]
    fn a_relative_error_rounds_up_to_an_accuracy() {
        for (error, expected) in [
            (0.0, i32::MAX),
            (-0.0, i32::MAX),
            (1e-12, i32::MAX),
            (0.01, 100),
            (0.03, 34),
            (0.3, 4),
            (0.7, 2),
            (1.5, 1),
            (f64::INFINITY, 0),
        ] {
            assert_eq!(accuracy(error), expected, "{error}");
        }
    }

    #[test]
    fn a_crosstab_holds_at_most_its_text() {
        let mut held = MAX_CROSSTAB_TEXT - 2;
        assert!(hold(&mut held, None).is_ok());
        assert!(hold(&mut held, Some("ab")).is_ok());
        assert!(hold(&mut held, Some("c")).is_err());
    }

    #[test]
    fn a_crosstab_holds_at_most_its_cells() {
        assert_eq!(crosstab_rows(0), 10_000_000);
        assert_eq!(crosstab_rows(999), 10_000);
        assert_eq!(crosstab_rows(100_000), 99);
    }
}
