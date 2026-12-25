// SPDX-License-Identifier: Apache-2.0
//! `count`, `min` and `max` of a whole table answered from its metadata (0.4 F5-MD,
//! `krishiv.optimizer.metadataAnswers`).
//!
//! [`Planner::metadata_answer`] recognises an `Aggregate` without grouping keys over a scan, or
//! over projections of plain columns of one, and asks the table ([`TableProvider::answer`])
//! for every aggregate at once. A filter directly over the scan goes with the question
//! ([`PartitionFilter`]): a table answers when it reads only partition columns. With an answer
//! the plan is a projection of the values over one row; without one (a shape, a type or a file
//! the metadata cannot prove) the query scans as before. Nothing here reads a file, and nothing
//! here raises: "cannot tell", a filter that raises on a partition value included, is `None`.
//!
//! What never matches: a filter that is not deterministic or runs a subquery or Python, a
//! `FILTER` clause, a computed column, `_metadata`, a sample, a shared subplan (it is planned
//! once for all its readers, behind a `CteRef`), and anything under a security barrier. Only a caller that reads asks
//! ([`PlanningContext::with_metadata_answers`](super::PlanningContext::with_metadata_answers)).

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal32Type, Decimal64Type, Decimal128Type, Int8Type, Int16Type, Int32Type,
    Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Schema, SchemaRef};
use krishiv_common::config::{Config, ConfigValue, METADATA_ANSWERS};
use krishiv_plan::{
    AttrId, Expr, ExprNode, FunctionId, FunctionKind, Literal, LogicalPlan, PlanNode, ResolvedExpr,
    ResolvedFunction,
};
use krishiv_types::DataType;

use super::build::{Planned, Planner, one_row, source_name, with_columns_of};
use super::eval::{Compiled, EvalEnv};
use super::explain::ExplainNode;
use super::python_udf::has_python_udf;
use super::subquery::has_subquery;
use crate::error::Result;
use crate::operators::Predicate;
use crate::physical::{Values, compile_all};

/// The table column behind each attribute, and whether it kept its name.
type Columns = HashMap<AttrId, (String, bool)>;

/// What [`scanned_columns`] finds under an aggregate.
struct Scanned<'a> {
    scan: &'a krishiv_plan::Scan,
    columns: Columns,
    /// The filter directly over the scan.
    filter: Option<&'a Arc<Expr>>,
}

/// Which shapes are answered (`krishiv.optimizer.metadataAnswers`, other than `off`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnswerMode {
    /// Those Spark answers with the same table format.
    Spark,
    /// Also the others the metadata proves.
    All,
}

impl AnswerMode {
    pub(super) fn of(config: &Config) -> Option<Self> {
        match config.get(&METADATA_ANSWERS).and_then(ConfigValue::as_str) {
            Some("spark") => Some(Self::Spark),
            Some("all") => Some(Self::All),
            _ => None,
        }
    }
}

/// One aggregate over all rows of a table. Columns are top-level columns, by name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetadataAggregate {
    /// `count(*)`.
    Rows,
    /// `count(column)`.
    Count(String),
    /// `min(column)`, of the column's type.
    Min(String, DataType),
    /// `max(column)`, of the column's type.
    Max(String, DataType),
}

impl MetadataAggregate {
    /// The column it reads, if any.
    #[must_use]
    pub fn column(&self) -> Option<&str> {
        match self {
            Self::Rows => None,
            Self::Count(c) | Self::Min(c, _) | Self::Max(c, _) => Some(c),
        }
    }
}

/// What the planner asks a table ([`TableProvider::answer`](super::TableProvider::answer)).
#[derive(Clone, Debug)]
pub struct MetadataQuestion {
    /// Which shapes may be answered.
    pub mode: AnswerMode,
    /// The aggregates, all of which must be answered.
    pub aggregates: Vec<MetadataAggregate>,
    /// Whether each output is a bare aggregate call over a column that kept its name.
    /// delta-spark answers only those.
    pub bare: bool,
    /// Only the rows this keeps are aggregated.
    pub filter: Option<PartitionFilter>,
}

impl MetadataQuestion {
    /// Whether the filter, if any, reads only columns `is_partition` names: then it keeps or
    /// drops whole files.
    pub fn filters_files(&self, is_partition: impl Fn(&str) -> bool) -> bool {
        self.filter
            .as_ref()
            .is_none_or(|f| f.schema.fields().iter().all(|c| is_partition(c.name())))
    }

    /// Whether the rows of a file whose partition column `name` holds the one value of
    /// `value(name)` pass the filter. `None`: it could not be evaluated.
    pub fn keeps(&self, value: impl Fn(&str) -> Option<ArrayRef>) -> Option<bool> {
        self.filter.as_ref().map_or(Some(true), |f| f.keeps(value))
    }
}

/// The filter of a [`MetadataQuestion`], evaluated as the scan's `Filter` evaluates it, on one
/// row of partition values per file.
#[derive(Clone, Debug)]
pub struct PartitionFilter {
    /// The table columns it reads.
    schema: SchemaRef,
    predicate: Compiled,
}

impl PartitionFilter {
    /// `predicate` over the rows of `scan`, whose table has the columns `table`. `None` when it is
    /// not deterministic, or runs a subquery or Python.
    fn new(
        predicate: &Expr,
        scan: &krishiv_plan::Scan,
        table: &Schema,
        env: &EvalEnv,
    ) -> Option<Self> {
        if !krishiv_plan::is_deterministic(predicate)
            || has_subquery(predicate)
            || has_python_udf(predicate)
        {
            return None;
        }
        let read = with_columns_of(Some(HashSet::new()), predicate)?;
        let mut layout = Vec::new();
        let mut fields = Vec::new();
        for c in scan.output.iter().filter(|c| read.contains(&c.id)) {
            layout.push(c.id);
            fields.push(Arc::clone(
                table.fields().iter().find(|f| *f.name() == c.name)?,
            ));
        }
        let schema = Arc::new(Schema::new(fields));
        let values = Values {
            env,
            subqueries: &[],
        };
        let predicate = compile_all(&[predicate], &layout, &schema, &values)
            .ok()?
            .pop()?;
        Some(Self {
            schema,
            predicate: Compiled(predicate),
        })
    }

    /// `None` when it raises on these values: the query then scans, and the scan raises (or not,
    /// for a file without a row).
    fn keeps(&self, value: impl Fn(&str) -> Option<ArrayRef>) -> Option<bool> {
        let columns = self
            .schema
            .fields()
            .iter()
            .map(|f| value(f.name()))
            .collect::<Option<Vec<_>>>()?;
        let one = RecordBatchOptions::new().with_row_count(Some(1));
        let row =
            RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &one).ok()?;
        let kept = Predicate::evaluate(&self.predicate, &row).ok()?;
        (kept.len() == 1).then(|| kept.is_valid(0) && kept.value(0))
    }
}

/// A table's answer to a [`MetadataQuestion`].
#[derive(Clone, Debug, PartialEq)]
pub struct MetadataAnswer {
    /// One value per aggregate, in order.
    pub values: Vec<Literal>,
    /// How many data files a scan would have read.
    pub files: usize,
}

impl MetadataAnswer {
    /// This answer, with the aggregates it lacks answered by `values`: one per aggregate of the
    /// question, `None` where this answer has the next value.
    #[must_use]
    pub fn complete(self, values: Vec<Option<Literal>>) -> Option<Self> {
        let mut folded = self.values.into_iter();
        let values = values
            .into_iter()
            .map(|v| v.or_else(|| folded.next()))
            .collect::<Option<_>>()?;
        Some(Self { values, ..self })
    }
}

/// Folds a table's files into an answer about its rows and partition columns.
#[derive(Debug)]
pub struct PartitionFold<'a> {
    aggregates: &'a [MetadataAggregate],
    counts: Vec<i64>,
    bounds: Vec<Option<Literal>>,
    files: usize,
}

impl<'a> PartitionFold<'a> {
    /// No file yet: counts are 0, bounds NULL.
    #[must_use]
    pub fn new(aggregates: &'a [MetadataAggregate]) -> Self {
        Self {
            aggregates,
            counts: vec![0; aggregates.len()],
            bounds: vec![None; aggregates.len()],
            files: 0,
        }
    }

    /// Adds a file of `rows` live rows, whose partition column `name` holds the one value of
    /// `value(name)`. `None`: the question has no answer (the column is not a partition
    /// column, its type has no order here, or a count overflows). A file without a live row
    /// adds nothing.
    pub fn file(&mut self, rows: u64, value: impl Fn(&str) -> Option<ArrayRef>) -> Option<()> {
        self.files += 1;
        if rows == 0 {
            return Some(());
        }
        let rows = i64::try_from(rows).ok()?;
        for ((a, count), bound) in self
            .aggregates
            .iter()
            .zip(&mut self.counts)
            .zip(&mut self.bounds)
        {
            match a {
                MetadataAggregate::Rows => *count = count.checked_add(rows)?,
                MetadataAggregate::Count(c) => {
                    if !value(c)?.is_null(0) {
                        *count = count.checked_add(rows)?;
                    }
                }
                MetadataAggregate::Min(c, t) => {
                    tighten(bound, &value(c)?, t, Ordering::Less)?;
                }
                MetadataAggregate::Max(c, t) => {
                    tighten(bound, &value(c)?, t, Ordering::Greater)?;
                }
            }
        }
        Some(())
    }

    /// The answer over the files added.
    #[must_use]
    pub fn finish(self) -> MetadataAnswer {
        let values = self
            .aggregates
            .iter()
            .zip(self.counts)
            .zip(self.bounds)
            .map(|((a, count), bound)| match a {
                MetadataAggregate::Rows | MetadataAggregate::Count(_) => Literal::Long(count),
                MetadataAggregate::Min(_, t) | MetadataAggregate::Max(_, t) => {
                    bound.unwrap_or_else(|| Literal::Null(Some(t.clone())))
                }
            })
            .collect();
        MetadataAnswer {
            values,
            files: self.files,
        }
    }
}

/// Replaces `bound` by `value`'s one value when that is `wanted` of it. A NULL changes nothing.
fn tighten(
    bound: &mut Option<Literal>,
    value: &ArrayRef,
    t: &DataType,
    wanted: Ordering,
) -> Option<()> {
    if value.len() != 1 {
        return None;
    }
    if value.is_null(0) {
        return Some(());
    }
    let v = literal(value, t)?;
    let replace = match bound {
        None => true,
        Some(b) => compare(&v, b)? == wanted,
    };
    if replace {
        *bound = Some(v);
    }
    Some(())
}

/// The first value of `a` as a literal of type `t`, for the types with an exact order here: no
/// floating point (`-0.0`, `NaN`), no collated string.
fn literal(a: &ArrayRef, t: &DataType) -> Option<Literal> {
    let micros = || Some(a.as_primitive_opt::<TimestampMicrosecondType>()?.value(0));
    Some(match t {
        DataType::Boolean => Literal::Boolean(a.as_boolean_opt()?.value(0)),
        DataType::Byte => Literal::Byte(a.as_primitive_opt::<Int8Type>()?.value(0)),
        DataType::Short => Literal::Short(a.as_primitive_opt::<Int16Type>()?.value(0)),
        DataType::Integer => Literal::Integer(a.as_primitive_opt::<Int32Type>()?.value(0)),
        DataType::Long => Literal::Long(a.as_primitive_opt::<Int64Type>()?.value(0)),
        DataType::Date => Literal::Date(a.as_primitive_opt::<Date32Type>()?.value(0)),
        DataType::Timestamp => Literal::Timestamp(micros()?),
        DataType::TimestampNtz => Literal::TimestampNtz(micros()?),
        DataType::Decimal(d) => {
            // The unscaled value means the literal's only at the same scale.
            let same = |s: i8| i16::from(s) == i16::from(d.scale());
            let unscaled = match a.data_type() {
                arrow_schema::DataType::Decimal32(_, s) if same(*s) => {
                    i128::from(a.as_primitive_opt::<Decimal32Type>()?.value(0))
                }
                arrow_schema::DataType::Decimal64(_, s) if same(*s) => {
                    i128::from(a.as_primitive_opt::<Decimal64Type>()?.value(0))
                }
                arrow_schema::DataType::Decimal128(_, s) if same(*s) => {
                    a.as_primitive_opt::<Decimal128Type>()?.value(0)
                }
                _ => return None,
            };
            Literal::Decimal {
                unscaled,
                data_type: *d,
            }
        }
        DataType::String => Literal::String(match a.data_type() {
            arrow_schema::DataType::Utf8View => a.as_string_view_opt()?.value(0).to_owned(),
            _ => a.as_string_opt::<i32>()?.value(0).to_owned(),
        }),
        DataType::Binary => Literal::Binary(match a.data_type() {
            arrow_schema::DataType::BinaryView => a.as_binary_view_opt()?.value(0).to_vec(),
            _ => a.as_binary_opt::<i32>()?.value(0).to_vec(),
        }),
        _ => return None,
    })
}

/// The order of two literals [`literal`] made of one type.
pub(super) fn compare(a: &Literal, b: &Literal) -> Option<Ordering> {
    Some(match (a, b) {
        (Literal::Boolean(a), Literal::Boolean(b)) => a.cmp(b),
        (Literal::Byte(a), Literal::Byte(b)) => a.cmp(b),
        (Literal::Short(a), Literal::Short(b)) => a.cmp(b),
        (Literal::Integer(a), Literal::Integer(b)) | (Literal::Date(a), Literal::Date(b)) => {
            a.cmp(b)
        }
        (Literal::Long(a), Literal::Long(b))
        | (Literal::Timestamp(a), Literal::Timestamp(b))
        | (Literal::TimestampNtz(a), Literal::TimestampNtz(b)) => a.cmp(b),
        (
            Literal::Decimal {
                unscaled: a,
                data_type: s,
            },
            Literal::Decimal {
                unscaled: b,
                data_type: t,
            },
        ) if s == t => a.cmp(b),
        // `String`'s order is its UTF-8 bytes', as `UTF8_BINARY`'s.
        (Literal::String(a), Literal::String(b)) => a.cmp(b),
        (Literal::Binary(a), Literal::Binary(b)) => a.cmp(b),
        _ => return None,
    })
}

impl Planner<'_> {
    /// The plan of the global aggregate `aggregates` over `input` when the table's metadata
    /// answers all of it; `None`: plan the scan.
    pub(super) fn metadata_answer(
        &mut self,
        input: &Arc<LogicalPlan>,
        aggregates: &[Arc<Expr>],
    ) -> Result<Option<Planned>> {
        if !self.cx.metadata_answers || self.barriers > 0 {
            return Ok(None);
        }
        let Some(mode) = AnswerMode::of(&self.cx.config) else {
            return Ok(None);
        };
        let Some(Scanned {
            scan,
            columns,
            filter,
        }) = scanned_columns(input)
        else {
            return Ok(None);
        };
        let Some((calls, mut question)) = question(mode, &columns, aggregates) else {
            return Ok(None);
        };
        let provider = self.cx.tables.provider(scan)?;
        if let Some(predicate) = filter {
            // An error opening the scan is the scan's to raise.
            let Ok(factory) = provider.scan() else {
                return Ok(None);
            };
            question.filter =
                PartitionFilter::new(predicate, scan, &factory.table_schema(), &self.env);
            if question.filter.is_none() {
                return Ok(None);
            }
        }
        let Some(answer) = provider.answer(&question) else {
            return Ok(None);
        };
        if answer.values.len() != calls.len() {
            return Ok(None);
        }
        let mut outputs = Vec::with_capacity(aggregates.len());
        for e in aggregates {
            outputs.push(Arc::clone(e).transform_up(&mut |e| {
                let value = match &e.node {
                    ExprNode::Resolved(ResolvedExpr::Function(f)) => calls
                        .iter()
                        .position(|c| c == f)
                        .and_then(|i| answer.values.get(i)),
                    _ => None,
                };
                Ok::<_, krishiv_common::error::KrishivError>(match value {
                    Some(v) => Arc::new(Expr::new(ExprNode::Literal(v.clone()))),
                    None => e,
                })
            })?);
        }
        let mut row = one_row();
        row.explain = ExplainNode::leaf(
            "MetadataAnswer",
            format!(
                "{}, {} file{}, no data file read{}",
                source_name(scan),
                answer.files,
                if answer.files == 1 { "" } else { "s" },
                filter.map_or_else(String::new, |p| format!(", PartitionFilters: [{p}]")),
            ),
        );
        self.project(row, &outputs).map(Some)
    }
}

/// The scan under `plan` and the table column each attribute of `plan` is, when only projections
/// of plain columns, renumberings and a filter directly over the scan are between them; the flag
/// says it kept its name.
fn scanned_columns(plan: &Arc<LogicalPlan>) -> Option<Scanned<'_>> {
    match &plan.node {
        PlanNode::Scan(scan) if scan.metadata_column().is_none() => Some(Scanned {
            scan,
            columns: scan
                .output
                .iter()
                .map(|c| (c.id, (c.name.clone(), true)))
                .collect(),
            filter: None,
        }),
        PlanNode::Filter { input, predicate } if matches!(input.node, PlanNode::Scan(_)) => {
            Some(Scanned {
                filter: Some(predicate),
                ..scanned_columns(input)?
            })
        }
        PlanNode::Project { input, exprs } => {
            let below = scanned_columns(input)?;
            let mut columns = HashMap::with_capacity(exprs.len());
            for e in exprs {
                let (id, name, source) = match &e.node {
                    ExprNode::Resolved(ResolvedExpr::Column(c)) => (c.id, &c.name, c.id),
                    ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => {
                        let ExprNode::Resolved(ResolvedExpr::Column(c)) = &expr.node else {
                            return None;
                        };
                        (output.id, &output.name, c.id)
                    }
                    _ => return None,
                };
                let (column, kept) = below.columns.get(&source)?;
                columns.insert(id, (column.clone(), *kept && name == column));
            }
            Some(Scanned { columns, ..below })
        }
        // A table read twice in one query: the second read's attributes are the first's, renumbered.
        PlanNode::Shift { input, offset } => {
            let below = scanned_columns(input)?;
            let columns = below
                .columns
                .into_iter()
                .map(|(id, c)| Some((AttrId(id.0.checked_add(*offset)?), c)))
                .collect::<Option<_>>()?;
            Some(Scanned { columns, ..below })
        }
        _ => None,
    }
}

/// The distinct aggregate calls of `outputs`, and the question they make, when each is one the
/// metadata can answer.
fn question(
    mode: AnswerMode,
    columns: &Columns,
    outputs: &[Arc<Expr>],
) -> Option<(Vec<ResolvedFunction>, MetadataQuestion)> {
    let mut calls = Vec::new();
    let mut aggregates = Vec::new();
    let mut bare = true;
    for e in outputs {
        if has_subquery(e) {
            return None;
        }
        let call = match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => expr,
            _ => e,
        };
        bare &= aggregate_call(call).is_some();
        collect(call, columns, &mut calls, &mut aggregates, &mut bare)?;
    }
    (!calls.is_empty()).then_some((
        calls,
        MetadataQuestion {
            mode,
            aggregates,
            bare,
            filter: None,
        },
    ))
}

fn aggregate_call(e: &Expr) -> Option<&ResolvedFunction> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(f)) if f.kind == FunctionKind::Aggregate => {
            Some(f)
        }
        _ => None,
    }
}

/// Adds the calls inside `e`; `None` when one is not answerable.
fn collect(
    e: &Expr,
    columns: &Columns,
    calls: &mut Vec<ResolvedFunction>,
    aggregates: &mut Vec<MetadataAggregate>,
    bare: &mut bool,
) -> Option<()> {
    if let Some(f) = aggregate_call(e) {
        if !calls.contains(f) {
            aggregates.push(aggregate(f, columns, bare)?);
            calls.push(f.clone());
        }
        return Some(());
    }
    // A column outside a call belongs to no row of a global aggregate.
    if matches!(
        &e.node,
        ExprNode::Resolved(ResolvedExpr::Column(_) | ResolvedExpr::OuterColumn(_))
    ) {
        return None;
    }
    let mut all = Some(());
    e.for_each_child(&mut |c| {
        if all.is_some() {
            all = collect(c, columns, calls, aggregates, bare);
        }
    });
    all
}

fn aggregate(
    f: &ResolvedFunction,
    columns: &Columns,
    bare: &mut bool,
) -> Option<MetadataAggregate> {
    if f.filter.is_some() || !matches!(f.id, FunctionId::Registry { .. }) {
        return None;
    }
    let name = f.id.name();
    let [arg] = f.args.as_slice() else {
        return (name == "count" && f.args.is_empty() && !f.distinct)
            .then_some(MetadataAggregate::Rows);
    };
    if let (ExprNode::Literal(l), "count", false) = (&arg.node, name, f.distinct) {
        return (!matches!(l, Literal::Null(_))).then_some(MetadataAggregate::Rows);
    }
    let ExprNode::Resolved(ResolvedExpr::Column(c)) = &arg.node else {
        return None;
    };
    let (column, kept) = columns.get(&c.id)?;
    *bare &= *kept;
    let column = column.clone();
    match name {
        "count" if !f.distinct => Some(MetadataAggregate::Count(column)),
        "min" if f.data_type == c.data_type => {
            Some(MetadataAggregate::Min(column, f.data_type.clone()))
        }
        "max" if f.data_type == c.data_type => {
            Some(MetadataAggregate::Max(column, f.data_type.clone()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow_array::{Float64Array, Int32Array, StringArray};

    fn int(v: Option<i32>) -> Option<ArrayRef> {
        Some(Arc::new(Int32Array::from(vec![v])))
    }

    fn asked() -> Vec<MetadataAggregate> {
        let d = || "d".to_owned();
        vec![
            MetadataAggregate::Rows,
            MetadataAggregate::Count(d()),
            MetadataAggregate::Min(d(), DataType::Integer),
            MetadataAggregate::Max(d(), DataType::Integer),
        ]
    }

    #[test]
    fn no_file_counts_zero_and_bounds_null() {
        let asked = asked();
        let null = Literal::Null(Some(DataType::Integer));
        let answer = PartitionFold::new(&asked).finish();
        assert_eq!(
            answer.values,
            [Literal::Long(0), Literal::Long(0), null.clone(), null]
        );
        assert_eq!(answer.files, 0);
    }

    #[test]
    fn empty_files_and_null_values_give_no_bound() {
        let asked = asked();
        let mut fold = PartitionFold::new(&asked);
        fold.file(3, |_| int(Some(5))).expect("answered");
        // The largest and smallest values belong to files without a live row.
        fold.file(0, |_| int(Some(9))).expect("answered");
        fold.file(0, |_| int(Some(-9))).expect("answered");
        fold.file(2, |_| int(None)).expect("answered");
        fold.file(1, |_| int(Some(-1))).expect("answered");
        let answer = fold.finish();
        assert_eq!(
            answer.values,
            [
                Literal::Long(6),
                Literal::Long(4),
                Literal::Integer(-1),
                Literal::Integer(5)
            ]
        );
        assert_eq!(answer.files, 5);
    }

    #[test]
    fn what_has_no_exact_order_is_not_answered() {
        let min = |t| [MetadataAggregate::Min("d".to_owned(), t)];
        let double: ArrayRef = Arc::new(Float64Array::from(vec![-0.0]));
        assert!(
            PartitionFold::new(&min(DataType::Double))
                .file(1, |_| Some(Arc::clone(&double)))
                .is_none()
        );
        // A value of another type than the aggregate's.
        let text: ArrayRef = Arc::new(StringArray::from(vec!["1"]));
        assert!(
            PartitionFold::new(&min(DataType::Integer))
                .file(1, |_| Some(Arc::clone(&text)))
                .is_none()
        );
        // Not a partition column.
        assert!(
            PartitionFold::new(&min(DataType::Integer))
                .file(1, |_| None)
                .is_none()
        );
        // More rows than a BIGINT counts.
        let rows = [MetadataAggregate::Rows];
        let mut fold = PartitionFold::new(&rows);
        assert!(fold.file(u64::MAX, |_| None).is_none());
    }
}
