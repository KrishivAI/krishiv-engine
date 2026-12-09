// SPDX-License-Identifier: Apache-2.0

//! Variant pushdown into Parquet scans (design 0.4-VS1 §3; Spark 4.2's
//! `PushVariantIntoScan`): the `variant_get`, `try_variant_get` and casts of a
//! top-level variant column of a Parquet file scan become fields the scan
//! decodes ([`krishiv_io::VariantRequest`]), so the column is read as the
//! struct of those fields and the uses read struct fields instead.
//!
//! An operation is a `Project` over `Filter`s over the scan (pass one) or,
//! with no `Project` above, `Filter`s over the scan (pass two, where the whole
//! variant is also requested and a `Project` puts the variant columns back).
//! A scan that already carries requests is never rewritten again.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_io::{ColumnPath, VariantField, VariantFieldKind, VariantRequest};
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, CastMode, Expr, ExprNode, FunctionId, Literal, LogicalPlan,
    PlanNode, ReadSource, ResolvedExpr, Scan,
};
use krishiv_types::{DataType, StructField, StructType};

use crate::Statistics;
use crate::dag;

/// The time zone of a whole-variant request (Spark's `fullVariant`).
const FULL_VARIANT_ZONE: &str = "UTC";

/// Rewrites every eligible operation of `root`; `time_zone` is the session
/// time zone the casts run in, `stats` says which tables read requests
/// ([`Statistics::reads_variant_requests`]).
pub(crate) fn push(
    root: Arc<LogicalPlan>,
    time_zone: &str,
    stats: Option<&dyn Statistics>,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let root = dag::rewrite_up(root, &mut |p| {
        Ok(at_project(&p, time_zone, stats).unwrap_or(p))
    })?;
    dag::rewrite_up(root, &mut |p| {
        Ok(at_filter(&p, time_zone, stats).unwrap_or(p))
    })
}

/// `Project` over `Filter`s over an eligible scan, rewritten.
fn at_project(
    p: &Arc<LogicalPlan>,
    time_zone: &str,
    stats: Option<&dyn Statistics>,
) -> Option<Arc<LogicalPlan>> {
    let PlanNode::Project { input, exprs } = &p.node else {
        return None;
    };
    let (filters, scan) = chain(input, stats)?;
    let mut requests = Requests::new(scan, time_zone)?;
    for e in exprs.iter().chain(&filters) {
        requests.collect(e);
    }
    if requests.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(exprs.len());
    for e in exprs {
        let new = requests.rewrite(e);
        if Arc::ptr_eq(&new, e) {
            out.push(new);
            continue;
        }
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { .. }) => out.push(new),
            ExprNode::Resolved(ResolvedExpr::Column(c)) => out.push(alias(new, c.clone())),
            // An item that is neither names no attribute to keep.
            _ => return None,
        }
    }
    let below = requests.rebuild(input);
    Some(Arc::new(LogicalPlan::new(PlanNode::Project {
        input: below,
        exprs: out,
    })))
}

/// `Filter`s over an eligible scan with no `Project` above, rewritten under a
/// `Project` that returns the variant columns as they were.
fn at_filter(
    p: &Arc<LogicalPlan>,
    time_zone: &str,
    stats: Option<&dyn Statistics>,
) -> Option<Arc<LogicalPlan>> {
    if !matches!(p.node, PlanNode::Filter { .. }) {
        return None;
    }
    let (filters, scan) = chain(p, stats)?;
    let mut requests = Requests::new(scan, time_zone)?;
    let whole: Vec<BoundColumn> = scan
        .output
        .iter()
        .filter(|c| requests.columns.contains_key(&c.id))
        .cloned()
        .collect();
    for c in &whole {
        requests.add(c.id, requests.full());
    }
    let before = requests.field_count();
    for e in &filters {
        requests.collect(e);
    }
    if requests.field_count() == before {
        return None;
    }
    let exprs = scan
        .output
        .iter()
        .map(|c| {
            let column = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
                c.clone(),
            ))));
            if requests.columns.contains_key(&c.id) {
                alias(requests.rewrite(&column), c.clone())
            } else {
                column
            }
        })
        .collect();
    let below = requests.rebuild(p);
    Some(Arc::new(LogicalPlan::new(PlanNode::Project {
        input: below,
        exprs,
    })))
}

/// The predicates of the `Filter`s from `p` down to an eligible scan, and the
/// scan.
fn chain<'a>(
    p: &'a Arc<LogicalPlan>,
    stats: Option<&dyn Statistics>,
) -> Option<(Vec<Arc<Expr>>, &'a Scan)> {
    let mut filters = Vec::new();
    let mut at = p;
    loop {
        match &at.node {
            PlanNode::Filter { input, predicate } => {
                filters.push(Arc::clone(predicate));
                at = input;
            }
            PlanNode::Scan(scan) if eligible(scan, stats) => return Some((filters, scan)),
            _ => return None,
        }
    }
}

/// A scan of Parquet files (read by path, or a table whose provider reads
/// requests) with a top-level variant column and no requests yet.
fn eligible(scan: &Scan, stats: Option<&dyn Statistics>) -> bool {
    let reads = match &scan.source {
        ReadSource::Files { format, .. } => format.eq_ignore_ascii_case("parquet"),
        _ => stats.is_some_and(|s| s.reads_variant_requests(scan)),
    };
    reads
        && scan.variant_requests.is_empty()
        && scan.output.iter().any(|c| c.data_type == DataType::Variant)
}

/// `expr AS output` (keeping the attribute id).
fn alias(expr: Arc<Expr>, output: BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
        expr,
        output,
    })))
}

/// The fields requested of each variant column of one scan.
struct Requests<'a> {
    scan: &'a Scan,
    time_zone: &'a str,
    /// Per variant column, its distinct fields in first-seen order.
    columns: HashMap<AttrId, Vec<VariantField>>,
    /// Whether an `isnull`/`isnotnull` of a variant column was seen: it
    /// requests no field but reads the struct's nullness, so a rewrite with
    /// no field (the placeholder struct) still pays.
    nullness: bool,
}

impl<'a> Requests<'a> {
    fn new(scan: &'a Scan, time_zone: &'a str) -> Option<Self> {
        let columns: HashMap<_, _> = scan
            .output
            .iter()
            .filter(|c| c.data_type == DataType::Variant)
            .map(|c| (c.id, Vec::new()))
            .collect();
        (!columns.is_empty()).then_some(Self {
            scan,
            time_zone,
            columns,
            nullness: false,
        })
    }

    /// Nothing read from a variant column: no field and no nullness test.
    fn is_empty(&self) -> bool {
        self.field_count() == 0 && !self.nullness
    }

    fn field_count(&self) -> usize {
        self.columns.values().map(Vec::len).sum()
    }

    /// The whole variant (Spark's `fullVariant`).
    fn full(&self) -> VariantField {
        field("$", DataType::Variant, true, FULL_VARIANT_ZONE)
    }

    /// The ordinal of `f` in the fields of `id`, adding it when new.
    fn add(&mut self, id: AttrId, f: VariantField) -> usize {
        let fields = self.columns.entry(id).or_default();
        if let Some(i) = fields.iter().position(|g| *g == f) {
            return i;
        }
        fields.push(f);
        fields.len() - 1
    }

    /// The variant column and field `e` reads, when it is one of the arms.
    fn matched<'e>(&self, e: &'e Expr) -> Option<(&'e BoundColumn, VariantField)> {
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Function(f)) => {
                let FunctionId::Registry { name, .. } = &f.id else {
                    return None;
                };
                let strict = match name.as_str() {
                    "variant_get" => true,
                    "try_variant_get" => false,
                    _ => return None,
                };
                let column = self.variant_column(f.args.first()?)?;
                let ExprNode::Literal(Literal::String(path)) = &f.args.get(1)?.node else {
                    return None;
                };
                Some((
                    column,
                    field(path, f.data_type.clone(), strict, self.time_zone),
                ))
            }
            ExprNode::Cast { expr, to, mode } => {
                let column = self.variant_column(expr)?;
                let strict = !matches!(mode, CastMode::Try);
                Some((column, field("$", to.clone(), strict, self.time_zone)))
            }
            _ => None,
        }
    }

    /// The variant column `e` tests for `NULL` (`isnull`/`isnotnull`,
    /// Spark's `IsNull(StructPath)` arm): it requests no field, and the
    /// struct the scan returns is `NULL` exactly where the variant is.
    fn null_test<'e>(&self, e: &'e Expr) -> Option<&'e BoundColumn> {
        let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node else {
            return None;
        };
        match (&f.id, f.args.as_slice()) {
            (FunctionId::Builtin(Builtin::IsNull | Builtin::IsNotNull), [a]) => {
                self.variant_column(a)
            }
            _ => None,
        }
    }

    /// The variant column `e` is, when it is one of the scan's.
    fn variant_column<'e>(&self, e: &'e Expr) -> Option<&'e BoundColumn> {
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) if self.columns.contains_key(&c.id) => {
                Some(c)
            }
            _ => None,
        }
    }

    /// The variant column and field `e` reads, a bare column being the whole
    /// variant.
    fn hit(&self, e: &Expr) -> Option<(BoundColumn, VariantField)> {
        match self.matched(e) {
            Some((c, f)) => Some((c.clone(), f)),
            None => self.variant_column(e).map(|c| (c.clone(), self.full())),
        }
    }

    /// Records the fields `e` reads.
    fn collect(&mut self, e: &Arc<Expr>) {
        let mut found = Vec::new();
        let mut nullness = false;
        let Ok(_) = Arc::clone(e).transform_down_pruned(&mut |x: Arc<Expr>| {
            if self.null_test(&x).is_some() {
                nullness = true;
                return Ok::<_, Infallible>((x, false));
            }
            let hit = self.hit(&x);
            let descend = hit.is_none();
            found.extend(hit);
            Ok::<_, Infallible>((x, descend))
        });
        self.nullness |= nullness;
        for (c, f) in found {
            self.add(c.id, f);
        }
    }

    /// `e` reading the fields of the rewritten scan (every field it reads
    /// already collected); `e` itself when it reads none.
    fn rewrite(&self, e: &Arc<Expr>) -> Arc<Expr> {
        let Ok(out) = Arc::clone(e).transform_down_pruned(&mut |x: Arc<Expr>| {
            if let Some(c) = self.null_test(&x) {
                return Ok::<_, Infallible>((self.on_struct(&x, c), false));
            }
            let Some((c, f)) = self.hit(&x) else {
                return Ok::<_, Infallible>((x, true));
            };
            let Some(ordinal) = self
                .columns
                .get(&c.id)
                .and_then(|fields| fields.iter().position(|g| *g == f))
            else {
                return Ok((x, false));
            };
            let base = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
                self.struct_column(&c),
            ))));
            let read = Expr::new(ExprNode::Resolved(ResolvedExpr::Field {
                base,
                ordinal,
                name: ordinal.to_string(),
                data_type: f.data_type,
                nullable: true,
            }));
            Ok((Arc::new(read), false))
        });
        out
    }

    /// The null test `x` of variant column `c`, testing the struct instead.
    fn on_struct(&self, x: &Expr, c: &BoundColumn) -> Arc<Expr> {
        let ExprNode::Resolved(ResolvedExpr::Function(f)) = &x.node else {
            return Arc::new(x.clone());
        };
        let column = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
            self.struct_column(c),
        ))));
        let mut f = f.clone();
        f.args = vec![column];
        Arc::new(Expr {
            node: ExprNode::Resolved(ResolvedExpr::Function(f)),
            origin: x.origin,
        })
    }

    /// Column `c` as the scan returns it: the struct of its fields.
    fn struct_column(&self, c: &BoundColumn) -> BoundColumn {
        let fields = self.columns.get(&c.id).map_or(&[][..], Vec::as_slice);
        BoundColumn {
            data_type: struct_type(fields),
            ..c.clone()
        }
    }

    /// `p` (`Filter`s over the scan) over the scan with the requests.
    fn rebuild(&self, p: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
        match &p.node {
            PlanNode::Filter { input, predicate } => {
                let predicate = self.rewrite(predicate);
                let input = self.rebuild(input);
                Arc::new(LogicalPlan::new(PlanNode::Filter { input, predicate }))
            }
            _ => {
                let mut scan = self.scan.clone();
                for c in &mut scan.output {
                    if let Some(fields) = self.columns.get(&c.id) {
                        c.data_type = struct_type(fields);
                        scan.variant_requests.push(VariantRequest {
                            column: ColumnPath(vec![c.name.clone()]),
                            fields: fields.clone(),
                        });
                    }
                }
                Arc::new(LogicalPlan::new(PlanNode::Scan(scan)))
            }
        }
    }
}

/// A [`VariantFieldKind::Value`] field.
fn field(path: &str, data_type: DataType, fail_on_error: bool, time_zone: &str) -> VariantField {
    VariantField {
        kind: VariantFieldKind::Value,
        path: path.to_owned(),
        data_type,
        fail_on_error,
        time_zone: time_zone.to_owned(),
    }
}

/// The Spark twin of [`VariantRequest::output_type`]: fields `"0"`, `"1"`,
/// ..., nullable, or the placeholder when there is none.
fn struct_type(fields: &[VariantField]) -> DataType {
    if fields.is_empty() {
        return DataType::Struct(StructType::new([StructField::new(
            krishiv_io::VARIANT_PLACEHOLDER_FIELD,
            DataType::Boolean,
            true,
        )]));
    }
    DataType::Struct(StructType::new(fields.iter().enumerate().map(|(i, f)| {
        StructField::new(i.to_string(), f.data_type.clone(), true)
    })))
}

#[cfg(test)]
#[path = "variant_pushdown/tests.rs"]
mod tests;
