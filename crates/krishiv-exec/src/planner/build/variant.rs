// SPDX-License-Identifier: Apache-2.0
//! A scan reading variant extractions (VS1a, `krishiv_plan::Scan::variant_requests`): which
//! conjuncts of the filter over it the scan may take, and its `EXPLAIN` text.

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;

use krishiv_io::{ColumnPath, PushdownExpr};
use krishiv_plan::{AttrId, BoundColumn, Expr, ExprNode, ResolvedExpr, Scan};
use krishiv_types::DataType;

use super::super::join::reads;
use super::super::pushdown::translate;
use super::super::source_filter::and_all;

/// The filter over `scan` split for a scan with variant requests: the conjuncts the scan may
/// take, and whether the whole predicate must be evaluated again above it.
///
/// The scan compiles its pushed filter over the table schema, where a requested column is still
/// the variant, while the plan reads it as the struct of its fields: a conjunct reading one cannot
/// be pushed. The conjuncts before it can, in written order, up to the first one that reads a
/// requested column and may raise (`krishiv_plan::may_raise` under `ansi`): Spark evaluates the
/// conjuncts in order, so a later conjunct may not drop the rows on which it raises. When any
/// conjunct stays out, the whole predicate is evaluated above the scan.
pub(in crate::planner) fn split(
    scan: &Scan,
    predicate: &Arc<Expr>,
    ansi: bool,
) -> (Option<Arc<Expr>>, bool) {
    let requested: HashSet<AttrId> = scan
        .output
        .iter()
        .filter(|c| {
            scan.variant_requests
                .iter()
                .any(|r| r.column.root() == c.name)
        })
        .map(|c| c.id)
        .collect();
    if requested.is_empty() {
        return (Some(Arc::clone(predicate)), false);
    }
    let conjuncts = krishiv_plan::conjuncts(predicate);
    let mut pushed = Vec::new();
    for c in &conjuncts {
        let mut read = HashSet::new();
        reads(c, &mut read);
        if read.is_disjoint(&requested) {
            pushed.push(*c);
        } else if krishiv_plan::may_raise(c, ansi) {
            break;
        }
    }
    let all = pushed.len() == conjuncts.len();
    (and_all(pushed).map(Arc::new), !all)
}

/// [`split`] for the optional filter over `scan`: a scan without variant requests takes it whole.
pub(in crate::planner) fn split_filter(
    scan: &Scan,
    filter: Option<&Arc<Expr>>,
    ansi: bool,
) -> (Option<Arc<Expr>>, bool) {
    match filter {
        Some(p) if !scan.variant_requests.is_empty() => split(scan, p, ansi),
        _ => (filter.cloned(), false),
    }
}

/// [`field_predicates`] of the filter a scan was planned with, or none without one.
pub(super) fn offered(scan: &Scan, filter: Option<&Arc<Expr>>, ansi: bool) -> Vec<PushdownExpr> {
    filter.map_or_else(Vec::new, |p| field_predicates(scan, p, ansi))
}

/// The conjuncts of `filter` on fields of `scan`'s variant requests, which the scan may skip row
/// groups by (column path: the variant column, then the field's index). The filter above the
/// scan still evaluates them: these never filter rows. In written order, up to the first conjunct
/// that may raise under `ansi`, since a later one may not drop the rows on which it raises.
pub(crate) fn field_predicates(
    scan: &Scan,
    predicate: &Arc<Expr>,
    ansi: bool,
) -> Vec<PushdownExpr> {
    if scan.variant_requests.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    for c in krishiv_plan::conjuncts(predicate) {
        if krishiv_plan::may_raise(c, ansi) {
            break;
        }
        // Each request field read is stood in for by a column of its own, so that the usual
        // translation applies to it; `paths` says which field each one stands for.
        let mut columns: Vec<BoundColumn> = Vec::new();
        let mut paths: Vec<ColumnPath> = Vec::new();
        let Ok(rewritten) = Arc::new(c.clone()).transform_down::<Infallible>(&mut |e| {
            let Some((path, data_type)) = request_field(&e, scan) else {
                return Ok(e);
            };
            let column = BoundColumn {
                id: AttrId(u64::MAX - 1 - columns.len() as u64),
                name: columns.len().to_string(),
                data_type,
                nullable: true,
            };
            columns.push(column.clone());
            paths.push(path);
            Ok(Arc::new(Expr::new(ExprNode::Resolved(
                ResolvedExpr::Column(column),
            ))))
        });
        if let Some(p) = translate(&rewritten, &columns) {
            leaves(p, &paths, &mut out);
        }
    }
    out
}

/// The path and type of the variant request field `e` reads, if it reads one.
fn request_field(e: &Expr, scan: &Scan) -> Option<(ColumnPath, DataType)> {
    let ExprNode::Resolved(ResolvedExpr::Field { base, name, .. }) = &e.node else {
        return None;
    };
    let (path, data_type) = struct_path(base, scan)?;
    let index: usize = name.parse().ok()?;
    let request = scan.variant_requests.iter().find(|r| r.column.0 == path)?;
    if index >= request.fields.len() {
        return None;
    }
    let DataType::Struct(s) = data_type else {
        return None;
    };
    let field = s.fields().iter().find(|f| f.name() == name)?;
    let mut full = path;
    full.push(name.clone());
    Some((ColumnPath(full), field.data_type().clone()))
}

/// The names and type of the scan column, or struct field of one, that `e` reads.
fn struct_path(e: &Expr, scan: &Scan) -> Option<(Vec<String>, DataType)> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => {
            let column = scan.output.iter().find(|s| s.id == c.id)?;
            Some((vec![column.name.clone()], column.data_type.clone()))
        }
        ExprNode::Resolved(ResolvedExpr::Field { base, name, .. }) => {
            let (mut path, data_type) = struct_path(base, scan)?;
            let DataType::Struct(s) = data_type else {
                return None;
            };
            let field = s.fields().iter().find(|f| f.name() == name)?;
            path.push(name.clone());
            Some((path, field.data_type().clone()))
        }
        _ => None,
    }
}

/// The comparisons, `IN` lists and null tests among the conjuncts of `p`, each with its stand-in
/// column replaced by the field's path.
fn leaves(mut p: PushdownExpr, paths: &[ColumnPath], out: &mut Vec<PushdownExpr>) {
    let column = match &mut p {
        PushdownExpr::And(parts) => {
            for part in std::mem::take(parts) {
                leaves(part, paths, out);
            }
            return;
        }
        PushdownExpr::Cmp { column, .. }
        | PushdownExpr::In { column, .. }
        | PushdownExpr::IsNull(column)
        | PushdownExpr::IsNotNull(column) => column,
        _ => return,
    };
    if let Some(path) = column
        .root()
        .parse::<usize>()
        .ok()
        .and_then(|i| paths.get(i))
    {
        column.clone_from(path);
        out.push(p);
    }
}

/// Whether a request of `scan` may raise (a strict `variant_get`): no runtime filter goes under it.
pub(in crate::planner) fn may_raise(scan: &Scan) -> bool {
    scan.variant_requests
        .iter()
        .any(krishiv_io::VariantRequest::may_raise)
}

/// The requests of `scan` as `EXPLAIN` shows them: `v: $.a bigint, try $.b string` (a variant
/// inside a struct by its path, `s.x: ...`; one read only for its nullness: `v: (null test)`).
pub(in crate::planner) fn shown(scan: &Scan) -> Option<String> {
    if scan.variant_requests.is_empty() {
        return None;
    }
    let parts: Vec<String> = scan
        .variant_requests
        .iter()
        .map(|r| {
            let fields: Vec<String> = r
                .fields
                .iter()
                .map(|f| {
                    let strict = if f.fail_on_error { "" } else { "try " };
                    format!("{strict}{} {}", f.path, f.data_type.simple_string())
                })
                .collect();
            let fields = if fields.is_empty() {
                "(null test)".to_owned()
            } else {
                fields.join(", ")
            };
            format!("{}: {fields}", r.column.0.join("."))
        })
        .collect();
    Some(format!("VariantRequests: [{}]", parts.join("; ")))
}

#[cfg(test)]
mod tests;
