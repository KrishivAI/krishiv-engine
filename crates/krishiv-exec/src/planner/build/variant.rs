// SPDX-License-Identifier: Apache-2.0
//! A scan reading variant extractions (VS1a, `krishiv_plan::Scan::variant_requests`): which
//! conjuncts of the filter over it the scan may take, and its `EXPLAIN` text.

use std::collections::HashSet;
use std::sync::Arc;

use krishiv_plan::{AttrId, Expr, Scan};

use super::super::join::reads;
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
