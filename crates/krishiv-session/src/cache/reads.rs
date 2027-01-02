// SPDX-License-Identifier: Apache-2.0
//! What a query reads, as the relation cache sees it: the tables an unresolved plan names, the
//! catalogs a resolved one reads, whether the task reads them at recorded versions, and the
//! relations it is filling.

use super::*;

/// The table names (last parts, as [`name_key`] gives them) the unresolved `plan` reads:
/// what `REFRESH TABLE` / `UNCACHE TABLE` name. A view reads as its own
/// name here while resolving to its snapshot pin, so entries over views
/// clear by the view's name too.
pub(crate) fn unresolved_tables(plan: &Arc<LogicalPlan>, case_sensitive: bool) -> Vec<String> {
    enum Step<'a> {
        Plan(&'a Arc<LogicalPlan>),
        Expr(&'a Arc<Expr>),
    }
    let mut out = Vec::new();
    let mut stack = vec![Step::Plan(plan)];
    while let Some(step) = stack.pop() {
        match step {
            Step::Plan(p) => {
                if let PlanNode::Read(ReadSource::Table { name, .. }) = &p.node
                    && let Some(last) = name.last()
                {
                    out.push(name_key(last, case_sensitive).into_owned());
                }
                p.for_each_child(&mut |c| stack.push(Step::Plan(c)));
                p.for_each_expr(&mut |e| stack.push(Step::Expr(e)));
            }
            Step::Expr(e) => {
                if let ExprNode::Subquery { plan, .. } = &e.node {
                    stack.push(Step::Plan(plan));
                }
                e.for_each_child(&mut |c| stack.push(Step::Expr(c)));
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Whether the calling task reads its tables at recorded versions, as the drift check of a
/// materialized view does. Such a query neither reads nor changes the relation cache, whose
/// entries follow the tables' current versions.
pub(crate) fn reads_pinned() -> bool {
    #[cfg(feature = "delta")]
    let pinned = crate::delta::pins::active();
    #[cfg(not(feature = "delta"))]
    let pinned = false;
    pinned
}

/// The user tokens (`ContextFingerprint::catalog_tokens`) of the catalogs `node`, a (sub)plan of
/// `analyzed`, reads: a cached subtree over other catalogs matches whatever token the rest of the
/// query is read with. Every token when a table it reads names no catalog the analysis asked.
pub(super) fn tokens_of(
    node: &Arc<LogicalPlan>,
    analyzed: &AnalyzedPlan,
) -> BTreeMap<String, [u8; 16]> {
    enum Step<'a> {
        Plan(&'a Arc<LogicalPlan>),
        Expr(&'a Arc<Expr>),
    }
    let all = &analyzed.context.catalog_tokens;
    let mut out = BTreeMap::new();
    if all.is_empty() {
        return out;
    }
    // Plans and expressions are DAGs: each node once.
    let mut seen = std::collections::HashSet::new();
    let mut stack = vec![Step::Plan(node)];
    while let Some(step) = stack.pop() {
        match step {
            Step::Plan(p) => {
                if !seen.insert(Arc::as_ptr(p).addr()) {
                    continue;
                }
                let source = match &p.node {
                    PlanNode::Scan(s) => Some(&s.source),
                    PlanNode::StreamScan(s) => Some(&s.source),
                    _ => None,
                };
                if let Some(ReadSource::Table { name, .. }) = source {
                    // A resolved scan has its table's full name, the catalog first.
                    let asked = name.first().and_then(|first| {
                        let epochs = &analyzed.context.catalog_epochs;
                        epochs.keys().find(|c| c.eq_ignore_ascii_case(first))
                    });
                    let Some(catalog) = asked else {
                        return all.clone();
                    };
                    if let Some(token) = all.get(catalog) {
                        out.insert(catalog.clone(), *token);
                    }
                }
                p.for_each_child(&mut |c| stack.push(Step::Plan(c)));
                p.for_each_expr(&mut |e| stack.push(Step::Expr(e)));
            }
            Step::Expr(e) => {
                if !seen.insert(Arc::as_ptr(e).addr()) {
                    continue;
                }
                if let ExprNode::Subquery { plan, .. } = &e.node {
                    stack.push(Step::Plan(plan));
                }
                e.for_each_child(&mut |c| stack.push(Step::Expr(c)));
            }
        }
    }
    out
}

tokio::task_local! {
    /// The registered relations the calling task chain is filling, without versions and tokens,
    /// carried into the tasks it starts (`session/ran.rs` `in_running_command`).
    static FILLING: Arc<[CacheKey]>;
}

/// `work`, the run that fills the relation `key`, beside those the calling task chain fills.
pub(super) fn filling<F: Future>(key: CacheKey, work: F) -> impl Future<Output = F::Output> {
    let mut keys = FILLING.try_with(|k| k.to_vec()).unwrap_or_default();
    keys.push(key);
    FILLING.scope(keys.into(), work)
}

/// Whether the calling task chain is filling the relation `key`.
pub(super) fn is_filling(key: &CacheKey) -> bool {
    FILLING.try_with(|k| k.contains(key)).unwrap_or(false)
}

/// `work` with the relations the calling task chain is filling, for a task it starts.
pub(crate) fn carried<F: Future>(work: F) -> impl Future<Output = F::Output> {
    match FILLING.try_with(Arc::clone) {
        Ok(keys) => futures::future::Either::Left(FILLING.scope(keys, work)),
        Err(_) => futures::future::Either::Right(work),
    }
}
