// SPDX-License-Identifier: Apache-2.0
//! The temporary views a plan reads, as the refusal of a permanent view or a stored function
//! names them (Spark's `INVALID_TEMP_OBJ_REFERENCE`).

use std::sync::Arc;

use krishiv_plan::{Expr, ExprNode, LogicalPlan, PlanNode, ReadSource};

use super::{
    GLOBAL_NAMESPACE, SessionCatalog, global_key, quote_parts, same_name, session_view_name,
};

/// A read of a temporary view.
#[derive(Debug)]
pub(crate) struct TempRead {
    /// The view's name as it was registered, `global_temp` first for a global one.
    registered: Vec<String>,
    /// The name's parts as the reading text wrote them.
    written: Vec<String>,
}

impl TempRead {
    /// The name a permanent view's refusal prints: the temporary view's own.
    pub(crate) fn in_view(&self) -> String {
        quote_parts(&self.registered)
    }

    /// The name a stored function's refusal prints: as its body wrote it.
    pub(crate) fn in_function(&self) -> String {
        quote_parts(&self.written)
    }
}

/// The temporary view `written` reads, kept under `key`.
fn read_of(
    catalog: &SessionCatalog,
    key: &str,
    global: bool,
    cs: bool,
    written: &[String],
) -> Option<TempRead> {
    let name = catalog.registered_name(key, cs)?;
    let registered = if global {
        let view = name.get(global_key("").len()..)?.to_owned();
        vec![GLOBAL_NAMESPACE.to_owned(), view]
    } else {
        vec![name]
    };
    Some(TempRead {
        registered,
        written: written.to_vec(),
    })
}

/// The first temporary view or table that `plan` reads by its bare name (outside `WITH` definitions that shadow it),
/// for the check that a permanent view reads none (Spark's `INVALID_TEMP_OBJ_REFERENCE`). With
/// `session_qualifier` (the profile takes it), `session.v` and `system.session.v` read one too.
pub(crate) fn reads_temporary(
    catalog: &SessionCatalog,
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
    session_qualifier: bool,
) -> Option<TempRead> {
    fn go(
        catalog: &SessionCatalog,
        plan: &Arc<LogicalPlan>,
        cs: bool,
        qualifier: bool,
        scope: &mut Vec<String>,
    ) -> Option<TempRead> {
        if qualifier
            && let PlanNode::Read(ReadSource::Table { name, .. }) = &plan.node
            && let Some(view) = session_view_name(name)
            && catalog.exists(view, cs)
        {
            return read_of(catalog, view, false, cs, name);
        }
        if let PlanNode::Read(ReadSource::Table { name, .. }) = &plan.node
            && let [bare] = name.as_slice()
            && !scope.iter().any(|c| same_name(c, bare, cs))
        {
            return read_of(catalog, bare, false, cs, name);
        }
        if let PlanNode::Read(ReadSource::Table { name, .. }) = &plan.node
            && let [namespace, view] = name.as_slice()
            && namespace.eq_ignore_ascii_case(GLOBAL_NAMESPACE)
        {
            return read_of(catalog, &global_key(view), true, cs, name);
        }
        if let PlanNode::WithCte { input, ctes } = &plan.node {
            let outer = scope.len();
            for cte in ctes.iter() {
                if let Some(found) = go(catalog, &cte.plan, cs, qualifier, scope) {
                    return Some(found);
                }
                scope.push(cte.name.clone());
            }
            let found = go(catalog, input, cs, qualifier, scope);
            scope.truncate(outer);
            return found;
        }
        let mut children = Vec::new();
        plan.for_each_child(&mut |child| children.push(Arc::clone(child)));
        if let Some(found) = children
            .iter()
            .find_map(|c| go(catalog, c, cs, qualifier, scope))
        {
            return Some(found);
        }
        let mut exprs = Vec::new();
        plan.for_each_expr(&mut |expr| exprs.push(Arc::clone(expr)));
        exprs
            .iter()
            .find_map(|e| in_expr(catalog, e, cs, qualifier, scope))
    }
    fn in_expr(
        catalog: &SessionCatalog,
        expr: &Arc<Expr>,
        cs: bool,
        qualifier: bool,
        scope: &mut Vec<String>,
    ) -> Option<TempRead> {
        let mut children = Vec::new();
        expr.for_each_child(&mut |child| children.push(Arc::clone(child)));
        if let Some(found) = children
            .iter()
            .find_map(|c| in_expr(catalog, c, cs, qualifier, scope))
        {
            return Some(found);
        }
        if let ExprNode::Subquery { plan, .. } = &expr.node {
            return go(catalog, plan, cs, qualifier, scope);
        }
        None
    }
    go(
        catalog,
        plan,
        case_sensitive,
        session_qualifier,
        &mut Vec::new(),
    )
}
