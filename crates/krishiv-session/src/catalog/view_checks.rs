// SPDX-License-Identifier: Apache-2.0
//! The reference checks of a new temporary or permanent view: a recursive reference
//! (`RECURSIVE_VIEW`) and a read of a temporary object, moved out of `catalog.rs` unchanged.

use super::*;

/// Whether creating the temporary view `name` over `plan` would close a
/// recursive reference: `plan` reads `name` itself, or a view that reads
/// it transitively. Spark reports that when the view is created, as
/// `RECURSIVE_VIEW`; the read-time guard in [`expand_temp_views`] stays
/// for anything analysis meets another way.
///
/// A read of `name` counts only when the view exists (an `OR REPLACE`
/// whose query sees the old definition): a fresh view over its own name
/// resolves nowhere, and analysis reports it as missing. With
/// `session_qualifier` (the profile takes it), `session.v` and
/// `system.session.v` read the temporary view too.
///
/// # Errors
/// `RECURSIVE_VIEW` naming the view and the cycle.
pub(crate) fn check_view_cycle(
    catalog: &SessionCatalog,
    name: &str,
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
    session_qualifier: bool,
) -> Result<(), KrishivError> {
    Checker {
        catalog,
        case_sensitive,
        session_qualifier,
        target: name,
        stack: vec![name.to_owned()],
        scope: Vec::new(),
    }
    .check(plan)
}

/// The view `session.view` or `system.session.view` names, if `name` is written so.
pub(crate) fn session_view_name(name: &[String]) -> Option<&str> {
    let (view, qualifier) = name.split_last()?;
    let session = |q: &String| q.eq_ignore_ascii_case("session");
    match qualifier {
        [s] if session(s) => Some(view),
        [system, s] if system.eq_ignore_ascii_case("system") && session(s) => Some(view),
        _ => None,
    }
}

/// The first temporary view or table that `plan` reads by its bare name (outside `WITH` definitions that shadow it),
/// for the check that a permanent view reads none (Spark's `INVALID_TEMP_OBJ_REFERENCE`). With
/// `session_qualifier` (the profile takes it), `session.v` and `system.session.v` read one too.
pub(crate) fn reads_temporary(
    catalog: &SessionCatalog,
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
    session_qualifier: bool,
) -> Option<String> {
    fn go(
        catalog: &SessionCatalog,
        plan: &Arc<LogicalPlan>,
        cs: bool,
        qualifier: bool,
        scope: &mut Vec<String>,
    ) -> Option<String> {
        if qualifier
            && let PlanNode::Read(ReadSource::Table { name, .. }) = &plan.node
            && let Some(view) = session_view_name(name)
            && catalog.exists(view, cs)
        {
            return Some(view.to_owned());
        }
        if let PlanNode::Read(ReadSource::Table { name, .. }) = &plan.node
            && let [bare] = name.as_slice()
            && !scope.iter().any(|c| same_name(c, bare, cs))
        {
            return catalog.exists(bare, cs).then(|| bare.clone());
        }
        if let PlanNode::Read(ReadSource::Table { name, .. }) = &plan.node
            && let [namespace, view] = name.as_slice()
            && namespace.eq_ignore_ascii_case(GLOBAL_NAMESPACE)
        {
            return catalog
                .exists(&global_key(view), cs)
                .then(|| format!("{GLOBAL_NAMESPACE}`.`{view}"));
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
    ) -> Option<String> {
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

/// [`check_view_cycle`]: the views on the current expansion path from the
/// new view down (by name as read), and the `WITH` definitions in scope.
struct Checker<'a> {
    catalog: &'a SessionCatalog,
    case_sensitive: bool,
    session_qualifier: bool,
    target: &'a str,
    stack: Vec<String>,
    scope: Vec<String>,
}

impl Checker<'_> {
    fn check(&mut self, plan: &Arc<LogicalPlan>) -> Result<(), KrishivError> {
        if let PlanNode::Read(ReadSource::Table {
            time_travel: _,
            name,
            options,
        }) = &plan.node
            && options.is_empty()
            && let Some(view) = match name.as_slice() {
                // A `WITH` definition does not shadow a qualified name.
                _ if self.session_qualifier && session_view_name(name).is_some() => {
                    session_view_name(name).map(str::to_owned)
                }
                [view]
                    if !self
                        .scope
                        .iter()
                        .any(|c| same_name(c, view, self.case_sensitive)) =>
                {
                    Some(view.clone())
                }
                [namespace, view] if namespace.eq_ignore_ascii_case(GLOBAL_NAMESPACE) => {
                    Some(global_key(view))
                }
                _ => None,
            }
        {
            if same_name(&view, self.target, self.case_sensitive) {
                if self.catalog.get(self.target, self.case_sensitive).is_some() {
                    return Err(recursive_view(self.target, &self.stack));
                }
            } else if let Some(entry) = self.catalog.get(&view, self.case_sensitive)
                && let TempTable::View {
                    plan: definition, ..
                } = &*entry
            {
                let key = view.to_lowercase();
                if self.stack.iter().any(|v| v.to_lowercase() == key) {
                    return Err(recursive_view(self.target, &self.stack));
                }
                self.stack.push(view);
                // A view's definitions are its own: outer `WITH` names do
                // not reach into it.
                let outer = std::mem::take(&mut self.scope);
                let found = self.check(definition);
                self.scope = outer;
                self.stack.pop();
                found?;
            }
            return Ok(());
        }
        if let PlanNode::WithCte { input, ctes } = &plan.node {
            let outer = self.scope.len();
            for cte in ctes.iter() {
                self.check(&cte.plan)?;
                self.scope.push(cte.name.clone());
            }
            self.check(input)?;
            self.scope.truncate(outer);
            return Ok(());
        }
        let mut children = Vec::new();
        plan.for_each_child(&mut |child| children.push(Arc::clone(child)));
        for child in &children {
            self.check(child)?;
        }
        let mut exprs = Vec::new();
        plan.for_each_expr(&mut |expr| exprs.push(Arc::clone(expr)));
        for expr in &exprs {
            self.check_expr(expr)?;
        }
        Ok(())
    }

    /// `expr` with the views read by the subquery plans inside it checked.
    fn check_expr(&mut self, expr: &Arc<Expr>) -> Result<(), KrishivError> {
        let mut children = Vec::new();
        expr.for_each_child(&mut |child| children.push(Arc::clone(child)));
        for child in &children {
            self.check_expr(child)?;
        }
        if let ExprNode::Subquery { plan, .. } = &expr.node {
            self.check(plan)?;
        }
        Ok(())
    }
}

/// A view's catalog key as Spark names it in errors (`` `global_temp`.`v` `` for a global view).
fn shown_view(key: &str) -> String {
    match key.strip_prefix(GLOBAL_PREFIX) {
        Some(view) => format!("{}.{}", quote(GLOBAL_NAMESPACE), quote(view)),
        None => quote(key),
    }
}

/// `RECURSIVE_VIEW` for a cycle through `stack` back to `target`.
fn recursive_view(target: &str, stack: &[String]) -> KrishivError {
    let mut path: Vec<String> = stack.iter().map(|v| shown_view(v)).collect();
    path.push(shown_view(target));
    RecursiveView {
        view_ident: shown_view(target),
        new_path: path.join(" -> "),
    }
    .into()
}
