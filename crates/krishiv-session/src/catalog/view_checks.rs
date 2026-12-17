// SPDX-License-Identifier: Apache-2.0
//! The reference checks of a new temporary view: a recursive reference (`RECURSIVE_VIEW`).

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
        binding: None,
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

/// [`check_view_cycle`]: the views on the current expansion path from the
/// new view down (by name as read), and the `WITH` definitions in scope.
struct Checker<'a> {
    catalog: &'a SessionCatalog,
    case_sensitive: bool,
    session_qualifier: bool,
    target: &'a str,
    stack: Vec<String>,
    scope: Vec<String>,
    /// The binding of the view whose definition is being walked.
    binding: Option<Arc<ViewBinding>>,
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
                        .any(|c| same_name(c, view, self.case_sensitive))
                        && self.binding.as_ref().is_none_or(|b| {
                            b.reads_temp(self.catalog, view, self.case_sensitive)
                        }) =>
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
                    plan: definition,
                    binding,
                    ..
                } = &*entry
            {
                if self
                    .stack
                    .iter()
                    .any(|v| same_name(v, &view, self.case_sensitive))
                {
                    return Err(recursive_view(self.target, &self.stack));
                }
                self.stack.push(view);
                // A view's definitions are its own: outer `WITH` names do
                // not reach into it.
                let outer = std::mem::take(&mut self.scope);
                let outer_binding = std::mem::replace(&mut self.binding, binding.clone());
                let found = self.check(definition);
                self.binding = outer_binding;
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
