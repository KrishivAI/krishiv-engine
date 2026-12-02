// SPDX-License-Identifier: Apache-2.0
//! Frames over a caller's plan (`from_plan` and its variants): the statement such a frame lists its runs under.

use std::collections::HashSet;

use krishiv_plan::SqlArgs;

use super::*;

impl Session {
    /// A frame of `root` on `session`. A plan over a `spark.sql` relation (`PlanNode::Sql`, what
    /// Spark Connect sends for a query it analyzed earlier, alone for `collect()` or under the
    /// client's own nodes for `count()`, `filter(...)` or `first()`) lists its runs in
    /// `system.queries` with that statement's text (secrets masked) and class, as a frame derived
    /// from `Session::sql` does; with several such relations it is the first one, as there. A plan
    /// with none stays without text. A statement that does not parse keeps none: its analysis
    /// reports the error.
    pub(super) fn plan_frame(session: Session, root: Arc<LogicalPlan>) -> DataFrame {
        let statement = session.plan_statement(&root);
        let spans = is_the_statement(&root);
        let df = DataFrame::new(session, root);
        match statement {
            Some(env) if spans => df.with_first_statement(env).with_statement_spans(),
            Some(env) => df.with_first_statement(env),
            None => df,
        }
    }

    /// The statement a frame of `root` lists its runs under (see [`Self::plan_frame`]): the text
    /// and class of the first `spark.sql` relation in `root`, in this session's environment.
    pub(super) fn plan_statement(&self, root: &LogicalPlan) -> Option<QueryEnv> {
        let (written, args) = first_sql(root, &mut HashSet::new())?;
        let mut env = self.query_env();
        // The spans of an analysis error index the text the arguments are bound into, so that is the
        // text its context is cut from (the written one, if binding fails: the analysis fails then too).
        let bound = if matches!(args, SqlArgs::None) {
            None
        } else {
            crate::execute_immediate::bind_arguments(written, args, env.parser).ok()
        };
        let query = bound.as_deref().unwrap_or(written);
        let redacted = krishiv_sql::redact_sql(query);
        let parsed = krishiv_sql::parse_statement(query, &env.parser).ok()?;
        env.set_text(&redacted);
        env.statement_class = Some(self.statement_class(&parsed, &env).name());
        Some(env)
    }
}

/// `seen` holds the nodes already searched: a plan is a DAG, and a subtree shared by
/// many parents is searched once (a node searched earlier held no such relation).
fn first_sql<'a>(
    plan: &'a LogicalPlan,
    seen: &mut HashSet<*const LogicalPlan>,
) -> Option<(&'a str, &'a SqlArgs)> {
    if !seen.insert(std::ptr::from_ref(plan)) {
        return None;
    }
    if let PlanNode::Sql { query, args } = &plan.node {
        return Some((query, args));
    }
    let mut found = None;
    plan.for_each_child(&mut |child| {
        if found.is_none() {
            found = first_sql(child, seen);
        }
    });
    found
}

/// Whether an error of a plan's analysis may show spans of its statement's text: the statement is
/// the plan (a `spark.sql` relation, or one under the `WITH` that names the DataFrames its text
/// reads) and no other text is in it, whose spans would index the wrong one.
fn is_the_statement(root: &LogicalPlan) -> bool {
    match &root.node {
        PlanNode::Sql { .. } => true,
        PlanNode::WithCte { input, ctes } => {
            matches!(input.node, PlanNode::Sql { .. })
                && ctes
                    .iter()
                    .all(|c| first_sql(&c.plan, &mut HashSet::new()).is_none())
        }
        _ => false,
    }
}
