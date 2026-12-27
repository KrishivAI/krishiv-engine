// SPDX-License-Identifier: Apache-2.0
//! `subquery_node`: the resolution of a subquery expression.

use super::*;

impl Resolver<'_> {
    /// A subquery expression with its resolved values `kids`. Never inlined: it is on the recursion path
    /// of nested subqueries, which a deep plan must fit on a worker's stack.
    #[inline(never)]
    pub(super) fn subquery_node(
        &mut self,
        e: &Arc<Expr>,
        kind: &SubqueryKind,
        plan: &Arc<LogicalPlan>,
        kids: &[Bound],
        cx: &Cx<'_>,
    ) -> Result<Bound, AnalysisError> {
        // A TABLE argument is refused here (`Table` below never runs); no lambda scope reaches a subquery.
        super::super::python_udtf::refuse_table_argument(kind, e.origin)?;
        let env = self.sub_env(cx);
        let saved = std::mem::take(&mut self.lambdas);
        let rel = self.subquery_rel(plan, &env);
        let stale = std::mem::replace(&mut self.lambdas, saved);
        debug_assert!(stale.is_empty(), "a subquery leaks lambda scopes");
        let rel = rel?;
        if self.streams(&rel.plan) {
            return Err(AnalysisError::new(
                InvalidSubqueryExpressionStreamingQuery {},
                e.origin,
            ));
        }
        let (data_type, nullable) = match kind {
            SubqueryKind::Scalar => {
                if rel.out.len() != 1 {
                    return Err(AnalysisError::new(
                        InvalidSubqueryExpressionScalarSubqueryReturnMoreThanOneOutputColumn {
                            number: rel.out.len().to_string(),
                        },
                        e.origin,
                    ));
                }
                (
                    arg_type(rel.out[0].col.data_type.clone(), true).data_type,
                    true,
                )
            }
            SubqueryKind::Exists => (Some(DataType::Boolean), false),
            SubqueryKind::In(_) | SubqueryKind::Table(_) => (Some(DataType::Boolean), true),
        };
        let (kind, plan, values) = match kind {
            SubqueryKind::In(_) => {
                let (values, plan) = self.in_subquery(e, kids, &rel, cx)?;
                let exprs = values.iter().map(|v| Arc::clone(&v.expr)).collect();
                (SubqueryKind::In(exprs), plan, values)
            }
            k => (k.clone(), Arc::clone(&rel.plan), Vec::new()),
        };
        let level = cx.env.outer.len();
        let expr = Arc::new(Expr::new(ExprNode::Subquery { kind, plan }).with_origin(e.origin));
        let original = Arc::clone(&expr);
        let shown = shown_call(&expr, kids, &values);
        let expr = self.null_in_subquery(expr);
        let expr = self.in_global_aggregate(expr);
        // A rewrite must not rename the output column: the written `IN`
        // stays the shown form when no coercion gave one.
        let shown = shown.or_else(|| (!Arc::ptr_eq(&original, &expr)).then_some(original));
        let mut lateral: Vec<AttrId> = Vec::new();
        for id in kids.iter().flat_map(|k| k.lateral.iter()) {
            if !lateral.contains(id) {
                lateral.push(*id);
            }
        }
        Ok(Bound {
            expr,
            ty: ArgType {
                data_type,
                nullable,
            },
            agg: kids.iter().find_map(|k| k.agg),
            win: kids.iter().find_map(|k| k.win),
            outer: kids
                .iter()
                .filter_map(|k| k.outer)
                .chain(rel.outer.filter(|&l| l < level))
                .min(),
            lateral,
            shown,
        })
    }
}
