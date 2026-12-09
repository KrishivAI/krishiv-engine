// SPDX-License-Identifier: Apache-2.0
//! `regr_avgx(y, x)` and `regr_avgy(y, x)` over a decimal. Spark replaces them
//! with `avg(IF(y IS NOT NULL AND x IS NOT NULL, x, NULL))` (`y` for
//! `regr_avgy`), so a decimal argument averages as a decimal
//! (`DECIMAL(15,2)` gives `DECIMAL(19,6)`; Spark 4.0.5, 4.2.1 and 4.3.0 runs).
//! Other numeric arguments average as `DOUBLE` either way and stay on the
//! registry's own aggregate. A string beside the decimal is cast to `DOUBLE`
//! (Spark's implicit cast to the aggregate's input, in both ANSI modes; Spark
//! 4.2.0 and 4.3.0 runs), so a malformed one drops its pair with ANSI off.

use super::*;

impl Resolver<'_> {
    /// Whether `name(kids)` is one of the two over a decimal. The other
    /// operand must be numeric, a string or NULL too: anything else stays on the
    /// registry's aggregate, whose input check refuses it as Spark does
    /// (`regr_avgx(map(1, 1), 2.0BD)` is a `DATATYPE_MISMATCH`).
    pub(super) fn is_decimal_regr_avg(name: &str, kids: &[Bound]) -> bool {
        let (averaged, other) = match name {
            "regr_avgy" => (0, 1),
            "regr_avgx" => (1, 0),
            _ => return false,
        };
        let numeric = |k: &Bound| match &k.ty.data_type {
            None | Some(DataType::Null) => true,
            Some(t) => coerce::is_numeric(t) || t.is_string_type(),
        };
        kids.get(averaged)
            .is_some_and(|k| matches!(k.ty.data_type, Some(DataType::Decimal(_))))
            && kids.get(other).is_some_and(numeric)
    }

    /// The call as the `avg` Spark makes it, shown as written. `top` is the
    /// call's own context (an aggregate or a window function).
    pub(super) fn decimal_regr_avg(
        &mut self,
        e: &Arc<Expr>,
        f: &FunctionCall,
        name: &str,
        kids: &[Bound],
        top: Ctx,
        cx: &Cx<'_>,
    ) -> Result<Bound, AnalysisError> {
        let origin = e.origin;
        let call = |name: &str, args: Vec<Arc<Expr>>, distinct: bool, filter| {
            Arc::new(
                Expr::new(ExprNode::Function(FunctionCall {
                    sql_operator: None,
                    name: name.to_owned(),
                    qualifier: Vec::new(),
                    args,
                    arg_names: Vec::new(),
                    distinct,
                    filter,
                    within_group: Vec::new(),
                }))
                .with_origin(origin),
            )
        };
        // The other operand as the aggregate reads it: a string is cast to `DOUBLE`.
        let read = |k: &Bound| match k.ty.data_type {
            Some(ref t) if t.is_string_type() => self.implicit_cast(k, Some(DataType::Double)).expr,
            _ => Arc::clone(&k.expr),
        };
        let (y, x) = (read(&kids[0]), read(&kids[1]));
        let (y, x) = (&y, &x);
        let present = |a: &Arc<Expr>| call("isnotnull", vec![Arc::clone(a)], false, None);
        let both = call("and", vec![present(y), present(x)], false, None);
        let value = if name == "regr_avgy" { y } else { x };
        let null = Arc::new(Expr::new(ExprNode::Literal(Literal::Null(None))).with_origin(origin));
        let paired = call("if", vec![both, Arc::clone(value), null], false, None);
        let filter = f
            .filter
            .is_some()
            .then(|| kids.get(2).map(|b| Arc::clone(&b.expr)))
            .flatten();
        let average = call("avg", vec![paired], f.distinct, filter);
        let mut b = self.expr_in(top, &average, cx)?;
        // Every child, the FILTER included: an outer reference in the
        // filter alone still makes an enclosing subquery correlated.
        b.carry_markers(kids);
        b.shown = Some(with_children(
            e,
            kids[..2].iter().map(Bound::shown).collect(),
        ));
        Ok(b)
    }
}
