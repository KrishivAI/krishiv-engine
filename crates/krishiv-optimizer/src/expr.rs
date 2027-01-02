// SPDX-License-Identifier: Apache-2.0
//! Expression helpers shared by the rules: references, determinism,
//! conjuncts, substitution and semantic equality.

use std::collections::HashSet;
use std::sync::Arc;

use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, Literal, LogicalPlan,
    ResolvedExpr, ResolvedFunction,
};
use krishiv_types::DataType;

/// A set of attribute ids.
pub(crate) type Attrs = HashSet<AttrId, std::hash::BuildHasherDefault<AddrHasher>>;

/// A relation or an expression, for walks that enter subquery plans.
#[derive(Clone, Copy)]
enum Item<'a> {
    Plan(&'a LogicalPlan),
    /// An expression, and whether it sits inside a subquery plan.
    Expr(&'a Expr, bool),
}

/// A hasher for the addresses of plan nodes and attribute ids: they are already well spread,
/// so a multiply replaces SipHash (these sets are walked for every
/// expression of every rule).
#[derive(Debug, Default, Clone, Copy)]
pub struct AddrHasher(u64);

impl std::hash::Hasher for AddrHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 = (self.0.rotate_left(8) ^ u64::from(*b)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
    }

    fn write_usize(&mut self, n: usize) {
        self.0 = (self.0 ^ n as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0 ^ n).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }
}

/// A set of node addresses.
pub(crate) type AddrSet<T> = HashSet<*const T, std::hash::BuildHasherDefault<AddrHasher>>;

/// A map keyed by attribute ids (SipHash was the top optimizer symbol on long TPC-DS plans).
pub(crate) type AttrMap<V> =
    std::collections::HashMap<AttrId, V, std::hash::BuildHasherDefault<AddrHasher>>;

/// A map keyed by node addresses.
pub(crate) type AddrMap<T, V> =
    std::collections::HashMap<*const T, V, std::hash::BuildHasherDefault<AddrHasher>>;

/// Visits `e` and every expression and relation of its subquery plans
/// once each, without recursing.
fn walk<'a>(e: &'a Expr, mut f: impl FnMut(Item<'a>)) {
    // Most expressions are small: a short list is searched before any set is
    // built (the set costs an allocation and a hash per node, and this walk
    // runs for every expression of every rule).
    const SMALL: usize = 24;
    // A leaf (a column, a literal) is most of the expressions walked.
    if !matches!(e.node, ExprNode::Subquery { .. }) {
        let mut has_child = false;
        e.for_each_child(&mut |_| has_child = true);
        if !has_child {
            f(Item::Expr(e, false));
            return;
        }
    }
    let mut few: Vec<*const ()> = Vec::new();
    let mut seen: Option<AddrSet<()>> = None;
    let mut stack = vec![Item::Expr(e, false)];
    while let Some(item) = stack.pop() {
        let key: *const () = match item {
            Item::Plan(p) => std::ptr::from_ref(p).cast(),
            Item::Expr(x, _) => std::ptr::from_ref(x).cast(),
        };
        let fresh = match &mut seen {
            Some(set) => set.insert(key),
            None if few.contains(&key) => false,
            None if few.len() < SMALL => {
                few.push(key);
                true
            }
            None => {
                let mut set: AddrSet<()> = few.drain(..).collect();
                let fresh = set.insert(key);
                seen = Some(set);
                fresh
            }
        };
        if !fresh {
            continue;
        }
        f(item);
        match item {
            Item::Plan(p) => {
                p.for_each_expr(&mut |x| stack.push(Item::Expr(x, true)));
                p.for_each_child(&mut |c| stack.push(Item::Plan(c)));
            }
            Item::Expr(x, inside) => {
                if let ExprNode::Subquery { plan, .. } = &x.node {
                    stack.push(Item::Plan(plan));
                }
                x.for_each_child(&mut |c| stack.push(Item::Expr(c, inside)));
            }
        }
    }
}

/// Adds the attributes `e` reads to `out`: its columns, and every outer
/// reference inside its subquery plans (some may belong to a query further
/// out; callers intersect with the attributes they own).
pub(crate) fn references_into(e: &Expr, out: &mut Attrs) {
    walk(e, |item| {
        if let Item::Expr(x, inside) = item {
            match &x.node {
                ExprNode::Resolved(ResolvedExpr::Column(c)) if !inside => {
                    out.insert(c.id);
                }
                ExprNode::Resolved(ResolvedExpr::OuterColumn(c)) => {
                    out.insert(c.id);
                }
                _ => {}
            }
        }
    });
}

/// The attributes `e` reads; see [`references_into`].
pub(crate) fn references(e: &Expr) -> Attrs {
    let mut out = Attrs::default();
    references_into(e, &mut out);
    out
}

/// Whether `e` (subquery plans included) calls no nondeterministic function
/// (the registry's flag, which the analyzer copies into each call): a
/// predicate holding one is never moved, and a projection holding one is
/// never inlined.
pub(crate) fn is_deterministic(e: &Expr) -> bool {
    let nondeterministic = |x: &Expr| matches!(&x.node, ExprNode::Resolved(ResolvedExpr::Function(f)) if !f.deterministic);
    match quick(e, &mut 48, false, &nondeterministic) {
        Quick::Hit => return false,
        Quick::Miss => return true,
        Quick::Unknown => {}
    }
    let mut ok = true;
    walk(e, |item| {
        if let Item::Expr(x, _) = item
            && nondeterministic(x)
        {
            ok = false;
        }
    });
    ok
}

/// The answer of a bounded walk ([`quick`]).
enum Quick {
    Hit,
    Miss,
    /// Too big, or a subquery plan to enter: use [`walk`].
    Unknown,
}

/// Looks at up to 48 nodes of `e` without allocating: `hit` is asked of
/// each; a subquery is a hit when `subquery_hits`, else the answer is
/// unknown (its plan needs the full walk). Most expressions are this small
/// and the rewriter asks about every one of them at every node.
fn quick(e: &Expr, budget: &mut u32, subquery_hits: bool, hit: &dyn Fn(&Expr) -> bool) -> Quick {
    if *budget == 0 {
        return Quick::Unknown;
    }
    *budget -= 1;
    if matches!(e.node, ExprNode::Subquery { .. }) {
        return if subquery_hits {
            Quick::Hit
        } else {
            Quick::Unknown
        };
    }
    if hit(e) {
        return Quick::Hit;
    }
    let mut out = Quick::Miss;
    e.for_each_child(&mut |c| {
        if matches!(out, Quick::Miss) {
            out = quick(c, budget, subquery_hits, hit);
        }
    });
    out
}

/// Whether `e` holds a subquery expression.
pub(crate) fn has_subquery(e: &Expr) -> bool {
    match quick(e, &mut 48, true, &|_| false) {
        Quick::Hit => return true,
        Quick::Miss => return false,
        Quick::Unknown => {}
    }
    let mut found = false;
    walk(e, |item| {
        if let Item::Expr(x, false) = item {
            found |= matches!(x.node, ExprNode::Subquery { .. });
        }
    });
    found
}

/// Whether `e` reads a column of an enclosing query.
pub(crate) fn has_outer_reference(e: &Expr) -> bool {
    let mut found = false;
    walk(e, |item| {
        if let Item::Expr(x, _) = item {
            found |= matches!(x.node, ExprNode::Resolved(ResolvedExpr::OuterColumn(_)));
        }
    });
    found
}

/// Adds to `out` the attributes `e` (its subquery plans included) reads as
/// columns of an enclosing query.
pub(crate) fn outer_columns_into(e: &Expr, out: &mut Attrs) {
    walk(e, |item| {
        if let Item::Expr(x, _) = item
            && let ExprNode::Resolved(ResolvedExpr::OuterColumn(c)) = &x.node
        {
            out.insert(c.id);
        }
    });
}

/// Whether `e` calls an aggregate function.
pub(crate) fn has_aggregate(e: &Expr) -> bool {
    let mut found = false;
    walk(e, |item| {
        if let Item::Expr(x, false) = item
            && let ExprNode::Resolved(ResolvedExpr::Function(f)) = &x.node
        {
            found |= f.kind == FunctionKind::Aggregate;
        }
    });
    found
}

/// The operator and arguments of a resolved scalar call of a builtin.
pub(crate) fn builtin(e: &Expr) -> Option<(Builtin, &[Arc<Expr>], &ResolvedFunction)> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(
            f @ ResolvedFunction {
                id: FunctionId::Builtin(b),
                kind: FunctionKind::Scalar,
                ..
            },
        )) => Some((*b, &f.args, f)),
        _ => None,
    }
}

/// The conjuncts of `e`, splitting nested `and`s, in order.
pub(crate) fn conjuncts(e: &Arc<Expr>) -> Vec<Arc<Expr>> {
    let mut out = Vec::new();
    let mut seen = crate::expr::AddrSet::default();
    let mut stack = vec![Arc::clone(e)];
    while let Some(x) = stack.pop() {
        // A repeated (shared) operand adds nothing: `x and x` is `x`.
        if !seen.insert(Arc::as_ptr(&x)) {
            continue;
        }
        match builtin(&x) {
            Some((Builtin::And, [a, b], _)) => {
                stack.push(Arc::clone(b));
                stack.push(Arc::clone(a));
            }
            _ => out.push(x),
        }
    }
    out
}

/// The disjuncts of `e`, splitting nested `or`s, in order.
pub(crate) fn disjuncts(e: &Arc<Expr>) -> Vec<Arc<Expr>> {
    let mut out = Vec::new();
    let mut seen = crate::expr::AddrSet::default();
    let mut stack = vec![Arc::clone(e)];
    while let Some(x) = stack.pop() {
        // A repeated (shared) operand adds nothing: `x or x` is `x`.
        if !seen.insert(Arc::as_ptr(&x)) {
            continue;
        }
        match builtin(&x) {
            Some((Builtin::Or, [a, b], _)) => {
                stack.push(Arc::clone(b));
                stack.push(Arc::clone(a));
            }
            _ => out.push(x),
        }
    }
    out
}

/// A resolved scalar call of a builtin, without a filter.
pub(crate) fn call_builtin(
    op: Builtin,
    args: Vec<Arc<Expr>>,
    data_type: DataType,
) -> ResolvedFunction {
    let nullable = args.iter().any(|a| nullable(a));
    ResolvedFunction {
        id: FunctionId::Builtin(op),
        kind: FunctionKind::Scalar,
        args,
        distinct: false,
        filter: None,
        within_group: Vec::new(),
        data_type,
        nullable,
        deterministic: true,
    }
}

/// A resolved scalar call of a builtin.
pub(crate) fn call(op: Builtin, args: Vec<Arc<Expr>>, data_type: DataType) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        call_builtin(op, args, data_type),
    ))))
}

/// A call like `like` (its type and nullability kept) of builtin `op` on
/// `args`.
pub(crate) fn recall(like: &ResolvedFunction, op: Builtin, args: Vec<Arc<Expr>>) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id: FunctionId::Builtin(op),
            args,
            ..like.clone()
        },
    ))))
}

/// From a predicate over both sides of an inner join, a predicate over
/// `side` alone that it implies: for `(a1 and b1) or (a2 and b2)`, `a1 or
/// a2` when each disjunct has a conjunct over `side` alone. Filter pushdown
/// adds it below the join, and join ordering discounts it from the
/// predicate's selectivity. Equal parts are given once (`a or (a and b2)`
/// implies `a`, not `a or a`): a rule that looks for the predicate on `side`
/// finds it as constant folding leaves it, and does not add it again.
pub(crate) fn implied(pred: &Arc<Expr>, side: &Attrs) -> Option<Arc<Expr>> {
    let parts = disjuncts(pred);
    if parts.len() < 2 || has_subquery(pred) {
        return None;
    }
    let mut out: Vec<Arc<Expr>> = Vec::new();
    for d in &parts {
        let mine: Vec<_> = conjuncts(d)
            .into_iter()
            .filter(|c| references(c).is_subset(side))
            .collect();
        let part = and_all(mine)?;
        if !is_deterministic(&part) || !out.iter().any(|p| same(p, &part)) {
            out.push(part);
        }
    }
    or_all(out)
}

/// `pred` with the column equalities every one of its disjuncts holds
/// taken out as conjuncts of their own: `(a = b and x) or (a = b and y)` is
/// `a = b` and `x or y` (distributivity, which holds in three-valued logic
/// too). A plain column equality cannot raise and is deterministic, so
/// evaluating it once instead of in each disjunct changes nothing. Join
/// ordering needs it: an `or` over three inputs whose disjuncts all join
/// the same keys (TPC-DS q13) is otherwise one condition over all three,
/// and the inputs meet only in a cross product.
pub(crate) fn common_equalities(pred: &Arc<Expr>) -> Vec<Arc<Expr>> {
    let parts = disjuncts(pred);
    if parts.len() < 2 || has_subquery(pred) {
        return vec![Arc::clone(pred)];
    }
    let each: Vec<Vec<Arc<Expr>>> = parts.iter().map(conjuncts).collect();
    let is_column = |e: &Expr| matches!(e.node, ExprNode::Resolved(ResolvedExpr::Column(_)));
    let common: Vec<Arc<Expr>> = each[0]
        .iter()
        .filter(|c| matches!(builtin(c), Some((Builtin::Eq, [l, r], _)) if is_column(l) && is_column(r)))
        .filter(|c| each[1..].iter().all(|d| d.iter().any(|x| same(x, c))))
        .cloned()
        .collect();
    if common.is_empty() {
        return vec![Arc::clone(pred)];
    }
    let mut rest = Vec::with_capacity(each.len());
    for d in &each {
        let left: Vec<Arc<Expr>> = d
            .iter()
            .filter(|x| !common.iter().any(|c| same(x, c)))
            .cloned()
            .collect();
        match and_all(left) {
            Some(e) => rest.push(e),
            // A disjunct of only common equalities: the `or` always holds
            // once they do.
            None => return common,
        }
    }
    let mut out = common;
    out.extend(or_all(rest));
    out
}

/// `a and b and ...`, left-deep; `None` for no predicates.
pub(crate) fn and_all(preds: impl IntoIterator<Item = Arc<Expr>>) -> Option<Arc<Expr>> {
    preds
        .into_iter()
        .reduce(|a, b| call(Builtin::And, vec![a, b], DataType::Boolean))
}

/// `a or b or ...`, left-deep; `None` for no predicates.
pub(crate) fn or_all(preds: impl IntoIterator<Item = Arc<Expr>>) -> Option<Arc<Expr>> {
    preds
        .into_iter()
        .reduce(|a, b| call(Builtin::Or, vec![a, b], DataType::Boolean))
}

/// A literal expression.
pub(crate) fn lit(value: Literal) -> Arc<Expr> {
    Arc::new(Expr::literal(value))
}

/// A column reference.
pub(crate) fn column(c: &BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
        c.clone(),
    ))))
}

/// Whether `e` may be null, conservatively.
pub(crate) fn nullable(e: &Expr) -> bool {
    match &e.node {
        ExprNode::Literal(l) => matches!(l, Literal::Null(_)),
        ExprNode::Resolved(
            ResolvedExpr::Column(c)
            | ResolvedExpr::OuterColumn(c)
            | ResolvedExpr::Alias { output: c, .. },
        ) => c.nullable,
        ExprNode::Resolved(ResolvedExpr::Function(f)) => f.nullable,
        _ => true,
    }
}

/// The type of `e`, when known.
pub(crate) fn data_type(e: &Expr) -> Option<DataType> {
    match &e.node {
        ExprNode::Literal(l) => crate::fold::literal_type(l),
        ExprNode::Resolved(
            ResolvedExpr::Column(c)
            | ResolvedExpr::OuterColumn(c)
            | ResolvedExpr::Alias { output: c, .. },
        ) => Some(c.data_type.clone()),
        ExprNode::Resolved(ResolvedExpr::Function(f)) => Some(f.data_type.clone()),
        ExprNode::Cast { to, .. } => Some(to.clone()),
        _ => None,
    }
}

/// The expression an output entry computes: an alias's child, or the
/// expression itself.
pub(crate) fn strip_alias(e: &Arc<Expr>) -> &Arc<Expr> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => expr,
        _ => e,
    }
}

/// The attribute an output entry (a column or an alias) produces.
pub(crate) fn output_of(e: &Expr) -> Option<&BoundColumn> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::Alias { output: c, .. }) => {
            Some(c)
        }
        _ => None,
    }
}

/// `e` with each column in `map` replaced by its expression. Subquery plans
/// are not entered: callers never substitute into a predicate whose
/// subqueries reference a replaced attribute.
pub(crate) fn substitute(e: &Arc<Expr>, map: &AttrMap<Arc<Expr>>) -> Arc<Expr> {
    if map.is_empty() {
        return Arc::clone(e);
    }
    let out = Arc::clone(e).transform_up(&mut |x| {
        Ok::<_, std::convert::Infallible>(match &x.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) => map.get(&c.id).map_or(x, Arc::clone),
            _ => x,
        })
    });
    match out {
        Ok(v) => v,
        Err(never) => match never {},
    }
}

/// `e` with every column id lowered by `offset` (no subqueries inside).
pub(crate) fn unshift(e: &Arc<Expr>, offset: u64) -> Option<Arc<Expr>> {
    let out: Result<_, ()> = Arc::clone(e).transform_up(&mut |x| match &x.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => {
            let id = AttrId(c.id.0.checked_sub(offset).ok_or(())?);
            Ok(column(&BoundColumn { id, ..c.clone() }))
        }
        _ => Ok(x),
    });
    out.ok()
}

/// Whether `a` and `b` compute the same thing: equal apart from origins.
/// Conservative: subqueries, aliases and filtered calls are never equal.
/// Linear in the distinct node pairs, so shared subexpressions stay cheap.
pub(crate) fn same(a: &Expr, b: &Expr) -> bool {
    same_in(a, b, &mut HashSet::new())
}

fn same_in(a: &Expr, b: &Expr, equal: &mut HashSet<(*const Expr, *const Expr)>) -> bool {
    let key = (std::ptr::from_ref(a), std::ptr::from_ref(b));
    if key.0 == key.1 || equal.contains(&key) {
        return true;
    }
    let result = match (&a.node, &b.node) {
        (ExprNode::Literal(x), ExprNode::Literal(y)) => x == y,
        (
            ExprNode::Resolved(ResolvedExpr::Column(x)),
            ExprNode::Resolved(ResolvedExpr::Column(y)),
        )
        | (
            ExprNode::Resolved(ResolvedExpr::OuterColumn(x)),
            ExprNode::Resolved(ResolvedExpr::OuterColumn(y)),
        ) => x.id == y.id,
        (
            ExprNode::Resolved(ResolvedExpr::Function(x)),
            ExprNode::Resolved(ResolvedExpr::Function(y)),
        ) => {
            (x.id.clone(), x.kind, x.distinct, &x.data_type)
                == (y.id.clone(), y.kind, y.distinct, &y.data_type)
                && x.filter.is_none()
                && y.filter.is_none()
                && x.args.len() == y.args.len()
                && x.args
                    .iter()
                    .zip(&y.args)
                    .all(|(p, q)| same_in(p, q, equal))
        }
        (
            ExprNode::Cast {
                expr: x,
                to: t,
                mode: m,
            },
            ExprNode::Cast {
                expr: y,
                to: u,
                mode: n,
            },
        ) => t == u && m == n && same_in(x, y, equal),
        _ => false,
    };
    if result {
        equal.insert(key);
    }
    result
}

/// The columns of `a = b` over two plain columns of the same type, which
/// is transitive (`=`, not `<=>`: a null never matches, so with `a = b`
/// and `b = c`, `a = c` holds of every row that passes both). Array, map
/// and struct columns are left out: a class can turn a join key into a
/// filter of one input, and the executor's scalar `=` does not compare
/// every nested type its join keys do (a struct holding an array), so
/// their equalities stay as the query wrote them.
pub(crate) fn equality(e: &Expr) -> Option<[&BoundColumn; 2]> {
    let Some((Builtin::Eq, [a, b], _)) = builtin(e) else {
        return None;
    };
    fn col(e: &Expr) -> Option<&BoundColumn> {
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c),
            _ => None,
        }
    }
    let (a, b) = (col(a)?, col(b)?);
    (a.id != b.id && a.data_type == b.data_type && !a.data_type.is_nested()).then_some([a, b])
}

/// The classes of the column equalities `a = b` (same type) among `preds`.
pub(crate) fn equality_classes<'a>(preds: impl IntoIterator<Item = &'a Arc<Expr>>) -> Classes {
    let mut classes = Classes::default();
    for p in preds {
        if let Some([a, b]) = equality(p) {
            classes.union([a.id, b.id]);
        }
    }
    classes
}

/// Union-find over attributes, for the equalities that a set of joined
/// inputs already holds.
#[derive(Default)]
pub(crate) struct Classes(AttrMap<AttrId>);

impl Classes {
    pub(crate) fn find(&mut self, mut x: AttrId) -> AttrId {
        while let Some(&p) = self.0.get(&x) {
            if p == x {
                break;
            }
            let gp = self.0.get(&p).copied().unwrap_or(p);
            self.0.insert(x, gp);
            x = gp;
        }
        x
    }

    /// Joins the classes of `a` and `b`; false when they were one already.
    pub(crate) fn union(&mut self, [a, b]: [AttrId; 2]) -> bool {
        let (ra, rb) = (self.find(a), self.find(b));
        if ra == rb {
            return false;
        }
        self.0.insert(ra, rb);
        self.0.entry(rb).or_insert(rb);
        true
    }
}
