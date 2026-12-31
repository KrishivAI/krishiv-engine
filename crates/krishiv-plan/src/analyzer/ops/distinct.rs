// SPDX-License-Identifier: Apache-2.0
//! DISTINCT aggregates: the rewrite, the lift of calls and the aggregation check.

use super::*;

impl Resolver<'_> {
    /// Whether `items` (bound select items) hold what Spark's
    /// `RewriteDistinctAggregates` rewrites: several distinct argument
    /// sets, or a distinct aggregate with a filter. A single distinct set
    /// without a filter plans as one aggregate (the executor's
    /// two-phase distinct plan).
    pub(in crate::analyzer) fn needs_distinct_rewrite(items: &[Bound]) -> bool {
        let mut sets: Vec<Vec<u128>> = Vec::new();
        let mut memo = HashMap::new();
        let mut any_filtered = false;
        for (_, f) in Self::aggregate_calls(items) {
            if !f.distinct {
                continue;
            }
            any_filtered = any_filtered || f.filter.is_some();
            let mut set: Vec<u128> = f.args.iter().map(|a| semantic_key(a, &mut memo)).collect();
            set.sort_unstable();
            if !sets.contains(&set) {
                sets.push(set);
            }
        }
        sets.len() > 1 || any_filtered
    }

    /// Whether a single-set `DISTINCT` call, which plans as one aggregate, has a map argument
    /// equal to a plain grouping column beside one that is not, where maps keep their entry
    /// order. The one aggregate has a single boundary for all its arguments, so such a call
    /// goes through the expansion, which orders the key-equal arguments first (Spark:
    /// `count(DISTINCT m, m2) ... GROUP BY m` compares `m` sorted and `m2` in entry order).
    pub(in crate::analyzer) fn mixed_key_map_distinct(
        &self,
        group: &[Bound],
        items: &[Bound],
    ) -> bool {
        if !self.maps_keep_order() {
            return false;
        }
        let mut memo = HashMap::new();
        let keys = key_column_keys(group, &mut memo);
        !keys.is_empty()
            && Self::aggregate_calls(items)
                .iter()
                .any(|(_, f)| is_mixed_call(f, &keys, &mut memo))
    }

    /// Whether maps keep their entry order in `DISTINCT` arguments at all: before 4.3, or with
    /// `spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled` off.
    pub(in crate::analyzer) fn maps_keep_order(&self) -> bool {
        self.ctx.profile < crate::analyzer::SparkProfile::V4_3
            || !self.ctx.conf.insert_map_sort_in_distinct
    }

    /// For a plain aggregate (the expansion declined, or was not asked) whose `DISTINCT` call is
    /// mixed (see [`Self::mixed_key_map_distinct`]): `items` with the key-equal arguments of each
    /// such `count` put first, and how many there are, so the aggregate's boundary is
    /// `grouping.len()` plus that count (argument order does not change a `count`). Any other
    /// mixed call, and any select list with an inlined SQL function (its calls are keyed by node
    /// address, which a rewrite changes), is refused rather than answered in the wrong order.
    pub(in crate::analyzer) fn key_args_first(
        &self,
        group: &[Bound],
        items: &[Bound],
        origin: Origin,
    ) -> Result<Option<(Vec<Bound>, usize)>, AnalysisError> {
        if !self.mixed_key_map_distinct(group, items) {
            return Ok(None);
        }
        if !self.call_keys(&mut HashMap::new()).is_empty() {
            return Err(unsupported(
                "a DISTINCT call over a grouping map column and another map beside an inlined SQL function",
                origin,
            ));
        }
        let mut memo = HashMap::new();
        let keys = key_column_keys(group, &mut memo);
        let mut on_key_count = 0usize;
        let mut out = Vec::with_capacity(items.len());
        for b in items {
            let expr = Arc::clone(&b.expr).transform_up(&mut |x| {
                let ExprNode::Resolved(ResolvedExpr::Function(f)) = &x.node else {
                    return Ok(x);
                };
                if !is_mixed_call(f, &keys, &mut memo) {
                    return Ok(x);
                }
                // A built-in `count` only: a session UDF of that name is no count, and its
                // arguments are not ours to reorder.
                if f.id.name() != "count" || !matches!(f.id, crate::FunctionId::Registry { .. }) {
                    return Err(unsupported(
                        "a DISTINCT call other than count over a grouping map column and another map",
                        origin,
                    ));
                }
                let (on_key, off_key): (Vec<_>, Vec<_>) = f
                    .args
                    .iter()
                    .cloned()
                    .partition(|a| keys.contains(&semantic_key(a, &mut memo)));
                // One boundary serves the aggregate: calls with different key-equal argument
                // counts would disagree on it.
                if on_key_count != 0 && on_key_count != on_key.len() {
                    return Err(unsupported(
                        "mixed DISTINCT calls over a grouping map column with different numbers of key arguments",
                        origin,
                    ));
                }
                on_key_count = on_key.len();
                let mut e = Arc::unwrap_or_clone(x);
                if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &mut e.node {
                    f.args = on_key.into_iter().chain(off_key).collect();
                }
                Ok(Arc::new(e))
            })?;
            out.push(Bound { expr, ..b.clone() });
        }
        Ok(Some((out, on_key_count)))
    }

    /// The aggregate calls of bound select items, once each (keyed as the
    /// physical planner keys them: the whole call, filter included).
    pub(in crate::analyzer) fn aggregate_calls(items: &[Bound]) -> Vec<(String, ResolvedFunction)> {
        let mut calls: Vec<(String, ResolvedFunction)> = Vec::new();
        for b in items {
            let _ = crate::walk::visit_distinct(crate::walk::Node::Expr(&b.expr), |n| {
                if let crate::walk::Node::Expr(x) = n
                    && let ExprNode::Resolved(ResolvedExpr::Function(f)) = &x.node
                    && f.kind == FunctionKind::Aggregate
                {
                    // The identity, not the display: a session UDF and a
                    // built-in of its name are two calls.
                    let key = crate::identity_string(x);
                    if !calls.iter().any(|(k, _)| *k == key) {
                        calls.push((key, f.clone()));
                    }
                }
                std::ops::ControlFlow::Continue(())
            });
        }
        calls
    }

    /// Whether argument `n` of a `DISTINCT` call is a constant that
    /// `RewriteDistinctAggregates` leaves in place (Spark skips foldable
    /// children): any argument after the first, so a one-argument
    /// `count(DISTINCT 0.8)` still distincts its argument.
    pub(in crate::analyzer) fn constant_distinct_arg(&self, n: usize, a: &Arc<Expr>) -> bool {
        n >= 1 && self.fold(a, self.ctx.conf.ansi).is_some()
    }

    /// Whether argument `n` of another aggregate stays in its call (Spark skips the foldable
    /// children of these too): also a constant the folding has no value for, such as the array
    /// of percentages of a `percentile`.
    fn constant_regular_arg(&self, n: usize, a: &Arc<Expr>) -> bool {
        n >= 1 && (self.foldable(a) || self.constant_distinct_arg(n, a))
    }

    /// Spark's `RewriteDistinctAggregates`: `None` when the aggregate
    /// plans as one (see [`needs_distinct_rewrite`](Self::needs_distinct_rewrite)),
    /// else an `Expand` (one projection per distinct argument set, plus
    /// one for the other aggregates, told apart by a group id) and two
    /// ordinary aggregates. The second aggregate's output keeps the
    /// select list's attributes, so `HAVING` and `ORDER BY` above resolve
    /// as ever.
    ///
    /// The expansion evaluates every distinct argument (and every
    /// distinct filter) once per row, in its set's projection, and passes
    /// the input's columns through every projection. The first aggregate
    /// groups by the grouping expressions, the distinct arguments and the
    /// id, computing the other aggregates and, for each filtered
    /// distinct call, whether any row of the group passes its filter
    /// (`max` of it). The second groups by the grouping expressions,
    /// counting each distinct argument where the id is its set's (and the
    /// filter passed) and taking the other aggregates' values where the
    /// id is the plain one.
    pub(in crate::analyzer) fn rewrite_distinct(
        &mut self,
        origin: Origin,
        c: &Rel,
        group: &[Bound],
        items: &[Bound],
        global: bool,
        env: &Arc<Env>,
    ) -> Result<Option<Rel>, AnalysisError> {
        // Items computed above this aggregate (lateral aliases, windows)
        // stay on the ordinary path, which rejects several distinct sets
        // loudly, as does anything this rewrite does not trigger on.
        if items
            .iter()
            .any(|b| !b.lateral.is_empty() || b.win.is_some())
            || !(Self::needs_distinct_rewrite(items) || self.mixed_key_map_distinct(group, items))
        {
            return Ok(None);
        }
        let calls = Self::aggregate_calls(items);
        // A `DISTINCT` call with an ordering has its keys among the arguments the expansion would
        // split, one keeping collated values dedupes by key: leave them to the ordinary path.
        if calls.iter().any(|(_, f)| {
            (f.distinct && !f.within_group.is_empty())
                || super::super::unexecutable::keeps_collated(f)
        }) {
            return Ok(None);
        }
        let mut memo = HashMap::new();
        // The distinct argument sets in order of first appearance, with
        // the indices of their calls; then the other calls.
        let mut sets: Vec<(Vec<u128>, Vec<usize>)> = Vec::new();
        let mut regular: Vec<usize> = Vec::new();
        for (i, (_, f)) in calls.iter().enumerate() {
            if !f.distinct {
                regular.push(i);
                continue;
            }
            let mut key: Vec<u128> = f
                .args
                .iter()
                .enumerate()
                .filter(|(n, a)| !self.constant_distinct_arg(*n, a))
                .map(|(_, a)| semantic_key(a, &mut memo))
                .collect();
            key.sort_unstable();
            match sets.iter_mut().find(|(k, _)| *k == key) {
                Some((_, v)) => v.push(i),
                None => sets.push((key, vec![i])),
            }
        }
        // A global aggregate over no rows evaluates each call on an empty
        // group; a regular call becomes `first` of its partial result, which
        // is NULL there. A built-in is coalesced to its value over no rows
        // below, but an aggregate UDF's is unknown at analysis.
        if global
            && regular
                .iter()
                .any(|&i| matches!(calls[i].1.id, crate::FunctionId::Udf { .. }))
        {
            return Err(unsupported(
                "an aggregate UDF without GROUP BY next to a filtered DISTINCT aggregate or several DISTINCT argument sets",
                origin,
            ));
        }
        // Every distinct argument, once (in order of first appearance),
        // with its nullable expansion column.
        let zone = self.ctx.conf.session_zone;
        let empty = Self::cx(&[], &[], env, "Aggregate");
        let mut child_exprs: Vec<Arc<Expr>> = Vec::new();
        let mut child_keys: Vec<u128> = Vec::new();
        for (_, members) in &sets {
            for &i in members {
                for (n, a) in calls[i].1.args.iter().enumerate() {
                    if self.constant_distinct_arg(n, a) {
                        continue;
                    }
                    let k = semantic_key(a, &mut memo);
                    if !child_keys.contains(&k) {
                        child_keys.push(k);
                        child_exprs.push(Arc::clone(a));
                    }
                }
            }
        }
        // A distinct argument that is a grouping column compares as the key, sorted (Spark's
        // `InsertMapSortInAggregate` puts the key's sorted alias in its place; a computed key is
        // pulled out first, so only a plain column matches): only a map argument that is no
        // such key can keep its entry order.
        let column_keys: HashSet<u128> = group
            .iter()
            .filter(|b| matches!(b.expr.node, ExprNode::Resolved(ResolvedExpr::Column(_))))
            .map(|b| semantic_key(&b.expr, &mut memo))
            .collect();
        // The arguments equal to a grouping column go first, so the first aggregate's boundary
        // (keys, then those arguments) keeps them sorted while the others keep their entry order.
        let (on_key, off_key): (Vec<_>, Vec<_>) = child_exprs
            .iter()
            .cloned()
            .zip(child_keys.iter().copied())
            .partition(|(_, k)| column_keys.contains(k));
        let on_key_count = on_key.len();
        (child_exprs, child_keys) = on_key.into_iter().chain(off_key).unzip();
        let mut map_arg_off_key = false;
        let mut child_cols: Vec<Attr> = Vec::with_capacity(child_exprs.len());
        for (a, k) in child_exprs.iter().zip(&child_keys) {
            let ty = self.bind(a, &empty)?.ty;
            map_arg_off_key |= !column_keys.contains(k)
                && ty
                    .data_type
                    .as_ref()
                    .is_some_and(crate::analyzer::holds_map);
            let col = self.attr(
                &pretty(a, zone),
                &ArgType {
                    data_type: ty.data_type.clone(),
                    nullable: true,
                },
            );
            child_cols.push(Attr {
                col,
                qual: no_qual(),
                source: None,
                duplicate: false,
            });
        }
        let gid_attr = Attr {
            col: self.attr(
                "gid",
                &ArgType::new(krishiv_types::DataType::Integer, false),
            ),
            qual: no_qual(),
            source: None,
            duplicate: false,
        };
        // The grouping expressions that are not plain input columns, once
        // each: computed below the expansion so every projection groups
        // alike (an inline non-deterministic key would group apart).
        let mut computed: Vec<(u128, Arc<Expr>, Attr)> = Vec::new();
        for b in group {
            if matches!(b.expr.node, ExprNode::Resolved(ResolvedExpr::Column(_))) {
                continue;
            }
            let k = semantic_key(&b.expr, &mut memo);
            if computed.iter().any(|(j, _, _)| *j == k) {
                continue;
            }
            let ty = self.bind(&b.expr, &empty)?.ty;
            let col = self.attr(
                &pretty(&b.expr, zone),
                &ArgType {
                    data_type: ty.data_type.clone(),
                    nullable: true,
                },
            );
            computed.push((
                k,
                Arc::clone(&b.expr),
                Attr {
                    col,
                    qual: no_qual(),
                    source: None,
                    duplicate: false,
                },
            ));
        }
        // A distinct call's filter that reads a subquery is computed below
        // the expansion too (the subquery rewrite joins it to the input
        // there); the projections read its column.
        let mut filter_cols: Vec<(u128, Attr)> = Vec::new();
        for (_, f) in &calls {
            let Some(filter) = &f.filter else {
                continue;
            };
            if !f.distinct || !has_subquery(filter) {
                continue;
            }
            let k = semantic_key(filter, &mut memo);
            if filter_cols.iter().any(|(j, _)| *j == k) {
                continue;
            }
            let col = self.attr(
                &pretty(filter, zone),
                &ArgType::new(krishiv_types::DataType::Boolean, true),
            );
            let attr = Attr {
                col,
                qual: no_qual(),
                source: None,
                duplicate: false,
            };
            computed.push((k, Arc::clone(filter), attr.clone()));
            filter_cols.push((k, attr));
        }
        // One nullable boolean column per filtered distinct call: whether
        // some row of the group passes its filter.
        let mut cond_cols: Vec<(usize, Attr)> = Vec::new();
        for (i, (_, f)) in calls.iter().enumerate() {
            if !f.distinct {
                continue;
            }
            let Some(filter) = &f.filter else {
                continue;
            };
            let col = self.attr(
                &pretty(filter, zone),
                &ArgType::new(krishiv_types::DataType::Boolean, true),
            );
            cond_cols.push((
                i,
                Attr {
                    col,
                    qual: no_qual(),
                    source: None,
                    duplicate: false,
                },
            ));
        }
        // The other aggregates' arguments that are not plain columns, once
        // each: evaluated in the plain projection. A constant after the first
        // argument stays in its call, as for the distinct calls: a precision,
        // a percentage or a delimiter must be a literal there.
        let mut regular_exprs: Vec<(u128, Arc<Expr>)> = Vec::new();
        for &i in &regular {
            for (n, a) in calls[i].1.args.iter().enumerate() {
                if matches!(a.node, ExprNode::Resolved(ResolvedExpr::Column(_)))
                    || self.constant_regular_arg(n, a)
                {
                    continue;
                }
                let k = semantic_key(a, &mut memo);
                if regular_exprs.iter().any(|(j, _)| *j == k) {
                    continue;
                }
                regular_exprs.push((k, Arc::clone(a)));
            }
        }
        let mut regular_cols: Vec<(u128, Attr)> = Vec::with_capacity(regular_exprs.len());
        for (k, a) in &regular_exprs {
            let ty = self.bind(a, &empty)?.ty;
            let col = self.attr(
                &pretty(a, zone),
                &ArgType {
                    data_type: ty.data_type.clone(),
                    nullable: true,
                },
            );
            regular_cols.push((
                *k,
                Attr {
                    col,
                    qual: no_qual(),
                    source: None,
                    duplicate: false,
                },
            ));
        }
        // The expansion's input: the child's columns and the computed
        // grouping expressions.
        let computed_cols: Vec<(u128, Attr)> =
            computed.iter().map(|(k, _, a)| (*k, a.clone())).collect();
        let e0 = if computed.is_empty() {
            c.clone()
        } else {
            // The child's columns pass through, then the computed keys.
            let mut exprs: Vec<Arc<Expr>> = c
                .out
                .iter()
                .map(|a| col_expr(&a.col, Origin::UNKNOWN))
                .collect();
            let mut out: Vec<Attr> = c.out.to_vec();
            for (_, e, a) in &computed {
                exprs.push(Arc::new(
                    Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
                        expr: Arc::clone(e),
                        output: a.col.clone(),
                    }))
                    .with_origin(origin),
                ));
                out.push(a.clone());
            }
            self.projection(Origin::UNKNOWN, c, exprs, out)
        };
        // The expansion's output: the input's columns, the group id, one
        // column per distinct argument, distinct filter and computed
        // other-aggregate argument.
        let mut out: Vec<Attr> = e0.out.to_vec();
        out.push(gid_attr.clone());
        out.extend(child_cols.iter().cloned());
        out.extend(cond_cols.iter().map(|(_, a)| a.clone()));
        out.extend(regular_cols.iter().map(|(_, a)| a.clone()));
        let null_of = |a: &Attr| {
            Arc::new(Expr::new(ExprNode::Literal(Literal::Null(Some(
                a.col.data_type.clone(),
            )))))
        };
        let gid_lit = |g: i32| Arc::new(Expr::new(ExprNode::Literal(Literal::Integer(g))));
        let gid_set = |s: usize| {
            i32::try_from(s)
                .map_err(|_| unsupported("that many distinct sets", origin))
                .map(gid_lit)
        };
        let mut projections: Vec<Vec<Arc<Expr>>> = Vec::with_capacity(sets.len() + 1);
        if !regular.is_empty() {
            let mut row: Vec<Arc<Expr>> = e0
                .out
                .iter()
                .map(|a| col_expr(&a.col, Origin::UNKNOWN))
                .collect();
            row.push(gid_lit(0));
            row.extend(child_cols.iter().map(null_of));
            row.extend(cond_cols.iter().map(|(_, a)| null_of(a)));
            // The other aggregates' non-column arguments evaluate in
            // this projection (each once per row), into their columns;
            // plain columns read the input's own.
            for (_, a) in &regular_exprs {
                row.push(Arc::clone(a));
            }
            projections.push(row);
        }
        for (s, (_, members)) in sets.iter().enumerate() {
            let mut here: HashSet<u128> = HashSet::new();
            for &i in members {
                for (n, a) in calls[i].1.args.iter().enumerate() {
                    if !self.constant_distinct_arg(n, a) {
                        here.insert(semantic_key(a, &mut memo));
                    }
                }
            }
            let mut row: Vec<Arc<Expr>> = e0
                .out
                .iter()
                .map(|a| col_expr(&a.col, Origin::UNKNOWN))
                .collect();
            row.push(gid_set(s + 1)?);
            for (j, a) in child_exprs.iter().enumerate() {
                if here.contains(&child_keys[j]) {
                    row.push(Arc::clone(a));
                } else {
                    row.push(null_of(&child_cols[j]));
                }
            }
            // Only this set's filters evaluate; the rest are NULL.
            let mut filters: Vec<Arc<Expr>> = cond_cols.iter().map(|(_, a)| null_of(a)).collect();
            for &i in members {
                if let Some(p) = cond_cols.iter().position(|(j, _)| *j == i)
                    && let Some(f) = &calls[i].1.filter
                {
                    let k = semantic_key(f, &mut memo);
                    filters[p] = filter_cols
                        .iter()
                        .find(|(j, _)| *j == k)
                        .map_or_else(|| Arc::clone(f), |(_, a)| col_expr(&a.col, origin));
                }
            }
            row.extend(filters);
            row.extend(regular_cols.iter().map(|(_, a)| null_of(a)));
            projections.push(row);
        }
        let node = PlanNode::Expand {
            input: Arc::clone(&e0.plan),
            projections,
            output: out.iter().map(|a| a.col.clone()).collect(),
        };
        let expand = self.make(origin, node, out, &[&e0]);
        let expand_parents = [&expand];
        let expand_cx = Self::cx(&expand.out, &expand_parents, env, "Aggregate");
        // The first aggregate: grouping expressions, distinct arguments
        // and id; the other aggregates and each filter's `max`.
        let mut group1: Vec<Bound> = Vec::new();
        let mut key_attrs: Vec<Attr> = Vec::new();
        for b in group {
            let Some(a) = expand_col(&b.expr, &e0, &computed_cols, &mut memo) else {
                return Ok(None);
            };
            key_attrs.push(a.clone());
            group1.push(column_bound(&a, Origin::UNKNOWN));
        }
        group1.extend(child_cols.iter().map(|a| column_bound(a, Origin::UNKNOWN)));
        group1.push(column_bound(&gid_attr, Origin::UNKNOWN));
        let mut items1: Vec<Bound> = Vec::new();
        // The grouping columns ride as items (as in `SELECT a, max(x)
        // ... GROUP BY a`): the planner outputs only what the aggregate
        // lists, and the second aggregate reads the keys.
        for a in key_attrs.iter().chain(child_cols.iter()).chain([&gid_attr]) {
            items1.push(column_bound(a, Origin::UNKNOWN));
        }
        let mut max_of: HashMap<usize, Attr> = HashMap::new();
        for (i, a) in &cond_cols {
            let b = self.bind(
                &synth_call("max", vec![col_expr(&a.col, origin)], None, origin),
                &expand_cx,
            )?;
            let b = self.named(b, true)?;
            max_of.insert(*i, out_attr(&b, &expand.out));
            items1.push(b);
        }
        let mut partial_of: Vec<Attr> = Vec::with_capacity(regular.len());
        for &i in &regular {
            let f = &calls[i].1;
            let mut mapped = Vec::with_capacity(f.args.len());
            for (n, a) in f.args.iter().enumerate() {
                if self.constant_regular_arg(n, a) {
                    mapped.push(Arc::clone(a));
                    continue;
                }
                match expand_col(a, &e0, &regular_cols, &mut memo) {
                    Some(x) => mapped.push(col_expr(&x.col, origin)),
                    None => mapped.push(Arc::clone(a)),
                }
            }
            // A resolved `listagg` holds its ordering keys after its value
            // and delimiter: written again, they are the `WITHIN GROUP`
            // list.
            let mut call = synth_call_of(f, Vec::new(), f.filter.clone(), origin);
            if let ExprNode::Function(c) = &mut Arc::make_mut(&mut call).node {
                let keys = if f.id.name() == "listagg" {
                    f.within_group.len().min(mapped.len())
                } else {
                    0
                };
                c.within_group = f
                    .within_group
                    .iter()
                    .zip(mapped.split_off(mapped.len() - keys))
                    .map(|(o, expr)| SortOrder {
                        expr,
                        direction: o.direction,
                        nulls: o.nulls,
                    })
                    .collect();
                // A resolved `percentile_cont` / `percentile_disc` holds its
                // ordering key, the percentage and whether the order descends;
                // a `mode` with an order its key and whether that descends
                // (`mode(x, true)` is resolved as the ascending one).
                let ordered = match (f.id.name(), mapped.as_slice()) {
                    ("percentile_cont" | "percentile_disc", [key, percentage, descends, ..]) => {
                        Some((key, descends, vec![Arc::clone(percentage)]))
                    }
                    ("mode", [key, descends]) => Some((key, descends, Vec::new())),
                    _ => None,
                };
                if let Some((key, descends, args)) = ordered {
                    let key = Arc::clone(key);
                    c.within_group = vec![match descends.node {
                        ExprNode::Literal(Literal::Boolean(true)) => SortOrder::desc(key),
                        _ => SortOrder::asc(key),
                    }];
                    mapped = args;
                }
                c.args = mapped;
            }
            let b = self.bind(&call, &expand_cx)?;
            let b = self.named(b, true)?;
            partial_of.push(out_attr(&b, &expand.out));
            items1.push(b);
        }
        let mut r1 = self.build_aggregate(origin, &expand, group1, &items1, false, None, env)?;
        // Before 4.3 Spark compares map values by their entries in order, so
        // the distinct arguments this aggregate groups by (after the query's
        // own keys) keep entry order; 4.3 normalizes them (sorted entries)
        // like every grouping key, unless
        // `spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled` is off.
        if map_arg_off_key && self.maps_keep_order() {
            r1 = self.with_unsorted_map_keys(origin, r1, key_attrs.len() + on_key_count)?;
        }
        // The second aggregate's calls, keyed by the originals' text.
        let r1_parents = [&r1];
        let r1_cx = Self::cx(&r1.out, &r1_parents, env, "Aggregate");
        let mut new_call: HashMap<String, Arc<Expr>> = HashMap::new();
        for (s, (_, members)) in sets.iter().enumerate() {
            let g =
                i32::try_from(s + 1).map_err(|_| unsupported("that many distinct sets", origin))?;
            for &i in members {
                let f = &calls[i].1;
                let mut args = Vec::with_capacity(f.args.len());
                for (n, a) in f.args.iter().enumerate() {
                    // A constant stays as written (a quantile's percentage
                    // must stay foldable).
                    if self.constant_distinct_arg(n, a) {
                        args.push(Arc::clone(a));
                        continue;
                    }
                    let k = semantic_key(a, &mut memo);
                    let pos = child_keys.iter().position(|j| *j == k).ok_or_else(|| {
                        unsupported("a distinct argument the expansion lacks", origin)
                    })?;
                    args.push(col_expr(&child_cols[pos].col, origin));
                }
                let mut filter = self
                    .bind(
                        &synth_call(
                            "==",
                            vec![col_expr(&gid_attr.col, origin), gid_lit(g)],
                            None,
                            origin,
                        ),
                        &r1_cx,
                    )?
                    .expr;
                if let Some(m) = max_of.get(&i) {
                    filter = self
                        .bind(
                            &synth_call(
                                "and",
                                vec![filter, col_expr(&m.col, origin)],
                                None,
                                origin,
                            ),
                            &r1_cx,
                        )?
                        .expr;
                }
                let b = self.bind(&synth_call_of(f, args, Some(filter), origin), &r1_cx)?;
                new_call.insert(calls[i].0.clone(), b.expr);
            }
        }
        for (k, &i) in regular.iter().enumerate() {
            let filter = self
                .bind(
                    &synth_call(
                        "==",
                        vec![col_expr(&gid_attr.col, origin), gid_lit(0)],
                        None,
                        origin,
                    ),
                    &r1_cx,
                )?
                .expr;
            let b = self.bind(
                &synth_call(
                    "first",
                    vec![col_expr(&partial_of[k].col, origin)],
                    Some(filter),
                    origin,
                ),
                &r1_cx,
            )?;
            let mut replaced = b.expr;
            // Over no rows the second phase sees no partial row, so `first`
            // is NULL where the call itself may not be: a global aggregate
            // takes the call's value over no rows instead (a grouped query
            // always has a row per group; its counts stay typed as before).
            let f = &calls[i].1;
            if (global
                || matches!(
                    crate::analyzer::exprs::builtin_name(f),
                    "count" | "count_if"
                ))
                && let Some(v) = default_over_no_rows(f, origin)?
            {
                replaced = self
                    .bind(
                        &synth_call("coalesce", vec![replaced, Arc::new(v.into())], None, origin),
                        &r1_cx,
                    )?
                    .expr;
            }
            new_call.insert(calls[i].0.clone(), replaced);
        }
        // The grouping over the first aggregate, and the select list with
        // its calls and grouping expressions replaced. Keys match through
        // an alias: a key bound through an ordinal or a select-list alias
        // is the alias, while other items may name the expression bare.
        let mut key_map: HashMap<u128, Arc<Expr>> = HashMap::new();
        let mut group2: Vec<Bound> = Vec::new();
        for (b, a) in group.iter().zip(&key_attrs) {
            let col = col_expr(&a.col, origin);
            key_map.insert(semantic_key(&b.expr, &mut memo), Arc::clone(&col));
            if let ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) = &b.expr.node {
                key_map.insert(semantic_key(expr, &mut memo), col);
            }
            group2.push(column_bound(a, Origin::UNKNOWN));
        }
        let mut items2: Vec<Bound> = Vec::with_capacity(items.len());
        for b in items {
            let expr = match Arc::clone(&b.expr).transform_down(&mut |x| {
                Ok::<_, Infallible>(subst_distinct(&x, &new_call, &key_map, &mut memo))
            }) {
                Ok(e) => e,
                Err(void) => match void {},
            };
            items2.push(Bound {
                expr,
                ty: b.ty.clone(),
                ..b.clone()
            });
        }
        let mut r = self.build_aggregate(origin, &r1, group2, &items2, global, None, env)?;
        if let Some(info) = r.agg.as_mut() {
            Arc::make_mut(info).distinct_rewritten = true;
        }
        Ok(Some(r))
    }

    /// Whether a `DISTINCT` call of `aggregates` keeps the entry order of a map argument, so
    /// the aggregate's distinct arguments group after its keys unsorted
    /// ([`PlanNode::Aggregate::unsorted_map_keys_from`]): only where maps keep their order
    /// (before 4.3, or with `spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled`
    /// off), and only for an argument that is not a plain grouping column. Spark's
    /// `InsertMapSortInAggregate` puts a grouping key's sorted alias in place of an argument
    /// equal to it; a computed key is pulled out before that rule, so it never matches (Spark
    /// 4.2.1 and 4.3.0: `count(DISTINCT m) ... GROUP BY m` is 1 per group,
    /// `count(DISTINCT map('k', m)) ... GROUP BY map('k', m)` keeps the entry order). Decided
    /// here, before the optimizer can make a computed key and an equal argument one column.
    pub(in crate::analyzer) fn distinct_keeps_map_order(
        &self,
        grouping: &[Arc<Expr>],
        aggregates: &[Arc<Expr>],
    ) -> bool {
        keeps_map_order(self.maps_keep_order(), grouping, aggregates)
    }

    /// `r` (an aggregate the analyzer built, `Rel::agg` set) rebuilt so its
    /// grouping keys from `from` on compare map values by entry order
    /// ([`PlanNode::Aggregate::unsorted_map_keys_from`]): the first
    /// aggregate of the distinct rewrite under profiles before 4.3, and that
    /// aggregate analysed again. Any other relation is returned unchanged.
    pub(in crate::analyzer) fn with_unsorted_map_keys(
        &mut self,
        origin: Origin,
        r: Rel,
        from: usize,
    ) -> Result<Rel, AnalysisError> {
        let Some(info) = r.agg.as_deref() else {
            return Ok(r);
        };
        if !matches!(r.plan.node, PlanNode::Aggregate { .. }) {
            return Ok(r);
        }
        let info = AggInfo {
            unsorted_map_keys_from: Some(from),
            ..info.clone()
        };
        self.aggregate_rel(origin, info, &[])
    }

    /// A select item that reads lateral aliases, bound over the
    /// aggregate's input, over its output instead: aggregate calls and
    /// grouping expressions read attributes of the aggregate (added to it
    /// when new); lateral aliases stay. Any other input column is
    /// `MISSING_AGGREGATION` (`MISSING_GROUP_BY` without `GROUP BY`).
    #[expect(
        clippy::too_many_arguments,
        reason = "one call site, all state of the rewrite"
    )]
    pub(in crate::analyzer) fn lift(
        &mut self,
        b: &Bound,
        info: &mut AggInfo,
        keys: &[(u128, ArgType)],
        lateral: &HashSet<AttrId>,
        memo: &mut HashMap<usize, u128>,
        global: bool,
        origin: Origin,
    ) -> Result<Arc<Expr>, AnalysisError> {
        let mut cx = Lift {
            info,
            keys,
            lateral,
            memo,
            global,
            origin,
        };
        self.lift_expr(Arc::clone(&b.expr), &mut cx)
    }

    /// [`Self::lift`] of one node, pre-order. A window's function stays a
    /// window call (its arguments are lifted), so `sum(sum(x)) OVER w`
    /// reads the aggregate's `sum(x)`.
    pub(in crate::analyzer) fn lift_expr(
        &mut self,
        x: Arc<Expr>,
        l: &mut Lift<'_>,
    ) -> Result<Arc<Expr>, AnalysisError> {
        if let ExprNode::Window(_) = &x.node {
            let mut first = true;
            return x.map_children(|c| {
                if std::mem::take(&mut first) {
                    c.map_children(|a| self.lift_expr(a, l))
                } else {
                    self.lift_expr(c, l)
                }
            });
        }
        if let ExprNode::Resolved(ResolvedExpr::Column(c)) = &x.node
            && l.lateral.contains(&c.id)
        {
            return Ok(x);
        }
        let k = semantic_key(&x, l.memo);
        let ty = match (l.keys.iter().find(|(kk, _)| *kk == k), &x.node) {
            (Some((_, ty)), _) => ty.clone(),
            (None, ExprNode::Resolved(ResolvedExpr::Function(f)))
                if f.kind == FunctionKind::Aggregate =>
            {
                ArgType {
                    data_type: Some(f.data_type.clone()),
                    nullable: f.nullable,
                }
            }
            (None, ExprNode::Resolved(ResolvedExpr::Column(_))) if l.global => {
                return Err(AnalysisError::new(MissingGroupBy {}, l.origin));
            }
            (None, ExprNode::Resolved(ResolvedExpr::Column(_))) => {
                let text = pretty(&x, self.ctx.conf.session_zone);
                return Err(AnalysisError::new(
                    MissingAggregation {
                        expression: format!("\"{text}\""),
                        expression_any_value: format!("\"any_value({text})\""),
                    },
                    Origin::UNKNOWN,
                ));
            }
            (None, _) => return x.map_children(|c| self.lift_expr(c, l)),
        };
        // An attribute of the aggregate computing `x`, added if new.
        let info = &mut *l.info;
        let found = info
            .aggregates
            .iter()
            .zip(&info.out)
            .find(|(e, _)| semantic_key(e, l.memo) == k)
            .map(|(_, a)| a.clone());
        let key_attr = match &x.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) => {
                info.keys.iter().find(|a| a.col.id == c.id).cloned()
            }
            _ => None,
        };
        let a = match (found, key_attr) {
            (Some(a), _) => a,
            (None, Some(a)) => {
                info.aggregates.push(col_expr(&a.col, Origin::UNKNOWN));
                info.out.push(a.clone());
                a
            }
            (None, None) => {
                let output = self.attr(&pretty(&x, self.ctx.conf.session_zone), &ty);
                info.aggregates.push(Arc::new(Expr::new(ExprNode::Resolved(
                    ResolvedExpr::Alias {
                        expr: Arc::clone(&x),
                        output: output.clone(),
                    },
                ))));
                let a = Attr {
                    col: output,
                    qual: no_qual(),
                    source: None,
                    duplicate: false,
                };
                info.out.push(a.clone());
                a
            }
        };
        Ok(col_expr(&a.col, x.origin))
    }

    /// The inputs of the inlined SQL function calls of `items` outside
    /// aggregate calls and subqueries, checked as [`Self::check_aggregation`]
    /// checks them (a call grouped as a whole passes). Only the items that
    /// skip that check (windows, lateral aliases) are walked, or every item
    /// when the DISTINCT rewrite (`all`) would replace a call's body by a
    /// grouping column first.
    pub(in crate::analyzer) fn check_call_inputs(
        &self,
        items: &[Bound],
        group: &[Bound],
        all: bool,
        origin: Origin,
        global: bool,
    ) -> Result<(), AnalysisError> {
        if self.inlined_calls.is_empty() {
            return Ok(());
        }
        let mut memo = HashMap::new();
        let calls = self.call_keys(&mut memo);
        let keys: HashSet<u128> = group
            .iter()
            .map(|b| semantic_key(&b.expr, &mut memo))
            .collect();
        let mut roots = Vec::new();
        let mut seen = HashSet::new();
        for b in items
            .iter()
            .filter(|b| all || !b.lateral.is_empty() || b.win.is_some())
        {
            let mut stack = vec![Arc::clone(&b.expr)];
            while let Some(x) = stack.pop() {
                let at = super::super::bind::addr(&*x);
                if !seen.insert(at) {
                    continue;
                }
                if calls.contains_key(&at) {
                    roots.push(Bound {
                        expr: x,
                        ..b.clone()
                    });
                    continue;
                }
                match &x.node {
                    ExprNode::Resolved(ResolvedExpr::Function(f))
                        if f.kind == FunctionKind::Aggregate => {}
                    ExprNode::Subquery { .. } => {}
                    _ => x.for_each_child(&mut |c| stack.push(Arc::clone(c))),
                }
            }
        }
        self.check_aggregation(&roots, &keys, &mut memo, &calls, origin, global)
    }

    /// Spark's `MISSING_AGGREGATION` / `MISSING_GROUP_BY`: outside
    /// aggregate calls, an item may use only grouping expressions. `calls`
    /// are the inlined SQL function calls with their arguments
    /// ([`Resolver::call_keys`], seeded into `memo`).
    pub(in crate::analyzer) fn check_aggregation(
        &self,
        items: &[Bound],
        keys: &HashSet<u128>,
        memo: &mut HashMap<usize, u128>,
        calls: &HashMap<usize, Vec<Arc<Expr>>>,
        origin: Origin,
        global: bool,
    ) -> Result<(), AnalysisError> {
        let mut seen = HashSet::new();
        // A lateral alias is an item of the list itself, checked there.
        let aliases: HashSet<AttrId> = items
            .iter()
            .flat_map(|b| b.lateral.iter().copied())
            .collect();
        for b in items {
            let mut stack = vec![Arc::clone(&b.expr)];
            while let Some(x) = stack.pop() {
                if !seen.insert(super::super::bind::addr(&*x))
                    || keys.contains(&semantic_key(&x, memo))
                {
                    continue;
                }
                if let ExprNode::Resolved(ResolvedExpr::Column(c)) = &x.node
                    && aliases.contains(&c.id)
                {
                    continue;
                }
                // A SQL function call that is not grouped as a whole: Spark
                // checks its inputs, never its body.
                if let Some(args) = calls.get(&super::super::bind::addr(&*x)) {
                    stack.extend(args.iter().cloned());
                    continue;
                }
                match &x.node {
                    ExprNode::Resolved(ResolvedExpr::Function(f))
                        if f.kind == FunctionKind::Aggregate => {}
                    // `window_time(w)` outside the grouping is neither a key nor an aggregate, even where `w` is
                    // grouped: Spark computes it below the aggregate, as a column of its own.
                    ExprNode::Resolved(ResolvedExpr::Function(f))
                        if !global
                            && matches!(f.id, crate::FunctionId::Registry { .. })
                            && f.id.name() == "__window_time" =>
                    {
                        let args: Vec<String> = f
                            .args
                            .iter()
                            .map(|a| pretty(a, self.ctx.conf.session_zone))
                            .collect();
                        let text = format!("window_time({})", args.join(", "));
                        return Err(AnalysisError::new(
                            MissingAggregation {
                                expression: format!("\"{text}\""),
                                expression_any_value: format!("\"any_value({text})\""),
                            },
                            Origin::UNKNOWN,
                        ));
                    }
                    ExprNode::Subquery { .. } => {}
                    ExprNode::Resolved(ResolvedExpr::Column(_)) if global => {
                        return Err(AnalysisError::new(MissingGroupBy {}, origin));
                    }
                    ExprNode::Resolved(ResolvedExpr::Column(_)) => {
                        let text = pretty(&x, self.ctx.conf.session_zone);
                        return Err(AnalysisError::new(
                            MissingAggregation {
                                expression: format!("\"{text}\""),
                                expression_any_value: format!("\"any_value({text})\""),
                            },
                            Origin::UNKNOWN,
                        ));
                    }
                    _ => x.for_each_child(&mut |c| stack.push(Arc::clone(c))),
                }
            }
        }
        Ok(())
    }
}

/// Whether a `DISTINCT` call of `aggregates` keeps the entry order of a map argument (see
/// [`Analyzer::distinct_keeps_map_order`]), given whether maps keep their order at all.
pub(in crate::analyzer) fn keeps_map_order(
    maps_keep_order: bool,
    grouping: &[Arc<Expr>],
    aggregates: &[Arc<Expr>],
) -> bool {
    if !maps_keep_order {
        return false;
    }
    let column = |e: &Expr| match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
        _ => None,
    };
    let keys: HashSet<AttrId> = grouping.iter().filter_map(|g| column(g)).collect();
    let mut keeps = false;
    for e in aggregates {
        let _ = crate::walk::visit_distinct(crate::walk::Node::Expr(e), |n| {
            if let crate::walk::Node::Expr(x) = n
                && let ExprNode::Resolved(ResolvedExpr::Function(f)) = &x.node
                && f.kind == FunctionKind::Aggregate
                && f.distinct
                && f.args.iter().any(|a| {
                    !column(a).is_some_and(|id| keys.contains(&id))
                        && a.resolved_type()
                            .is_some_and(|t| crate::analyzer::holds_map(&t))
                })
            {
                keeps = true;
                return std::ops::ControlFlow::Break(());
            }
            std::ops::ControlFlow::Continue(())
        });
    }
    keeps
}

/// The semantic keys of the grouping expressions that are plain columns (Spark's
/// `InsertMapSortInAggregate` puts such a key's sorted alias in place of an equal argument).
fn key_column_keys(group: &[Bound], memo: &mut HashMap<usize, u128>) -> HashSet<u128> {
    group
        .iter()
        .filter(|b| matches!(b.expr.node, ExprNode::Resolved(ResolvedExpr::Column(_))))
        .map(|b| semantic_key(&b.expr, memo))
        .collect()
}

/// Whether `f` is a `DISTINCT` call with a map argument equal to a key column beside a map
/// argument that is none.
fn is_mixed_call(
    f: &ResolvedFunction,
    keys: &HashSet<u128>,
    memo: &mut HashMap<usize, u128>,
) -> bool {
    let is_map = |a: &Arc<Expr>| {
        a.resolved_type()
            .is_some_and(|t| crate::analyzer::holds_map(&t))
    };
    f.kind == FunctionKind::Aggregate
        && f.distinct
        && f.args
            .iter()
            .any(|a| is_map(a) && keys.contains(&semantic_key(a, memo)))
        && f.args
            .iter()
            .any(|a| is_map(a) && !keys.contains(&semantic_key(a, memo)))
}

/// The bytes of a bitmap aggregate's result (Spark's `BitmapExpressionUtils.NUM_BYTES`).
const BITMAP_BYTES: usize = 4096;

/// The largest `count_min_sketch` of nothing [`default_over_no_rows`] writes into a plan.
const MAX_SKETCH_LITERAL: usize = 16 << 20;

/// What the built-in aggregate `f` is over no rows next to a rewritten `DISTINCT` aggregate, when
/// that is not NULL: Spark's `AggregateFunction.defaultResult`, which `RewriteDistinctAggregates`
/// coalesces with. Checked on Spark 3.5.9, 4.2.0 and 4.3.0. It is not always the aggregate's own
/// value over no rows: the HLL, theta, tuple and KLL sketches, `approx_top_k` and
/// `schema_of_variant_agg` have no default there, so Spark answers NULL beside two `DISTINCT` sets
/// (and an empty sketch, `[]` or `VOID` alone).
fn default_over_no_rows(
    f: &ResolvedFunction,
    origin: Origin,
) -> Result<Option<Literal>, AnalysisError> {
    Ok(Some(match crate::analyzer::exprs::builtin_name(f) {
        "count" | "count_if" | "regr_count" | "approx_count_distinct" => Literal::Long(0),
        "collect_list" | "collect_set" | "array_agg" => {
            let DataType::Array(ty) = &f.data_type else {
                return Ok(None);
            };
            Literal::Array {
                data_type: Arc::clone(ty),
                elements: Vec::new(),
            }
        }
        "bitmap_construct_agg" | "bitmap_or_agg" => Literal::Binary(vec![0; BITMAP_BYTES]),
        "bitmap_and_agg" => Literal::Binary(vec![0xFF; BITMAP_BYTES]),
        "count_min_sketch" => Literal::Binary(empty_count_min(f).ok_or_else(|| {
            unsupported(
                "a count_min_sketch of this size without GROUP BY next to a filtered DISTINCT aggregate or several DISTINCT argument sets",
                origin,
            )
        })?),
        _ => return Ok(None),
    }))
}

/// The serialized `count_min_sketch` `f` of no value; `None` when it is over [`MAX_SKETCH_LITERAL`]
/// or its constants are not the folded literals the analyzer leaves.
fn empty_count_min(f: &ResolvedFunction) -> Option<Vec<u8>> {
    use krishiv_functions::sketch::count_min::{Shape, depth, serialized_len, width};
    let constant = |n: usize| match &f.args.get(n)?.node {
        ExprNode::Literal(l) => Some(l),
        _ => None,
    };
    let (Literal::Double(eps), Literal::Double(confidence), Literal::Integer(seed)) =
        (constant(1)?, constant(2)?, constant(3)?)
    else {
        return None;
    };
    let (depth, width) = (depth(*confidence), width(*eps));
    serialized_len(depth, width).filter(|n| *n <= MAX_SKETCH_LITERAL)?;
    let shape = Shape::new(depth, width, *seed)?;
    Some(shape.serialize(0, &vec![0; shape.cells()]))
}
