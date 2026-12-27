// SPDX-License-Identifier: Apache-2.0
//! Generators (`explode`, `posexplode`, `inline`, their `_outer` forms and `stack`) in the select lists
//! the DataFrame front ends build (native `select`/`selectExpr`/`withColumn` and the Connect
//! `Project`/`WithColumns` translation): each top-level generator call becomes a
//! [`PlanNode::Generate`] under the projection, the item reading the generated columns through
//! the reserved qualifier, as the SQL front end lowers them. Several generators chain (a cross
//! product). A list that also holds an aggregate call becomes a global [`PlanNode::Aggregate`]
//! instead, whose generators the analyzer extracts (`MULTI_GENERATOR`, `MISSING_GROUP_BY`). A
//! generator nested in another expression stays in place for the analyzer to refuse
//! (`UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS`).

use std::collections::HashSet;
use std::sync::Arc;

use crate::{
    Expr, ExprNode, GeneratorKind, Grouping, LogicalPlan, Origin, PlanNode, Star,
    generate_qualifier,
};

/// A generator call among select items: what it generates and the names written after `AS`.
struct Call {
    kind: GeneratorKind,
    outer: bool,
    arg: Arc<Expr>,
    names: Vec<String>,
    aliased: bool,
    listed: bool,
}

/// The generator a select item is, looking through `AS name` / `AS (a, b)` and the metadata given
/// with the alias, which Spark drops from generator output (`AliasedGenerator`, 4.2.0). With
/// `builtin_qualifiers` (Spark 4.2 on) a call qualified `builtin` / `system.builtin` is one too.
fn generator_call(item: &Expr, builtin_qualifiers: bool) -> Option<Call> {
    let (inner, names, aliased, listed) = match &item.node {
        ExprNode::Alias { expr, name } => (expr.as_ref(), vec![name.clone()], true, false),
        ExprNode::MultiAlias { expr, names } => (expr.as_ref(), names.clone(), false, true),
        _ => (item, Vec::new(), false, false),
    };
    let mut inner = inner;
    while let ExprNode::WithMetadata { expr, .. } = &inner.node {
        inner = expr;
    }
    let ExprNode::Function(call) = &inner.node else {
        return None;
    };
    let qualified_ok = call.qualifier.is_empty()
        || (builtin_qualifiers && crate::analyzer::names_builtin(&call.qualifier));
    // `WITHIN GROUP` makes it no generator call: the analyzer refuses it
    // (`FUNCTION_WITH_UNSUPPORTED_SYNTAX`, Spark 4.2.0).
    if !qualified_ok || call.distinct || call.filter.is_some() || !call.within_group.is_empty() {
        return None;
    }
    let lower = call.name.to_ascii_lowercase();
    // `stack(n, e1, ..)` is an `inline` of the array of structs the analyzer makes of the call, as
    // the SQL front end lowers it. Named arguments and too few of them are the analyzer's errors.
    if lower == "stack" {
        if call.args.len() < 2 || call.arg_names.iter().any(Option::is_some) {
            return None;
        }
        return Some(Call {
            kind: GeneratorKind::Inline,
            outer: false,
            arg: Arc::new(inner.clone()),
            names,
            aliased,
            listed,
        });
    }
    let (kind, outer) = GeneratorKind::of_name(&lower)?;
    // `variant_explode` is a table function only: the analyzer refuses it here
    // (`NOT_A_SCALAR_FUNCTION`), so it is never lifted.
    if matches!(kind, GeneratorKind::VariantExplode) {
        return None;
    }
    // A name other than the generator's one parameter is the analyzer's
    // UNRECOGNIZED_PARAMETER_NAME, so such a call is not lifted here.
    let param = if matches!(kind, GeneratorKind::Inline) {
        "input"
    } else {
        "collection"
    };
    if call
        .arg_names
        .iter()
        .flatten()
        .any(|n| !n.eq_ignore_ascii_case(param))
    {
        return None;
    }
    let [arg] = &call.args[..] else {
        return None;
    };
    Some(Call {
        kind,
        outer,
        arg: Arc::clone(arg),
        names,
        aliased,
        listed,
    })
}

/// Whether `e` calls a built-in aggregate function outside a window. A call counts only when it
/// is unqualified or qualified `builtin` / `system.builtin`, as the analyzer resolves it: `session.sum(x)` and
/// `ns.sum(x)` are UDF calls. Each distinct node is visited once (expressions are DAGs). The qualifier is
/// read by its spelling: before Spark 4.2 a `builtin.sum(x)` call is refused when it resolves, whatever node holds it.
fn has_aggregate(e: &Expr) -> bool {
    let mut seen: HashSet<*const Expr> = HashSet::new();
    let mut stack: Vec<&Expr> = vec![e];
    while let Some(e) = stack.pop() {
        if !seen.insert(std::ptr::from_ref(e)) || matches!(e.node, ExprNode::Window(_)) {
            continue;
        }
        if let ExprNode::Function(call) = &e.node
            && (call.qualifier.is_empty() || crate::analyzer::names_builtin(&call.qualifier))
            && crate::analyzer::BuiltinFunctions::is_aggregate(&call.name)
        {
            return true;
        }
        e.for_each_child(&mut |c| stack.push(c));
    }
    false
}

fn star(qualifier: Vec<String>, origin: Origin) -> Arc<Expr> {
    Arc::new(
        Expr::new(ExprNode::Star(Star {
            qualifier,
            except: Vec::new(),
            replace: Vec::new(),
            position: None,
            regex: None,
            plan_id: None,
        }))
        .with_origin(origin),
    )
}

/// `Generate` over `input` for `call`, the `index`-th generator of its select list, and the star
/// reading the columns it adds.
fn generate(
    input: Arc<LogicalPlan>,
    call: Call,
    index: usize,
    item_origin: Origin,
    plan_origin: Origin,
) -> (Arc<LogicalPlan>, Arc<Expr>) {
    let qualifier = crate::generate_qualifier_listed(index, call.aliased, call.listed);
    let plan = LogicalPlan::new(PlanNode::Generate {
        input,
        kind: call.kind,
        outer: call.outer,
        arg: call.arg,
        output: Vec::new(),
        names: call.names,
        qualifier: Some(qualifier.clone()),
    })
    .with_origin(plan_origin);
    (Arc::new(plan), star(vec![qualifier], item_origin))
}

/// `SELECT items` over `input`: the node to build, a `Project`, or when the list holds a
/// generator beside an aggregate a global `Aggregate`, or the `Project` over the `Generate`
/// nodes of its top-level generator calls. `origin` gives the origin of each node made below
/// the returned one. `builtin_qualifiers` (the session's grammar is Spark 4.2's or later) makes
/// `builtin.explode(..)` / `system.builtin.explode(..)` a generator call too.
pub fn select_with_generators(
    input: Arc<LogicalPlan>,
    items: Vec<Arc<Expr>>,
    builtin_qualifiers: bool,
    mut origin: impl FnMut() -> Origin,
) -> PlanNode {
    if !items
        .iter()
        .any(|i| generator_call(i, builtin_qualifiers).is_some())
    {
        return PlanNode::Project {
            input,
            exprs: items,
        };
    }
    if items.iter().any(|i| has_aggregate(i)) {
        return PlanNode::Aggregate {
            input,
            grouping: Grouping::GroupBy(Vec::new()),
            aggregates: items,
            unsorted_map_keys_from: None,
        };
    }
    let mut plan = input;
    let mut out = Vec::with_capacity(items.len());
    for (index, item) in items.into_iter().enumerate() {
        match generator_call(&item, builtin_qualifiers) {
            Some(call) => {
                let (next, read) = generate(plan, call, index, item.origin, origin());
                plan = next;
                out.push(read);
            }
            None => out.push(item),
        }
    }
    PlanNode::Project {
        input: plan,
        exprs: out,
    }
}

/// `withColumn(name, value)` over `input` for a generator `value` (any alias it carries is
/// replaced by `name`, so a generator of several columns is `UDTF_ALIAS_NUMBER_MISMATCH`): the
/// node to build, or `None` when `value` is no generator call. The generated column replaces the
/// column called `name`, or follows the others. `builtin_qualifiers` as for
/// [`select_with_generators`].
pub fn with_column_generator(
    input: &Arc<LogicalPlan>,
    name: &str,
    value: &Arc<Expr>,
    builtin_qualifiers: bool,
    mut origin: impl FnMut() -> Origin,
) -> Option<PlanNode> {
    let mut bare = value;
    // Metadata given with the column belongs to the column, not to the call; the outermost wins.
    let mut explicit = None;
    loop {
        match &bare.node {
            ExprNode::Alias { expr, .. } | ExprNode::MultiAlias { expr, .. } => bare = expr,
            ExprNode::WithMetadata { expr, metadata } => {
                explicit = explicit.or(Some(metadata));
                bare = expr;
            }
            _ => break,
        }
    }
    // The generated column gets a name of its own, so it replaces no column of `name`'s.
    let generated = format!("__krishiv_generated_{name}");
    let named = Expr::new(ExprNode::Alias {
        expr: Arc::clone(bare),
        name: generated.clone(),
    })
    .with_origin(value.origin);
    let call = generator_call(&named, builtin_qualifiers)?;
    let qualifier = generate_qualifier(0, true);
    let (plan, _) = generate(Arc::clone(input), call, 0, value.origin, origin());
    let mut read = Expr::column([qualifier, generated]).with_origin(value.origin);
    if let Some(metadata) = explicit {
        read = Expr::new(ExprNode::WithMetadata {
            expr: Arc::new(read),
            metadata: metadata.clone(),
        })
        .with_origin(value.origin);
    }
    let with = LogicalPlan::new(PlanNode::WithColumns {
        input: plan,
        columns: vec![(name.to_owned(), Arc::new(read))],
    })
    .with_origin(origin());
    // A bare `*` skips the generator's own column, so only the input's and `name` remain.
    Some(PlanNode::Project {
        input: Arc::new(with),
        exprs: vec![star(Vec::new(), value.origin)],
    })
}
