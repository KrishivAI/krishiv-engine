// SPDX-License-Identifier: Apache-2.0
//! The collation and strength an expression carries, and the merge of operands' strengths.

use super::*;

/// The collation and strength `e` carries, when it is a string.
pub(super) fn strength_of(e: &Expr, memo: &mut Memo) -> Option<(Collation, Strength)> {
    let key = std::ptr::from_ref(e) as usize;
    if let Some(done) = memo.done.get(&key) {
        return *done;
    }
    let out = strength_of_uncached(e, memo);
    memo.done.insert(key, out);
    out
}

fn strength_of_uncached(e: &Expr, memo: &mut Memo) -> Option<(Collation, Strength)> {
    if context(e) == Context::Dropped
        && matches!(
            crate::raises::type_of(e),
            Some(DataType::String | DataType::CollatedString(_))
        )
    {
        return Some(DROPPED);
    }
    match &e.node {
        ExprNode::Collate { collation, .. } => Some((*collation, Strength::Explicit)),
        ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::OuterColumn(c)) => {
            match &c.data_type {
                DataType::String => Some((Collation::UTF8_BINARY, Strength::Implicit)),
                DataType::CollatedString(c) => Some((*c, Strength::Implicit)),
                _ => None,
            }
        }
        ExprNode::Literal(Literal::String(_)) => Some((memo.default, Strength::Default)),
        ExprNode::Alias { expr, .. } => strength_of(expr, memo),
        // A field read from a written cast of a value holding no string is default, however
        // deep (Spark's `GetStructField` takes its child's context).
        ExprNode::Resolved(ResolvedExpr::Field {
            base, data_type, ..
        }) if from_stringless_cast(base) => match data_type {
            DataType::String => Some((Collation::UTF8_BINARY, Strength::Default)),
            DataType::CollatedString(c) => Some((*c, Strength::Default)),
            _ => None,
        },
        // A written `CAST(x AS STRING)` under a default collation was typed with it at binding: it
        // is the plain cast below, whose result takes the default, not an explicit collation.
        ExprNode::Cast {
            expr,
            to: DataType::CollatedString(c),
            mode,
        } if *mode != CastMode::Default && !c.is_utf8_binary() && *c == memo.default => {
            Some(plain_cast_strength(expr, memo))
        }
        // A written `CAST(x AS STRING COLLATE c)` (bound, so never in `Default` mode) is
        // implicit when the type of `x` holds a string and default otherwise (Spark's
        // `CollationTypeCoercion`, run on 4.2.0): a `COLLATE` beats either. The analyzer's
        // own cast, shown in `Default` mode, takes its child's strength.
        ExprNode::Cast {
            expr,
            to: DataType::CollatedString(c),
            mode,
        } if *mode != CastMode::Default => Some((
            *c,
            if holds_string(expr) == Some(false) {
                Strength::Default
            } else {
                Strength::Implicit
            },
        )),
        // A written cast to plain `STRING` ends the inherited collation: the result is a binary
        // string, implicit when the child is a string and default otherwise.
        ExprNode::Cast {
            expr,
            to: DataType::String,
            mode,
        } if *mode != CastMode::Default => Some(plain_cast_strength(expr, memo)),
        ExprNode::Cast { expr, to, .. } if is_string(Some(to)) => strength_of(expr, memo),
        ExprNode::Function(f)
            if {
                let lower = f.name.to_ascii_lowercase();
                INSPECTS.contains(&lower.as_str())
                    || (binary_result(&lower, f.args.len()) && !keeps_arg_collation(&lower))
            } =>
        {
            // `collation(x)` and `typeof(x)` return an ordinary string, and so do the
            // binary-result functions (`soundex`, `md5`, ...): the collation of the arguments
            // stops here.
            Some((memo.default, Strength::Default))
        }
        ExprNode::Resolved(ResolvedExpr::Function(f))
            if INSPECTS.contains(&f.id.name()) || {
                let mut count = 0;
                e.for_each_child(&mut |_| count += 1);
                binary_result(f.id.name(), count) && !keeps_arg_collation(f.id.name())
            } =>
        {
            Some((memo.default, Strength::Default))
        }
        ExprNode::Function(_) | ExprNode::Resolved(ResolvedExpr::Function(_)) => {
            let name = match &e.node {
                ExprNode::Function(f) => f.name.as_str(),
                ExprNode::Resolved(ResolvedExpr::Function(f)) => f.id.name(),
                _ => "",
            };
            if is_lookup(name) {
                return element_strength(e, memo);
            }
            let skip = selector_args(name);
            let mut count = 0;
            e.for_each_child(&mut |_| count += 1);
            // The arguments that give the result its collation, as `choose_collation` reads them.
            let end = collation_args(name, count).max(skip.min(count));
            let mut kids = Vec::new();
            let mut index = 0;
            e.for_each_child(&mut |k| {
                if index >= skip && index < end && is_result_arg(name, index, count) {
                    // A function over a value with no context gives a default binary string.
                    if context(k) == Context::Carried {
                        let implicit = match crate::raises::type_of(k) {
                            Some(DataType::CollatedString(c)) => Some((c, Strength::Implicit)),
                            // A field, element or subquery not yet typed: Spark counts it implicit too.
                            Some(DataType::String) | None => {
                                Some((Collation::UTF8_BINARY, Strength::Implicit))
                            }
                            _ => None,
                        };
                        kids.extend(strength_of(k, memo).or(implicit));
                    } else {
                        kids.push(DROPPED);
                    }
                }
                index += 1;
            });
            merge(&kids).ok().flatten()
        }
        _ => None,
    }
}

/// The strength of a written cast of `expr` to a string of the default collation.
fn plain_cast_strength(expr: &Expr, memo: &mut Memo) -> (Collation, Strength) {
    let strength = if holds_string(expr).unwrap_or_else(|| strength_of(expr, memo).is_some()) {
        Strength::Implicit
    } else {
        Strength::Default
    };
    (memo.default, strength)
}

/// Whether the type of `e` holds a string, when `e` says its type.
fn holds_string(e: &Expr) -> Option<bool> {
    let has =
        |t: &DataType| t.any_type(&|t| matches!(t, DataType::String | DataType::CollatedString(_)));
    match &e.node {
        ExprNode::Alias { expr, .. } => holds_string(expr),
        // The options-only map literal holds strings.
        ExprNode::Collate { .. } | ExprNode::Literal(Literal::String(_) | Literal::Map(_)) => {
            Some(true)
        }
        // The other nested literals say their declared type (their elements are not read).
        ExprNode::Literal(Literal::Array { data_type, .. }) => {
            Some(has(&DataType::Array(Arc::clone(data_type))))
        }
        ExprNode::Literal(Literal::KeyValueMap { data_type, .. }) => {
            Some(has(&DataType::Map(Arc::clone(data_type))))
        }
        ExprNode::Literal(Literal::Struct { data_type, .. }) => {
            Some(has(&DataType::Struct(StructType::clone(data_type))))
        }
        // An EXISTS subquery is a boolean, which holds no string.
        ExprNode::Literal(_)
        | ExprNode::Subquery {
            kind: SubqueryKind::Exists,
            ..
        } => Some(false),
        // A scalar subquery has the type of the one column its bound plan outputs.
        ExprNode::Subquery {
            kind: SubqueryKind::Scalar,
            plan,
        } => match plan.resolved_output().as_deref() {
            Some([only]) => Some(has(&only.data_type)),
            _ => None,
        },
        _ => crate::raises::type_of(e).as_ref().map(has),
    }
}

/// The name and first argument of the function call `e`.
fn first_arg(e: &Expr) -> Option<(&str, &Arc<Expr>)> {
    match &e.node {
        ExprNode::Function(f) => Some((f.name.as_str(), f.args.first()?)),
        ExprNode::Resolved(ResolvedExpr::Function(f)) => Some((f.id.name(), f.args.first()?)),
        _ => None,
    }
}

/// `e` without its aliases.
fn unaliased(mut e: &Expr) -> &Expr {
    while let ExprNode::Alias { expr, .. } = &e.node {
        e = expr;
    }
    e
}

/// Whether `e` is read, by fields and elements, out of a written cast of a value that holds no
/// string.
fn from_stringless_cast(mut e: &Expr) -> bool {
    loop {
        e = unaliased(e);
        e = match &e.node {
            ExprNode::Cast { expr, mode, .. } if *mode != CastMode::Default => {
                return holds_string(expr) == Some(false);
            }
            ExprNode::Resolved(ResolvedExpr::Field { base, .. }) => base,
            _ => match first_arg(e) {
                Some((name, first)) if is_lookup(name) => first,
                _ => return false,
            },
        };
    }
}

/// What Spark's collation context is for a value read out of a `map(..)` that holds something
/// other than strings (Spark's `CreateMap` gives no context there; Spark 4.2.0 runs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Context {
    /// An ordinary value: its type says its collation.
    Carried,
    /// No context: nothing is coerced to meet it, and a string of another type fails.
    Contextless,
    /// The context is gone: the value compares as a default `UTF8_BINARY` string.
    Dropped,
}

fn context(e: &Expr) -> Context {
    let e = unaliased(e);
    if let ExprNode::Resolved(ResolvedExpr::Field { base, .. }) = &e.node {
        return match context(base) {
            Context::Carried if holds_contextless_map(base) => Context::Dropped,
            inherited => inherited,
        };
    }
    let Some((name, container)) = first_arg(e) else {
        return Context::Carried;
    };
    if !is_lookup(name) {
        return Context::Carried;
    }
    let found = if maps_read(container).iter().any(|m| is_contextless_map(m)) {
        Context::Contextless
    } else {
        match context(container) {
            // A map read out of such a map passes the missing context on; an array does not.
            Context::Contextless
                if matches!(crate::raises::type_of(container), Some(DataType::Map(_))) =>
            {
                Context::Contextless
            }
            Context::Carried if !holds_contextless_map(container) => Context::Carried,
            _ => Context::Dropped,
        }
    };
    // `try_element_at` of a value with no context compares as a binary string.
    if found == Context::Contextless && name.eq_ignore_ascii_case("try_element_at") {
        Context::Dropped
    } else {
        found
    }
}

/// The constructors `e` may stand for: `e` itself, or, when `e` is an element read out of
/// `map(..)` constructors, their values (a map read out of a map keeps its missing context).
fn maps_read(e: &Arc<Expr>) -> Vec<Arc<Expr>> {
    let Some((_, container)) = first_arg(unaliased(e)).filter(|(n, _)| is_lookup(n)) else {
        return vec![Arc::clone(e)];
    };
    let mut values = Vec::new();
    // A shared constructor is read once per step, however many paths reach it.
    let mut seen = std::collections::HashSet::new();
    for map in maps_read(container) {
        if !seen.insert(Arc::as_ptr(&map) as usize) {
            continue;
        }
        let map = unaliased(&map);
        if first_arg(map).is_some_and(|(n, _)| n.eq_ignore_ascii_case("map")) {
            let mut index = 0;
            map.for_each_child(&mut |k| {
                if index % 2 == 1 {
                    values.push(Arc::clone(k));
                }
                index += 1;
            });
        }
    }
    values
}

/// Whether `e` builds a map Spark gives no collation context: `map(..)` with a key or value that
/// is no string (a NULL key counts, a NULL value does not), or any `map_from_arrays(..)`.
fn is_contextless_map(e: &Expr) -> bool {
    let e = unaliased(e);
    let Some((name, _)) = first_arg(e) else {
        return false;
    };
    if name.eq_ignore_ascii_case("map_from_arrays") {
        return true;
    }
    let (mut other, mut index) = (false, 0);
    e.for_each_child(&mut |k| {
        let null = matches!(unaliased(k).node, ExprNode::Literal(Literal::Null(_)));
        other |= holds_string(k) == Some(false) && !(null && index % 2 == 1);
        index += 1;
    });
    name.eq_ignore_ascii_case("map") && other
}

/// Whether an array or struct constructor, itself or read by fields and elements, holds a map
/// with no collation context.
pub(super) fn holds_contextless_map(e: &Expr) -> bool {
    holds_contextless_map_in(e, &mut std::collections::HashSet::new())
}

/// [`holds_contextless_map`] over a DAG: a shared constructor is visited once (`seen` holds the
/// addresses of the nodes already visited, all alive for the walk).
fn holds_contextless_map_in(e: &Expr, seen: &mut std::collections::HashSet<usize>) -> bool {
    let e = unaliased(e);
    if !seen.insert(std::ptr::from_ref(e) as usize) {
        return false;
    }
    if let ExprNode::Resolved(ResolvedExpr::Field { base, .. }) = &e.node {
        return holds_contextless_map_in(base, seen);
    }
    let Some((name, first)) = first_arg(e) else {
        return false;
    };
    if is_lookup(name) {
        return holds_contextless_map_in(first, seen);
    }
    if !["array", "struct", "named_struct"]
        .iter()
        .any(|c| name.eq_ignore_ascii_case(c))
    {
        return false;
    }
    let mut found = false;
    e.for_each_child(&mut |k| {
        found = found || is_contextless_map(k) || holds_contextless_map_in(k, seen);
    });
    found
}

/// Whether `e` has no collation context: a comparison or merge of it with a string of another
/// type is a type mismatch.
pub(super) fn is_contextless(e: &Expr) -> bool {
    // A void value is cast to any string type, with a context or without one.
    context(e) == Context::Contextless && crate::raises::type_of(e) != Some(DataType::Null)
}

/// The default binary strength of a value of type `string` whose context is gone.
const DROPPED: (Collation, Strength) = (Collation::UTF8_BINARY, Strength::Default);

/// The collation and strength of an element looked up in the first argument of `lookup`: the
/// container's, and of a `map(..)` constructor its values' alone. `None` (a column, a cast of the
/// whole container) leaves it to the element's type, which is implicit, as Spark reads it.
fn element_strength(lookup: &Expr, memo: &mut Memo) -> Option<(Collation, Strength)> {
    let mut container = None;
    lookup.for_each_child(&mut |k| {
        container.get_or_insert_with(|| Arc::clone(k));
    });
    let container = container?;
    let container = unaliased(&container);
    if from_stringless_cast(container) {
        match crate::raises::type_of(lookup) {
            Some(DataType::String) => return Some((Collation::UTF8_BINARY, Strength::Default)),
            Some(DataType::CollatedString(c)) => return Some((c, Strength::Default)),
            _ => {}
        }
    }
    let name = match &container.node {
        ExprNode::Function(f) => f.name.as_str(),
        ExprNode::Resolved(ResolvedExpr::Function(f)) => f.id.name(),
        _ => "",
    };
    if !name.eq_ignore_ascii_case("map") {
        return strength_of(container, memo);
    }
    let (mut values, mut index) = (Vec::new(), 0);
    container.for_each_child(&mut |k| {
        if index % 2 == 1 {
            values.extend(strength_of(k, memo));
        }
        index += 1;
    });
    merge(&values).ok().flatten()
}

/// The collation of operands with these strengths.
pub(super) fn merge(
    items: &[(Collation, Strength)],
) -> Result<Option<(Collation, Strength)>, Conflict> {
    let mut explicit: Vec<Collation> = Vec::new();
    for (c, strength) in items {
        if *strength == Strength::Explicit && !explicit.contains(c) {
            explicit.push(*c);
        }
    }
    if explicit.len() > 1 {
        return Err(Conflict::Explicit(explicit));
    }
    if let Some(c) = explicit.first() {
        return Ok(Some((*c, Strength::Explicit)));
    }
    // Spark folds the rest from the left: two different collations of one strength leave none,
    // which beats a later implicit one; an implicit collation beats a default one before it
    // meets a second.
    let mut winner: Option<(Collation, Strength)> = None;
    for (c, strength) in items {
        winner = match winner {
            Some((w, held)) if held == *strength => {
                if w != *c {
                    return Err(Conflict::Indeterminate);
                }
                winner
            }
            None | Some((_, Strength::Default)) => Some((*c, *strength)),
            held => held,
        };
    }
    Ok(winner)
}
