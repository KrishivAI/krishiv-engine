// SPDX-License-Identifier: Apache-2.0
//! The collation and strength an expression carries, and the merge of operands' strengths.

use super::*;

/// The collation and strength `e` carries, when it is a string.
pub(super) fn strength_of(e: &Expr, memo: &mut Memo) -> Option<(Collation, Strength)> {
    let key = std::ptr::from_ref(e) as usize;
    if let Some(done) = memo.get(&key) {
        return *done;
    }
    let out = strength_of_uncached(e, memo);
    memo.insert(key, out);
    out
}

fn strength_of_uncached(e: &Expr, memo: &mut Memo) -> Option<(Collation, Strength)> {
    match &e.node {
        ExprNode::Collate { collation, .. } => Some((*collation, Strength::Explicit)),
        ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::OuterColumn(c)) => {
            match &c.data_type {
                DataType::String => Some((Collation::UTF8_BINARY, Strength::Implicit)),
                DataType::CollatedString(c) => Some((*c, Strength::Implicit)),
                _ => None,
            }
        }
        ExprNode::Literal(Literal::String(_)) => Some((Collation::UTF8_BINARY, Strength::Default)),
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
        } if *mode != CastMode::Default => Some((
            Collation::UTF8_BINARY,
            if holds_string(expr).unwrap_or_else(|| strength_of(expr, memo).is_some()) {
                Strength::Implicit
            } else {
                Strength::Default
            },
        )),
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
            Some((Collation::UTF8_BINARY, Strength::Default))
        }
        ExprNode::Resolved(ResolvedExpr::Function(f))
            if INSPECTS.contains(&f.id.name()) || {
                let mut count = 0;
                e.for_each_child(&mut |_| count += 1);
                binary_result(f.id.name(), count) && !keeps_arg_collation(f.id.name())
            } =>
        {
            Some((Collation::UTF8_BINARY, Strength::Default))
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
                    kids.extend(strength_of(k, memo));
                }
                index += 1;
            });
            merge(&kids).ok().flatten()
        }
        _ => None,
    }
}

/// Whether the type of `e` holds a string, when `e` says its type.
fn holds_string(e: &Expr) -> Option<bool> {
    let has =
        |t: &DataType| t.any_type(&|t| matches!(t, DataType::String | DataType::CollatedString(_)));
    match &e.node {
        ExprNode::Alias { expr, .. } => holds_string(expr),
        ExprNode::Collate { .. } | ExprNode::Literal(Literal::String(_)) => Some(true),
        // A nested literal may hold strings; its elements are not read here.
        ExprNode::Literal(
            Literal::Map(_)
            | Literal::Array { .. }
            | Literal::KeyValueMap { .. }
            | Literal::Struct { .. },
        ) => None,
        ExprNode::Literal(_) => Some(false),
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

/// Whether `e` is an element of a `map(..)` with a key or value that is no string. Spark gives
/// such an element no collation context (`CreateMap`), so no operand is coerced to meet it.
pub(super) fn contextless_element(e: &Expr) -> bool {
    let Some((name, container)) = first_arg(unaliased(e)) else {
        return false;
    };
    if !is_lookup(name) {
        return false;
    }
    let container = unaliased(container);
    let is_map = first_arg(container).is_some_and(|(n, _)| n.eq_ignore_ascii_case("map"));
    let mut other = false;
    container.for_each_child(&mut |k| {
        other |= !matches!(unaliased(k).node, ExprNode::Literal(Literal::Null(_)))
            && holds_string(k) == Some(false);
    });
    is_map && other
}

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
