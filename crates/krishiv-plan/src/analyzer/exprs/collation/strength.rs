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
        // A written `CAST(x AS STRING COLLATE c)` (bound, so never in `Default` mode) is
        // implicit when `x` holds a string and default otherwise (Spark's
        // `CollationTypeCoercion`, 4.2.0 and 4.3.0): a `COLLATE` beats either. The analyzer's
        // own cast, shown in `Default` mode, takes its child's strength.
        ExprNode::Cast {
            expr,
            to: DataType::CollatedString(c),
            mode,
        } if *mode != CastMode::Default => Some((
            *c,
            if holds_no_string(expr) {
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
            match strength_of(expr, memo) {
                Some(_) => Strength::Implicit,
                None => Strength::Default,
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

/// Whether `e` visibly holds no string: a literal or a column of another type.
fn holds_no_string(e: &Expr) -> bool {
    match &e.node {
        ExprNode::Alias { expr, .. } => holds_no_string(expr),
        ExprNode::Literal(l) => !matches!(l, Literal::String(_)),
        ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::OuterColumn(c)) => !c
            .data_type
            .any_type(&|t| matches!(t, DataType::String | DataType::CollatedString(_))),
        _ => false,
    }
}

/// The collation and strength of an element looked up in the first argument of `lookup`: the
/// container's, and of a `map(..)` constructor its values' alone. `None` (a column, a cast of the
/// whole container) leaves it to the element's type, which is implicit, as Spark reads it.
fn element_strength(lookup: &Expr, memo: &mut Memo) -> Option<(Collation, Strength)> {
    let mut container = None;
    lookup.for_each_child(&mut |k| {
        container.get_or_insert_with(|| Arc::clone(k));
    });
    let mut container = &container?;
    while let ExprNode::Alias { expr, .. } = &container.node {
        container = expr;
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
    let distinct = |s: Strength| {
        let mut out: Vec<Collation> = Vec::new();
        for (c, x) in items {
            if *x == s && !out.contains(c) {
                out.push(*c);
            }
        }
        out
    };
    let explicit = distinct(Strength::Explicit);
    if explicit.len() > 1 {
        return Err(Conflict::Explicit(explicit));
    }
    if let Some(c) = explicit.first() {
        return Ok(Some((*c, Strength::Explicit)));
    }
    let implicit = distinct(Strength::Implicit);
    if implicit.len() > 1 {
        return Err(Conflict::Indeterminate);
    }
    if let Some(c) = implicit.first() {
        return Ok(Some((*c, Strength::Implicit)));
    }
    // Two default collations (a cast of a number beside a literal) make none, as two implicit.
    let default = distinct(Strength::Default);
    if default.len() > 1 {
        return Err(Conflict::Indeterminate);
    }
    Ok(default.first().map(|c| (*c, Strength::Default)))
}
