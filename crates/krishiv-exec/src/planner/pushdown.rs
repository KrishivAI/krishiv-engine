// SPDX-License-Identifier: Apache-2.0
//! Filters as the typed predicates file formats prune with
//! ([`PushdownExpr`]). A translation must keep every row the filter keeps
//! (pruning keeps a superset), so anything not understood is left out of a
//! conjunction and makes a disjunction or negation untranslatable.

use krishiv_io::{CmpOp, ColumnPath, PushdownExpr, RowLevel, ScalarValue};
use krishiv_plan::{
    BoundColumn, Builtin, Expr, ExprNode, FunctionId, Literal, ResolvedExpr, ResolvedFunction,
};

/// The typed form of `e` over the columns of `scan`, when there is one.
pub(crate) fn translate(e: &Expr, scan: &[BoundColumn]) -> Option<PushdownExpr> {
    tr(e, scan, false)
}

/// The typed form of `e` keeping exactly the rows `e` keeps (TRUE where `e`
/// is TRUE, FALSE elsewhere), or `None` when any part of it does not
/// translate: for a filter that decides what a write removes, where a
/// superset would remove rows the filter keeps.
pub(crate) fn translate_exact(e: &Expr, scan: &[BoundColumn]) -> Option<PushdownExpr> {
    if let ExprNode::Literal(Literal::Boolean(b)) = &e.node {
        return Some(PushdownExpr::Constant(*b));
    }
    tr(e, scan, true)
}

/// What a scan may drop rows by before the filter `e` sees them, under
/// `spark.sql.ansi.enabled = ansi`.
///
/// The filter evaluates its conjuncts in written order, each on the rows
/// no earlier one is FALSE on (Kleene `AND` with short circuit). So while
/// no conjunct may raise ([`krishiv_plan::may_raise`]), dropping any row
/// the filter drops is invisible: [`RowLevel::Full`]. Otherwise a row may
/// be dropped only where a conjunct written before the first raising one
/// is FALSE: each such conjunct becomes `c OR col IS NULL` for every
/// column it reads (it is NULL only where one of them is, being a
/// comparison of columns with non-null literals), translated exactly.
/// Untranslatable conjuncts are left out (fewer rows dropped).
pub(crate) fn row_level(e: &Expr, scan: &[BoundColumn], ansi: bool) -> RowLevel {
    let conjuncts = krishiv_plan::conjuncts(e);
    let Some(first) = conjuncts
        .iter()
        .position(|c| krishiv_plan::may_raise(c, ansi))
    else {
        return RowLevel::Full;
    };
    let mut prefix: Vec<PushdownExpr> = conjuncts[..first]
        .iter()
        .filter_map(|c| not_false(c, scan))
        .collect();
    RowLevel::Prefix(match prefix.len() {
        0 | 1 => prefix.pop(),
        _ => Some(PushdownExpr::And(prefix)),
    })
}

/// The typed form of the top-level conjuncts of `e` that cannot raise under `spark.sql.ansi.enabled = ansi`
/// ([`krishiv_plan::may_raise`]), each translated alone; untranslatable ones are left out (fewer rows dropped).
pub(crate) fn never_raising(e: &Expr, scan: &[BoundColumn], ansi: bool) -> Option<PushdownExpr> {
    let mut parts: Vec<PushdownExpr> = krishiv_plan::conjuncts(e)
        .iter()
        .filter_map(|c| {
            padded_not_null(c, scan).or_else(|| {
                (!krishiv_plan::may_raise(c, ansi))
                    .then(|| translate(c, scan))
                    .flatten()
            })
        })
        .collect();
    match parts.len() {
        0 | 1 => parts.pop(),
        _ => Some(PushdownExpr::And(parts)),
    }
}

/// `column IS NOT NULL` for a comparison of a padded `CHAR(n)` column with
/// literals. The padding counts as raising, but it is NULL exactly when the
/// column is, so a NULL partition value (Hive's default partition) is pruned.
fn padded_not_null(c: &Expr, scan: &[BoundColumn]) -> Option<PushdownExpr> {
    let (b, args) = builtin(c)?;
    let (b, args) = match (b, args.as_slice()) {
        // NOT keeps a comparison's NULL but turns `IS NOT NULL` into `IS NULL`.
        (Builtin::Not, [x]) => builtin(x).filter(|(b, _)| *b != Builtin::IsNotNull)?,
        _ => (b, args),
    };
    if !matches!(
        b,
        Builtin::Eq
            | Builtin::Lt
            | Builtin::LtEq
            | Builtin::Gt
            | Builtin::GtEq
            | Builtin::In
            | Builtin::Between
            | Builtin::IsNotNull
    ) {
        return None;
    }
    let mut padded = None;
    for arg in args {
        if matches!(arg.node, ExprNode::Literal(_)) {
            continue;
        }
        let ExprNode::Resolved(ResolvedExpr::Function(f)) = &arg.node else {
            return None;
        };
        let read_padding = matches!(f.id, FunctionId::Registry { .. })
            && f.id.name() == "rpad"
            && f.args.len() == 3;
        if !read_padding || padded.is_some() {
            return None;
        }
        padded = Some(column(f.args.first()?, scan)?);
    }
    Some(PushdownExpr::IsNotNull(padded?))
}

/// A typed predicate TRUE on every row `c` is not FALSE on, and never NULL.
fn not_false(c: &Expr, scan: &[BoundColumn]) -> Option<PushdownExpr> {
    let t = tr(c, scan, true)?;
    let mut columns = Vec::new();
    columns_of(&t, &mut columns);
    if columns.is_empty() {
        return Some(t);
    }
    let mut any = vec![t];
    any.extend(columns.into_iter().map(PushdownExpr::IsNull));
    Some(PushdownExpr::Or(any))
}

/// The columns `e` reads, each once.
fn columns_of(e: &PushdownExpr, out: &mut Vec<ColumnPath>) {
    let mut add = |c: &ColumnPath| {
        if !out.contains(c) {
            out.push(c.clone());
        }
    };
    match e {
        PushdownExpr::Cmp { column, .. }
        | PushdownExpr::In { column, .. }
        | PushdownExpr::StartsWith { column, .. }
        | PushdownExpr::Contains { column, .. }
        | PushdownExpr::Membership { column, .. }
        | PushdownExpr::IsNull(column)
        | PushdownExpr::IsNotNull(column) => add(column),
        PushdownExpr::And(xs) | PushdownExpr::Or(xs) => {
            xs.iter().for_each(|x| columns_of(x, out));
        }
        PushdownExpr::Not(x) => columns_of(x, out),
        _ => {}
    }
}

/// `exact`: the translation must keep exactly the rows `e` keeps (under a
/// negation, where a superset would turn into a subset).
fn tr(e: &Expr, scan: &[BoundColumn], exact: bool) -> Option<PushdownExpr> {
    let f = builtin(e)?;
    let (b, args) = f;
    match (b, args.as_slice()) {
        (Builtin::And, [l, r]) => match (tr(l, scan, exact), tr(r, scan, exact)) {
            (Some(l), Some(r)) => Some(PushdownExpr::And(vec![l, r])),
            // Dropping a conjunct keeps a superset.
            (one, None) | (None, one) if !exact => one,
            _ => None,
        },
        (Builtin::Or, [l, r]) => Some(PushdownExpr::Or(vec![
            tr(l, scan, exact)?,
            tr(r, scan, exact)?,
        ])),
        (Builtin::Not, [x]) => Some(PushdownExpr::Not(Box::new(tr(x, scan, true)?))),
        (Builtin::IsNull, [x]) => Some(PushdownExpr::IsNull(column(x, scan)?)),
        (Builtin::IsNotNull, [x]) => Some(PushdownExpr::IsNotNull(column(x, scan)?)),
        (Builtin::Eq | Builtin::Lt | Builtin::LtEq | Builtin::Gt | Builtin::GtEq, [l, r]) => {
            let op = cmp_op(b)?;
            if let Some((c, v)) = value(r).and_then(|v| compared(l, v, scan)) {
                Some(PushdownExpr::cmp(c, op, v))
            } else {
                let (c, v) = compared(r, value(l)?, scan)?;
                Some(PushdownExpr::cmp(c, flip(op), v))
            }
        }
        // `x <=> v` is `x IS NOT NULL AND x = v` for a non-null `v` (FALSE,
        // never NULL, on a null `x`, so exact under a negation too), and
        // `x IS NULL` for a NULL `v`.
        (Builtin::EqNullSafe, [l, r]) => {
            let (c, v) = match (column(l, scan), value_or_null(r)) {
                (Some(c), Some(v)) => (c, v),
                _ => (column(r, scan)?, value_or_null(l)?),
            };
            Some(match v {
                Some(v) => PushdownExpr::And(vec![
                    PushdownExpr::IsNotNull(c.clone()),
                    PushdownExpr::cmp(c, CmpOp::Eq, v),
                ]),
                None => PushdownExpr::IsNull(c),
            })
        }
        (Builtin::In, [x, list @ ..]) => {
            let c = column(x, scan)?;
            let values = list
                .iter()
                .map(|v| value_or_null(v))
                .collect::<Option<Vec<_>>>()?;
            // A NULL element never makes a row match, so dropping it keeps
            // the rows `x IN (...)` keeps. But a non-matching row is then
            // NULL rather than false, so `NOT (x IN (1, NULL))` keeps no
            // row: under a negation the list is not translatable.
            if exact && values.iter().any(Option::is_none) {
                return None;
            }
            let values: Vec<ScalarValue> = values.into_iter().flatten().collect();
            Some(PushdownExpr::In {
                column: c,
                values,
                collation: krishiv_io::Collation::Utf8Binary,
            })
        }
        (Builtin::Between, [x, lo, hi]) => {
            let c = column(x, scan)?;
            Some(PushdownExpr::And(vec![
                PushdownExpr::cmp(c.clone(), CmpOp::GtEq, value(lo)?),
                PushdownExpr::cmp(c, CmpOp::LtEq, value(hi)?),
            ]))
        }
        (Builtin::Like, [x, p]) => {
            let c = column(x, scan)?;
            let ExprNode::Literal(Literal::String(p)) = &p.node else {
                return None;
            };
            let plain = |s: &str| !s.is_empty() && !s.contains(['%', '_', '\\']);
            // `%needle%` with no other wildcard or escape.
            if let Some(needle) = p.strip_prefix('%').and_then(|s| s.strip_suffix('%'))
                && plain(needle)
            {
                return Some(PushdownExpr::Contains {
                    column: c,
                    needle: needle.to_owned(),
                    collation: krishiv_io::Collation::Utf8Binary,
                });
            }
            // `prefix%` with no other wildcard or escape.
            let prefix = p.strip_suffix('%')?;
            if !plain(prefix) {
                return None;
            }
            Some(PushdownExpr::StartsWith {
                column: c,
                prefix: prefix.to_owned(),
                collation: krishiv_io::Collation::Utf8Binary,
            })
        }
        _ => None,
    }
}

pub(super) fn builtin(e: &Expr) -> Option<(Builtin, Vec<&Expr>)> {
    let ExprNode::Resolved(ResolvedExpr::Function(ResolvedFunction {
        id: FunctionId::Builtin(b),
        args,
        ..
    })) = &e.node
    else {
        return None;
    };
    Some((*b, args.iter().map(AsRef::as_ref).collect()))
}

pub(super) fn cmp_op(b: Builtin) -> Option<CmpOp> {
    Some(match b {
        Builtin::Eq => CmpOp::Eq,
        Builtin::Lt => CmpOp::Lt,
        Builtin::LtEq => CmpOp::LtEq,
        Builtin::Gt => CmpOp::Gt,
        Builtin::GtEq => CmpOp::GtEq,
        _ => return None,
    })
}

/// `l op r` as `r op' l`.
pub(super) fn flip(op: CmpOp) -> CmpOp {
    match op {
        CmpOp::Lt => CmpOp::Gt,
        CmpOp::LtEq => CmpOp::GtEq,
        CmpOp::Gt => CmpOp::Lt,
        CmpOp::GtEq => CmpOp::LtEq,
        other => other,
    }
}

/// The width of an integral type, `None` for any other.
fn integral_width(t: &krishiv_types::DataType) -> Option<u8> {
    use krishiv_types::DataType as T;
    match t {
        T::Byte => Some(1),
        T::Short => Some(2),
        T::Integer => Some(4),
        T::Long => Some(8),
        _ => None,
    }
}

/// `v` as the type of the column under the widening cast `e`, when it fits: statistics compare
/// values of the column's own type.
fn narrowed(e: &Expr, v: ScalarValue, scan: &[BoundColumn]) -> ScalarValue {
    use krishiv_types::DataType as T;
    let ExprNode::Cast { expr, .. } = &e.node else {
        return v;
    };
    let ExprNode::Resolved(ResolvedExpr::Column(c)) = &expr.node else {
        return v;
    };
    let (Some(from), ScalarValue::Int64(x)) = (scan.iter().find(|s| s.id == c.id), &v) else {
        return v;
    };
    match from.data_type {
        T::Integer => i32::try_from(*x).map_or(v, ScalarValue::Int32),
        T::Short => i16::try_from(*x).map_or(v, ScalarValue::Int16),
        T::Byte => i8::try_from(*x).map_or(v, ScalarValue::Int8),
        _ => v,
    }
}

/// The column and literal of a comparison of `e` with `v`, in the column's own type.
fn compared(e: &Expr, v: ScalarValue, scan: &[BoundColumn]) -> Option<(ColumnPath, ScalarValue)> {
    use krishiv_types::DataType as T;
    if let Some(c) = column(e, scan) {
        return Some((c, narrowed(e, v, scan)));
    }
    // A `float` column compared as `double` (`k = 1.5`): every float is exact as a double, so a
    // literal that a float holds exactly compares the same against the column itself.
    let (
        ExprNode::Cast {
            expr,
            to: T::Double,
            ..
        },
        ScalarValue::Float64(x),
    ) = (&e.node, &v)
    else {
        return None;
    };
    let ExprNode::Resolved(ResolvedExpr::Column(c)) = &expr.node else {
        return None;
    };
    scan.iter()
        .find(|s| s.id == c.id && s.data_type == T::Float)?;
    #[expect(clippy::cast_possible_truncation, reason = "the round trip is checked")]
    let narrow = *x as f32;
    (f64::from(narrow).to_bits() == x.to_bits())
        .then(|| column(expr, scan).map(|c| (c, ScalarValue::Float32(narrow))))?
}

fn column(e: &Expr, scan: &[BoundColumn]) -> Option<ColumnPath> {
    // A widening cast of an integral column (`id = 9L` on an int `id`) compares the same
    // values as the column does: every value of the narrower type is exact in the wider one.
    let e = match &e.node {
        ExprNode::Cast { expr, to, .. } => {
            let ExprNode::Resolved(ResolvedExpr::Column(c)) = &expr.node else {
                return None;
            };
            let from = scan.iter().find(|s| s.id == c.id)?;
            if integral_width(&from.data_type)? > integral_width(to)? {
                return None;
            }
            &**expr
        }
        _ => e,
    };
    let ExprNode::Resolved(ResolvedExpr::Column(c)) = &e.node else {
        return None;
    };
    // A collated column's bytes do not order as its values compare: statistics, dictionaries
    // and Bloom filters would drop matching rows. The analyzer keys these comparisons, so a
    // bare collated column never arrives here; this keeps it that way.
    scan.iter()
        .find(|s| s.id == c.id && !s.data_type.contains_collation())
        .map(|s| ColumnPath::new(s.name.clone()))
}

/// A non-null literal's value.
fn value(e: &Expr) -> Option<ScalarValue> {
    value_or_null(e).flatten()
}

/// A literal's value: `Some(None)` for NULL, `None` for anything else.
pub(super) fn value_or_null(e: &Expr) -> Option<Option<ScalarValue>> {
    let ExprNode::Literal(l) = &e.node else {
        return None;
    };
    Some(Some(match l {
        Literal::Null(_) => return Some(None),
        Literal::Boolean(v) => ScalarValue::Boolean(*v),
        Literal::Byte(v) => ScalarValue::Int8(*v),
        Literal::Short(v) => ScalarValue::Int16(*v),
        Literal::Integer(v) => ScalarValue::Int32(*v),
        Literal::Long(v) => ScalarValue::Int64(*v),
        Literal::Float(v) => ScalarValue::Float32(*v),
        Literal::Double(v) => ScalarValue::Float64(*v),
        Literal::Decimal {
            unscaled,
            data_type,
        } => ScalarValue::Decimal128 {
            unscaled: *unscaled,
            precision: data_type.precision(),
            scale: i8::try_from(data_type.scale()).ok()?,
        },
        Literal::String(v) => ScalarValue::Utf8(v.clone()),
        Literal::Binary(v) => ScalarValue::Binary(v.clone()),
        Literal::Date(v) => ScalarValue::Date32(*v),
        Literal::Timestamp(v) | Literal::TimestampNtz(v) => ScalarValue::TimestampMicros(*v),
        // No scalar form for the file filters, so never pushed down: nested
        // values, maps, intervals.
        Literal::Array { .. } | Literal::KeyValueMap { .. } | Literal::Struct { .. } => {
            return None;
        }
        _ => return None,
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use krishiv_plan::{AttrId, FunctionKind};
    use krishiv_types::DataType;

    use super::*;

    fn col() -> (Expr, Vec<BoundColumn>) {
        let c = BoundColumn {
            id: AttrId(1),
            name: "a".to_owned(),
            data_type: DataType::Integer,
            nullable: true,
        };
        (
            Expr::new(ExprNode::Resolved(ResolvedExpr::Column(c.clone()))),
            vec![c],
        )
    }

    fn call(b: Builtin, args: Vec<Expr>) -> Expr {
        Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id: FunctionId::Builtin(b),
                kind: FunctionKind::Scalar,
                args: args.into_iter().map(Arc::new).collect(),
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: DataType::Boolean,
                nullable: true,
                deterministic: true,
                ansi: None,
            },
        )))
    }

    fn in_list(with_null: bool) -> (Expr, Vec<BoundColumn>) {
        let (a, scan) = col();
        let mut args = vec![a, Expr::new(ExprNode::Literal(Literal::Integer(1)))];
        if with_null {
            args.push(Expr::new(ExprNode::Literal(Literal::Null(None))));
        }
        (call(Builtin::In, args), scan)
    }

    fn like(pattern: &str) -> Option<PushdownExpr> {
        let c = BoundColumn {
            id: AttrId(2),
            name: "s".to_owned(),
            data_type: DataType::String,
            nullable: true,
        };
        let e = call(
            Builtin::Like,
            vec![
                Expr::new(ExprNode::Resolved(ResolvedExpr::Column(c.clone()))),
                Expr::new(ExprNode::Literal(Literal::String(pattern.to_owned()))),
            ],
        );
        translate(&e, &[c])
    }

    #[test]
    fn like_patterns_with_one_wildcard_run_are_prefixes_or_substrings() {
        let utf8 = krishiv_io::Collation::Utf8Binary;
        assert_eq!(
            like("%google%"),
            Some(PushdownExpr::Contains {
                column: ColumnPath::new("s"),
                needle: "google".to_owned(),
                collation: utf8.clone(),
            })
        );
        assert_eq!(
            like("goo%"),
            Some(PushdownExpr::StartsWith {
                column: ColumnPath::new("s"),
                prefix: "goo".to_owned(),
                collation: utf8,
            })
        );
        // Other wildcards, escapes, an empty needle or a suffix: not pushed.
        for p in [
            "%go_gle%", "%go%gle%", "%go\\%%", "%%", "%", "%google", "go%gle",
        ] {
            assert_eq!(like(p), None, "{p}");
        }
    }

    #[test]
    fn in_with_a_null_element_is_translatable_only_outside_a_negation() {
        let (e, scan) = in_list(true);
        let Some(PushdownExpr::In { values, .. }) = translate(&e, &scan) else {
            panic!("a IN (1, NULL) keeps a subset of a IN (1)");
        };
        assert_eq!(values, vec![ScalarValue::Int32(1)]);
        // Spark keeps no row for NOT (a IN (1, NULL)); NOT (a IN (1)) keeps
        // every non-null a <> 1.
        assert_eq!(translate(&call(Builtin::Not, vec![e]), &scan), None);
        let (e, scan) = in_list(false);
        assert!(matches!(
            translate(&call(Builtin::Not, vec![e]), &scan),
            Some(PushdownExpr::Not(_))
        ));
    }

    /// `CAST(s AS INT) > 0` in `mode` (it may raise under ANSI).
    fn cast_gt0(mode: krishiv_plan::CastMode) -> (Expr, BoundColumn) {
        let s = BoundColumn {
            id: AttrId(2),
            name: "s".to_owned(),
            data_type: DataType::String,
            nullable: true,
        };
        let cast = Expr::new(ExprNode::Cast {
            expr: Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
                s.clone(),
            )))),
            to: DataType::Integer,
            mode,
        });
        (
            call(
                Builtin::Gt,
                vec![cast, Expr::new(ExprNode::Literal(Literal::Integer(0)))],
            ),
            s,
        )
    }

    #[test]
    fn rows_are_dropped_only_by_conjuncts_written_before_one_that_may_raise() {
        let (a, mut scan) = col();
        let (cast, s) = cast_gt0(krishiv_plan::CastMode::Ansi);
        let (legacy, _) = cast_gt0(krishiv_plan::CastMode::Legacy);
        scan.push(s);
        let a_is_1 = call(
            Builtin::Eq,
            vec![a, Expr::new(ExprNode::Literal(Literal::Integer(1)))],
        );
        let and = |l: &Expr, r: &Expr| call(Builtin::And, vec![l.clone(), r.clone()]);
        // `a = 1` before the cast: rows where it is FALSE (not NULL).
        let a1 = PushdownExpr::cmp(ColumnPath::new("a"), CmpOp::Eq, ScalarValue::Int32(1));
        assert_eq!(
            row_level(&and(&a_is_1, &cast), &scan, true),
            RowLevel::Prefix(Some(PushdownExpr::Or(vec![
                a1,
                PushdownExpr::IsNull(ColumnPath::new("a")),
            ])))
        );
        // Nothing before it; with ANSI off the cast gives NULL.
        assert_eq!(
            row_level(&and(&cast, &a_is_1), &scan, true),
            RowLevel::Prefix(None)
        );
        assert_eq!(
            row_level(&and(&legacy, &a_is_1), &scan, false),
            RowLevel::Full
        );
        // `a IN (1, NULL)` is NULL, never FALSE, on rows it does not hold:
        // it cannot drop a row before the cast.
        let (in_null, _) = in_list(true);
        assert_eq!(
            row_level(&and(&in_null, &cast), &scan, true),
            RowLevel::Prefix(None)
        );
        assert_eq!(
            row_level(&and(&in_null, &a_is_1), &scan, true),
            RowLevel::Full
        );
    }

    #[test]
    fn partitions_are_pruned_only_by_the_conjuncts_that_cannot_raise() {
        let (a, mut scan) = col();
        let (cast, s) = cast_gt0(krishiv_plan::CastMode::Ansi);
        scan.push(s);
        let a_is_1 = call(
            Builtin::Eq,
            vec![a, Expr::new(ExprNode::Literal(Literal::Integer(1)))],
        );
        let and = |l: &Expr, r: &Expr| call(Builtin::And, vec![l.clone(), r.clone()]);
        let a1 = PushdownExpr::cmp(ColumnPath::new("a"), CmpOp::Eq, ScalarValue::Int32(1));
        // In either order: Spark prunes by the partition filter before any other conjunct runs.
        assert_eq!(
            never_raising(&and(&cast, &a_is_1), &scan, true),
            Some(a1.clone())
        );
        assert_eq!(
            never_raising(&and(&a_is_1, &cast), &scan, true),
            Some(a1.clone())
        );
        // A disjunction holding the cast may raise as a whole: it prunes nothing.
        let or = call(Builtin::Or, vec![and(&cast, &a_is_1), a_is_1.clone()]);
        assert_eq!(never_raising(&or, &scan, true), None);
        // Nothing may raise: the whole translation.
        assert_eq!(
            never_raising(&a_is_1, &scan, true),
            translate(&a_is_1, &scan)
        );
        assert_eq!(never_raising(&a_is_1, &scan, true), Some(a1));
    }

    #[test]
    fn a_negated_null_test_of_a_padded_column_prunes_nothing_by_that_form() {
        let (a, scan) = col();
        let pad = call(Builtin::Not, vec![call(Builtin::IsNotNull, vec![a])]);
        assert_eq!(padded_not_null(&pad, &scan), None);
    }
}
