// SPDX-License-Identifier: Apache-2.0
//! Operators (`+`, `=`, `<`, ...): implicit casts, datetime arithmetic and comparison strength reduction.

use super::*;

/// What [`strength_reduce_comparison`] decided for an integral expression
/// compared with a decimal literal.
pub(super) enum ComparisonReduction {
    /// Not an integral-vs-decimal-literal comparison; bind as usual.
    Keep,
    /// The decimal literal at `index` becomes the `BIGINT` literal `value`.
    Narrow { index: usize, value: i64 },
    /// The literal is outside `BIGINT` range and decides the comparison.
    Decided(bool),
}

/// Spark's strength reduction for an integral expression compared with a
/// decimal literal (`DecimalPrecisionTypeCoercion.integralAndDecimalLiteral`
/// in Spark 4.2, which runs before the implicit casts are inserted). With
/// the literal on the right, `i > d` is `i > floor(d)`, `i >= d` is
/// `i >= ceil(d)`, `i < d` is `i < ceil(d)` and `i <= d` is `i <= floor(d)`;
/// with the literal on the left the bounds swap sides (`d > i` is
/// `ceil(d) > i`, `d >= i` is `floor(d) >= i`, `d < i` is `floor(d) < i` and
/// `d <= i` is `ceil(d) <= i`). A literal below `BIGINT` range or above it
/// decides the comparison outright. The output name shows the rewritten
/// comparison (`select 1 > 0.00001` names its column `(1 > 0)`).
pub(super) fn strength_reduce_comparison(
    op: Builtin,
    left: &Bound,
    right: &Bound,
) -> ComparisonReduction {
    /// The value of a bound decimal literal, if the bound expression is one:
    /// its unscaled value and scale.
    fn decimal(b: &Bound) -> Option<(i128, u32)> {
        // Only a written decimal literal: a session variable binds its value
        // as a literal too but keeps its name (`shown`), and Spark's rule
        // matches `DecimalLiteral`, not `VariableReference`.
        if b.shown.is_some() {
            return None;
        }
        match &b.expr.node {
            ExprNode::Literal(Literal::Decimal {
                unscaled,
                data_type,
            }) => Some((*unscaled, u32::from(data_type.scale()))),
            _ => None,
        }
    }
    /// Whether the bound expression is integral, as Spark's
    /// `IntegralTypeExpression` matches (`BYTE`/`SHORT`/`INT`/`LONG`).
    fn integral(b: &Bound) -> bool {
        matches!(
            b.ty.data_type,
            Some(DataType::Byte | DataType::Short | DataType::Integer | DataType::Long)
        )
    }
    // The decimal literal's side, when the other side is integral. Two
    // decimal literals never match (Spark widens those instead).
    let (index, (unscaled, scale)) = match (decimal(left), decimal(right)) {
        (Some(d), None) if integral(right) => (0, d),
        (None, Some(d)) if integral(left) => (1, d),
        _ => return ComparisonReduction::Keep,
    };
    // `floor` and `ceil` of the decimal value, exactly: the scale is at most
    // 38, so `10^scale` fits an `i128`, and the divisions are exact. Any
    // overflow (unreachable for a decimal literal) keeps the comparison.
    let Some(pow) = 10i128.checked_pow(scale) else {
        return ComparisonReduction::Keep;
    };
    let floor = unscaled.div_euclid(pow);
    let Some(ceil) = unscaled
        .checked_neg()
        .map(|n| n.div_euclid(pow))
        .and_then(i128::checked_neg)
    else {
        return ComparisonReduction::Keep;
    };
    // Spark's `DecimalLiteral.largerThanLargestLong` /
    // `smallerThanSmallestLong`: exact, as both bounds are integers. A
    // literal above `BIGINT` range exceeds every integral value, so only
    // the comparisons that the other side cannot reach fail.
    let long_max = i128::from(i64::MAX);
    let long_min = i128::from(i64::MIN);
    if ceil > long_max {
        return ComparisonReduction::Decided(matches!(
            (op, index),
            (Builtin::Gt | Builtin::GtEq, 0) | (Builtin::Lt | Builtin::LtEq, 1)
        ));
    }
    // A literal below `BIGINT` range is exceeded by every integral value.
    if floor < long_min {
        return ComparisonReduction::Decided(matches!(
            (op, index),
            (Builtin::Gt | Builtin::GtEq, 1) | (Builtin::Lt | Builtin::LtEq, 0)
        ));
    }
    // The narrowed bound fits a `BIGINT`: `floor`/`ceil` lie between two
    // consecutive integers around a value within `BIGINT` range.
    let narrowed = match (op, index) {
        (Builtin::Gt | Builtin::LtEq, 1) | (Builtin::GtEq | Builtin::Lt, 0) => floor,
        _ => ceil,
    };
    let Ok(value) = i64::try_from(narrowed) else {
        return ComparisonReduction::Keep;
    };
    ComparisonReduction::Narrow { index, value }
}

/// The function Spark rewrites `+`/`-` to when an operand is a date and the
/// other no interval (`date_add`, `date_sub`, whose input check then refuses
/// a type it does not take), and whether the operands swap. A string never
/// swaps: `'1' + DATE'...'` is `date_add('1', DATE'...')`.
pub(super) fn date_with_days(
    op: &str,
    left: &ArgType,
    right: &ArgType,
) -> Option<(&'static str, bool)> {
    let date = |t: &ArgType| matches!(t.data_type, Some(DataType::Date));
    let typed = |t: &ArgType| !matches!(t.data_type, None | Some(DataType::Null));
    let string = |t: &ArgType| matches!(t.data_type, Some(DataType::String));
    match op {
        "+" | "try_add" if date(left) && typed(right) => Some(("date_add", false)),
        "+" | "try_add" if date(right) && string(left) => Some(("date_add", false)),
        "+" | "try_add" if date(right) && typed(left) => Some(("date_add", true)),
        "-" | "try_subtract" if date(left) && typed(right) && !string(right) && !date(right) => {
            Some(("date_sub", false))
        }
        _ => None,
    }
}

/// Spark's `BooleanEqualityTypeCoercion` (v4.2.0) with ANSI off, for a
/// boolean compared with a written numeric literal equal to 1 or 0 (in any
/// numeric type: `1.0D`, `-0.0D` and `1.00BD` count, `-1` does not): the
/// boolean operand and whether the literal is 1. `b = 1` is `b`, `b = 0` is
/// `NOT b`, `b <=> 1` is `b IS NOT NULL AND b` and `b <=> 0` is
/// `b IS NOT NULL AND NOT b`; the output name shows the rewrite (`true = 1`
/// names its column `true`). Any other boolean-number pair is cast
/// (`coerce::boolean_equality`).
fn boolean_literal_equality<'a>(a: &'a Bound, b: &'a Bound) -> Option<(&'a Bound, bool)> {
    /// Whether the bound expression is a written numeric literal of value 1
    /// (`Some(true)`) or 0 (`Some(false)`). A session variable binds its
    /// value as a literal but keeps its name (`shown`), and Spark's rule
    /// matches a `Literal`, not a `VariableReference`.
    fn one_or_zero(b: &Bound) -> Option<bool> {
        if b.shown.is_some() {
            return None;
        }
        let ExprNode::Literal(literal) = &b.expr.node else {
            return None;
        };
        let (one, zero) = match *literal {
            Literal::Byte(v) => (v == 1, v == 0),
            Literal::Short(v) => (v == 1, v == 0),
            Literal::Integer(v) => (v == 1, v == 0),
            Literal::Long(v) => (v == 1, v == 0),
            Literal::Float(v) => (v == 1.0, v == 0.0),
            Literal::Double(v) => (v == 1.0, v == 0.0),
            Literal::Decimal {
                unscaled,
                data_type,
            } => (
                10_i128
                    .checked_pow(u32::from(data_type.scale()))
                    .is_some_and(|one| unscaled == one),
                unscaled == 0,
            ),
            _ => return None,
        };
        (one || zero).then_some(one)
    }
    let boolean = |x: &Bound| x.ty.data_type == Some(DataType::Boolean);
    if boolean(a) {
        one_or_zero(b).map(|one| (a, one))
    } else if boolean(b) {
        one_or_zero(a).map(|one| (b, one))
    } else {
        None
    }
}

impl Resolver<'_> {
    /// A call of operator `op` on `kids`, typed as Spark types it.
    /// `BETWEEN` is Spark's replacement, `>=` and `<=` joined by `AND`,
    /// shown as written.
    pub(in crate::analyzer) fn operator_call(
        &mut self,
        op: Builtin,
        origin: Origin,
        kids: &[Bound],
    ) -> Result<Bound, AnalysisError> {
        // The execution guard of collations unit 2a: a comparison compares bytes, so it refuses
        // a collated operand until unit 3a (collation keys) lifts this. With at most one
        // operand that isn't void, no two strings are ever compared. An operand holding a map
        // is no comparison Spark allows at all: the type check below refuses it as Spark does.
        let strings = kids
            .iter()
            .filter(|k| k.ty.data_type != Some(DataType::Null))
            .count();
        if matches!(
            op,
            Builtin::Eq
                | Builtin::EqNullSafe
                | Builtin::Lt
                | Builtin::LtEq
                | Builtin::Gt
                | Builtin::GtEq
                | Builtin::In
                | Builtin::Between
        ) && strings > 1
            && kids.iter().any(|k| {
                k.ty.data_type
                    .as_ref()
                    .is_some_and(DataType::contains_collation)
            })
            && !kids.iter().any(|k| holds_map(k.ty.data_type.as_ref()))
        {
            let icu = kids.iter().any(|k| {
                k.ty.data_type.as_ref().is_some_and(|t| {
                    t.any_type(&|x| {
                        matches!(x, DataType::CollatedString(c)
                            if matches!(c.family(), krishiv_types::CollationFamily::Icu { .. }))
                    })
                })
            });
            return Err(unsupported(
                super::super::bind::icu_note("collated comparison", icu),
                origin,
            ));
        }
        if let (Builtin::Between, [v, lo, hi]) = (op, kids) {
            // The value is shared, as Spark's errors show it.
            let shared = Expr::function("commonexpressionref", Vec::new());
            let v = Bound {
                shown: Some(Arc::new(shared)),
                ..v.clone()
            };
            let ge = self.operator_call(Builtin::GtEq, origin, &[v.clone(), lo.clone()])?;
            let le = self.operator_call(Builtin::LtEq, origin, &[v, hi.clone()])?;
            let both = self.operator_call(Builtin::And, origin, &[ge, le])?;
            let shown = ResolvedFunction {
                id: FunctionId::Builtin(op),
                kind: FunctionKind::Scalar,
                args: kids.iter().map(Bound::shown).collect(),
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: DataType::Boolean,
                nullable: both.ty.nullable,
                deterministic: true,
            };
            let shown = Expr::new(ExprNode::Resolved(ResolvedExpr::Function(shown)));
            return Ok(Bound {
                shown: Some(Arc::new(shown.with_origin(origin))),
                ..both
            });
        }
        if matches!(
            op,
            Builtin::Gt | Builtin::GtEq | Builtin::Lt | Builtin::LtEq
        ) && let [a, b] = kids
        {
            match strength_reduce_comparison(op, a, b) {
                ComparisonReduction::Keep => {}
                ComparisonReduction::Decided(v) => {
                    let mut lateral: Vec<AttrId> = Vec::new();
                    for id in kids.iter().flat_map(|k| k.lateral.iter()) {
                        if !lateral.contains(id) {
                            lateral.push(*id);
                        }
                    }
                    return Ok(Bound {
                        shown: None,
                        expr: Arc::new(
                            Expr::new(ExprNode::Literal(Literal::Boolean(v))).with_origin(origin),
                        ),
                        ty: arg_type(DataType::Boolean, false),
                        agg: kids.iter().find_map(|k| k.agg),
                        win: kids.iter().find_map(|k| k.win),
                        outer: kids.iter().filter_map(|k| k.outer).min(),
                        lateral,
                    });
                }
                ComparisonReduction::Narrow { index, value } => {
                    let mut rewritten = kids.to_vec();
                    let literal_origin = rewritten[index].expr.origin;
                    rewritten[index] = Bound {
                        shown: None,
                        expr: Arc::new(
                            Expr::new(ExprNode::Literal(Literal::Long(value)))
                                .with_origin(literal_origin),
                        ),
                        ty: arg_type(DataType::Long, false),
                        agg: None,
                        win: None,
                        outer: None,
                        lateral: Vec::new(),
                    };
                    return self.operator_call(op, origin, &rewritten);
                }
            }
        }
        if !self.ctx.conf.ansi
            && matches!(op, Builtin::Eq | Builtin::EqNullSafe)
            && let [a, b] = kids
            && let Some((boolean, truth)) = boolean_literal_equality(a, b)
        {
            let boolean = boolean.clone();
            let value = if truth {
                boolean.clone()
            } else {
                self.operator_call(Builtin::Not, origin, std::slice::from_ref(&boolean))?
            };
            if op == Builtin::Eq {
                return Ok(value);
            }
            let known = self.operator_call(Builtin::IsNotNull, origin, &[boolean])?;
            return self.operator_call(Builtin::And, origin, &[known, value]);
        }
        // `ApplyCharTypePadding`: a bare `char(n)` operand of a comparison pads (see `char_varchar`).
        if matches!(
            op,
            Builtin::In
                | Builtin::Eq
                | Builtin::EqNullSafe
                | Builtin::Lt
                | Builtin::LtEq
                | Builtin::Gt
                | Builtin::GtEq
        ) {
            self.refuse_nested_char_comparison(kids, origin)?;
        }
        let padded = if matches!(op, Builtin::In) {
            self.pad_char_in(kids)?
        } else {
            matches!(
                op,
                Builtin::Eq
                    | Builtin::EqNullSafe
                    | Builtin::Lt
                    | Builtin::LtEq
                    | Builtin::Gt
                    | Builtin::GtEq
            )
            .then(|| self.pad_char_comparison(kids))
            .flatten()
        };
        let kids = padded.as_deref().unwrap_or(kids);
        let args: Vec<Arg<'_>> = kids.iter().map(arg_of).collect();
        let conf = self.ctx.conf;
        let rules = coerce::Rules {
            ansi: conf.ansi,
            case_sensitive: conf.case_sensitive,
            concat_binary_as_string: conf.concat_binary_as_string,
        };
        let typed = coerce::operator(op, &args, rules, conf.decimal_precision_loss);
        let call = |args: Vec<Arc<Expr>>, data_type: DataType, nullable: bool| {
            let f = ResolvedFunction {
                id: FunctionId::Builtin(op),
                kind: FunctionKind::Scalar,
                args,
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type,
                nullable,
                deterministic: true,
            };
            Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(f))).with_origin(origin))
        };
        let typed = typed.map_err(|m| {
            let shown = call(
                kids.iter().map(Bound::shown).collect(),
                DataType::Boolean,
                true,
            );
            self.mismatch(m, &shown, kids, op.name(), origin)
        })?;
        let cast: Vec<Bound> = kids
            .iter()
            .zip(typed.casts)
            .map(|(k, to)| self.implicit_cast(k, to))
            .collect();
        // After the implicit casts, as Spark's: a legacy string-to-number cast can yield NULL.
        // Only for the null-intolerant comparisons, and only for a nullability a cast itself introduces.
        let nullable = typed.nullable
            || (matches!(
                op,
                Builtin::Eq | Builtin::Lt | Builtin::LtEq | Builtin::Gt | Builtin::GtEq
            ) && kids
                .iter()
                .zip(&cast)
                .any(|(k, c)| c.ty.nullable && !k.ty.nullable));
        let expr = call(
            cast.iter().map(|k| Arc::clone(&k.expr)).collect(),
            typed.data_type.clone(),
            nullable,
        );
        let mut lateral: Vec<AttrId> = Vec::new();
        for id in kids.iter().flat_map(|k| k.lateral.iter()) {
            if !lateral.contains(id) {
                lateral.push(*id);
            }
        }
        Ok(Bound {
            shown: shown_call(&expr, kids, &cast),
            expr,
            ty: arg_type(typed.data_type, nullable),
            agg: kids.iter().find_map(|k| k.agg),
            win: kids.iter().find_map(|k| k.win),
            outer: kids.iter().filter_map(|k| k.outer).min(),
            lateral,
        })
    }

    pub(in crate::analyzer) fn implicit_cast(&self, b: &Bound, to: Option<DataType>) -> Bound {
        self.implicit_cast_as(b, to, false)
    }

    /// [`Self::implicit_cast`], as a `TRY_CAST` when `try_cast`.
    pub(in crate::analyzer) fn implicit_cast_as(
        &self,
        b: &Bound,
        to: Option<DataType>,
        try_cast: bool,
    ) -> Bound {
        let Some(to) = to else {
            return b.clone();
        };
        self.implicit_casts.set(self.implicit_casts.get() + 1);
        let mode = match (try_cast, self.ctx.conf.ansi) {
            (true, _) => CastMode::Try,
            (false, true) => CastMode::Ansi,
            (false, false) => CastMode::Legacy,
        };
        let may_null = |f: &DataType| {
            if try_cast {
                coerce::try_nullable(f, &to)
            } else {
                coerce::force_nullable(f, &to)
            }
        };
        // `'epoch'` under an implicit cast too (`to_date('epoch')`, `date_col = 'epoch'`); the words
        // that read the clock convert under a written cast only.
        let operand = match self.special_datetime(&b.expr, &to) {
            Some(("epoch", kind)) => epoch_text(kind, b.expr.origin),
            _ => Arc::clone(&b.expr),
        };
        let cast = ExprNode::Cast {
            expr: operand,
            to: to.clone(),
            mode,
        };
        Bound {
            expr: Arc::new(Expr::new(cast).with_origin(b.expr.origin)),
            ty: ArgType {
                nullable: b.ty.nullable || b.ty.data_type.as_ref().is_some_and(may_null),
                data_type: Some(to.clone()),
            },
            shown: Some(b.shown()),
            ..b.clone()
        }
    }
}

/// Whether a type holds a map anywhere: Spark orders and compares no map (`INVALID_ORDERING_TYPE`).
pub(in crate::analyzer) fn holds_map(t: Option<&DataType>) -> bool {
    t.is_some_and(|t| t.any_type(&|x| matches!(x, DataType::Map(_))))
}
