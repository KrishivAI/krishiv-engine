// SPDX-License-Identifier: Apache-2.0
//! `+ - * /` over intervals, dates and timestamps: Spark's
//! `BinaryArithmeticWithDatetimeResolver`, case by case, its fall-throughs
//! included, so an error reads as Spark's does (`1 + INTERVAL '1' DAY` is a
//! bad `TimestampAddInterval`, and so is `INTERVAL '1' MONTH + INTERVAL '1' DAY`).
//!
//! Each rewrite has its Spark name in [`Bound::shown`]. An operator on a
//! calendar interval carries Spark's `ansiEnabled` as a boolean literal, since
//! `try_*` forces it on for that operator alone, not for the operands below.

use std::sync::Arc;

use krishiv_common::error::DatatypeMismatchCastWithoutSuggestion;
use krishiv_types::{DataType, DayTimeField};

use super::AnalysisError;
use super::bind::unsupported;
use super::coerce::{self, Mismatch};
use super::exprs::{Bound, Cx, arg_type, pretty};
use super::resolve::Resolver;
use crate::{
    Builtin, Expr, ExprNode, FunctionId, FunctionKind, Literal, Origin, ResolvedExpr,
    ResolvedFunction,
};

/// How the resolver sees an operand.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Null,
    String,
    Date,
    Timestamp,
    YearMonth,
    /// `INTERVAL DAY`.
    Days,
    /// Any other day-time interval.
    DayTime,
    Calendar,
    Other,
}

fn kind(b: &Bound) -> Kind {
    match &b.ty.data_type {
        None | Some(DataType::Null) => Kind::Null,
        Some(DataType::String) => Kind::String,
        Some(DataType::Date) => Kind::Date,
        Some(
            DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::TimestampNanos { .. }
            | DataType::TimestampNtzNanos { .. },
        ) => Kind::Timestamp,
        Some(DataType::YearMonthInterval { .. }) => Kind::YearMonth,
        Some(DataType::DayTimeInterval {
            start: DayTimeField::Day,
            end: DayTimeField::Day,
        }) => Kind::Days,
        Some(DataType::DayTimeInterval { .. }) => Kind::DayTime,
        Some(DataType::CalendarInterval) => Kind::Calendar,
        Some(_) => Kind::Other,
    }
}

const fn day_time(k: Kind) -> bool {
    matches!(k, Kind::Days | Kind::DayTime)
}

const fn ansi(k: Kind) -> bool {
    matches!(k, Kind::YearMonth | Kind::Days | Kind::DayTime)
}

fn numeric(b: &Bound) -> bool {
    matches!(
        b.ty.data_type,
        Some(
            DataType::Byte
                | DataType::Short
                | DataType::Integer
                | DataType::Long
                | DataType::Float
                | DataType::Double
                | DataType::Decimal(_)
        )
    )
}

/// The required type of a timestamp operand, as Spark prints it.
const ANY_TIMESTAMP: &str = "\"(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)\"";

/// A resolved call of operator `id`.
fn call(
    id: Builtin,
    args: Vec<Arc<Expr>>,
    data_type: DataType,
    nullable: bool,
    origin: Origin,
) -> Arc<Expr> {
    let f = ResolvedFunction {
        id: FunctionId::Builtin(id),
        kind: FunctionKind::Scalar,
        args,
        distinct: false,
        filter: None,
        within_group: Vec::new(),
        data_type,
        nullable,
        deterministic: true,
        ansi: None,
    };
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(f))).with_origin(origin))
}

/// `e`, a call from [`call`], marked nondeterministic.
fn nondeterministic(e: &Arc<Expr>) -> Arc<Expr> {
    let mut e = Expr::clone(e);
    if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &mut e.node {
        f.deterministic = false;
    }
    Arc::new(e)
}

/// The shown form of `id(kids)`, over the operands as written.
fn shown(id: Builtin, data_type: DataType, kids: [&Bound; 2], origin: Origin) -> Arc<Expr> {
    call(
        id,
        kids.iter().map(|k| k.shown()).collect(),
        data_type,
        true,
        origin,
    )
}

/// A bound `expr` of type `data_type`, with the markers of `kids`.
fn bound(expr: Arc<Expr>, data_type: DataType, shown: Arc<Expr>, kids: &[Bound]) -> Bound {
    let nullable = kids.iter().any(|k| k.ty.nullable);
    let mut b = Bound {
        expr,
        ty: arg_type(data_type, nullable),
        agg: None,
        win: None,
        outer: None,
        lateral: Vec::new(),
        shown: Some(shown),
    };
    b.carry_markers(kids);
    b
}

impl Resolver<'_> {
    /// `l name r` when an interval, or a date or timestamp difference, is
    /// involved; `None` when the operator's ordinary path applies.
    pub(super) fn interval_operator(
        &mut self,
        name: &str,
        origin: Origin,
        kids: &[Bound],
        cx: &Cx<'_>,
    ) -> Result<Option<Bound>, AnalysisError> {
        self.operator(name, origin, kids, cx, self.ctx.conf.ansi)
    }

    /// [`Self::interval_operator`]; `exact` is what a calendar operator takes
    /// for `ansiEnabled`.
    fn operator(
        &mut self,
        name: &str,
        origin: Origin,
        kids: &[Bound],
        cx: &Cx<'_>,
        exact: bool,
    ) -> Result<Option<Bound>, AnalysisError> {
        if let ("-", [e]) = (name, kids) {
            return Ok(match kind(e) {
                k if ansi(k) || k == Kind::Calendar => {
                    let t = e.ty.data_type.clone().unwrap_or(DataType::Null);
                    let shown = call(
                        Builtin::Negative,
                        vec![e.shown()],
                        t.clone(),
                        e.ty.nullable,
                        origin,
                    );
                    Some(bound(
                        negative(e, exact, origin),
                        t,
                        shown,
                        std::slice::from_ref(e),
                    ))
                }
                _ => None,
            });
        }
        if let [e] = kids
            && name.eq_ignore_ascii_case("negative")
            && kind(e) == Kind::Calendar
        {
            // The function's own name: a builtin's would print as `(- x)`.
            let shown = ResolvedFunction {
                id: FunctionId::Registry {
                    name: "negative".to_owned(),
                    id: 0,
                },
                kind: FunctionKind::Scalar,
                args: vec![e.shown()],
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: DataType::CalendarInterval,
                nullable: e.ty.nullable,
                deterministic: true,
                ansi: None,
            };
            let shown = Expr::new(ExprNode::Resolved(ResolvedExpr::Function(shown)));
            return Ok(Some(bound(
                negative(e, exact, origin),
                DataType::CalendarInterval,
                Arc::new(shown.with_origin(origin)),
                std::slice::from_ref(e),
            )));
        }
        if let [e] = kids
            && name.eq_ignore_ascii_case("positive")
            && (ansi(kind(e)) || kind(e) == Kind::Calendar)
        {
            let mut b = e.clone();
            b.shown = Some(Arc::new(
                Expr::function("positive", vec![Expr::clone(&e.shown())]).with_origin(origin),
            ));
            return Ok(Some(b));
        }
        let [l, r] = kids else {
            return Ok(None);
        };
        let (lk, rk) = (kind(l), kind(r));
        if let Some((function, op)) = try_operator(name) {
            let datetimes = op == "-"
                && matches!(lk, Kind::Date | Kind::Timestamp)
                && matches!(rk, Kind::Date | Kind::Timestamp);
            let calendar = lk == Kind::Calendar || rk == Kind::Calendar;
            // `time + NULL`, `time - NULL` and `time - time` follow the operator.
            let times = matches!(op, "+" | "-") && kids.iter().any(is_time);
            // So do a date and a string: `string - date` always, `date - string` only under ANSI (refused without).
            let date_string = op == "-"
                && matches!(
                    (lk, rk),
                    (Kind::Date, Kind::String) | (Kind::String, Kind::Date)
                );
            if !ansi(lk) && !ansi(rk) && !datetimes && !calendar && !times && !date_string {
                return Ok(None);
            }
            let Some(inner) = self.operator(op, origin, kids, cx, true)? else {
                return Ok(None);
            };
            let t = inner.ty.data_type.clone().unwrap_or(DataType::Null);
            let mut expr = call(
                Builtin::TryEval,
                vec![Arc::clone(&inner.expr)],
                t.clone(),
                true,
                origin,
            );
            if !super::sqlfn::is_deterministic(&inner.expr) {
                expr = nondeterministic(&expr);
            }
            let shown = Arc::new(
                Expr::function(
                    function,
                    vec![Expr::clone(&l.shown()), Expr::clone(&r.shown())],
                )
                .with_origin(origin),
            );
            let mut b = bound(expr, t, shown, kids);
            b.ty.nullable = true;
            return Ok(Some(b));
        }
        match name {
            "+" => self.interval_add(origin, l, r, cx, exact),
            "-" => self.interval_subtract(origin, l, r, cx, exact),
            "*" => match (lk, rk) {
                (Kind::Calendar, _) => self
                    .calendar_scale(Builtin::MultiplyInterval, origin, l, r, exact)
                    .map(Some),
                (_, Kind::Calendar) => self
                    .calendar_scale(Builtin::MultiplyInterval, origin, r, l, exact)
                    .map(Some),
                (a, _) if ansi(a) => self
                    .interval_scale(Builtin::Multiply, origin, l, r)
                    .map(Some),
                (_, b) if ansi(b) => self
                    .interval_scale(Builtin::Multiply, origin, r, l)
                    .map(Some),
                _ => Ok(None),
            },
            "/" => match lk {
                Kind::Calendar => self
                    .calendar_scale(Builtin::DivideInterval, origin, l, r, exact)
                    .map(Some),
                a if ansi(a) => self.interval_scale(Builtin::Divide, origin, l, r).map(Some),
                _ => Ok(None),
            },
            _ => Ok(None),
        }
    }

    fn interval_add(
        &mut self,
        origin: Origin,
        l: &Bound,
        r: &Bound,
        cx: &Cx<'_>,
        exact: bool,
    ) -> Result<Option<Bound>, AnalysisError> {
        if let Some(b) = self.time_arithmetic(origin, l, r, cx, exact, false)? {
            return Ok(Some(b));
        }
        Ok(Some(match (kind(l), kind(r)) {
            (Kind::Calendar, Kind::Calendar) => {
                self.calendar_pair(Builtin::CalendarAdd, Builtin::Add, origin, l, r, exact)
            }
            (Kind::Date, Kind::Calendar) => date_add_calendar(origin, l, r, false, exact),
            (Kind::Calendar, Kind::Date) => date_add_calendar(origin, r, l, false, exact),
            // `Cast(TimestampAddInterval(NULL, i), NULL's type)`.
            (Kind::Null, Kind::Calendar) => {
                return Err(self.no_null_timestamp(Builtin::TimestampAddInterval, origin, l, r));
            }
            (Kind::Calendar, Kind::Null) => {
                return Err(self.no_null_timestamp(Builtin::TimestampAddInterval, origin, r, l));
            }
            (_, Kind::Calendar) => self.timestamp_add(origin, l, r, false, exact)?,
            (Kind::Calendar, b) if !day_time(b) => {
                self.timestamp_add(origin, r, l, false, exact)?
            }
            (Kind::Date, Kind::Days) => self.date_add_days(origin, l, r, false, cx)?,
            (Kind::Days, Kind::Date) => self.date_add_days(origin, r, l, false, cx)?,
            (Kind::Date, Kind::DayTime) => {
                self.date_add_time(origin, l, r, Builtin::TimestampAddInterval)
            }
            (Kind::DayTime, Kind::Date) => {
                self.date_add_time(origin, r, l, Builtin::TimestampAddInterval)
            }
            (Kind::Date, Kind::YearMonth) => add_months(Builtin::DateAddYmInterval, origin, l, r),
            (Kind::YearMonth, Kind::Date) => add_months(Builtin::DateAddYmInterval, origin, r, l),
            (Kind::Timestamp, Kind::YearMonth) => {
                add_months(Builtin::TimestampAddYmInterval, origin, l, r)
            }
            (Kind::YearMonth, Kind::Timestamp) => {
                add_months(Builtin::TimestampAddYmInterval, origin, r, l)
            }
            (a, b) if (day_time(a) && day_time(b)) || (a == Kind::YearMonth && b == a) => {
                same_family(Builtin::Add, origin, l, r)
            }
            (Kind::Null, b) if ansi(b) => self.null_operand(Builtin::Add, origin, l, r),
            (a, Kind::Null) if ansi(a) => self.null_operand(Builtin::Add, origin, l, r),
            // `DATE + NULL` reads the NULL as a day-time interval.
            (Kind::Date, Kind::Null) => self.date_add_null(origin, l, r),
            (Kind::Null, Kind::Date) => self.date_add_null(origin, r, l),
            // The operator form takes no string for the days, as the
            // `date_add` function does.
            (Kind::Date, Kind::String) => return Err(self.string_days("date_add", origin, l, r)),
            (Kind::Timestamp, Kind::Null) => self.timestamp_add_null(origin, l, r),
            (Kind::Null, Kind::Timestamp) => self.timestamp_add_null(origin, r, l),
            (_, b) if day_time(b) => self.timestamp_add(origin, l, r, false, exact)?,
            (a, _) if day_time(a) => self.timestamp_add(origin, r, l, false, exact)?,
            _ => return Ok(None),
        }))
    }

    fn interval_subtract(
        &mut self,
        origin: Origin,
        l: &Bound,
        r: &Bound,
        cx: &Cx<'_>,
        exact: bool,
    ) -> Result<Option<Bound>, AnalysisError> {
        if let Some(b) = self.time_arithmetic(origin, l, r, cx, exact, true)? {
            return Ok(Some(b));
        }
        let (lk, rk) = (kind(l), kind(r));
        Ok(Some(match (lk, rk) {
            (Kind::Calendar, Kind::Calendar | Kind::Null) => self.calendar_pair(
                Builtin::CalendarSubtract,
                Builtin::Subtract,
                origin,
                l,
                r,
                exact,
            ),
            (Kind::Calendar, Kind::String) => {
                let m = Mismatch::DiffTypes(l.ty.data_type.clone(), r.ty.data_type.clone());
                let name = shown(
                    Builtin::Subtract,
                    DataType::CalendarInterval,
                    [l, r],
                    origin,
                );
                return Err(self.mismatch(m, &name, &[l.clone(), r.clone()], "-", origin));
            }
            (Kind::Date, Kind::Calendar) => date_add_calendar(origin, l, r, true, exact),
            (Kind::Null, Kind::Calendar) => {
                return Err(self.no_null_timestamp(Builtin::DatetimeSub, origin, l, r));
            }
            (_, Kind::Calendar) => self.timestamp_add(origin, l, r, true, exact)?,
            (Kind::Date, Kind::Days) => self.date_add_days(origin, l, r, true, cx)?,
            (Kind::Date, Kind::DayTime) => {
                let ts = self.implicit_cast(l, Some(DataType::Timestamp));
                let negated = negative(r, exact, origin);
                let expr = call(
                    Builtin::TimestampAddInterval,
                    vec![Arc::clone(&ts.expr), negated],
                    DataType::Timestamp,
                    l.ty.nullable || r.ty.nullable,
                    origin,
                );
                bound(
                    expr,
                    DataType::Timestamp,
                    shown(Builtin::DatetimeSub, DataType::Timestamp, [l, r], origin),
                    &[l.clone(), r.clone()],
                )
            }
            (Kind::Date | Kind::Timestamp, Kind::YearMonth) => {
                let (id, t) = if lk == Kind::Date {
                    (Builtin::DateAddYmInterval, DataType::Date)
                } else {
                    (
                        Builtin::TimestampAddYmInterval,
                        l.ty.data_type.clone().unwrap_or(DataType::Timestamp),
                    )
                };
                let expr = call(
                    id,
                    vec![Arc::clone(&l.expr), negative(r, exact, origin)],
                    t.clone(),
                    l.ty.nullable || r.ty.nullable,
                    origin,
                );
                bound(
                    expr,
                    t.clone(),
                    shown(Builtin::DatetimeSub, t, [l, r], origin),
                    &[l.clone(), r.clone()],
                )
            }
            (a, b) if (day_time(a) && day_time(b)) || (a == Kind::YearMonth && b == a) => {
                same_family(Builtin::Subtract, origin, l, r)
            }
            (Kind::Null, b) if ansi(b) => self.null_operand(Builtin::Subtract, origin, l, r),
            (a, Kind::Null) if ansi(a) => self.null_operand(Builtin::Subtract, origin, l, r),
            (_, b) if day_time(b) => self.timestamp_add(origin, l, r, true, exact)?,
            (Kind::Timestamp, _) | (_, Kind::Timestamp) => {
                self.timestamp_difference(origin, l, r)?
            }
            // Only ANSI reads the string as a date.
            (Kind::Date, Kind::String) if !self.ctx.conf.ansi => {
                return Err(self.string_days("date_sub", origin, l, r));
            }
            (_, Kind::Date) | (Kind::Date, Kind::Null | Kind::String) => {
                self.date_difference(origin, l, r, cx)?
            }
            _ => return Ok(None),
        }))
    }

    /// A string where `date_add` or `date_sub` takes its days.
    fn string_days(&self, function: &str, origin: Origin, l: &Bound, r: &Bound) -> AnalysisError {
        let name = Arc::new(
            Expr::function(
                function,
                vec![Expr::clone(&l.shown()), Expr::clone(&r.shown())],
            )
            .with_origin(origin),
        );
        let ty = if self.ctx.conf.ansi {
            // Spark has cast the string to the date's type by then.
            DataType::Date
        } else {
            // And here to a number, as `PromoteStrings` does.
            DataType::Double
        };
        let m = Mismatch::Unexpected {
            arg: 1,
            param: 1,
            ty: Some(ty),
            required: "(\"INT\" or \"SMALLINT\" or \"TINYINT\")".to_owned(),
        };
        self.mismatch(m, &name, &[l.clone(), r.clone()], function, origin)
    }

    /// `date_add(d, extractansiintervaldays(i))`, or with the days negated.
    fn date_add_days(
        &mut self,
        origin: Origin,
        date: &Bound,
        days: &Bound,
        negate: bool,
        cx: &Cx<'_>,
    ) -> Result<Bound, AnalysisError> {
        let nullable = days.ty.nullable;
        let mut extract = call(
            Builtin::ExtractAnsiIntervalDays,
            vec![Arc::clone(&days.expr)],
            DataType::Integer,
            nullable,
            origin,
        );
        let mut shown_days = Arc::new(
            Expr::function("extractansiintervaldays", vec![Expr::clone(&days.shown())])
                .with_origin(origin),
        );
        if negate {
            extract = call(
                Builtin::Negative,
                vec![extract],
                DataType::Integer,
                nullable,
                origin,
            );
            shown_days = call(
                Builtin::Negative,
                vec![shown_days],
                DataType::Integer,
                nullable,
                origin,
            );
        }
        let rewritten = Expr::function(
            "date_add",
            vec![Expr::clone(&date.expr), Expr::clone(&extract)],
        )
        .with_origin(origin);
        let mut b = self.expr(&Arc::new(rewritten), cx)?;
        b.carry_markers(&[date.clone(), days.clone()]);
        b.shown = Some(Arc::new(
            Expr::function(
                "date_add",
                vec![Expr::clone(&date.shown()), Expr::clone(&shown_days)],
            )
            .with_origin(origin),
        ));
        Ok(b)
    }

    /// `date + time`, as a timestamp.
    fn date_add_time(&mut self, origin: Origin, date: &Bound, i: &Bound, id: Builtin) -> Bound {
        let ts = self.implicit_cast(date, Some(DataType::Timestamp));
        let expr = call(
            id,
            vec![Arc::clone(&ts.expr), Arc::clone(&i.expr)],
            DataType::Timestamp,
            date.ty.nullable || i.ty.nullable,
            origin,
        );
        bound(
            expr,
            DataType::Timestamp,
            shown(id, DataType::Timestamp, [date, i], origin),
            &[date.clone(), i.clone()],
        )
    }

    /// `DATE + NULL`: a day-time interval of no value, so a `TIMESTAMP`.
    fn date_add_null(&mut self, origin: Origin, date: &Bound, null: &Bound) -> Bound {
        let i = self.implicit_cast(null, Some(DataType::DEFAULT_DAY_TIME_INTERVAL));
        let ts = self.implicit_cast(date, Some(DataType::Timestamp));
        let expr = call(
            Builtin::TimestampAddInterval,
            vec![Arc::clone(&ts.expr), Arc::clone(&i.expr)],
            DataType::Timestamp,
            true,
            origin,
        );
        bound(
            expr,
            DataType::Timestamp,
            shown(
                Builtin::TimestampAddInterval,
                DataType::Timestamp,
                [date, null],
                origin,
            ),
            &[date.clone(), null.clone()],
        )
    }

    /// `TIMESTAMP + NULL`: a day-time interval of no value.
    fn timestamp_add_null(&mut self, origin: Origin, ts: &Bound, null: &Bound) -> Bound {
        let i = self.implicit_cast(null, Some(DataType::DEFAULT_DAY_TIME_INTERVAL));
        let t = ts.ty.data_type.clone().unwrap_or(DataType::Timestamp);
        let expr = call(
            Builtin::TimestampAddInterval,
            vec![Arc::clone(&ts.expr), Arc::clone(&i.expr)],
            t.clone(),
            true,
            origin,
        );
        bound(
            expr,
            t.clone(),
            shown(Builtin::TimestampAddInterval, t, [ts, null], origin),
            &[ts.clone(), null.clone()],
        )
    }

    /// `Cast(TimestampAddInterval(l, r), l's type)`: the fall-through for a
    /// day-time interval. Only a timestamp, or a string read as one, takes it.
    fn timestamp_add(
        &mut self,
        origin: Origin,
        l: &Bound,
        i: &Bound,
        negate: bool,
        exact: bool,
    ) -> Result<Bound, AnalysisError> {
        let id = if negate {
            Builtin::DatetimeSub
        } else {
            Builtin::TimestampAddInterval
        };
        let name = shown(id, DataType::Timestamp, [l, i], origin);
        let kids = [l.clone(), i.clone()];
        match kind(l) {
            Kind::Timestamp | Kind::String => {}
            _ => {
                // The operands of the rewrite: a subtraction negates the
                // interval first.
                let error_name = if negate {
                    call(
                        Builtin::TimestampAddInterval,
                        vec![l.shown(), negative_shown(i, origin)],
                        DataType::Timestamp,
                        true,
                        origin,
                    )
                } else {
                    Arc::clone(&name)
                };
                let m = Mismatch::Unexpected {
                    arg: 0,
                    param: 0,
                    ty: l.ty.data_type.clone(),
                    required: ANY_TIMESTAMP.to_owned(),
                };
                return Err(self.mismatch(m, &error_name, &kids, "+", origin));
            }
        }
        let ts_type = match kind(l) {
            Kind::String => DataType::Timestamp,
            _ => l.ty.data_type.clone().unwrap_or(DataType::Timestamp),
        };
        // A string that doesn't read as a timestamp is NULL.
        let start = self.implicit_cast(l, Some(ts_type.clone()));
        let nullable = start.ty.nullable || i.ty.nullable;
        let interval = if negate {
            negative(i, exact, origin)
        } else {
            Arc::clone(&i.expr)
        };
        let add = call(
            Builtin::TimestampAddInterval,
            vec![Arc::clone(&start.expr), interval],
            ts_type.clone(),
            nullable,
            origin,
        );
        if kind(l) == Kind::String {
            let mut bounded = bound(add, ts_type, Arc::clone(&name), &kids);
            bounded.ty.nullable = nullable;
            let mut back = self.implicit_cast(&bounded, Some(DataType::String));
            back.shown = Some(name);
            return Ok(back);
        }
        let mut out = bound(add, ts_type, name, &kids);
        out.ty.nullable = nullable;
        Ok(out)
    }

    /// `l - r` of timestamps (`SubtractTimestamps`); a date or a string reads
    /// as a timestamp, a timestamp without time zone only beside its own kind.
    fn timestamp_difference(
        &mut self,
        origin: Origin,
        l: &Bound,
        r: &Bound,
    ) -> Result<Bound, AnalysisError> {
        if self.ctx.conf.legacy_interval {
            return Err(legacy_difference(origin));
        }
        let kids = [l.clone(), r.clone()];
        let name = shown(
            Builtin::Subtract,
            DataType::DEFAULT_DAY_TIME_INTERVAL,
            [l, r],
            origin,
        );
        for (arg, side) in kids.iter().enumerate() {
            // Only ANSI reads a string as a timestamp.
            let refused = kind(side) == Kind::String && !self.ctx.conf.ansi;
            if refused
                || matches!(
                    kind(side),
                    Kind::Other | Kind::YearMonth | Kind::Days | Kind::DayTime | Kind::Calendar
                )
            {
                let m = Mismatch::Unexpected {
                    arg,
                    param: arg,
                    ty: side.ty.data_type.clone(),
                    required: ANY_TIMESTAMP.to_owned(),
                };
                return Err(self.mismatch(m, &name, &kids, "-", origin));
            }
        }
        // Spark reads the other side as the zoneless type, which matters for a
        // wall time that doesn't exist in the session zone.
        let any_ntz = kids.iter().any(|k| {
            matches!(
                k.ty.data_type,
                Some(DataType::TimestampNtz | DataType::TimestampNtzNanos { .. })
            )
        });
        let t = if any_ntz {
            DataType::TimestampNtz
        } else {
            DataType::Timestamp
        };
        let (a, b) = (
            self.implicit_cast(l, Some(t.clone())),
            self.implicit_cast(r, Some(t)),
        );
        let out = DataType::DEFAULT_DAY_TIME_INTERVAL;
        let expr = call(
            Builtin::SubtractTimestamps,
            vec![Arc::clone(&a.expr), Arc::clone(&b.expr)],
            out.clone(),
            l.ty.nullable || r.ty.nullable,
            origin,
        );
        Ok(bound(expr, out, name, &kids))
    }

    /// `l - r` of dates (`SubtractDates`), an `INTERVAL DAY`; a string reads
    /// as a date.
    fn date_difference(
        &mut self,
        origin: Origin,
        l: &Bound,
        r: &Bound,
        cx: &Cx<'_>,
    ) -> Result<Bound, AnalysisError> {
        let legacy = self.ctx.conf.legacy_interval;
        let out = if legacy {
            DataType::CalendarInterval
        } else {
            DataType::DayTimeInterval {
                start: DayTimeField::Day,
                end: DayTimeField::Day,
            }
        };
        let kids = [l.clone(), r.clone()];
        let name = shown(Builtin::Subtract, out.clone(), [l, r], origin);
        for (arg, side) in kids.iter().enumerate() {
            if !matches!(kind(side), Kind::Date | Kind::String | Kind::Null) {
                let m = Mismatch::Unexpected {
                    arg,
                    param: arg,
                    ty: side.ty.data_type.clone(),
                    required: "\"DATE\"".to_owned(),
                };
                return Err(self.mismatch(m, &name, &kids, "-", origin));
            }
        }
        let (a, b) = (
            self.implicit_cast(l, Some(DataType::Date)),
            self.implicit_cast(r, Some(DataType::Date)),
        );
        // With ANSI off, a string that doesn't read as a date is NULL.
        let nullable = a.ty.nullable || b.ty.nullable;
        if legacy {
            // The rewrite reads each operand several times (year, month, day,
            // `datediff`, `last_day`); Spark evaluates each once, so a
            // non-deterministic operand could mix parts of different dates.
            if !super::sqlfn::is_deterministic(&a.expr) || !super::sqlfn::is_deterministic(&b.expr)
            {
                return Err(legacy_difference(origin));
            }
            let between = self.bind(&legacy_date_difference(&a.expr, &b.expr, origin), cx)?;
            let mut difference = bound(between.expr, out, name, &kids);
            difference.ty.nullable = nullable;
            return Ok(difference);
        }
        let expr = call(
            Builtin::SubtractDates,
            vec![Arc::clone(&a.expr), Arc::clone(&b.expr)],
            out.clone(),
            nullable,
            origin,
        );
        let mut difference = bound(expr, out, name, &kids);
        difference.ty.nullable = nullable;
        Ok(difference)
    }

    /// `TIME` arithmetic (Spark 4.2 `BinaryArithmeticWithDatetimeResolver`): `time + interval` and
    /// `interval + time` are `TimeAddInterval(time, interval)` (shown time first), `time - interval` adds the
    /// negated interval (shown as written), `time - time` is `SubtractTimes` (an `INTERVAL HOUR TO SECOND`); a NULL
    /// beside a time is a day-time interval in `+` and a time in `-`, a string beside a time in `-` reads as
    /// `TIME(6)`. `None` when no operand is a time, or for a pairing these rules leave to the others (`time + 1`,
    /// `time - INTERVAL '1' MONTH`, which stay type mismatches).
    fn time_arithmetic(
        &mut self,
        origin: Origin,
        l: &Bound,
        r: &Bound,
        cx: &Cx<'_>,
        exact: bool,
        subtract: bool,
    ) -> Result<Option<Bound>, AnalysisError> {
        if !is_time(l) && !is_time(r) {
            return Ok(None);
        }
        let day_time = |b: &Bound| matches!(kind(b), Kind::DayTime | Kind::Days);
        let null = |b: &Bound| kind(b) == Kind::Null;
        let kids = [l.clone(), r.clone()];
        if !subtract || (is_time(l) && day_time(r)) {
            let (time, interval) = if is_time(l) && (day_time(r) || null(r)) {
                (l, r)
            } else if (day_time(l) || null(l)) && is_time(r) && !subtract {
                (r, l)
            } else {
                return Ok(None);
            };
            let typed = if null(interval) {
                self.implicit_cast(interval, Some(DataType::DEFAULT_DAY_TIME_INTERVAL))
            } else {
                interval.clone()
            };
            let end = match typed.ty.data_type {
                Some(DataType::DayTimeInterval { end, .. }) => end,
                _ => DayTimeField::Second,
            };
            let end_index = match end {
                DayTimeField::Day => 0,
                DayTimeField::Hour => 1,
                DayTimeField::Minute => 2,
                DayTimeField::Second => 3,
            };
            let added = if subtract {
                negative(&typed, exact, origin)
            } else {
                Arc::clone(&typed.expr)
            };
            let call = registry_call(
                "__time_add_interval",
                vec![
                    Arc::clone(&time.expr),
                    added,
                    Arc::new(Expr::literal(Literal::Integer(end_index))),
                ],
                origin,
            );
            let b = self.bind(&call, cx)?;
            let t = b.ty.data_type.clone().unwrap_or(DataType::Null);
            let name = if subtract {
                registry_call("__time_minus", vec![l.shown(), r.shown()], origin)
            } else {
                registry_call("__time_plus", vec![time.shown(), interval.shown()], origin)
            };
            let mut out = bound(b.expr, t, name, &kids);
            out.ty.nullable = b.ty.nullable;
            return Ok(Some(out));
        }
        let operand = |b: &Bound| is_time(b) || matches!(kind(b), Kind::Null | Kind::String);
        if !(operand(l) && operand(r)) {
            return Ok(None);
        }
        let as_time = |me: &Self, b: &Bound| {
            if is_time(b) {
                b.clone()
            } else {
                me.implicit_cast(b, Some(DataType::Time { precision: 6 }))
            }
        };
        let (a, b) = (as_time(self, l), as_time(self, r));
        let call = registry_call(
            "__subtract_times",
            vec![Arc::clone(&a.expr), Arc::clone(&b.expr)],
            origin,
        );
        let diff = self.bind(&call, cx)?;
        let t = DataType::DayTimeInterval {
            start: DayTimeField::Hour,
            end: DayTimeField::Second,
        };
        let name = registry_call("__time_minus", vec![l.shown(), r.shown()], origin);
        let mut out = bound(diff.expr, t, name, &kids);
        out.ty.nullable = diff.ty.nullable;
        Ok(Some(out))
    }

    /// `l op r` of calendar intervals, shown as `shown_id`; a NULL takes the type.
    fn calendar_pair(
        &mut self,
        id: Builtin,
        shown_id: Builtin,
        origin: Origin,
        l: &Bound,
        r: &Bound,
        exact: bool,
    ) -> Bound {
        let t = DataType::CalendarInterval;
        let (a, b) = (
            self.implicit_cast(l, Some(t.clone())),
            self.implicit_cast(r, Some(t.clone())),
        );
        let expr = call(
            id,
            vec![Arc::clone(&a.expr), Arc::clone(&b.expr), flag(exact)],
            t.clone(),
            l.ty.nullable || r.ty.nullable,
            origin,
        );
        bound(
            expr,
            t.clone(),
            shown(shown_id, t, [l, r], origin),
            &[l.clone(), r.clone()],
        )
    }

    /// `calendar * number` or `calendar / number`: anything that reads as a
    /// double is a number here.
    fn calendar_scale(
        &mut self,
        id: Builtin,
        origin: Origin,
        interval: &Bound,
        by: &Bound,
        exact: bool,
    ) -> Result<Bound, AnalysisError> {
        let name = shown(id, DataType::CalendarInterval, [interval, by], origin);
        let kids = [interval.clone(), by.clone()];
        if !numeric(by) && !matches!(kind(by), Kind::String | Kind::Null) {
            let m = Mismatch::Unexpected {
                arg: 1,
                param: 1,
                ty: by.ty.data_type.clone(),
                required: "\"DOUBLE\"".to_owned(),
            };
            return Err(self.mismatch(m, &name, &kids, id.name(), origin));
        }
        let number = self.implicit_cast(by, Some(DataType::Double));
        let t = DataType::CalendarInterval;
        let expr = call(
            id,
            vec![
                Arc::clone(&interval.expr),
                Arc::clone(&number.expr),
                flag(exact),
            ],
            t.clone(),
            true,
            origin,
        );
        let mut scaled = bound(expr, t, name, &kids);
        scaled.ty.nullable = true;
        Ok(scaled)
    }

    /// `NULL + calendar`: Spark's rewrite casts a timestamp back to NULL's type.
    fn no_null_timestamp(
        &self,
        id: Builtin,
        origin: Origin,
        null: &Bound,
        i: &Bound,
    ) -> AnalysisError {
        let name = shown(id, DataType::Timestamp, [null, i], origin);
        let error = DatatypeMismatchCastWithoutSuggestion {
            sql_expr: format!("\"{}\"", pretty(&name, self.ctx.conf.session_zone)),
            src_type: "\"TIMESTAMP\"".to_owned(),
            target_type: "\"VOID\"".to_owned(),
        };
        AnalysisError::new(krishiv_common::error::KrishivError::from(error), origin)
    }

    /// `NULL op interval`: the NULL takes the interval's type.
    fn null_operand(&mut self, id: Builtin, origin: Origin, l: &Bound, r: &Bound) -> Bound {
        let t = if kind(l) == Kind::Null {
            r.ty.data_type.clone()
        } else {
            l.ty.data_type.clone()
        };
        let (a, b) = (
            self.implicit_cast(l, t.clone()),
            self.implicit_cast(r, t.clone()),
        );
        let t = t.unwrap_or(DataType::Null);
        let expr = call(
            id,
            vec![Arc::clone(&a.expr), Arc::clone(&b.expr)],
            t.clone(),
            true,
            origin,
        );
        bound(
            expr,
            t.clone(),
            shown(id, t, [l, r], origin),
            &[l.clone(), r.clone()],
        )
    }

    /// `interval * number` or `interval / number`, of the default fields.
    fn interval_scale(
        &mut self,
        id: Builtin,
        origin: Origin,
        interval: &Bound,
        by: &Bound,
    ) -> Result<Bound, AnalysisError> {
        let out = if kind(interval) == Kind::YearMonth {
            DataType::DEFAULT_YEAR_MONTH_INTERVAL
        } else {
            DataType::DEFAULT_DAY_TIME_INTERVAL
        };
        let name = shown(id, out.clone(), [interval, by], origin);
        let kids = [interval.clone(), by.clone()];
        let number = if numeric(by) {
            by.clone()
        } else if matches!(kind(by), Kind::String | Kind::Null) {
            self.implicit_cast(by, Some(DataType::Double))
        } else {
            let m = Mismatch::Unexpected {
                arg: 1,
                param: 1,
                ty: by.ty.data_type.clone(),
                required: "\"NUMERIC\"".to_owned(),
            };
            return Err(self.mismatch(m, &name, &kids, id.name(), origin));
        };
        // A string that doesn't read as a number is NULL.
        let nullable = interval.ty.nullable || number.ty.nullable;
        let expr = call(
            id,
            vec![Arc::clone(&interval.expr), Arc::clone(&number.expr)],
            out.clone(),
            nullable,
            origin,
        );
        let mut scaled = bound(expr, out, name, &kids);
        scaled.ty.nullable = nullable;
        Ok(scaled)
    }
}

/// Whether the value is a `TIME`.
fn is_time(b: &Bound) -> bool {
    matches!(b.ty.data_type, Some(DataType::Time { .. }))
}

/// A `try_*` function, in any case: its name and the operator it evaluates.
fn try_operator(name: &str) -> Option<(&'static str, &'static str)> {
    [
        ("try_add", "+"),
        ("try_subtract", "-"),
        ("try_multiply", "*"),
        ("try_divide", "/"),
    ]
    .into_iter()
    .find(|(function, _)| name.eq_ignore_ascii_case(function))
}

/// With `spark.sql.legacy.interval.enabled`, a date or timestamp difference is
/// a calendar interval, which Krishiv doesn't compute yet.
fn legacy_difference(origin: Origin) -> AnalysisError {
    unsupported(
        "a date or timestamp difference with spark.sql.legacy.interval.enabled",
        origin,
    )
}

/// An unresolved call of the registry function `name` over already-resolved `args`, to bind in place.
fn registry_call(name: &str, args: Vec<Arc<Expr>>, origin: Origin) -> Arc<Expr> {
    Arc::new(
        Expr::new(ExprNode::Function(crate::FunctionCall {
            sql_operator: None,
            name: name.to_owned(),
            qualifier: Vec::new(),
            args,
            arg_names: Vec::new(),
            distinct: false,
            filter: None,
            within_group: Vec::new(),
        }))
        .with_origin(origin),
    )
}

/// `end - start` of dates under `spark.sql.legacy.interval.enabled`: Spark's `subtractDates`, a calendar
/// interval of `java.time.Period.between(start, end)`'s whole months and remaining days (no microseconds):
///
/// ```text
/// months = month index of end - month index of start;  days = day(end) - day(start)
/// months > 0 and days < 0:  months - 1, days = datediff(end, add_months(start, months - 1))
/// months < 0 and days > 0:  months + 1, days = days - day(last_day(end))
/// ```
///
/// built from the registry's functions (`add_months` clamps to the month's end as `plusMonths` does).
fn legacy_date_difference(end: &Arc<Expr>, start: &Arc<Expr>, origin: Origin) -> Arc<Expr> {
    let f = |name: &str, args: Vec<Arc<Expr>>| {
        Arc::new(
            Expr::new(ExprNode::Function(crate::FunctionCall {
                sql_operator: None,
                name: name.to_owned(),
                qualifier: Vec::new(),
                args,
                arg_names: Vec::new(),
                distinct: false,
                filter: None,
                within_group: Vec::new(),
            }))
            .with_origin(origin),
        )
    };
    let int = |n: i32| Arc::new(Expr::literal(Literal::Integer(n)));
    let op = |b: Builtin, x: Arc<Expr>, y: Arc<Expr>| f(b.name(), vec![x, y]);
    let month_index = |d: &Arc<Expr>| {
        op(
            Builtin::Add,
            op(Builtin::Multiply, f("year", vec![Arc::clone(d)]), int(12)),
            f("month", vec![Arc::clone(d)]),
        )
    };
    let months = op(Builtin::Subtract, month_index(end), month_index(start));
    let days = op(
        Builtin::Subtract,
        f("day", vec![Arc::clone(end)]),
        f("day", vec![Arc::clone(start)]),
    );
    let gt0 = |x: &Arc<Expr>| op(Builtin::Gt, Arc::clone(x), int(0));
    let lt0 = |x: &Arc<Expr>| op(Builtin::Lt, Arc::clone(x), int(0));
    let forward = op(Builtin::And, gt0(&months), lt0(&days));
    let backward = op(Builtin::And, lt0(&months), gt0(&days));
    let months_less = op(Builtin::Subtract, Arc::clone(&months), int(1));
    let whole_months = f(
        "if",
        vec![
            Arc::clone(&forward),
            Arc::clone(&months_less),
            f(
                "if",
                vec![
                    Arc::clone(&backward),
                    op(Builtin::Add, Arc::clone(&months), int(1)),
                    months,
                ],
            ),
        ],
    );
    let rest_days = f(
        "if",
        vec![
            forward,
            f(
                "datediff",
                vec![
                    Arc::clone(end),
                    f("add_months", vec![Arc::clone(start), months_less]),
                ],
            ),
            f(
                "if",
                vec![
                    backward,
                    op(
                        Builtin::Subtract,
                        Arc::clone(&days),
                        f("day", vec![f("last_day", vec![Arc::clone(end)])]),
                    ),
                    days,
                ],
            ),
        ],
    );
    f(
        "make_interval",
        vec![
            int(0),
            whole_months,
            int(0),
            rest_days,
            int(0),
            int(0),
            int(0),
        ],
    )
}

/// A calendar operator's `ansiEnabled`.
fn flag(exact: bool) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Literal(Literal::Boolean(exact))))
}

/// `date + i`, or `date - i`.
fn date_add_calendar(origin: Origin, date: &Bound, i: &Bound, negate: bool, exact: bool) -> Bound {
    let (interval, shown_id) = if negate {
        (negative(i, exact, origin), Builtin::DatetimeSub)
    } else {
        (Arc::clone(&i.expr), Builtin::DateAddInterval)
    };
    let expr = call(
        Builtin::DateAddInterval,
        vec![Arc::clone(&date.expr), interval, flag(exact)],
        DataType::Date,
        date.ty.nullable || i.ty.nullable,
        origin,
    );
    bound(
        expr,
        DataType::Date,
        shown(shown_id, DataType::Date, [date, i], origin),
        &[date.clone(), i.clone()],
    )
}

fn negative(i: &Bound, exact: bool, origin: Origin) -> Arc<Expr> {
    if kind(i) == Kind::Calendar {
        return call(
            Builtin::CalendarNegate,
            vec![Arc::clone(&i.expr), flag(exact)],
            DataType::CalendarInterval,
            i.ty.nullable,
            origin,
        );
    }
    call(
        Builtin::Negative,
        vec![Arc::clone(&i.expr)],
        i.ty.data_type.clone().unwrap_or(DataType::Null),
        i.ty.nullable,
        origin,
    )
}

fn negative_shown(i: &Bound, origin: Origin) -> Arc<Expr> {
    call(
        Builtin::Negative,
        vec![i.shown()],
        i.ty.data_type.clone().unwrap_or(DataType::Null),
        i.ty.nullable,
        origin,
    )
}

/// `start + months`; the result has `start`'s type.
fn add_months(id: Builtin, origin: Origin, start: &Bound, i: &Bound) -> Bound {
    let t = start.ty.data_type.clone().unwrap_or(DataType::Date);
    let expr = call(
        id,
        vec![Arc::clone(&start.expr), Arc::clone(&i.expr)],
        t.clone(),
        start.ty.nullable || i.ty.nullable,
        origin,
    );
    bound(
        expr,
        t.clone(),
        shown(id, t, [start, i], origin),
        &[start.clone(), i.clone()],
    )
}

/// `l op r` of one family; the fields widen, the values need no change.
fn same_family(id: Builtin, origin: Origin, l: &Bound, r: &Bound) -> Bound {
    let t = match (&l.ty.data_type, &r.ty.data_type) {
        (Some(a), Some(b)) => coerce::widen_intervals(a, b),
        _ => None,
    }
    .or_else(|| l.ty.data_type.clone())
    .unwrap_or(DataType::Null);
    let expr = call(
        id,
        vec![Arc::clone(&l.expr), Arc::clone(&r.expr)],
        t.clone(),
        l.ty.nullable || r.ty.nullable,
        origin,
    );
    bound(
        expr,
        t.clone(),
        shown(id, t, [l, r], origin),
        &[l.clone(), r.clone()],
    )
}
