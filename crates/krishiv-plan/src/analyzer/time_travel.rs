// SPDX-License-Identifier: Apache-2.0
//! A read's time-travel clause at analysis (design `0.4-iceberg-branches-tags` §2.1, D1 part B):
//! `TIMESTAMP AS OF expr` folded to [`crate::TableVersionSpec::TimestampMicros`] as Spark's
//! `TimeTravelSpec.create` evaluates it (a cast to `TIMESTAMP` with ANSI off in the session time
//! zone), and [`timestamp_micros`], the same cast of a `timestampAsOf` read option's text.
//!
//! The expression itself is evaluated under the session's ANSI mode (only the outer cast is ANSI
//! off), and only when its type is one Spark's ANSI cast takes to a timestamp
//! (`Cast.canAnsiCast(_, TimestampType)`, v4.3.0): boolean and binary are not.
//!
//! [`evaluate`] runs before the tables load, since the catalog needs the version. A Lance table of the
//! session catalog reads the clause itself. A clause that does not fold here is refused once its table
//! is known (`UNSUPPORTED_FEATURE.TIME_TRAVEL`), and
//! stays [`TimeTravel::Timestamp`]. That is either a clause Spark refuses
//! (`INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.*`: not constant, NULL, not a timestamp, a type the ANSI
//! cast refuses, an expression that does not resolve or that fails, an ANSI overflow say; an order
//! against the relation's own errors that waits on the D1 §6 Spark run), or a valid one this
//! folder cannot evaluate yet: the clock functions (`current_timestamp()`, which Spark's
//! `ComputeCurrentTime` makes constant first; the folder has no query start) and an expression that
//! reads a named (not fixed-offset) session zone. A consumer must not read an unevaluated clause as
//! invalid.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, ArrayRef, StringArray};
use krishiv_kernels::cast::{CastMode, CastOptions, FixedOffset, TimeZoneRules, cast};
use krishiv_types::DataType;
use krishiv_types::arrow::client_arrow_type;

use super::bind::Bindings;
use super::resolve::{Env, Resolver};
use super::{AnalysisContext, SessionZone};
use crate::{Expr, ExprNode, TableVersionSpec, TimeTravel};

/// `text` cast to a timestamp as Spark casts a `timestampAsOf` option (ANSI off, in `zone`, UTC
/// when there is none): microseconds since the epoch, `None` when the text is no timestamp.
#[must_use]
pub fn timestamp_micros(text: &str, zone: Option<SessionZone>) -> Option<i64> {
    let array: ArrayRef = Arc::new(StringArray::from(vec![text]));
    cast_to_micros(&array, zone)
}

/// The one value of `array` cast to a timestamp (ANSI off, in `zone`): `None` when it is NULL,
/// not one row, or the cast refuses it.
fn cast_to_micros(array: &ArrayRef, zone: Option<SessionZone>) -> Option<i64> {
    if array.len() != 1 {
        return None;
    }
    let utc = FixedOffset(0);
    let time_zone: &dyn TimeZoneRules = match &zone {
        Some(z) => z,
        None => &utc,
    };
    let options = CastOptions {
        mode: CastMode::Legacy,
        time_zone,
    };
    let to = client_arrow_type(&DataType::Timestamp.to_arrow());
    let out = cast(array.as_ref(), &to, &options).ok()?;
    let micros = out.as_primitive_opt::<TimestampMicrosecondType>()?;
    (micros.len() == 1 && micros.is_valid(0)).then(|| micros.value(0))
}

/// Whether Spark's ANSI cast takes `from` to `TIMESTAMP` (`Cast.canAnsiCast(from, TimestampType)`,
/// v4.3.0): its type check before `TIMESTAMP AS OF` is evaluated, `INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT`
/// otherwise.
fn ansi_casts_to_timestamp(from: &DataType) -> bool {
    matches!(
        from,
        DataType::Null
            | DataType::String
            | DataType::CollatedString(_)
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::TimestampNanos { .. }
            | DataType::TimestampNtzNanos { .. }
            | DataType::Time { .. }
    )
}

/// `e` without the casts to `TIMESTAMP` around it: the folder leaves a cast to a timestamp
/// unfolded (it reads the session zone), and the clause casts to one in the session zone anyway.
fn without_timestamp_casts(mut e: &Arc<Expr>) -> &Arc<Expr> {
    while let ExprNode::Cast {
        expr,
        to: DataType::Timestamp,
        ..
    } = &e.node
    {
        e = expr;
    }
    e
}

/// `travel` as [`Resolver::time_travel`] evaluates it, for a read that is bound before the plan is
/// resolved: a read by path infers its columns from the version it reads.
pub(super) fn evaluated(ctx: &AnalysisContext, b: &Bindings, travel: &TimeTravel) -> TimeTravel {
    if !matches!(travel, TimeTravel::Timestamp(_)) {
        return travel.clone();
    }
    let mut flipped = ctx.clone();
    flipped.conf.ansi = !ctx.conf.ansi;
    let mut resolver = Resolver::new(ctx, &flipped, b);
    let env = resolver.env(Vec::new(), 0, Vec::new());
    resolver.time_travel(travel, &env)
}

/// Evaluates the `TIMESTAMP AS OF` clauses of the reads about to be bound and keeps the results in
/// `b.tables`. Synchronous: a resolver never lives across an await.
pub(super) fn evaluate<'a>(
    ctx: &AnalysisContext,
    b: &mut Bindings,
    clauses: impl Iterator<Item = &'a TimeTravel>,
) {
    let mut other: Option<AnalysisContext> = None;
    for travel in clauses {
        let TimeTravel::Timestamp(e) = travel else {
            continue;
        };
        if b.tables.evaluated(e).is_some() {
            continue;
        }
        let other = other.get_or_insert_with(|| {
            let mut other = ctx.clone();
            other.conf.ansi = !ctx.conf.ansi;
            other
        });
        let mut r = Resolver::new(ctx, other, b);
        let env = r.env(Vec::new(), 0, Vec::new());
        r.root_env = Some(Arc::clone(&env));
        let micros = match r.time_travel(travel, &env) {
            TimeTravel::Spec(TableVersionSpec::TimestampMicros(micros)) => Some(micros),
            _ => None,
        };
        drop(r);
        b.tables.keep_evaluated(Arc::clone(e), micros);
    }
}

impl Resolver<'_> {
    /// `travel` with a constant `TIMESTAMP AS OF` expression evaluated
    /// ([`TimeTravel::evaluated`]); any other clause unchanged.
    pub(super) fn time_travel(&mut self, travel: &TimeTravel, env: &Arc<Env>) -> TimeTravel {
        let TimeTravel::Timestamp(e) = travel else {
            return travel.clone();
        };
        let cx = Self::cx(&[], &[], env, "TimeTravel");
        let micros = self
            .expr(e, &cx)
            .ok()
            .filter(|bound| {
                bound
                    .ty
                    .data_type
                    .as_ref()
                    .is_none_or(ansi_casts_to_timestamp)
            })
            // The user's expression under the session's ANSI mode; a failure leaves it unevaluated.
            .and_then(|bound| {
                self.fold_array(without_timestamp_casts(&bound.expr), self.ctx.conf.ansi)
            })
            .and_then(Result::ok)
            .and_then(|array| cast_to_micros(&array, self.ctx.conf.session_zone));
        travel.evaluated(micros)
    }
}
