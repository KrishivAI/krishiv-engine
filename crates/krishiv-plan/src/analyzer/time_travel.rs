// SPDX-License-Identifier: Apache-2.0
//! A read's time-travel clause at analysis (design `0.4-iceberg-branches-tags` §2.1, D1 part B):
//! `TIMESTAMP AS OF expr` folded to [`crate::TableVersionSpec::TimestampMicros`] as Spark's
//! `TimeTravelSpec.create` evaluates it (a cast to `TIMESTAMP` with ANSI off in the session time
//! zone), and [`timestamp_micros`], the same cast of a `timestampAsOf` read option's text.
//!
//! No table reads an older version yet: the session refuses a read with a clause
//! (`UNSUPPORTED_FEATURE.TIME_TRAVEL`) whatever it evaluates to. A clause that does not fold here
//! (not constant, NULL, not a timestamp, or an expression that does not resolve) stays
//! [`TimeTravel::Timestamp`]; Spark raises `INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.*` for those, an
//! order against the relation's own errors that waits on the D1 §6 Spark run.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, ArrayRef, StringArray};
use krishiv_kernels::cast::{CastMode, CastOptions, FixedOffset, TimeZoneRules, cast};
use krishiv_types::DataType;
use krishiv_types::arrow::client_arrow_type;

use super::SessionZone;
use super::resolve::{Env, Resolver};
use crate::{Expr, ExprNode, TimeTravel};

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
            .and_then(|bound| self.fold_array(without_timestamp_casts(&bound.expr), false))
            .and_then(Result::ok)
            .and_then(|array| cast_to_micros(&array, self.ctx.conf.session_zone));
        travel.evaluated(micros)
    }
}
