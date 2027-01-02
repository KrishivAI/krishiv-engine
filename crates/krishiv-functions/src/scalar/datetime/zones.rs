// SPDX-License-Identifier: Apache-2.0
//! `from_utc_timestamp`, `to_utc_timestamp` and `convert_timezone`.
//!
//! Each is NULL for a row with a NULL argument before it looks at a zone, so a
//! literal no zone answers to is refused by the first row that would read it,
//! not when the call is bound (`from_utc_timestamp(NULL, '0')` is NULL; Spark
//! 4.0.5, 4.2.1 and 4.3.0 runs). Spark's generated code refuses such a literal
//! over a stored relation even when every row is NULL; here those rows are NULL.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use krishiv_common::error::KrishivError;
use krishiv_kernels::datetime::{Zones, convert_timezone, from_utc_timestamp, to_utc_timestamp};

use super::super::args::{Inputs, to_utf8};
use super::super::{BindArg, BindOptions, Binding};
use super::{
    ZoneArg, column_zones, instants, ntz_type, null_instants, null_wall_clocks, resolve_zone,
    timestamp, wall_clocks, zone_arg,
};

/// A zone argument of a conversion.
enum ConversionZone {
    Known(ZoneArg),
    /// A literal no zone answers to.
    Invalid(String),
}

impl ConversionZone {
    fn new(args: &[BindArg], i: usize) -> Result<Self, KrishivError> {
        match zone_arg(args, i) {
            Ok(zone) => Ok(Self::Known(zone)),
            Err(e) => match args.get(i) {
                // `zone_arg` refused it, so it is one non-NULL string.
                Some(BindArg::Literal(a)) => {
                    Ok(Self::Invalid(to_utf8(a.as_ref())?.value(0).to_owned()))
                }
                _ => Err(e),
            },
        }
    }

    fn is_null_literal(&self) -> bool {
        matches!(self, Self::Known(ZoneArg::Literal(None)))
    }
}

/// `INVALID_TIMEZONE` for the literal `zone` if any of `rows` rows reads it:
/// `read` says whether a row has every other argument.
fn unread(zone: &str, rows: usize, read: impl Fn(usize) -> bool) -> Result<(), KrishivError> {
    if (0..rows).any(read) {
        resolve_zone(zone)?;
    }
    Ok(())
}

/// `from_utc_timestamp(ts, zone)` (`from`) and `to_utc_timestamp(ts, zone)`;
/// `ntz` when `ts` is a wall clock, read in the session zone.
pub(super) fn utc_shift(
    args: &[BindArg],
    from: bool,
    ntz: bool,
    ansi: bool,
    o: BindOptions,
) -> Result<Binding, KrishivError> {
    let zone = ConversionZone::new(args, 1)?;
    Ok(Binding::new(timestamp(), move |x: &Inputs<'_>| {
        let utc = instants(x, 0, ntz, &o)?;
        let shift = |zones: &Zones<'_>| {
            if from {
                from_utc_timestamp(&utc, zones, ansi)
            } else {
                to_utc_timestamp(&utc, zones, ansi)
            }
        };
        // A literal zone reads every row with one lookup; a column resolves
        // each row (runs of equal names once).
        let out = match &zone {
            ConversionZone::Invalid(name) => {
                unread(name, utc.len(), |i| utc.is_valid(i))?;
                null_instants(x.rows())
            }
            ConversionZone::Known(ZoneArg::Literal(None)) => null_instants(x.rows()),
            ConversionZone::Known(ZoneArg::Literal(Some(one))) => {
                shift(&Zones::One(one))?.with_timezone("UTC")
            }
            ConversionZone::Known(ZoneArg::Column) => {
                let names = column_zones(&x.strings(1)?, |i| utc.is_valid(i))?;
                shift(&Zones::PerRow(&names))?.with_timezone("UTC")
            }
        };
        Ok(Arc::new(out) as ArrayRef)
    }))
}

/// `convert_timezone([source,] target, ts)`; `instant` when `ts` is a
/// `timestamp`, read in the session zone. Without a source it is the session
/// zone.
pub(super) fn convert(
    args: &[BindArg],
    instant: bool,
    ansi: bool,
    o: BindOptions,
) -> Result<Binding, KrishivError> {
    let target_index = args.len().saturating_sub(2);
    let target = ConversionZone::new(args, target_index)?;
    let source = (args.len() == 3)
        .then(|| ConversionZone::new(args, 0))
        .transpose()?;
    Ok(Binding::new(ntz_type(), move |x: &Inputs<'_>| {
        let clocks = wall_clocks(x, target_index + 1, instant, &o)?;
        // A NULL literal zone is NULL for every row.
        if target.is_null_literal() || source.as_ref().is_some_and(ConversionZone::is_null_literal)
        {
            return Ok(Arc::new(null_wall_clocks(x.rows())) as ArrayRef);
        }
        // Spark resolves the source zone first, so with two invalid zones it names the source.
        let pairs = [
            (source.as_ref(), Some(&target), target_index),
            (Some(&target), source.as_ref(), 0),
        ];
        for (zone, other, other_index) in pairs {
            let Some(ConversionZone::Invalid(name)) = zone else {
                continue;
            };
            // A row reads it when it has its timestamp and its other zone.
            let others = match other {
                Some(ConversionZone::Known(ZoneArg::Column)) => Some(x.strings(other_index)?),
                _ => None,
            };
            unread(name, clocks.len(), |i| {
                clocks.is_valid(i) && others.as_ref().is_none_or(|o| o.is_valid(i))
            })?;
            return Ok(Arc::new(null_wall_clocks(x.rows())) as ArrayRef);
        }
        // A row with a NULL argument is NULL: its zone names are not resolved.
        let zone_at = |zone: &ConversionZone, i| match zone {
            ConversionZone::Known(ZoneArg::Column) => Some(x.strings(i)).transpose(),
            _ => Ok(None),
        };
        let target_column = zone_at(&target, target_index)?;
        let source_column = source
            .as_ref()
            .map(|s| zone_at(s, 0))
            .transpose()?
            .flatten();
        let read = |i| {
            clocks.is_valid(i)
                && target_column.as_ref().is_none_or(|c| c.is_valid(i))
                && source_column.as_ref().is_none_or(|c| c.is_valid(i))
        };
        let target_names;
        let targets = match &target {
            ConversionZone::Known(ZoneArg::Literal(Some(one))) => Zones::One(one),
            _ => {
                target_names = column_zones(&x.strings(target_index)?, read)?;
                Zones::PerRow(&target_names)
            }
        };
        let source_names;
        let sources = match &source {
            None => Zones::One(o.time_zone.as_ref()),
            Some(ConversionZone::Known(ZoneArg::Literal(Some(one)))) => Zones::One(one),
            Some(_) => {
                source_names = column_zones(&x.strings(0)?, read)?;
                Zones::PerRow(&source_names)
            }
        };
        let out = convert_timezone(&sources, &targets, &clocks, ansi)?;
        Ok(Arc::new(out) as ArrayRef)
    }))
}
