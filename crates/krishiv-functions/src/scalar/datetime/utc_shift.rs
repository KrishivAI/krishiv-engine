// SPDX-License-Identifier: Apache-2.0
//! `from_utc_timestamp` / `to_utc_timestamp`: an instant (or a `timestamp_ntz` read in the
//! session zone) shifted between UTC and a literal or per-row time zone.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use krishiv_common::error::KrishivError;
use krishiv_kernels::datetime::{Zones, from_utc_timestamp, to_utc_timestamp};

use super::super::args::{Inputs, to_utf8};
use super::super::{BindArg, BindOptions, Binding};
use super::{ZoneArg, column_zones, instants, null_instants, resolve_zone, timestamp, zone_arg};

/// The binding of `from_utc_timestamp` (`listed`) or `to_utc_timestamp` over a timestamp
/// (`ntz`: a `timestamp_ntz`) and a zone argument.
pub(super) fn binding(
    listed: &str,
    args: &[BindArg],
    ntz: bool,
    opts: &BindOptions,
) -> Result<Binding, KrishivError> {
    // Spark resolves a literal zone name per evaluated row: an unknown name fails only
    // when a row reaches the call (an empty table returns no rows and no error). One
    // difference remains: Spark's generated code resolves a foldable zone when a
    // partition starts, so over a non-empty table whose filter keeps no row Spark may
    // fail where this call returns no rows.
    let (zone, unknown) = match zone_arg(args, 1) {
        Ok(z) => (z, None),
        Err(e) => match args.get(1) {
            Some(BindArg::Literal(a)) => match to_utf8(a.as_ref()) {
                Ok(text) if !text.is_null(0) => (ZoneArg::Column, Some(text.value(0).to_owned())),
                _ => return Err(e),
            },
            _ => return Err(e),
        },
    };
    let from = listed == "from_utc_timestamp";
    let (ansi, o) = (opts.ansi, opts.clone());
    Ok(Binding::new(timestamp(), move |x: &Inputs<'_>| {
        if let Some(name) = &unknown {
            if x.rows() == 0 {
                return Ok(Arc::new(null_instants(0)) as ArrayRef);
            }
            resolve_zone(name)?;
        }
        let utc = instants(x, 0, ntz, &o)?;
        // A literal zone reads every row with one lookup; a column
        // resolves each row (runs of equal names once).
        let out = match &zone {
            ZoneArg::Literal(None) => null_instants(x.rows()),
            ZoneArg::Literal(Some(one)) => {
                let zones = Zones::One(one);
                (if from {
                    from_utc_timestamp(&utc, &zones, ansi)
                } else {
                    to_utc_timestamp(&utc, &zones, ansi)
                })?
                .with_timezone("UTC")
            }
            ZoneArg::Column => {
                let names = column_zones(&x.strings(1)?)?;
                let zones = Zones::PerRow(&names);
                (if from {
                    from_utc_timestamp(&utc, &zones, ansi)
                } else {
                    to_utc_timestamp(&utc, &zones, ansi)
                })?
                .with_timezone("UTC")
            }
        };
        Ok(Arc::new(out) as ArrayRef)
    }))
}
