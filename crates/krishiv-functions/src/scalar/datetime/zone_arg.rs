// SPDX-License-Identifier: Apache-2.0
//! The zone argument of a datetime call: resolved at bind for a literal, at each invocation for a column.

use arrow_array::Array;
use krishiv_common::error::KrishivError;

use super::{ZoneRef, resolve_zone};
use crate::scalar::BindArg;
use crate::scalar::args::{internal, to_utf8};

/// A zone argument: a literal is resolved when the call is bound (`None` is
/// a NULL zone), a column at each invocation.
pub(super) enum ZoneArg {
    Literal(Option<ZoneRef>),
    /// A literal the zone database rejects: the error is raised on the first row.
    Unknown(String),
    Column,
}

/// The error a zone name the database rejects raises.
pub(super) fn unknown_zone(name: &str) -> KrishivError {
    resolve_zone(name)
        .err()
        .unwrap_or_else(|| internal(format!("zone {name} resolved after it was refused")))
}

pub(super) fn zone_arg(args: &[BindArg], i: usize) -> Result<ZoneArg, KrishivError> {
    let arg = args
        .get(i)
        .ok_or_else(|| internal(format!("missing zone argument {i}")))?;
    let BindArg::Literal(a) = arg else {
        return Ok(ZoneArg::Column);
    };
    let text = to_utf8(a.as_ref())?;
    if text.is_null(0) {
        return Ok(ZoneArg::Literal(None));
    }
    resolve_zone(text.value(0)).map(|z| ZoneArg::Literal(Some(z)))
}
