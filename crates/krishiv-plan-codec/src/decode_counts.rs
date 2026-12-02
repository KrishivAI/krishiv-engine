// SPDX-License-Identifier: Apache-2.0

//! The count limits of a plan's top-level tables, read off the wire before the plan is built (CR-4).

use crate::Limits;
use crate::error::{CodecError, Result};

/// The count limits of the plan's top-level tables, read off the wire before
/// anything is built: prost allocates every node of a message it parses, so a
/// small input of empty nodes would cost gigabytes before `plan` could refuse
/// it (CR-4). Only the entry count of each table is read; a malformed
/// encoding is left to `parse`.
pub(crate) fn check_counts(bytes: &[u8], limits: &Limits) -> Result<()> {
    // `PhysicalPlan`'s field numbers: `nodes` 3, `explain` 6, `shared` 13
    // (a `SharedPlan`, whose `explain` is field 3), `exprs` 10.
    let (mut nodes, mut explain, mut exprs) = (0_usize, 0_usize, 0_usize);
    scan(bytes, &mut |field, body| {
        match field {
            3 => nodes += 1,
            6 => explain += 1,
            10 => exprs += 1,
            13 => scan(body, &mut |f, _| {
                if f == 3 {
                    explain += 1;
                }
                Ok(())
            })?,
            _ => {}
        }
        for (what, n, max) in [
            ("nodes", nodes, limits.max_nodes),
            ("explain nodes", explain, limits.max_nodes),
            ("expressions", exprs, limits.max_exprs),
        ] {
            if n > max {
                return Err(CodecError::Limit(format!("{n} {what} (at most {max})")));
            }
        }
        Ok(())
    })
}

/// Calls `on_len(field, body)` for each length-delimited field of a message.
/// A truncated field ends the scan (prost refuses it and builds nothing after
/// it); the format has no groups, which prost would skip and then read on
/// past, so one is refused.
fn scan(bytes: &[u8], on_len: &mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()> {
    let mut at = 0_usize;
    let varint = |at: &mut usize| -> Option<u64> {
        let mut v = 0_u64;
        for shift in (0..70).step_by(7) {
            let b = *bytes.get(*at)?;
            *at += 1;
            v |= u64::from(b & 0x7f).checked_shl(shift)?;
            if b & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    };
    while at < bytes.len() {
        let Some(tag) = varint(&mut at) else {
            return Ok(());
        };
        match tag & 7 {
            0 => {
                if varint(&mut at).is_none() {
                    return Ok(());
                }
            }
            1 => at = at.saturating_add(8),
            5 => at = at.saturating_add(4),
            2 => {
                let Some(len) = varint(&mut at).and_then(|l| usize::try_from(l).ok()) else {
                    return Ok(());
                };
                let end = at.saturating_add(len);
                let Some(body) = bytes.get(at..end) else {
                    return Ok(());
                };
                on_len(tag >> 3, body)?;
                at = end;
            }
            wire => {
                return Err(CodecError::Corrupt(format!(
                    "wire type {wire} is not used by the plan format"
                )));
            }
        }
    }
    Ok(())
}
