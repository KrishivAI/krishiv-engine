// SPDX-License-Identifier: Apache-2.0
//! The options every inbox source shares (design 0.4-queues §3 and §7): the limits of its
//! receivers, and the start options it refuses.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_common::error::{KrishivError, KrishivInvalidFormatOptionValue};
use krishiv_exec::Result;

use super::receive::InboxLimits;
use crate::sources::file::parse_duration_ms;

/// `inboxMaxBytes`.
pub const MAX_BYTES: &str = "inboxMaxBytes";
/// `inboxMaxDelay`.
pub const MAX_DELAY: &str = "inboxMaxDelay";
/// `inboxMaxBacklogBytes`.
pub const MAX_BACKLOG_BYTES: &str = "inboxMaxBacklogBytes";

/// The options [`InboxLimits::from_options`] reads, for a connector's list of known names.
pub const NAMES: [&str; 3] = [MAX_BYTES, MAX_DELAY, MAX_BACKLOG_BYTES];

/// The start options of the log sources, which an inbox source refuses.
const START: [&str; 2] = ["startingOffsets", "startingTimestamp"];

/// A segment is one Arrow batch, whose `BINARY` columns hold at most 2 GiB; the last messages may
/// go over the limit.
const LARGEST_SEGMENT: u64 = 1 << 30;

/// Messages stay unconfirmed at the broker for this long at most.
const LONGEST_DELAY_MS: u64 = 3_600_000;

impl InboxLimits {
    /// The limits in the options of a `format` source; names ignore case, and a missing option
    /// keeps its default.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value out of range.
    pub fn from_options(format: &str, options: &BTreeMap<String, String>) -> Result<Self> {
        let mut limits = Self::default();
        if let Some(text) = get(options, MAX_BYTES) {
            limits.max_bytes = size(text)
                .filter(|n| (1..=LARGEST_SEGMENT).contains(n))
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| {
                    let reason = "it must be a size from 1 byte to 1g, such as 8m";
                    invalid(format, MAX_BYTES, text, reason)
                })?;
        }
        if let Some(text) = get(options, MAX_DELAY) {
            limits.max_delay = parse_duration_ms(text)
                .and_then(|ms| u64::try_from(ms).ok())
                .filter(|ms| (1..=LONGEST_DELAY_MS).contains(ms))
                .map(Duration::from_millis)
                .ok_or_else(|| {
                    let reason = "it must be a time from 1ms to 1h, such as 500ms";
                    invalid(format, MAX_DELAY, text, reason)
                })?;
        }
        if let Some(text) = get(options, MAX_BACKLOG_BYTES) {
            limits.max_backlog_bytes = size(text).filter(|n| *n > 0).ok_or_else(|| {
                let reason = "it must be a size of at least 1 byte, such as 1g";
                invalid(format, MAX_BACKLOG_BYTES, text, reason)
            })?;
        }
        Ok(limits)
    }
}

/// Refuses `startingOffsets` and `startingTimestamp`. A receiver may write and confirm messages
/// before the query's first epoch exists, so a start other than the first segment would skip
/// messages the broker no longer has.
///
/// # Errors
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` that names the option.
pub fn refuse_start_options(format: &str, options: &BTreeMap<String, String>) -> Result<()> {
    for name in START {
        if let Some(value) = get(options, name) {
            let reason = "this source always starts at the messages the broker has not had confirmed; remove the option";
            return Err(invalid(format, name, value, reason));
        }
    }
    Ok(())
}

fn get<'a>(options: &'a BTreeMap<String, String>, name: &str) -> Option<&'a str> {
    let mut all = options.iter();
    all.find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

/// A number of bytes with an optional binary unit: `k`, `m` or `g`, also as `kb`, `mb`, `gb`.
fn size(text: &str) -> Option<u64> {
    let text = text.trim().to_ascii_lowercase();
    let digits = text.trim_end_matches(|c: char| !c.is_ascii_digit());
    let unit: u64 = match text.strip_prefix(digits)? {
        "" | "b" => 1,
        "k" | "kb" => 1 << 10,
        "m" | "mb" => 1 << 20,
        "g" | "gb" => 1 << 30,
        _ => return None,
    };
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<u64>().ok()?.checked_mul(unit)
}

fn invalid(format: &str, option: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{option}\""),
        format: format!("\"{format}\""),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
