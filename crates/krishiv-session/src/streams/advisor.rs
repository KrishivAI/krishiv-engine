// SPDX-License-Identifier: Apache-2.0
//! The state advisor (P4-T057a): plain-language hints about operator state that will not scale,
//! the streaming counterpart of the batch skew hint. The runtime reports one [`StateSample`] per
//! stateful operator, and [`hint`] turns them into the `state_hint` of `system.streams`.

use std::fmt::Write as _;

/// Entries one key's list may hold before a list without expiry is flagged.
const LIST_ENTRIES: u64 = 10_000;
/// State per key below which neither a full read nor the state-to-output ratio is worth a hint.
const BYTES_PER_KEY: u64 = 64 * 1024;
/// How many times the output the state must be before it is flagged.
const STATE_TO_OUTPUT: u64 = 100;
/// Operators one hint names; the rest are counted.
const MAX_OPERATORS: usize = 5;

/// What one stateful operator holds and does, as the runtime measured it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StateSample {
    /// The operator, as EXPLAIN names it.
    pub operator: String,
    /// Keys that hold state.
    pub keys: u64,
    /// Bytes of state over all keys.
    pub bytes: u64,
    /// Bytes of the operator's current result over all keys; 0 when not measured.
    pub output_bytes: u64,
    /// Entries of the longest per-key list; `None` when the state holds no list.
    pub max_list_entries: Option<u64>,
    /// Whether list entries are removed by a watermark or a TTL.
    pub list_expires: bool,
    /// Events processed in the measured interval.
    pub events: u64,
    /// State bytes read in the measured interval.
    pub bytes_read: u64,
}

impl StateSample {
    /// A sample for `operator` with nothing measured yet.
    #[must_use]
    pub fn new(operator: impl Into<String>) -> Self {
        Self {
            operator: operator.into(),
            ..Self::default()
        }
    }

    /// What is wrong with this operator's state, most important first.
    fn findings(&self) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(n) = self.max_list_entries
            && !self.list_expires
            && n >= LIST_ENTRIES
        {
            out.push(format!(
                "a key holds a list of {n} entries and nothing expires them; keep an aggregate \
                 or a sketch, or set a TTL"
            ));
        }
        let per_key = self.bytes.checked_div(self.keys).unwrap_or(0);
        if per_key < BYTES_PER_KEY {
            return out;
        }
        // Every event reading nine tenths of its key's state or more.
        if self.events > 0
            && u128::from(self.bytes_read) * 10
                >= (u128::from(per_key) * u128::from(self.events)).saturating_mul(9)
        {
            out.push(format!(
                "every event reads the whole state of its key ({} KiB); use map state so an \
                 event reads only the entries it needs",
                per_key / 1024
            ));
        }
        if self.output_bytes > 0 && self.bytes / self.output_bytes >= STATE_TO_OUTPUT {
            out.push(format!(
                "state is {} times the size of the result; keep an aggregate or a sketch instead \
                 of the input rows",
                self.bytes / self.output_bytes
            ));
        }
        out
    }
}

/// The hint for a stream whose stateful operators measured `samples`, or `None` when none of
/// them needs one.
pub(super) fn hint(samples: &[StateSample]) -> Option<String> {
    let mut out = String::new();
    let mut flagged = 0usize;
    for sample in samples {
        let findings = sample.findings();
        if findings.is_empty() {
            continue;
        }
        flagged += 1;
        if flagged > MAX_OPERATORS {
            continue;
        }
        if !out.is_empty() {
            out.push('\n');
        }
        // Writing to a String cannot fail.
        let _ = write!(out, "{}: {}", sample.operator, findings.join("; "));
    }
    if let Some(more @ 1..) = flagged.checked_sub(MAX_OPERATORS) {
        let _ = write!(out, "\nand {more} more");
    }
    (flagged > 0).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(entries: u64, expires: bool) -> StateSample {
        StateSample {
            max_list_entries: Some(entries),
            list_expires: expires,
            ..StateSample::new("agg")
        }
    }

    fn sized(bytes: u64, output: u64, events: u64, read: u64) -> StateSample {
        StateSample {
            keys: 10,
            bytes,
            output_bytes: output,
            events,
            bytes_read: read,
            ..StateSample::new("join")
        }
    }

    #[test]
    fn nothing_measured_needs_no_hint() {
        assert_eq!(hint(&[]), None);
        assert_eq!(hint(&[StateSample::new("agg")]), None);
    }

    #[test]
    fn a_long_list_is_flagged_only_without_expiry() {
        assert!(hint(&[list(LIST_ENTRIES, false)]).is_some_and(|h| h.starts_with("agg: a key")));
        assert_eq!(hint(&[list(LIST_ENTRIES - 1, false)]), None);
        assert_eq!(hint(&[list(u64::MAX, true)]), None);
    }

    #[test]
    fn a_full_read_per_event_is_flagged_from_nine_tenths() {
        let per_key = BYTES_PER_KEY * 10;
        let at = |read| hint(&[sized(per_key * 10, 0, 10, read)]);
        assert!(at(per_key * 9).is_some_and(|h| h.contains("(640 KiB)")));
        assert_eq!(at(per_key * 9 - 1), None);
        assert_eq!(hint(&[sized(per_key * 10, 0, 0, u64::MAX)]), None);
    }

    #[test]
    fn state_far_above_the_result_is_flagged() {
        let bytes = BYTES_PER_KEY * 1000;
        assert!(hint(&[sized(bytes, bytes / 100, 0, 0)]).is_some_and(|h| h.contains("100 times")));
        assert_eq!(hint(&[sized(bytes, bytes / 99, 0, 0)]), None);
        assert_eq!(hint(&[sized(bytes, 0, 0, 0)]), None);
    }

    #[test]
    fn small_keys_are_left_alone() {
        assert_eq!(
            hint(&[sized(BYTES_PER_KEY * 10 - 10, 1, 1, u64::MAX)]),
            None
        );
    }

    #[test]
    fn findings_of_one_operator_share_a_line_and_extremes_do_not_overflow() {
        let mut s = sized(u64::MAX, 1, u64::MAX, u64::MAX);
        s.keys = 1;
        s.max_list_entries = Some(u64::MAX);
        let h = hint(&[s]).unwrap_or_default();
        assert_eq!(h.lines().count(), 1);
        assert!(h.contains("; state is"));
    }

    #[test]
    fn operators_past_the_cap_are_counted() {
        let h = hint(&vec![list(LIST_ENTRIES, false); MAX_OPERATORS + 2]).unwrap_or_default();
        assert_eq!(h.lines().count(), MAX_OPERATORS + 1);
        assert!(h.ends_with("and 2 more"));
    }
}
