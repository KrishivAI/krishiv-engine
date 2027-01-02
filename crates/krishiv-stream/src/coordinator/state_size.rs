// SPDX-License-Identifier: Apache-2.0
//! How much storage a query's state takes, and the warning when it passes
//! `krishiv.stream.stateSize.warnBytes`.
//!
//! The size is the sum of what the snapshots of a checkpoint report
//! ([`StateSnapshot::stored_bytes`]), so it changes at checkpoints only. It is about the storage the
//! state takes now, not the rows a query still needs: overwritten and deleted rows count until the
//! backend compacts them away, and after a rescale a file two instances still share counts in both.

use std::collections::BTreeMap;

use krishiv_common::config::{ConfigValue, STREAM_STATE_SIZE_WARN_BYTES};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_state::{StateOperatorId, StateSnapshot};

/// The state of a query at its newest checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateSize {
    /// About how many bytes of storage it takes.
    pub bytes: u64,
    /// The text of the warning, at the checkpoint that passed the limit.
    pub warning: Option<String>,
}

/// `krishiv.stream.stateSize.warnBytes` from a run's fixed confs; `None` when it is not set.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` when the value does not parse or is zero.
pub fn state_size_warn_bytes(conf: &BTreeMap<String, String>) -> Result<Option<u64>, KrishivError> {
    let entry = &STREAM_STATE_SIZE_WARN_BYTES;
    let Some(raw) = conf.get(entry.key) else {
        return Ok(None);
    };
    match entry.parse(entry.key, raw)? {
        ConfigValue::Size(bytes) if bytes > 0 => Ok(Some(bytes)),
        _ => Err(KrishivInvalidConfigValue {
            value: format!("'{raw}'"),
            key: format!("\"{}\"", entry.key),
            reason: "the size has to be above zero; leave the setting out for no warning"
                .to_owned(),
        }
        .into()),
    }
}

/// Adds up the state of each checkpoint and decides when to warn.
#[derive(Debug, Default)]
pub(crate) struct StateSizes {
    warn_at: Option<u64>,
    /// The warning was given, and the size has not been below half the limit since. Compactions
    /// make the size go up and down, so a query near its limit would otherwise warn again and again.
    warned: bool,
    /// What no one has taken yet.
    latest: Option<StateSize>,
}

impl StateSizes {
    pub(crate) fn set_limit(&mut self, warn_at: Option<u64>) {
        self.warn_at = warn_at;
    }

    /// Notes the snapshots of one checkpoint. Without a known size there is nothing to report.
    pub(crate) fn note<'s>(&mut self, snapshots: impl IntoIterator<Item = &'s StateSnapshot>) {
        let mut operators = BTreeMap::<StateOperatorId, u64>::new();
        for snapshot in snapshots {
            if let Some(bytes) = snapshot.stored_bytes {
                let sum = operators.entry(snapshot.namespace.operator).or_default();
                *sum = sum.saturating_add(bytes);
            }
        }
        let Some((largest, most)) = operators.iter().max_by_key(|(_, bytes)| **bytes) else {
            return;
        };
        let bytes = operators.values().copied().fold(0, u64::saturating_add);
        // A warning no one took yet is not lost.
        let mut warning = self.latest.take().and_then(|size| size.warning);
        if let Some(limit) = self.warn_at {
            if bytes >= limit && !self.warned {
                self.warned = true;
                warning = Some(format!(
                    "The state of this streaming query takes about {bytes} bytes of storage, at or \
                     above {} = {limit}. The largest part, {most} bytes, belongs to stateful \
                     operator {largest}.",
                    STREAM_STATE_SIZE_WARN_BYTES.key
                ));
            } else if bytes < limit.div_ceil(2) {
                self.warned = false;
            }
        }
        self.latest = Some(StateSize { bytes, warning });
    }

    /// The size noted since the last call.
    pub(crate) fn take(&mut self) -> Option<StateSize> {
        self.latest.take()
    }
}

#[cfg(test)]
#[path = "state_size/tests.rs"]
mod tests;
