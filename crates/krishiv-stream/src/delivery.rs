// SPDX-License-Identifier: Apache-2.0
//! Delivery modes (0.4 S5 step E, T006).
//!
//! A query asks each sink for a delivery guarantee: the sink option [`SINK_DELIVERY_OPTION`]
//! (`krishiv.delivery`) for that sink, else the session key `krishiv.stream.delivery`, else
//! `auto`. [`effective_delivery`] checks the request against what the sink declares
//! ([`StreamSink::delivery`](crate::StreamSink::delivery), S0 §6.2) when the query starts:
//! `exactly_once` on a sink that provides only at-least-once delivery is an error, and
//! `at_least_once` is a lower bound, so a two-phase-commit sink stays exactly-once. The result is
//! the value `system.connectors` shows for the sink (that column comes with T054, bundle S9).

use std::collections::BTreeMap;

use krishiv_common::config::{ConfigValue, STREAM_DELIVERY};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};

use crate::guarantee::Guarantee;
use crate::sink::Delivery;

/// The sink option that sets the delivery mode of one sink; it wins over
/// `krishiv.stream.delivery`.
pub const SINK_DELIVERY_OPTION: &str = "krishiv.delivery";

/// A delivery guarantee as the user names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeliveryMode {
    /// Each row's effect happens once (two-phase commit through the manifest).
    ExactlyOnce,
    /// A row may be written again after a recovery.
    AtLeastOnce,
}

impl DeliveryMode {
    /// The config value and the `system.connectors` column value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExactlyOnce => "exactly_once",
            Self::AtLeastOnce => "at_least_once",
        }
    }
}

impl From<Delivery> for DeliveryMode {
    fn from(d: Delivery) -> Self {
        match d {
            Delivery::ExactlyOnce => Self::ExactlyOnce,
            // An idempotent sink meets an `at_least_once` request, never `exactly_once` (ADR 0016).
            Delivery::AtLeastOnceBatch | Delivery::AtLeastOnceRow | Delivery::Idempotent => {
                Self::AtLeastOnce
            }
        }
    }
}

impl From<DeliveryMode> for Guarantee {
    fn from(asked: DeliveryMode) -> Self {
        match asked {
            DeliveryMode::ExactlyOnce => Self::ExactlyOnce,
            DeliveryMode::AtLeastOnce => Self::AtLeastOnce,
        }
    }
}

/// The mode a sink is asked for: the sink option, else the run's fixed confs `conf`; `None` is
/// `auto` (whatever the sink provides).
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` when either holds a value other than `auto`, `exactly_once` or
/// `at_least_once` (case ignored).
pub fn requested_delivery(
    conf: &BTreeMap<String, String>,
    sink_options: &BTreeMap<String, String>,
) -> Result<Option<DeliveryMode>, KrishivError> {
    let value = if let Some(raw) = sink_options.get(SINK_DELIVERY_OPTION) {
        STREAM_DELIVERY.parse(SINK_DELIVERY_OPTION, raw)?
    } else if let Some(raw) = conf.get(STREAM_DELIVERY.key) {
        STREAM_DELIVERY.parse(STREAM_DELIVERY.key, raw)?
    } else {
        STREAM_DELIVERY
            .default
            .clone()
            .unwrap_or(ConfigValue::String("auto".into()))
    };
    Ok(match value.as_str() {
        Some("exactly_once") => Some(DeliveryMode::ExactlyOnce),
        Some("at_least_once") => Some(DeliveryMode::AtLeastOnce),
        _ => None,
    })
}

/// The key [`requested_delivery`] read the request from: the sink option when set, else the session key. It
/// names the key in the error of [`effective_delivery`].
#[must_use]
pub fn requested_delivery_key(
    conf: &BTreeMap<String, String>,
    sink_options: &BTreeMap<String, String>,
) -> &'static str {
    if sink_options.contains_key(SINK_DELIVERY_OPTION) {
        SINK_DELIVERY_OPTION
    } else if conf.contains_key(STREAM_DELIVERY.key) {
        STREAM_DELIVERY.key
    } else {
        SINK_DELIVERY_OPTION
    }
}

/// The guarantee `sink` runs with, given the request and what the sink declares.
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` when `exactly_once` is asked of a sink that declares an
/// at-least-once delivery. `key` is the one the request came from ([`requested_delivery_key`]).
pub fn effective_delivery(
    requested: Option<DeliveryMode>,
    declared: Delivery,
    sink: &str,
    key: &str,
) -> Result<DeliveryMode, KrishivError> {
    let provided = DeliveryMode::from(declared);
    match (requested, provided) {
        (Some(DeliveryMode::ExactlyOnce), DeliveryMode::AtLeastOnce) => {
            Err(KrishivInvalidConfigValue {
                value: "'exactly_once'".to_owned(),
                key: format!("\"{key}\""),
                reason: format!(
                    "the sink {sink} provides at-least-once delivery only; use 'at_least_once' or \
                     'auto', or write to a two-phase-commit sink (Iceberg, Delta)"
                ),
            }
            .into())
        }
        _ => Ok(provided),
    }
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{
        DeliveryMode, SINK_DELIVERY_OPTION, effective_delivery, requested_delivery,
        requested_delivery_key,
    };
}

#[cfg(test)]
mod tests;
