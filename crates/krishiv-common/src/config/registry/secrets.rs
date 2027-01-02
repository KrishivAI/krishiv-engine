// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.secrets.*` config entries that are settings: how often a running query asks for a
//! secret again, and how long it may go on with the old value. The scopes themselves
//! (`krishiv.secrets.<scope>.provider` and the rest) are declarations, read by `krishiv-session`.

use std::time::Duration;

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file, for the registry.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] =
    &[&SECRETS_REFRESH_INTERVAL, &SECRETS_MAX_STALE_INTERVALS];

const fn startup(
    key: &'static str,
    value_type: ValueType,
    default: ConfigValue,
    doc: &'static str,
) -> ConfigEntry {
    ConfigEntry {
        key,
        value_type,
        default: Some(default),
        doc,
        scope: Scope::Cluster,
        settable_by: SettableBy::Startup,
        version_added: "0.4.0",
        spark_alias: None,
        group: ConfigGroup::Credential,
    }
}

/// The oldest a resolved secret gets inside one query before it is asked for again.
pub static SECRETS_REFRESH_INTERVAL: ConfigEntry = startup(
    "krishiv.secrets.refreshInterval",
    ValueType::Duration,
    ConfigValue::Duration(Duration::from_secs(300)),
    "How long one query uses a resolved `secret('scope', 'key')` value before it asks the scope's \
     provider, and the session's `USAGE` on the scope, again: 10 seconds to 1 hour. A new query \
     always asks. A connector that signs in again (a long streaming read) picks up a rotated value \
     within this time, and a revoked `USAGE` stops it. Fixed when the process starts, in every \
     session: a user who raised it would keep a revoked secret.",
);

/// How many refreshes in a row may fail before a query loses the old value.
pub static SECRETS_MAX_STALE_INTERVALS: ConfigEntry = startup(
    "krishiv.secrets.maxStaleIntervals",
    ValueType::Int,
    ConfigValue::Int(3),
    "How many refreshes in a row (`krishiv.secrets.refreshInterval`) may fail because the provider \
     is unavailable while a running query keeps the value it has: 0 to 100. The next failure stops \
     the query with `KRISHIV_SECRET_UNAVAILABLE`; 0 keeps no old value. A key that is gone, or a \
     revoked `USAGE`, drops the value at once. Fixed when the process starts, in every session.",
);
