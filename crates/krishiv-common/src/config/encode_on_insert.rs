// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.exec.agg.encodeOnInsert` entry (kept out of `registry.rs`, which is at its size cap).

use super::{ConfigEntry, ConfigValue, Scope, SettableBy, ValueType};

/// A grouped aggregation looks up a batch with long string keys from its columns and writes a
/// key row only for a new group (design P3-perf3-A1).
pub static EXEC_AGG_ENCODE_ON_INSERT: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.agg.encodeOnInsert",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal: a grouped aggregation whose key columns hold strings or binaries longer \
          than 12 bytes, and whose last batch mostly found groups it already had, compares each \
          input row with the stored keys directly and writes a key row only for a new group. \
          Results are the same either way; false encodes every input row first.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.3.1",
    spark_alias: None,
};
