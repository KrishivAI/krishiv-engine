// SPDX-License-Identifier: Apache-2.0
//! The config entry of the deterministic-execution seed.

use crate::config::{ConfigEntry, ConfigGroup, Scope, SettableBy, ValueType};

/// The seed of deterministic execution (tests and the golden harness).
pub static EXEC_SEED: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.seed",
    value_type: ValueType::Int,
    default: None,
    doc: "Internal, for tests: seeds the key hashes of grouped aggregations and joins and \
          the order in which scan morsels are claimed, and runs aggregations in their \
          deterministic mode, so that the order of groups and of unordered `LIMIT` rows is \
          the same on every run. Unset, each query draws a random seed.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};
