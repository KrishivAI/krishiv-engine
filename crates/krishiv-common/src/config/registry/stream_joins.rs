// SPDX-License-Identifier: Apache-2.0
//! The flags of the streaming temporal and lookup joins (0.4 S18): both Krishiv-only and off by
//! default, so that `FOR SYSTEM_TIME AS OF <column>` and the `LOOKUP` hint behave as in Spark.

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] =
    &[&EXPERIMENTAL_TEMPORAL_JOIN, &EXPERIMENTAL_LOOKUP_JOIN];

/// `krishiv.experimental.streaming.temporalJoin.enabled`.
pub static EXPERIMENTAL_TEMPORAL_JOIN: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.streaming.temporalJoin.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: `JOIN v FOR SYSTEM_TIME AS OF l.<event-time column>` asks for an \
          event-time temporal join, each row of `l` joined to the version of `v` valid at its \
          time; this build has no such operator yet and refuses it \
          (`KRISHIV_TEMPORAL_JOIN_UNSUPPORTED`). Off, the clause is Spark's time travel, which \
          refuses a column reference (`_LEGACY_ERROR_TEMP_0056`).",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.experimental.streaming.lookupJoin.enabled`.
pub static EXPERIMENTAL_LOOKUP_JOIN: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.streaming.lookupJoin.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: the `LOOKUP(r)` hint on a join whose right side is `r` asks for a \
          lookup join (each key of the left side looked up in `r` with asynchronous calls); this \
          build has no such operator yet and refuses it (`KRISHIV_LOOKUP_JOIN_UNSUPPORTED`). \
          Off, the hint is ignored, as Spark ignores a hint it does not know.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};
