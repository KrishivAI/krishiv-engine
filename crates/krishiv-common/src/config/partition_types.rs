// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.sql.legacy.skipTypeValidationOnAlterPartition` entry.

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] =
    &[&LEGACY_SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION];

/// Skips casting the partition values of `ALTER TABLE .. ADD | DROP PARTITION` to the partition column types.
pub static LEGACY_SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.skipTypeValidationOnAlterPartition",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "When true, the partition values of `ALTER TABLE .. ADD PARTITION`, `DROP PARTITION` and \
          `RENAME PARTITION` are kept as written instead of being cast to the partition column types \
          (`'007'` stays `007`, `'abc'` for an INT column is accepted).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: Some("spark.sql.legacy.skipTypeValidationOnAlterPartition"),
};
