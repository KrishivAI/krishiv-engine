// SPDX-License-Identifier: Apache-2.0
//! The lineage settings (LN-E2).

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// `krishiv.lineage.columns.enabled`.
pub static LINEAGE_COLUMNS_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.lineage.columns.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Record, for every statement that writes a table, which source columns each written column comes from and how (copied, computed, aggregated and so on). A query that writes nothing records none. Off: nothing is computed. It never changes a plan or a result. The result is kept in memory with the statement's history; no table or event shows it yet.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};
