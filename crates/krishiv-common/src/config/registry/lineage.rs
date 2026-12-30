// SPDX-License-Identifier: Apache-2.0
//! The lineage settings (LN-E2).

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &LINEAGE_COLUMNS_ENABLED,
    &OPENLINEAGE_URL,
    &OPENLINEAGE_FILE_PATH,
    &OPENLINEAGE_NAMESPACE,
    &OPENLINEAGE_AUTH_HEADER_FILE,
];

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

/// Where OpenLineage events are posted (B2).
pub static OPENLINEAGE_URL: ConfigEntry = ConfigEntry {
    key: "krishiv.openlineage.url",
    value_type: ValueType::String,
    default: None,
    doc: "The full URL OpenLineage run events are posted to, for example `https://lineage.example.com/api/v1/lineage`. `https` only, except to this machine; no credentials in it, and redirects are not followed. The names of tables, buckets and paths leave the machine. When unset, nothing is sent.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Egress,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Where OpenLineage events are written (B2).
pub static OPENLINEAGE_FILE_PATH: ConfigEntry = ConfigEntry {
    key: "krishiv.openlineage.file.path",
    value_type: ValueType::String,
    default: None,
    doc: "A path prefix for a file of OpenLineage run events, one JSON document per line, rotated at `krishiv.events.file.maxBytes` and kept to `krishiv.events.file.maxFiles` segments. When unset, no file is written.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The namespace of OpenLineage jobs (B2).
pub static OPENLINEAGE_NAMESPACE: ConfigEntry = ConfigEntry {
    key: "krishiv.openlineage.namespace",
    value_type: ValueType::String,
    default: None,
    doc: "The job namespace of the OpenLineage events. When unset, it is `krishiv`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The credential for the OpenLineage receiver (B2).
pub static OPENLINEAGE_AUTH_HEADER_FILE: ConfigEntry = ConfigEntry {
    key: "krishiv.openlineage.authHeaderFile",
    value_type: ValueType::String,
    default: None,
    doc: "A file with the value of the `Authorization` header sent to `krishiv.openlineage.url`, for example `Bearer <token>`. It is read again for each event, so a rotated token needs no restart.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Credential,
    version_added: "0.4.0",
    spark_alias: None,
};
