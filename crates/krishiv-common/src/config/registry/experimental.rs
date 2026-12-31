// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.experimental.*` switches that belong to no other topic.

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &EXPERIMENTAL_EVENTS_HTTP,
    &EXPERIMENTAL_IVM,
    &EXPERIMENTAL_CONNECTOR_SDK,
    &EXPERIMENTAL_JDBC,
];

/// Experimental: the HTTP sender of usage records (EN-B1). The settings are `krishiv.events.http.*`.
pub static EXPERIMENTAL_EVENTS_HTTP: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.events.http",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: post the query events of the event file to the HTTP endpoint `krishiv.events.http.endpoint`. Needs `krishiv.events.file.path` and the `events-http` feature. The wire contract may change before this key is promoted.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Experimental: incremental view maintenance.
pub static EXPERIMENTAL_IVM: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.ivm",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental, no effect yet: incremental maintenance of materialized views.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Experimental: the connector SDK.
pub static EXPERIMENTAL_CONNECTOR_SDK: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.connectorSdk",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: read tables through connectors written against the connector SDK \
          (`krishiv-connector-sdk`) and registered with `with_connector`. Off, a name that \
          resolves to a registered connector fails with `KRISHIV_EXPERIMENTAL_FEATURE_DISABLED`. \
          The SDK has no stability promise in 0.4 and runs in embedded and single-process \
          server mode only.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The native `jdbc` reader.
pub static EXPERIMENTAL_JDBC: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.jdbc",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: lets spark.read.format(\"jdbc\") read a PostgreSQL server.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::Egress,
    version_added: "0.4.0",
    spark_alias: None,
};
