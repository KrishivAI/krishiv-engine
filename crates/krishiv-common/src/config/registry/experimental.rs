// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.experimental.*` switches of connectors: the connector SDK and the `jdbc` reader.

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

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
