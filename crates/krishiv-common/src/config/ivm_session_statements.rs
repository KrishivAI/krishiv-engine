// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.ivm.sessionStatements.enabled` entry: whether a session may create and refresh materialized views
//! and create streaming tables, or only pipelines may.

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[&IVM_SESSION_STATEMENTS_ENABLED];

/// `krishiv.ivm.sessionStatements.enabled`.
pub static IVM_SESSION_STATEMENTS_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.ivm.sessionStatements.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a session may run CREATE MATERIALIZED VIEW, REFRESH MATERIALIZED VIEW and \
          CREATE STREAMING TABLE. `false` refuses them with \
          KRISHIV_MV_SESSION_STATEMENTS_DISABLED in every session of the server, over Spark \
          Connect, Flight SQL and HTTP alike, so views are made and refreshed by pipelines only. \
          Pipelines, queries over existing views and DROP are not affected.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};

#[cfg(test)]
mod tests {
    use super::IVM_SESSION_STATEMENTS_ENABLED;
    use crate::config::{Config, ConfigValue};

    #[test]
    fn allows_the_statements_unless_told_otherwise() {
        let mut c = Config::new();
        let entry = &IVM_SESSION_STATEMENTS_ENABLED;
        assert_eq!(c.get(entry), Some(&ConfigValue::Bool(true)));
        c.set(entry.key, "false").unwrap();
        assert_eq!(c.get(entry), Some(&ConfigValue::Bool(false)));
        assert!(c.set(entry.key, "perhaps").is_err());
    }
}
