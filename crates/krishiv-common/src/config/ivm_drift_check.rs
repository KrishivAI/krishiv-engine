// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.ivm.driftCheckInterval` entry: how often a
//! materialized view's table is compared with a recompute of its query.

use std::time::Duration;

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[&IVM_DRIFT_CHECK_INTERVAL];

/// `krishiv.ivm.driftCheckInterval`.
pub static IVM_DRIFT_CHECK_INTERVAL: ConfigEntry = ConfigEntry {
    key: "krishiv.ivm.driftCheckInterval",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::ZERO)),
    doc: "How often a refresh that finds nothing to do checks the materialized view for drift: \
          it recomputes the view's query at the source versions of the last refresh, compares \
          the rows with the view's table by checksum, and commits the rows that differ. The \
          results are in `system.materialized_view_checks`; a drift is also logged as a \
          warning. A check costs a full recompute. `0` turns the checks off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::IVM_DRIFT_CHECK_INTERVAL;
    use crate::config::{Config, ConfigValue};

    #[test]
    fn is_off_by_default_and_parses() {
        let mut c = Config::new();
        let get = |c: &Config| {
            c.get(&IVM_DRIFT_CHECK_INTERVAL)
                .and_then(ConfigValue::as_duration)
        };
        assert_eq!(get(&c), Some(Duration::ZERO));
        c.set("krishiv.ivm.driftCheckInterval", "24h").unwrap();
        assert_eq!(get(&c), Some(Duration::from_secs(86_400)));
        assert!(c.set("krishiv.ivm.driftCheckInterval", "daily").is_err());
    }
}
