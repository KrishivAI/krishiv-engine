// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.ivm.minRefreshInterval` entry: the shortest time between two scheduled refreshes of a
//! materialized view.

use std::time::Duration;

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[&IVM_MIN_REFRESH_INTERVAL];

/// `krishiv.ivm.minRefreshInterval`.
pub static IVM_MIN_REFRESH_INTERVAL: ConfigEntry = ConfigEntry {
    key: "krishiv.ivm.minRefreshInterval",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(60))),
    doc: "The shortest interval a materialized view may have in REFRESH EVERY. A shorter one is \
          refused with KRISHIV_MV_REFRESH_INTERVAL_TOO_SHORT, and a view that was created under a \
          lower limit is refreshed no more often than this.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::IVM_MIN_REFRESH_INTERVAL;
    use crate::config::{Config, ConfigValue};

    #[test]
    fn is_a_minute_by_default_and_parses() {
        let mut c = Config::new();
        let get = |c: &Config| {
            c.get(&IVM_MIN_REFRESH_INTERVAL)
                .and_then(ConfigValue::as_duration)
        };
        assert_eq!(get(&c), Some(Duration::from_secs(60)));
        c.set("krishiv.ivm.minRefreshInterval", "5s").unwrap();
        assert_eq!(get(&c), Some(Duration::from_secs(5)));
        assert!(c.set("krishiv.ivm.minRefreshInterval", "often").is_err());
    }
}
