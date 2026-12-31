// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.exec.agg.topNBound` entry.

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[&EXEC_AGG_TOP_N_BOUND];

/// A top-N ordered first by a grouped aggregate's value hands the
/// aggregate its bound, tested before the aggregate decodes its groups'
/// keys.
pub static EXEC_AGG_TOP_N_BOUND: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.agg.topNBound",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal: an `ORDER BY ... LIMIT` whose first sort key is a 64-bit integer value of \
          the grouped aggregate directly below it (such as `count(*)`, through projections of \
          columns and literals) hands the aggregate the first key of the last row it keeps. The \
          aggregate tests each output batch's values against it before it decodes the keys, \
          so groups that cannot be among the rows kept are not decoded or handed on. Results \
          are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

#[cfg(test)]
mod tests {
    use super::EXEC_AGG_TOP_N_BOUND;
    use crate::config::{Config, ConfigValue};

    #[test]
    fn defaults_on_and_parses() {
        let mut c = Config::new();
        let get = |c: &Config| c.get(&EXEC_AGG_TOP_N_BOUND).and_then(ConfigValue::as_bool);
        assert_eq!(get(&c), Some(true));
        c.set("krishiv.exec.agg.topNBound", "false").unwrap();
        assert_eq!(get(&c), Some(false));
        assert!(c.set("krishiv.exec.agg.topNBound", "maybe").is_err());
    }
}
