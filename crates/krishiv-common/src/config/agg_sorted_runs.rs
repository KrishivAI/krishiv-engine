// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.exec.agg.sortedRuns` entry.

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[&EXEC_AGG_SORTED_RUNS];

/// A grouped aggregate over a Parquet scan whose row groups hold disjoint
/// key ranges aggregates each key's run of rows as it streams by.
pub static EXEC_AGG_SORTED_RUNS: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.agg.sortedRuns",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal: a grouped aggregate run as one breaker (one phase, or its two phases \
          fused on one worker) with one integer key read straight from a Parquet scan \
          (through filters and projections only) aggregates each run of equal keys as it \
          arrives when the files' cached footer statistics prove that the row groups' key \
          ranges do not overlap, and hands a run on once its row group has been read, instead \
          of holding every group in a hash table. Other keys take the hash path. Results are \
          the same either way; the order of the output rows differs. Not used under \
          `krishiv.deterministicOrder`.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.3.2",
    spark_alias: None,
};

#[cfg(test)]
mod tests {
    use super::EXEC_AGG_SORTED_RUNS;
    use crate::config::{Config, ConfigValue};

    #[test]
    fn defaults_on_and_parses() {
        let mut c = Config::new();
        let get = |c: &Config| c.get(&EXEC_AGG_SORTED_RUNS).and_then(ConfigValue::as_bool);
        assert_eq!(get(&c), Some(true));
        c.set("krishiv.exec.agg.sortedRuns", "false").unwrap();
        assert_eq!(get(&c), Some(false));
        assert!(c.set("krishiv.exec.agg.sortedRuns", "maybe").is_err());
    }
}
