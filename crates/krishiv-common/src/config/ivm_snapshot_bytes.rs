// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.ivm.snapshotBytesPerEpoch` entry: how much of each table one step of a view's first refresh reads.

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[&IVM_SNAPSHOT_BYTES_PER_EPOCH];

/// `krishiv.ivm.snapshotBytesPerEpoch`.
pub static IVM_SNAPSHOT_BYTES_PER_EPOCH: ConfigEntry = ConfigEntry {
    key: "krishiv.ivm.snapshotBytesPerEpoch",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(1 << 30)),
    doc: "The first refresh of an incrementally maintained view, and every recompute of its \
          state, reads its source tables in steps of at most this many bytes of data files per \
          table, and at least one file. Each step saves its state, so memory holds the changes \
          of one step at a time, and a refresh that a crash or a cancel ended goes on after its \
          last step. The view's table is written once, after the last step. `0` reads the \
          tables in one step, and so does a source that cannot tell the sizes of its files.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

#[cfg(test)]
mod tests {
    use super::IVM_SNAPSHOT_BYTES_PER_EPOCH;
    use crate::config::{Config, ConfigValue};

    #[test]
    fn has_a_default_and_parses_sizes() {
        let mut c = Config::new();
        let entry = &IVM_SNAPSHOT_BYTES_PER_EPOCH;
        assert_eq!(c.get(entry), Some(&ConfigValue::Size(1 << 30)));
        for (text, bytes) in [("0", 0), ("64m", 64 << 20)] {
            c.set(entry.key, text).unwrap();
            assert_eq!(c.get(entry), Some(&ConfigValue::Size(bytes)));
        }
        assert!(c.set(entry.key, "-1").is_err());
    }
}
