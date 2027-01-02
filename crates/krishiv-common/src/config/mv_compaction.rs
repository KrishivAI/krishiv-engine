// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.mv.compactAfterFiles` entry: when the small files of a
//! materialized view's table are merged.

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[&MV_COMPACT_AFTER_FILES];

/// `krishiv.mv.compactAfterFiles`.
pub static MV_COMPACT_AFTER_FILES: ConfigEntry = ConfigEntry {
    key: "krishiv.mv.compactAfterFiles",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(32)),
    doc: "The number of small files (under 64 MiB of live rows) in a materialized view's table \
          from which a refresh that wrote the table also merges some of them. Each refresh merges \
          at most once, files of similar size and at most 512 MiB of them, sorted by the view's \
          key, after its own commit. A merge that fails is logged as a warning and tried again \
          after a later refresh. `0` turns the merges off.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

#[cfg(test)]
mod tests {
    use super::MV_COMPACT_AFTER_FILES;
    use crate::config::{Config, ConfigValue};

    #[test]
    fn defaults_to_32_files_and_parses() {
        let mut c = Config::new();
        let get = |c: &Config| c.get(&MV_COMPACT_AFTER_FILES).and_then(ConfigValue::as_int);
        assert_eq!(get(&c), Some(32));
        c.set("krishiv.mv.compactAfterFiles", "0").unwrap();
        assert_eq!(get(&c), Some(0));
        assert!(c.set("krishiv.mv.compactAfterFiles", "many").is_err());
    }
}
