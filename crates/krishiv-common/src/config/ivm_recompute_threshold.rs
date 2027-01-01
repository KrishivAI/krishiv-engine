// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.ivm.recomputeThreshold.*` entries: how much of its sources may change before a view with
//! `INCREMENTAL AUTO` is recomputed (design `0.4-ivm-shared-state-cost.md` S1).

use super::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &IVM_RECOMPUTE_THRESHOLD_MIXED,
    &IVM_RECOMPUTE_THRESHOLD_DIMENSION,
];

/// `krishiv.ivm.recomputeThreshold.mixedPercent`.
pub static IVM_RECOMPUTE_THRESHOLD_MIXED: ConfigEntry = ConfigEntry {
    key: "krishiv.ivm.recomputeThreshold.mixedPercent",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(30)),
    doc: "A refresh of a materialized view with `INCREMENTAL AUTO` recomputes the view, and \
          records the reason `cost_model_full`, when the changes since the last refresh are \
          estimated to rewrite more than this percentage of the rows its query reads, and the \
          largest source changed. An updated row counts as one removed and one added row, and \
          100 percent is every row removed and added again. An unknown number of changed rows \
          never causes a recompute.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.ivm.recomputeThreshold.dimensionPercent`.
pub static IVM_RECOMPUTE_THRESHOLD_DIMENSION: ConfigEntry = ConfigEntry {
    key: "krishiv.ivm.recomputeThreshold.dimensionPercent",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(80)),
    doc: "As `krishiv.ivm.recomputeThreshold.mixedPercent`, for a refresh in which the largest \
          source of the view did not change: only smaller tables joined to it did.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

#[cfg(test)]
mod tests {
    use super::{IVM_RECOMPUTE_THRESHOLD_DIMENSION, IVM_RECOMPUTE_THRESHOLD_MIXED};
    use crate::config::{Config, ConfigValue};

    #[test]
    fn percentages_have_defaults_and_are_positive() {
        let mut c = Config::new();
        for (entry, default) in [
            (&IVM_RECOMPUTE_THRESHOLD_MIXED, 30),
            (&IVM_RECOMPUTE_THRESHOLD_DIMENSION, 80),
        ] {
            assert_eq!(c.get(entry), Some(&ConfigValue::Int(default)));
            c.set(entry.key, "250").unwrap();
            assert_eq!(c.get(entry), Some(&ConfigValue::Int(250)));
            for wrong in ["0", "-1", "0.3"] {
                assert!(c.set(entry.key, wrong).is_err(), "{} = {wrong}", entry.key);
            }
        }
    }
}
