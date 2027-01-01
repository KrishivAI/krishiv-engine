// SPDX-License-Identifier: Apache-2.0
//! The config entries of the at-scale runtime Bloom tiers (gap ledger §4
//! item 13, study 36 §4.4): `atScale` and the memory tier; and of runtime
//! filter targets through join key equalities (`equatedSites`); residual bounds; the small-table wait.

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &RUNTIME_FILTER_BLOOM_AT_SCALE,
    &RUNTIME_FILTER_BLOOM_MEMORY_TIER,
    &RUNTIME_FILTER_EQUATED_SITES,
    &RUNTIME_FILTER_PREDICATE_TRANSFER,
    &RUNTIME_FILTER_RESIDUAL_BOUNDS,
    &RUNTIME_FILTER_SMALL_TABLE_WAIT,
    &DPP_ENABLED,
    &DPP_REUSE_BROADCAST_ONLY,
    &EXCHANGE_REUSE,
];

/// `krishiv.runtimeFilter.bloom.atScale`: larger runtime Bloom filters for scans far larger than the build.
pub static RUNTIME_FILTER_BLOOM_AT_SCALE: ConfigEntry = ConfigEntry {
    key: "krishiv.runtimeFilter.bloom.atScale",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "A join whose probe-side scan is estimated at least 20 times its build plans its runtime Bloom filter with \
          caps of 20,000,000 keys and 32 MiB instead of `krishiv.runtimeFilter.bloom.maxItems` and \
          `krishiv.runtimeFilter.bloom.maxBytes`, when those are lower (larger builds can get more under \
          `krishiv.runtimeFilter.bloom.memoryTier`). A cap set explicitly still binds unless this key is also set \
          explicitly to true. Results do not change.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.0",
    spark_alias: None,
};

/// `krishiv.runtimeFilter.bloom.memoryTier`: Bloom caps from the memory limit for scans far larger than the build.
pub static RUNTIME_FILTER_BLOOM_MEMORY_TIER: ConfigEntry = ConfigEntry {
    key: "krishiv.runtimeFilter.bloom.memoryTier",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "A join whose build is estimated past the 20,000,000 keys of `krishiv.runtimeFilter.bloom.atScale`, \
          under a probe-side scan estimated at least 8 times it, plans its runtime Bloom filter with a size cap \
          of 1/64 of the query memory limit (`krishiv.memory.limit`, or `krishiv.session.memoryLimit` \
          when lower) and a key cap of the keys that size holds at the filter's false-positive rate. It applies \
          only while `krishiv.runtimeFilter.bloom.atScale` is on. Results do not change.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Robust Predicate Transfer (F-39, E28): filters passed in both directions
/// over a tree of equi-joins before the joins run.
pub static RUNTIME_FILTER_PREDICATE_TRANSFER: ConfigEntry = ConfigEntry {
    key: "krishiv.runtimeFilter.predicateTransfer",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Before the joins of a query run, read the join keys of its tables once more and pass runtime filters \
          over the tree of equi-joins in both directions, so that a table is also filtered by tables it is not \
          joined to directly and a build side by its probe side. Costs extra reads of key columns; helps when \
          join order estimates are weak. Queries that run in one process only; needs \
          `krishiv.runtimeFilter.enabled`. Results do not change.",
    scope: Scope::Session,
    group: ConfigGroup::General,
    settable_by: SettableBy::Admin,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.runtimeFilter.equatedSites`: runtime filters also reach scans through inner-join key equalities.
pub static RUNTIME_FILTER_EQUATED_SITES: ConfigEntry = ConfigEntry {
    key: "krishiv.runtimeFilter.equatedSites",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "A runtime filter on a join key also targets the scans of the columns an inner equi-join below \
          equates with it (a key pair of two plain columns of one type), as on the key's own scan: for \
          `a.k = b.k` below, a filter on `b.k` also filters `a.k` at `a`'s scan. Results do not change.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.0",
    spark_alias: None,
};

/// `krishiv.runtimeFilter.residualBounds` (design P3-0.3.1 D2).
pub static RUNTIME_FILTER_RESIDUAL_BOUNDS: ConfigEntry = ConfigEntry {
    key: "krishiv.runtimeFilter.residualBounds",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "An inner, semi or right hash join whose condition also compares a probe-side scan column with \
          a build column (`p < b`, `p <= b`, `p > b`, `p >= b`, numeric, date or timestamp) publishes the \
          build's largest (or smallest) value of that column as a runtime filter: the scan then drops the \
          rows no build row can match (`p <= max(b)`) before the join. Results do not change.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// `krishiv.runtimeFilter.smallTableWait` (study 59, lever W).
pub static RUNTIME_FILTER_SMALL_TABLE_WAIT: ConfigEntry = ConfigEntry {
    key: "krishiv.runtimeFilter.smallTableWait",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "A scan of a table estimated at 1,000,000 rows or fewer starts after the join build whose runtime \
          filter it receives when that build only reads the same table and filters it to at most a tenth \
          of the table's estimated rows (a dimension filtered twice, as in TPC-DS q02): the wait is one \
          scan of a small table. Off, such a scan waits only for a build at least 1,000 times smaller, and otherwise \
          applies the filter only to the rows it reads after the build ends. Results do not change.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.3.1",
    spark_alias: None,
};

/// `krishiv.sql.optimizer.dynamicPartitionPruning.enabled` (VS-1 note §4
/// item 2): with the two below, whether a runtime filter on a partition
/// column is Spark's dynamic partition pruning filter.
pub static DPP_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.optimizer.dynamicPartitionPruning.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Spark's dynamic partition pruning. A runtime filter on a partition column that Spark would \
          plan as a dynamic partition pruning filter (a broadcast build hinted on its side only, with a \
          selective filter) skips the partitions it drops even when a cast in the scan could raise on \
          their rows, as Spark never reads them. Off, such a scan reads every partition its static \
          filters keep. Other runtime filters are not affected.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.optimizer.dynamicPartitionPruning.enabled"),
};

/// `krishiv.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly`.
pub static DPP_REUSE_BROADCAST_ONLY: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Spark's dynamic partition pruning only from a reused broadcast. Krishiv plans no \
          separate pruning subquery: off, no runtime filter counts as Spark's dynamic partition \
          pruning filter.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly"),
};

/// `krishiv.sql.exchange.reuse`.
pub static EXCHANGE_REUSE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.exchange.reuse",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Spark's exchange reuse. Krishiv reads it only for dynamic partition pruning: off, no \
          broadcast is reused, so no runtime filter counts as Spark's dynamic partition pruning filter.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.exchange.reuse"),
};

#[cfg(test)]
mod tests {
    use super::{
        DPP_ENABLED, DPP_REUSE_BROADCAST_ONLY, EXCHANGE_REUSE, RUNTIME_FILTER_EQUATED_SITES,
        RUNTIME_FILTER_PREDICATE_TRANSFER, RUNTIME_FILTER_RESIDUAL_BOUNDS,
        RUNTIME_FILTER_SMALL_TABLE_WAIT,
    };
    use crate::config::{Config, ConfigValue};

    #[test]
    fn equated_sites_default_on_and_parse() {
        let mut c = Config::new();
        let get = |c: &Config| {
            c.get(&RUNTIME_FILTER_EQUATED_SITES)
                .and_then(ConfigValue::as_bool)
        };
        assert_eq!(get(&c), Some(true));
        c.set("krishiv.runtimeFilter.equatedSites", "false")
            .unwrap();
        assert_eq!(get(&c), Some(false));
        assert!(
            c.set("krishiv.runtimeFilter.equatedSites", "often")
                .is_err()
        );
    }

    #[test]
    fn residual_bounds_default_on_and_parse() {
        let mut c = Config::new();
        let get = |c: &Config| {
            c.get(&RUNTIME_FILTER_RESIDUAL_BOUNDS)
                .and_then(ConfigValue::as_bool)
        };
        assert_eq!(get(&c), Some(true));
        c.set("krishiv.runtimeFilter.residualBounds", "false")
            .unwrap();
        assert_eq!(get(&c), Some(false));
        assert!(
            c.set("krishiv.runtimeFilter.residualBounds", "often")
                .is_err()
        );
    }

    #[test]
    fn predicate_transfer_default_off_and_parse() {
        let mut c = Config::new();
        let get = |c: &Config| {
            c.get(&RUNTIME_FILTER_PREDICATE_TRANSFER)
                .and_then(ConfigValue::as_bool)
        };
        assert_eq!(get(&c), Some(false));
        c.set("krishiv.runtimeFilter.predicateTransfer", "true")
            .unwrap();
        assert_eq!(get(&c), Some(true));
        assert!(
            c.set("krishiv.runtimeFilter.predicateTransfer", "often")
                .is_err()
        );
    }

    #[test]
    fn small_table_wait_default_on_and_parse() {
        let mut c = Config::new();
        let get = |c: &Config| {
            c.get(&RUNTIME_FILTER_SMALL_TABLE_WAIT)
                .and_then(ConfigValue::as_bool)
        };
        assert_eq!(get(&c), Some(true));
        c.set("krishiv.runtimeFilter.smallTableWait", "false")
            .unwrap();
        assert_eq!(get(&c), Some(false));
    }

    #[test]
    fn dpp_entries_default_on_and_take_spark_keys() {
        let mut c = Config::new();
        for (e, spark) in [
            (
                &DPP_ENABLED,
                "spark.sql.optimizer.dynamicPartitionPruning.enabled",
            ),
            (
                &DPP_REUSE_BROADCAST_ONLY,
                "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly",
            ),
            (&EXCHANGE_REUSE, "spark.sql.exchange.reuse"),
        ] {
            assert_eq!(c.get(e).and_then(ConfigValue::as_bool), Some(true));
            c.set(spark, "false").unwrap();
            assert_eq!(c.get(e).and_then(ConfigValue::as_bool), Some(false));
            assert!(c.set(e.key, "often").is_err());
        }
    }

    #[test]
    fn dpp_entries_set_by_krishiv_key() {
        for (e, key) in [
            (
                &DPP_ENABLED,
                "krishiv.sql.optimizer.dynamicPartitionPruning.enabled",
            ),
            (
                &DPP_REUSE_BROADCAST_ONLY,
                "krishiv.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly",
            ),
            (&EXCHANGE_REUSE, "krishiv.sql.exchange.reuse"),
        ] {
            assert_eq!(e.key, key);
            let mut c = Config::new();
            c.set(key, "false").unwrap();
            assert_eq!(
                c.get(e).and_then(ConfigValue::as_bool),
                Some(false),
                "{key}"
            );
        }
    }
}
