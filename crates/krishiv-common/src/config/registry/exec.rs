// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.exec.*` entries: batch and partition sizes, aggregate, join and sort execution.

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &TARGET_PARTITION_BYTES,
    &EXEC_BATCH_SIZE,
    &EXEC_AGG_ROW_LAYOUT,
    &EXEC_DEBUG_PLAN_ROUND_TRIP,
    &EXEC_JOIN_BUILD_SIDE,
    &EXEC_SORT_HASH_BUCKETS,
    &EXEC_JOIN_RADIX_BITS,
    &EXEC_JOIN_SHARED_BROADCAST_BYTES,
    &EXEC_SEED,
    &LATE_FETCH_MAX_ROWS,
];

/// Target partition size, to replace a fixed shuffle partition count; read by nothing yet.
pub static TARGET_PARTITION_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.targetPartitionBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(128 * MIB)),
    doc: "Target size of an exchange partition. Nothing reads it yet: the value is accepted \
          and has no effect. File scans are split by `spark.sql.files.maxPartitionBytes`.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Rows per execution batch.
pub static EXEC_BATCH_SIZE: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.batchSize",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(4096)),
    doc: "Rows per batch passed between operators. Operators do about a millisecond of work \
          per batch, so the scheduler can switch tasks between batches.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Grouped aggregation in the row layout with radix-partitioned tables
/// (P2-T159).
pub static EXEC_AGG_ROW_LAYOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.agg.rowLayout",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal: grouped aggregations keep their keys as fixed-width rows in \
          radix-partitioned tables and merge the partitions in parallel. Results are the \
          same either way; aggregations with nested or dictionary keys \
          keep the columnar path.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Serialize-through mode (P2-T173, design P2-T171 section 8.1 phase C).
pub static EXEC_DEBUG_PLAN_ROUND_TRIP: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.debug.planRoundTrip",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Internal, for tests: every query's physical plan is encoded to the \
          `krishiv.plan.v1` wire format and decoded again before it runs, as a worker \
          would receive it. A plan the format cannot carry, or one that decodes to a \
          different plan, fails the query. Results are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Hash joins build the smaller input of a semi, anti or left outer join
/// (P2-T166).
pub static EXEC_JOIN_BUILD_SIDE: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.join.buildSide",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal: a semi, anti or left outer join whose right input is estimated much \
          larger than its left builds its hash table from the left input (a right semi, \
          right anti or right outer join). Results are the same either way; false keeps \
          Spark's side (the right input).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Hash buckets of a sort below a window (P2-T055).
pub static EXEC_SORT_HASH_BUCKETS: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.sort.hashBuckets",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Internal: the sort below a window with a PARTITION BY splits its rows into buckets by \
          the hash of the partitioning keys and sorts, merges and evaluates the buckets in \
          parallel. Results are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Level-0 radix partitions of a row-layout hash join build (P2-T158).
pub static EXEC_JOIN_RADIX_BITS: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.join.radixBits",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(3)),
    doc: "Internal: a row-layout hash join build splits its rows into 2^bits partitions by \
          the top bits of the key hash (3 to 6) and indexes them in parallel. Results are \
          the same for every value.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// The most one query's shared broadcast tables may hold on a worker
/// (P2-T177 unit 3, row 30c (b)).
pub static EXEC_JOIN_SHARED_BROADCAST_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.join.sharedBroadcastBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(0)),
    doc: "Bytes the broadcast join tables one query shares among its tasks on a worker may \
          hold; 0 sets no cap beyond the query's memory. A shared build that grows past it \
          stops, and each task of the query builds its own table from the broadcast rows \
          instead, spilling as needed. A cap below the query's memory avoids the spill of the query's \
          other memory that precedes that fallback when the table does not fit.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// The seed of deterministic execution (tests and the golden harness).
pub static EXEC_SEED: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.seed",
    value_type: ValueType::Int,
    default: None,
    doc: "Internal, for tests: seeds the key hashes of grouped aggregations and joins and \
          the order in which scan morsels are claimed, and runs aggregations in their \
          deterministic mode, so that the order of groups and of unordered `LIMIT` rows is \
          the same on every run. Unset, each query draws a random seed.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.exec.lateFetch.maxRows`.
pub static LATE_FETCH_MAX_ROWS: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.lateFetch.maxRows",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(50)),
    doc: "Most rows (limit plus offset) an ORDER BY ... LIMIT over a file scan may rank while \
          reading only the sort keys and filter columns, fetching the other columns for the rows \
          kept; 0 turns it off. Results are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};
