// SPDX-License-Identifier: Apache-2.0
//! The query limit, table cache, checkpoint, network and agent entries.

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};
use std::borrow::Cow;
use std::time::Duration;

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &NETWORK_TIMEOUT,
    &QUERY_MAX_EXECUTION_TIME,
    &QUERY_MAX_SCAN_BYTES,
    &QUERY_MAX_CORES,
    &QUERY_MAX_QUEUED_TIME,
    &CACHE_MAX_BYTES,
    &CACHE_DEFAULT_STORAGE_LEVEL,
    &CHECKPOINT_DIR,
    &DETERMINISTIC_ORDER,
    &AGENT_GATE_BYTES,
];

/// Default network timeout.
pub static NETWORK_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.network.timeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(120))),
    doc: "No effect yet. Default timeout for network interactions between cluster processes.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: Some("spark.network.timeout"),
};

/// The longest a query may run before it is cancelled (design P2-E1 §4).
pub static QUERY_MAX_EXECUTION_TIME: ConfigEntry = ConfigEntry {
    key: "krishiv.query.maxExecutionTime",
    value_type: ValueType::Duration,
    default: None,
    doc: "The longest a query may run from the start of its execution: past it the query is \
          cancelled and fails with `KRISHIV_QUERY_TIMEOUT`. The limit is read when the query \
          starts. For a SQL script, the whole script is the query: the limit counts from its start. \
          When unset or `0`, queries run without a time limit (a statement's own deadline, \
          when it has one, still applies).",
    scope: Scope::Session,
    version_added: "0.2.0",
    spark_alias: None,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
};

/// The most bytes a query may read from storage before it is cancelled (AGN2).
pub static QUERY_MAX_SCAN_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.query.maxScanBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(0)),
    doc: "The most bytes a query may read from storage (files and object stores, and the rows a \
          Python data source returns, counted by their Arrow size; not cached results, in-memory \
          tables or the metadata read while planning; file data that planning or an earlier query \
          already holds in memory counts when a scan takes it): past it the query is cancelled and \
          fails with `KRISHIV_QUERY_SCAN_LIMIT`. The limit is read when the query starts and holds for \
          that one execution: one DataFrame collected twice at once is two queries with a limit \
          each, and each statement of a SQL script has its own (unlike \
          `krishiv.query.maxExecutionTime`, which times the whole script). Reads on this process \
          count as they happen; a remote task's reads count when the task ends. `0` is no limit.",
    scope: Scope::Session,
    version_added: "0.4.0",
    spark_alias: None,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
};

/// The most cores a query may use at once.
pub static QUERY_MAX_CORES: ConfigEntry = ConfigEntry {
    key: "krishiv.query.maxCores",
    value_type: ValueType::Int32 { min: 0 },
    default: Some(ConfigValue::Int(0)),
    doc: "The most cores a query may use at once. The query runs as on a machine with that many \
          cores: it starts fewer parallel tasks and leaves the other cores to the queries beside \
          it, so a heavy query cannot take every core from a light one. Not counted: reads from \
          storage, planning, a connector's own blocking calls and Python worker processes. The \
          limit is read when the query starts and holds for that one execution; each statement of \
          a SQL script has its own, and a task on another worker has the limit for itself. `0` is \
          no limit.",
    scope: Scope::Session,
    version_added: "0.4.0",
    spark_alias: None,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
};

/// Reserved for admission (design P2-E1 §4, contract E5).
pub static QUERY_MAX_QUEUED_TIME: ConfigEntry = ConfigEntry {
    key: "krishiv.query.maxQueuedTime",
    value_type: ValueType::Duration,
    default: None,
    doc: "Reserved: the longest a query may wait for admission before it starts. No admission \
          queue exists yet, so the value is accepted and has no effect.",
    scope: Scope::Session,
    version_added: "0.2.0",
    spark_alias: None,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
};

/// Byte cap of the session relation cache.
pub static CACHE_MAX_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.cache.maxBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(512 * MIB)),
    doc: "Most bytes cached relations (`DataFrame.cache`, `persist`) may hold in memory, per \
          session, as Arrow batches under the `relation_cache` memory pool. Materialization is \
          lazy (on first use) and all-or-nothing: when caching a relation would exceed the cap, \
          the query runs uncached instead of failing. `0` disables caching: queries always run \
          uncached.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Storage level of `cache()`, `persist()` and `CACHE TABLE`.
pub static CACHE_DEFAULT_STORAGE_LEVEL: ConfigEntry = ConfigEntry {
    key: "krishiv.cache.defaultStorageLevel",
    value_type: ValueType::Enum(&[
        "NONE",
        "DISK_ONLY",
        "DISK_ONLY_2",
        "DISK_ONLY_3",
        "MEMORY_ONLY",
        "MEMORY_ONLY_2",
        "MEMORY_ONLY_SER",
        "MEMORY_ONLY_SER_2",
        "MEMORY_AND_DISK",
        "MEMORY_AND_DISK_2",
        "MEMORY_AND_DISK_SER",
        "MEMORY_AND_DISK_SER_2",
        "OFF_HEAP",
    ]),
    default: Some(ConfigValue::String(Cow::Borrowed("MEMORY_AND_DISK"))),
    doc: "The storage level `DataFrame.cache()`, `catalog.cacheTable` and `CACHE TABLE` use \
          (`persist()` with no level too). Replication (`_2`, `_3`) is accepted and reported as \
          asked; one copy is kept.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: Some("spark.sql.defaultCacheStorageLevel"),
};

/// Directory of reliable checkpoints.
pub static CHECKPOINT_DIR: ConfigEntry = ConfigEntry {
    key: "krishiv.checkpoint.dir",
    value_type: ValueType::String,
    default: None,
    doc: "The directory `DataFrame.checkpoint()` writes its snapshot under (Spark's \
          `setCheckpointDir`). Unset: `checkpoint()` fails with `_LEGACY_ERROR_TEMP_3016`, \
          `localCheckpoint()` needs no directory. Unlike Spark, the files are deleted when the \
          checkpointed DataFrame and every frame derived from it are gone.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: Some("spark.checkpoint.dir"),
};

/// Reproducible results: one driver per pipeline.
pub static DETERMINISTIC_ORDER: ConfigEntry = ConfigEntry {
    key: "krishiv.deterministicOrder",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Make a query's result reproducible, aiming at the same bytes at any thread count (a \
          float sum under a window, a sort-merge join or a very large grouping can still differ, \
          because those size their buckets by the thread count). A scan \
          pipeline whose source can be split deterministically runs one driver per logical \
          partition (up to 16), morsels are dealt to them by ordinal (a block of consecutive morsels each for a sink that \
          keeps the source order), and their partial states \
          are combined in partition order, so partial states (a decimal `sum` or `avg`, whose \
          overflow can depend on the order of the merges) merge the same way and a query \
          without `ORDER BY` returns its rows in the same order on every run, byte for byte, \
          for the engine's own scans. Any other pipeline (a sink that is not lane-safe, a \
          source that reports no positions, a pushed `LIMIT`, an operator with work after its \
          input, a memory limit under 4 GiB) runs on one driver. The key hashes take a fixed \
          seed, so an operator that spills splits its rows the same way on every run. Costs \
          parallelism where it falls back to one driver: meant for reproducing a result, \
          comparing two builds, and tests. Memory pressure from other queries in the process \
          can still change when an operator spills, or whether a hash join build copies its \
          rows into blocks as they arrive, and so the order of what it returns. The \
          branches of a `UNION ALL` under an operator that must see all of them (a hash join \
          probing a union) take turns in branch order, so they lose their overlap too. Off by \
          default.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.agent.gateBytes`.
pub static AGENT_GATE_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.agent.gateBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(1024 * MIB)),
    doc: "Agent mode (`krishiv sql --agent`, the REPL's agent output, MCP): a statement whose estimated \
          table scans reach this many bytes is not run; the answer is the estimate and the plan \
          outline, and the caller repeats it with `--allow-heavy` to run it anyway. A statement whose \
          tables report no statistics runs. 0 turns the gate off.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};
