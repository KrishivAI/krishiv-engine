// SPDX-License-Identifier: Apache-2.0
//! The config entries. Add new entries here and to [`REGISTRY`].

use super::registry_join::{
    EXEC_COALESCE_INPUT, EXEC_DATAFLOW_SCHEDULING, EXEC_JOIN_DIRECT_INDEX,
    EXEC_JOIN_FUSE_PROBE_SELECT, EXEC_JOIN_IDLE_SPILL_AFTER, EXEC_JOIN_ROW_LAYOUT,
    EXEC_JOIN_SMJ_BUFFER_BYTES, EXEC_JOIN_STRATEGY, SQL_ASOF_JOIN_ENABLED,
    SQL_SORT_MERGE_ASOF_JOIN_ENABLED,
};
use std::borrow::Cow;
use std::time::Duration;

use super::{
    ConfigEntry, ConfigValue, Scope, SettableBy, ValueType,
    agg_output_filter::EXEC_AGG_OUTPUT_FILTER, agg_sorted_runs::EXEC_AGG_SORTED_RUNS,
    agg_top_n_bound::EXEC_AGG_TOP_N_BOUND, build_projection::EXEC_JOIN_BUILD_PROJECTION,
    direct_keys::EXEC_AGG_DIRECT_KEYS, distinct_count::EXEC_AGG_DISTINCT_COUNT_AT_MERGE,
    ivm_late_retraction::IVM_LATE_RETRACTION, join_cost::JOIN_COST,
    partition_types::LEGACY_SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION,
    scan_instance::EXEC_SCAN_INSTANCE_PROJECTION,
};

mod python;
pub use python::{
    ARROW_MAX_RECORDS_PER_BATCH, ARROW_PYSPARK_VALIDATE_SCHEMA, PYTHON_UDF_ARROW_ENABLED,
    PYTHON_UDF_THREADS, PYTHON_UDTF_ARROW_ENABLED, PYTHON_WORKER_ALLOW_FORK,
    PYTHON_WORKER_EXECUTABLES, PYTHON_WORKER_IDLE_TIMEOUT, PYTHON_WORKER_MAX_PER_SESSION,
    PYTHON_WORKER_MAX_PER_TENANT, PYTHON_WORKER_MAX_TOTAL, PYTHON_WORKER_MEMORY_LIMIT,
    PYTHON_WORKER_TENANT_MEMORY_LIMIT, UDF_SANDBOX,
};
mod access;
mod advisor;
mod connect_client;
mod lakehouse;
mod optimizer;
mod result_cache;
mod runtime_filter;
mod runtime_filter_bloom;
mod server;
mod sql_session;
mod ui_embed;
pub use access::{
    ACCESS_EXTERNAL_ENDPOINT, ACCESS_EXTERNAL_SECURABLES, ACCESS_EXTERNAL_TIMEOUT,
    ACCESS_EXTERNAL_TOKEN, ACCESS_PROVIDER, IO_EGRESS_ALLOWED_CIDRS, IO_EGRESS_PRIVATE_ADDRESSES,
    IO_EGRESS_PROXY,
};
pub use advisor::{
    ADVISOR_ENABLED, ADVISOR_MAX_HINTS, ADVISOR_MEMORY_WAIT_FACTOR, ADVISOR_MEMORY_WAIT_MIN_TIME,
    ADVISOR_MISSING_STATS_MIN_Q_ERROR, ADVISOR_MISSING_STATS_MIN_ROWS,
    ADVISOR_RUNTIME_FILTER_MIN_DROP_PERCENT, ADVISOR_RUNTIME_FILTER_MIN_PROBE_ROWS,
    ADVISOR_SKEW_FACTOR, ADVISOR_SKEW_MIN_ROWS, ADVISOR_SKEW_MIN_TIME, ADVISOR_SPILL_MIN_BYTES,
    ADVISOR_SPILL_MIN_PERCENT,
};
pub use connect_client::{
    ARROW_PYSPARK_SELF_DESTRUCT_ENABLED, ARROW_USE_LARGE_VAR_TYPES,
    LOCAL_RELATION_BATCH_OF_CHUNKS_SIZE_BYTES, LOCAL_RELATION_CACHE_THRESHOLD,
    LOCAL_RELATION_CHUNK_SIZE_BYTES, LOCAL_RELATION_CHUNK_SIZE_ROWS, LOCAL_RELATION_SIZE_LIMIT,
    PANDAS_CONVERT_TO_ARROW_ARRAY_SAFELY, PANDAS_INFER_DICT_AS_MAP, PANDAS_STRUCT_HANDLING_MODE,
    PYSPARK_INFER_NESTED_DICT_AS_STRUCT, PYSPARK_LEGACY_INFER_ARRAY_FROM_FIRST,
    PYSPARK_LEGACY_INFER_MAP_FROM_FIRST, PYSPARK_PLOTTING_MAX_ROWS, REPL_EAGER_EVAL_ENABLED,
    REPL_EAGER_EVAL_MAX_NUM_ROWS, REPL_EAGER_EVAL_TRUNCATE, SQL_TIMESTAMP_TYPE,
};
pub use lakehouse::{
    CATALOG_DELEGATION_MAX_DISTINCT_EXCHANGES_PER_MINUTE,
    CATALOG_DELEGATION_MAX_EXCHANGES_PER_MINUTE, CATALOG_MAX_COLUMNS, CATALOG_MAX_METADATA_BYTES,
    CATALOG_REQUEST_TIMEOUT, CATALOG_VENDED_DEFAULT_TTL, CATALOG_VENDED_MAX_ENTRIES,
    DELTA_LOG_THREADS, DELTA_MAX_COMMIT_ATTEMPTS, DELTA_SNAPSHOT_CACHE_MAX_BYTES,
    ICEBERG_COMMIT_MAX_INTERVENING, ICEBERG_MANIFEST_CACHE_BYTES, ICEBERG_WRITE_MAX_OPEN_FILES,
    ICEBERG_WRITE_STATISTICS_ENABLED, WRITE_COMMIT_RETRY_TIMEOUT, WRITE_IDEMPOTENCY_KEY,
};
pub use optimizer::{
    DERIVED_KEYS_ABOVE, DISCOVER_KEYS, DISCOVER_KEYS_TIMEOUT, EXPERIMENTAL_GROUP_KEY_CODE_FORCE,
    GROUP_KEY_CODE, GROUP_KEY_CODE_MULTI_DIMENSION, JOIN_PRUNE_FIRST, LATE_PAYLOAD_JOIN,
    PAYLOAD_ABOVE_AGGREGATE, PRESERVED_SIDE_SEMI_JOIN, ROLLUP_FINALIZE_PER_SET, ROLLUP_FROM_PARENT,
    SEMI_ANTI_JOIN_ORDER, SEMI_JOIN_THROUGH_JOIN, SHARE_FILTERED_SCANS, SHARE_LITERAL_INSTANCES,
    SHARE_REPEATED_SUBTREES, SUBQUERY_AS_WINDOW,
};
pub use result_cache::{RESULT_CACHE_ENABLED, RESULT_CACHE_MAX_BYTES, RESULT_CACHE_TTL};
pub use runtime_filter::{
    RUNTIME_FILTER_ADAPTIVE_MAX_PASS_PERCENT, RUNTIME_FILTER_ADAPTIVE_MIN_ROWS,
    RUNTIME_FILTER_BLOOM_ENABLED, RUNTIME_FILTER_BLOOM_MAX_BYTES, RUNTIME_FILTER_BLOOM_MAX_ITEMS,
    RUNTIME_FILTER_BLOOM_MIN_APPLICATION_ROWS, RUNTIME_FILTER_ENABLED,
    RUNTIME_FILTER_EXACT_SET_MAX_VALUES, RUNTIME_FILTER_IN_LIST_MAX_VALUES,
};
pub use runtime_filter_bloom::{
    RUNTIME_FILTER_BLOOM_AT_SCALE, RUNTIME_FILTER_BLOOM_MEMORY_TIER, RUNTIME_FILTER_EQUATED_SITES,
    RUNTIME_FILTER_RESIDUAL_BOUNDS, RUNTIME_FILTER_SMALL_TABLE_WAIT,
};
// Every public item of `server` is a config entry (Connect, Flight SQL, server).
pub use server::*;
pub use sql_session::{
    ANSI_ENABLED, CTE_PRECEDENCE_POLICY, IO_JSON_EXACT_STRINGS, IO_JSON_SURROGATES,
    IO_PARQUET_IGNORE_VARIANT_ANNOTATION, IO_PARQUET_INFER_EMPTY_FILES,
    IO_PARQUET_VARIANT_ANNOTATE, IO_TEXT_COMPRESSION_SUFFIXES, IO_TEXT_INFER_TIME,
    IO_TEXT_JAVA_CHARSETS, IO_TEXT_SECOND_OFFSETS, IO_TEXT_TIME_NANOS, MAP_KEY_DEDUP_POLICY,
    SCHEMA_LEVEL_COLLATIONS_ENABLED, SESSION_TIME_ZONE, SQL_DEFAULT_PATH, SQL_PATH_ENABLED,
    STORE_ASSIGNMENT_POLICY, TIME_TRAVEL_AT_SYNTAX_ENABLED, TIME_TYPE,
};
pub use ui_embed::{
    UI_ALLOWED_HOSTS, UI_ALLOWED_ORIGINS, UI_EMBED_HIDE_ATTRIBUTION, UI_EMBED_LINK_TTL,
};

const MIB: u64 = 1024 * 1024;

/// Every registered entry. Order is irrelevant; docs sort by key.
pub static REGISTRY: &[&ConfigEntry] = &[
    &ANSI_ENABLED,
    &SQL_TIMESTAMP_TYPE,
    &PANDAS_STRUCT_HANDLING_MODE,
    &REPL_EAGER_EVAL_ENABLED,
    &REPL_EAGER_EVAL_MAX_NUM_ROWS,
    &REPL_EAGER_EVAL_TRUNCATE,
    &PYSPARK_PLOTTING_MAX_ROWS,
    &LOCAL_RELATION_CACHE_THRESHOLD,
    &LOCAL_RELATION_SIZE_LIMIT,
    &LOCAL_RELATION_CHUNK_SIZE_ROWS,
    &LOCAL_RELATION_CHUNK_SIZE_BYTES,
    &LOCAL_RELATION_BATCH_OF_CHUNKS_SIZE_BYTES,
    &PANDAS_CONVERT_TO_ARROW_ARRAY_SAFELY,
    &PANDAS_INFER_DICT_AS_MAP,
    &PYSPARK_INFER_NESTED_DICT_AS_STRUCT,
    &PYSPARK_LEGACY_INFER_ARRAY_FROM_FIRST,
    &PYSPARK_LEGACY_INFER_MAP_FROM_FIRST,
    &ARROW_USE_LARGE_VAR_TYPES,
    &ARROW_PYSPARK_SELF_DESTRUCT_ENABLED,
    &SESSION_TIME_ZONE,
    &IO_TEXT_TIME_NANOS,
    &IO_TEXT_INFER_TIME,
    &TIME_TYPE,
    &IO_TEXT_COMPRESSION_SUFFIXES,
    &IO_TEXT_JAVA_CHARSETS,
    &IO_JSON_EXACT_STRINGS,
    &IO_JSON_SURROGATES,
    &IO_PARQUET_INFER_EMPTY_FILES,
    &IO_PARQUET_VARIANT_ANNOTATE,
    &IO_PARQUET_IGNORE_VARIANT_ANNOTATION,
    &IO_TEXT_SECOND_OFFSETS,
    &SQL_PATH_ENABLED,
    &SCHEMA_LEVEL_COLLATIONS_ENABLED,
    &TIME_TRAVEL_AT_SYNTAX_ENABLED,
    &SQL_DEFAULT_PATH,
    &STORE_ASSIGNMENT_POLICY,
    &CTE_PRECEDENCE_POLICY,
    &MAP_KEY_DEDUP_POLICY,
    &AUTO_BROADCAST_JOIN_THRESHOLD,
    &TARGET_PARTITION_BYTES,
    &EXEC_BATCH_SIZE,
    &EXEC_AGG_ROW_LAYOUT,
    &EXEC_AGG_DIRECT_KEYS,
    &EXEC_AGG_DISTINCT_COUNT_AT_MERGE,
    &EXEC_AGG_OUTPUT_FILTER,
    &EXEC_AGG_SORTED_RUNS,
    &EXEC_AGG_TOP_N_BOUND,
    &EXEC_DEBUG_PLAN_ROUND_TRIP,
    &EXEC_JOIN_ROW_LAYOUT,
    &EXEC_JOIN_DIRECT_INDEX,
    &EXEC_JOIN_BUILD_SIDE,
    &EXEC_JOIN_BUILD_PROJECTION,
    &EXEC_SCAN_INSTANCE_PROJECTION,
    &EXEC_JOIN_RADIX_BITS,
    &EXEC_JOIN_STRATEGY,
    &EXEC_JOIN_SMJ_BUFFER_BYTES,
    &EXEC_JOIN_SHARED_BROADCAST_BYTES,
    &EXEC_JOIN_FUSE_PROBE_SELECT,
    &EXEC_COALESCE_INPUT,
    &EXEC_DATAFLOW_SCHEDULING,
    &EXEC_JOIN_IDLE_SPILL_AFTER,
    &SQL_ASOF_JOIN_ENABLED,
    &SQL_SORT_MERGE_ASOF_JOIN_ENABLED,
    &EXEC_SEED,
    &EXEC_SORT_HASH_BUCKETS,
    &SHUFFLE_PARTITIONS_HINT,
    &NETWORK_TIMEOUT,
    &MEMORY_LIMIT,
    &MEMORY_RESERVATION_QUANTUM,
    &MEMORY_SPILL_WAIT_TIMEOUT,
    &MEMORY_ABORT_RELEASE_TIMEOUT,
    &MEMORY_SPILL_SCRATCH_RESERVE,
    &MEMORY_RESIDENT_GUARD,
    &MEMORY_RELEASE_AT_QUERY_END,
    &SESSION_MEMORY_LIMIT,
    &SYSTEM_QUERIES_CAPACITY,
    &HISTORY_PATH,
    &COMPUTE_ID,
    &EVENTS_FILE_PATH,
    &EVENTS_FILE_MAX_BYTES,
    &EVENTS_FILE_MAX_FILES,
    &EVENTS_TEXT_MAX_BYTES,
    &EVENTS_QUEUE_CAPACITY,
    &ADVISOR_ENABLED,
    &ADVISOR_SPILL_MIN_PERCENT,
    &ADVISOR_SPILL_MIN_BYTES,
    &ADVISOR_MEMORY_WAIT_FACTOR,
    &ADVISOR_MEMORY_WAIT_MIN_TIME,
    &ADVISOR_SKEW_FACTOR,
    &ADVISOR_SKEW_MIN_TIME,
    &ADVISOR_SKEW_MIN_ROWS,
    &ADVISOR_MISSING_STATS_MIN_Q_ERROR,
    &ADVISOR_MISSING_STATS_MIN_ROWS,
    &ADVISOR_RUNTIME_FILTER_MIN_PROBE_ROWS,
    &ADVISOR_RUNTIME_FILTER_MIN_DROP_PERCENT,
    &ADVISOR_MAX_HINTS,
    &HISTORY_LITERALS,
    &HISTORY_MAX_BYTES,
    &UI_ENABLED,
    &UI_ALLOWED_HOSTS,
    &UI_ALLOWED_ORIGINS,
    &UI_EMBED_HIDE_ATTRIBUTION,
    &UI_EMBED_LINK_TTL,
    &SYSTEM_QUERY_TEXT_MAX_BYTES,
    &SYSTEM_QUERY_TEXT_LITERALS,
    &QUERY_MAX_EXECUTION_TIME,
    &QUERY_MAX_SCAN_BYTES,
    &QUERY_MAX_QUEUED_TIME,
    &CACHE_MAX_BYTES,
    &CACHE_DEFAULT_STORAGE_LEVEL,
    &CHECKPOINT_DIR,
    &DETERMINISTIC_ORDER,
    &RESULT_CACHE_ENABLED,
    &RESULT_CACHE_TTL,
    &RESULT_CACHE_MAX_BYTES,
    &SUBQUERY_AS_WINDOW,
    &LATE_PAYLOAD_JOIN,
    &PAYLOAD_ABOVE_AGGREGATE,
    &DISCOVER_KEYS,
    &DISCOVER_KEYS_TIMEOUT,
    &GROUP_KEY_CODE,
    &GROUP_KEY_CODE_MULTI_DIMENSION,
    &DERIVED_KEYS_ABOVE,
    &EXPERIMENTAL_GROUP_KEY_CODE_FORCE,
    &SHARE_REPEATED_SUBTREES,
    &SHARE_FILTERED_SCANS,
    &ROLLUP_FROM_PARENT,
    &ROLLUP_FINALIZE_PER_SET,
    &SHARE_LITERAL_INSTANCES,
    &SEMI_ANTI_JOIN_ORDER,
    &SEMI_JOIN_THROUGH_JOIN,
    &PRESERVED_SIDE_SEMI_JOIN,
    &JOIN_PRUNE_FIRST,
    &SPILL_DIR,
    &WORKLOAD_RESOURCE_GROUPS_FILE,
    &CONNECT_PYTHON_FUNCTIONS_CATALOG,
    &SPILL_MAX_BYTES,
    &SPILL_COMPRESSION,
    &SPILL_ZSTD_LEVEL,
    &SPILL_DROP_BEHIND_BYTES,
    &EXPERIMENTAL_IVM,
    &EXPERIMENTAL_CONNECTOR_SDK,
    &EXPERIMENTAL_UNALIGNED_CHECKPOINTS,
    &RUNTIME_FILTER_BLOOM_AT_SCALE,
    &RUNTIME_FILTER_BLOOM_MEMORY_TIER,
    &RUNTIME_FILTER_EQUATED_SITES,
    &RUNTIME_FILTER_RESIDUAL_BOUNDS,
    &RUNTIME_FILTER_SMALL_TABLE_WAIT,
    &IO_STRICT_OPTIONS,
    &FILES_MAX_PARTITION_BYTES,
    &FILES_OPEN_COST_IN_BYTES,
    &FILES_MIN_PARTITION_NUM,
    &FILES_MAX_PARTITION_NUM,
    &PARTITION_OVERWRITE_MODE,
    &FILES_COMMIT_PROTOCOL,
    &BUCKETING_MAX_BUCKETS,
    &LEAF_NODE_DEFAULT_PARALLELISM,
    &IO_MAX_CONCURRENT_REQUESTS,
    &IO_BLOCKING_THREADS,
    &DELTA_LOG_THREADS,
    &DELTA_MAX_COMMIT_ATTEMPTS,
    &DELTA_SNAPSHOT_CACHE_MAX_BYTES,
    &WRITE_COMMIT_RETRY_TIMEOUT,
    &WRITE_IDEMPOTENCY_KEY,
    &CATALOG_MAX_METADATA_BYTES,
    &ICEBERG_MANIFEST_CACHE_BYTES,
    &ICEBERG_WRITE_MAX_OPEN_FILES,
    &ICEBERG_COMMIT_MAX_INTERVENING,
    &ICEBERG_WRITE_STATISTICS_ENABLED,
    &CATALOG_MAX_COLUMNS,
    &CATALOG_REQUEST_TIMEOUT,
    &CATALOG_DELEGATION_MAX_EXCHANGES_PER_MINUTE,
    &CATALOG_DELEGATION_MAX_DISTINCT_EXCHANGES_PER_MINUTE,
    &CATALOG_VENDED_DEFAULT_TTL,
    &CATALOG_VENDED_MAX_ENTRIES,
    &IO_COALESCE_BYTES,
    &IO_COALESCE_WASTE_BYTES,
    &IO_COALESCE_WASTE_DIVISOR,
    &IO_MAX_REQUEST_BYTES,
    &IO_PREFETCH_BYTES,
    &IO_LATE_MATERIALIZATION,
    &IVM_LATE_RETRACTION,
    &IO_PARQUET_PAGE_INDEX_ENABLED,
    &IO_PARQUET_BLOOM_FILTER_ENABLED,
    &IO_PARQUET_DICTIONARY_FILTER_ENABLED,
    &IO_FOOTER_READ_BYTES,
    &IO_METADATA_CACHE_BYTES,
    &IO_CACHE_ENABLED,
    &IO_CACHE_PATH,
    &IO_LOCAL_ALLOWED_ROOTS,
    &ACCESS_PROVIDER,
    &ACCESS_EXTERNAL_ENDPOINT,
    &ACCESS_EXTERNAL_TIMEOUT,
    &ACCESS_EXTERNAL_TOKEN,
    &ACCESS_EXTERNAL_SECURABLES,
    &IO_OBJECT_STORE_ALLOWED_PREFIXES,
    &IO_EGRESS_PRIVATE_ADDRESSES,
    &IO_EGRESS_ALLOWED_CIDRS,
    &IO_EGRESS_PROXY,
    &IO_CACHE_DISK_BYTES,
    &IO_CACHE_BLOCK_BYTES,
    &IO_CACHE_MEMORY_BYTES,
    &IO_MULTIPART_PART_BYTES,
    &IO_MAX_RETRIES,
    &IO_REQUEST_TIMEOUT,
    &IO_CREDENTIALS_REFRESH_SKEW,
    &RUNTIME_FILTER_ENABLED,
    &RUNTIME_FILTER_BLOOM_ENABLED,
    &RUNTIME_FILTER_IN_LIST_MAX_VALUES,
    &RUNTIME_FILTER_EXACT_SET_MAX_VALUES,
    &RUNTIME_FILTER_BLOOM_MAX_ITEMS,
    &RUNTIME_FILTER_BLOOM_MAX_BYTES,
    &RUNTIME_FILTER_BLOOM_MIN_APPLICATION_ROWS,
    &RUNTIME_FILTER_ADAPTIVE_MAX_PASS_PERCENT,
    &RUNTIME_FILTER_ADAPTIVE_MIN_ROWS,
    &WINDOW_GROUP_LIMIT_THRESHOLD,
    &UNION_OUTPUT_PARTITIONING,
    &CONNECT_MAX_PLAN_DEPTH,
    &LATE_FETCH_MAX_ROWS,
    &CTE_RECURSION_LEVEL_LIMIT,
    &CTE_RECURSION_ROW_LIMIT,
    &LEGACY_CODING_ERROR_ACTION,
    &LEGACY_JAVA_CHARSETS,
    &LEGACY_SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION,
    &LEGACY_STATISTICAL_AGGREGATE,
    &BINARY_OUTPUT_STYLE,
    &LEGACY_TIME_PARSER_POLICY,
    &LEGACY_VIEW_SCHEMA_BINDING_MODE,
    &LEGACY_VIEW_SCHEMA_COMPENSATION,
    &METRICS_ENABLED,
    &AVRO_COMPRESSION_CODEC,
    &AVRO_DATETIME_REBASE_MODE_IN_READ,
    &AGENT_GATE_BYTES,
    &SHARE_CTE_INSTANCES,
    &EAGER_AGGREGATION,
    &PRE_AGGREGATE_EXPAND,
    &ARROW_MAX_RECORDS_PER_BATCH,
    &ARROW_PYSPARK_VALIDATE_SCHEMA,
    &PYTHON_UDF_ARROW_ENABLED,
    &PYTHON_UDTF_ARROW_ENABLED,
    &PYTHON_UDF_THREADS,
    &UDF_SANDBOX,
    &PYTHON_WORKER_EXECUTABLES,
    &PYTHON_WORKER_IDLE_TIMEOUT,
    &PYTHON_WORKER_MAX_PER_SESSION,
    &PYTHON_WORKER_MAX_TOTAL,
    &PYTHON_WORKER_MAX_PER_TENANT,
    &PYTHON_WORKER_MEMORY_LIMIT,
    &PYTHON_WORKER_TENANT_MEMORY_LIMIT,
    &PYTHON_WORKER_ALLOW_FORK,
    &JOIN_ENUMERATOR,
    &JOIN_DP_LIMIT,
    &NDV_SAMPLING_ENABLED,
    &NDV_SAMPLING_ROWS,
    &NDV_SAMPLING_TIMEOUT,
    &JOIN_COST,
    &CONNECT_PORT,
    &CONNECT_ADDRESS,
    &CONNECT_MAX_INBOUND_MESSAGE_SIZE,
    &CONNECT_KEEPALIVE_ENABLED,
    &CONNECT_KEEPALIVE_TIME,
    &CONNECT_KEEPALIVE_TIMEOUT,
    &CONNECT_SESSION_IDLE_TIMEOUT,
    &CONNECT_SESSION_MAINTENANCE_INTERVAL,
    &CONNECT_SESSION_TOMBSTONES,
    &CONNECT_SPARK_PROFILE,
    &CONNECT_MAX_SESSIONS,
    &CONNECT_MAX_SESSIONS_PER_PRINCIPAL,
    &CONNECT_MAX_OPERATIONS_PER_SESSION,
    &CONNECT_EXECUTE_AHEAD_BYTES,
    &CONNECT_EXECUTE_RETRY_BUFFER_SIZE,
    &CONNECT_EXECUTE_SENDER_MAX_STREAM_DURATION,
    &CONNECT_EXECUTE_SENDER_MAX_STREAM_SIZE,
    &CONNECT_EXECUTE_DETACHED_TIMEOUT,
    &CONNECT_EXECUTE_MAINTENANCE_INTERVAL,
    &CONNECT_EXECUTE_ABANDONED_TOMBSTONES,
    &CONNECT_MAX_RESPONSE_BYTES,
    &CONNECT_ARTIFACTS_MAX_BYTES,
    &CONNECT_ARTIFACTS_MAX_ARTIFACT_BYTES,
    &CONNECT_ARTIFACTS_MAX_TOTAL_BYTES,
    &CONNECT_MAX_CONNECTIONS,
    &CONNECT_HANDSHAKE_TIMEOUT,
    &CONNECT_HTTP2_MAX_CONCURRENT_STREAMS,
    &CONNECT_HTTP2_MAX_HEADER_LIST_BYTES,
    &CONNECT_HTTP2_MAX_PENDING_ACCEPT_RESETS,
    &SERVER_SHUTDOWN_TIMEOUT,
    &SERVER_SQL_SUBSTITUTE_ENVIRONMENT,
    &SERVER_READINESS_INTERVAL,
    &SERVER_READINESS_TIMEOUT,
    &SERVER_READINESS_FAILURE_THRESHOLD,
    &SERVER_READINESS_REQUIRED,
    &SERVER_ALLOW_CORE_DUMPS,
    &SERVER_METRICS_PUBLIC,
    &SERVER_ALLOWED_HOSTS,
    &SERVER_ROLE,
    &FLIGHT_SQL_ENABLED,
    &FLIGHT_SQL_HANDLE_TTL,
    &FLIGHT_SQL_MAX_HANDLES_PER_SESSION,
    &FLIGHT_SQL_MAX_HANDLES_PER_PRINCIPAL,
    &FLIGHT_SQL_MAX_BATCH_ROWS,
    &FLIGHT_SQL_MAX_SCHEMA_TABLES,
    &FLIGHT_SQL_METADATA_TIMEOUT,
    &FLIGHT_SQL_PROVISIONAL_TTL,
    &FLIGHT_SQL_FETCH_IDLE_TIMEOUT,
    &FLIGHT_SQL_MAX_STATEMENT_BYTES,
    &FLIGHT_SQL_MAX_COMMAND_RESULT_BYTES,
    &FLIGHT_SQL_MAX_HANDLE_BYTES_PER_PRINCIPAL,
];

/// The largest estimated join build broadcast without a hint (P2-T174
/// unit 4).
pub static AUTO_BROADCAST_JOIN_THRESHOLD: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.autoBroadcastJoinThreshold",
    value_type: ValueType::SignedSize,
    #[expect(clippy::cast_possible_wrap, reason = "10 MiB")]
    default: Some(ConfigValue::Int((10 * MIB) as i64)),
    doc: "The largest estimated size, in bytes, of a join input that is broadcast to every \
          task without a hint. A negative value turns broadcasting by size off; a \
          `BROADCAST` hint still broadcasts.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.autoBroadcastJoinThreshold"),
};

/// Target partition size, to replace a fixed shuffle partition count; read by nothing yet.
pub static TARGET_PARTITION_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.exec.targetPartitionBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(128 * MIB)),
    doc: "Target size of an exchange partition. Nothing reads it yet: the value is accepted \
          and has no effect. File scans are split by `spark.sql.files.maxPartitionBytes`.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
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
    version_added: "0.1.0",
    spark_alias: None,
};

/// `spark.sql.shuffle.partitions`, accepted as a hint only.
pub static SHUFFLE_PARTITIONS_HINT: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.shuffle.partitionsHint",
    value_type: ValueType::Int32 { min: 1 },
    default: None,
    doc: "Shuffle partition count requested by the user. Nothing reads it yet: the value is \
          accepted and has no effect.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.shuffle.partitions"),
};

/// Default network timeout.
pub static NETWORK_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.network.timeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(120))),
    doc: "Default timeout for network interactions between cluster processes.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: Some("spark.network.timeout"),
};

/// Process-wide memory limit for query execution.
pub static MEMORY_LIMIT: ConfigEntry = ConfigEntry {
    key: "krishiv.memory.limit",
    value_type: ValueType::Size,
    default: None,
    doc: "Memory available to query execution in this process: the limit of the root memory \
          pool. Operators reserve memory before allocating and spill when the limit is reached. \
          When unset: 80% of the effective memory limit (the tightest cgroup limit, else \
          physical memory), lowered so the pool plus what the process may hold beyond it (an \
          eighth of the pool and 64 MiB) leaves at least 384 MiB, but never under half of it \
          (so 512 MiB in a 1 GiB container, about 1.39 GiB in 2 GiB, 80% from about 4.4 GiB), \
          or 2 GiB where that cannot be determined. A value above that effective limit is not \
          honoured (the kernel would kill the process before the engine spills): the default is \
          used instead, with a warning. A value at or just under the effective limit is honoured \
          but leaves no room for the memory the process uses \
          outside the pool (allocator overhead, memory used without a reservation), so the \
          kernel can still kill the process: leave headroom, as the default does.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Granularity of memory reservations.
pub static MEMORY_RESERVATION_QUANTUM: ConfigEntry = ConfigEntry {
    key: "krishiv.memory.reservationQuantum",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(MIB)),
    doc: "Granularity of memory reservations: a consumer takes memory from its pools in steps \
          of this size (at most 1/64 of the smallest pool limit above it), so small reservations \
          rarely touch shared counters. Unused parts of a step are reclaimed before anything is \
          spilled. `1b` disables rounding.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// How long the memory arbitrator waits for requested spills.
pub static MEMORY_SPILL_WAIT_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.memory.spillWaitTimeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(2))),
    doc: "How long the memory arbitrator waits for a consumer asked to spill to begin spilling \
          before it gives up on it and aborts the query furthest above its fair share of memory. \
          A spill that has begun is awaited to its end.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Memory kept for spill writers' scratch buffers in every limited pool.
pub static MEMORY_SPILL_SCRATCH_RESERVE: ConfigEntry = ConfigEntry {
    key: "krishiv.memory.spillScratchReserve",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(512 * 1024)),
    doc: "Memory at the top of every limited memory pool (at most 1/8 of its limit) that only \
          spill writers' scratch buffers may use, so a full pool can still fund the spill that \
          frees it. Shared by every spill under the pool and released when each write ends. \
          `0` disables it.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.memory.releaseAtQueryEnd`.
pub static MEMORY_RELEASE_AT_QUERY_END: ConfigEntry = ConfigEntry {
    key: "krishiv.memory.releaseAtQueryEnd",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether the executor returns freed memory to the operating system once no query has \
          run for 1 s: each of its threads releases what its allocator kept from the queries \
          that ran, so an idle process does not keep the peak of its last query. It needs a \
          release hook from the program that owns the allocator (the `krishiv` CLI, the Python \
          module and the bench runner, built with mimalloc, install one); without one the \
          setting has no effect. While queries run, nothing is released for it. Read when the \
          session starts its executor.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Whether a limited memory pool spills allocator overhead (the resident-set guard).
pub static MEMORY_RESIDENT_GUARD: ConfigEntry = ConfigEntry {
    key: "krishiv.memory.residentGuard",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether the root memory pool keeps what the process holds beyond its reservations \
          (allocator overhead, memory used without a reservation) within an allowance of 1/8 of \
          the limit plus 64 MiB, by lowering the memory ordinary reservations may take so \
          operators spill. It needs a resident-set probe from the program that owns the \
          allocator: on Linux, the `krishiv` CLI and the Python module (builds with mimalloc, \
          as shipped) install one at every limit, the bench runner when started with a limit \
          below 4 GiB; on macOS and Windows, and elsewhere, the setting has no effect. In the \
          Python module the resident set includes the Python program's own memory (its \
          DataFrames, NumPy and Arrow data), so that memory lowers what queries may reserve. \
          Spill I/O and arbitration rounds whose spills are exhausted are exempt from it.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// The memory one session's queries may hold together, under the process
/// limit (design P2-E1).
pub static SESSION_MEMORY_LIMIT: ConfigEntry = ConfigEntry {
    key: "krishiv.session.memoryLimit",
    value_type: ValueType::Size,
    default: None,
    doc: "Memory the queries of one session may hold together: the limit of the session's own \
          pool under the process root (`krishiv.memory.limit` still bounds the process). A \
          request over it spills, then cancels one of the session's own queries, never another \
          session's. Fixed when the session is built. When unset, a session's queries are \
          bounded by the process limit only.",
    scope: Scope::Session,
    version_added: "0.2.0",
    spark_alias: None,
    settable_by: SettableBy::Admin,
};

/// Most `system.queries` rows one engine runtime keeps (design P2-E1 §5).
pub static SYSTEM_QUERIES_CAPACITY: ConfigEntry = ConfigEntry {
    key: "krishiv.system.queries.capacity",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(10_000)),
    doc: "Most rows `system.queries` keeps for all the sessions of one engine runtime. A \
          principal holding 1000 rows loses its oldest finished row first; at this capacity the \
          oldest finished row of the principal holding the most finished rows goes. Running \
          queries are never dropped.",
    scope: Scope::Cluster,
    version_added: "0.2.0",
    spark_alias: None,
    settable_by: SettableBy::Startup,
};

/// Where finished queries' profiles are kept (P3-T051).
pub static HISTORY_PATH: ConfigEntry = ConfigEntry {
    key: "krishiv.history.path",
    value_type: ValueType::String,
    default: None,
    doc: "A directory where the engine keeps one compact profile for every finished query, as \
          Parquet files, so `system.queries` history survives a restart and a stored profile can \
          be opened later. A profile has the plan, the operators' counters and the query's \
          identity, and no result data; literals are masked unless `krishiv.history.literals` \
          is `keep`. Every query that reached execution is stored, as the engine metrics count \
          them: a statement refused in parsing, analysis or an access check is not. Writing happens after the result stream \
          ends and never fails the query; a failed write is counted in \
          `krishiv_history_write_failures`. When unset, nothing is stored.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.3.0",
    spark_alias: None,
};

/// The compute a usage record is billed to (P3 E7).
pub static COMPUTE_ID: ConfigEntry = ConfigEntry {
    key: "krishiv.compute.id",
    value_type: ValueType::String,
    default: None,
    doc: "The compute (cluster or warehouse) this engine runtime bills to. Every usage record in the query events carries it as `compute_id`. Unset, it is the host name.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Where the JSON-lines event sink writes (P3 E9).
pub static EVENTS_FILE_PATH: ConfigEntry = ConfigEntry {
    key: "krishiv.events.file.path",
    value_type: ValueType::String,
    default: None,
    doc: "A path prefix for the JSON-lines event file: one event per line, schema `krishiv.event.v1`, rotated at `krishiv.events.file.maxBytes`. When unset, no file is written.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Rotation size of the event file (P3 E9).
pub static EVENTS_FILE_MAX_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.events.file.maxBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(256 << 20)),
    doc: "Bytes after which the event file moves on to a new segment.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Segments of the event file kept (P3 E9).
pub static EVENTS_FILE_MAX_FILES: ConfigEntry = ConfigEntry {
    key: "krishiv.events.file.maxFiles",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(8)),
    doc: "Event file segments kept; older ones are removed at rotation.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Statement text bound in query events (P3 E9).
pub static EVENTS_TEXT_MAX_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.events.textMaxBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(4096)),
    doc: "Most bytes of statement text a `submitted` event carries, cut at a character boundary. The text is always literal-masked first.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Per-sink queue bound of the query event bus (P3 E9).
pub static EVENTS_QUEUE_CAPACITY: ConfigEntry = ConfigEntry {
    key: "krishiv.events.queueCapacity",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(10_000)),
    doc: "Events one event sink may hold waiting for its delivery thread. A full queue drops events (counted in the gauge `krishiv_events_dropped`) and never slows a query.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Whether the persisted history keeps literals (P3-T051).
pub static HISTORY_LITERALS: ConfigEntry = ConfigEntry {
    key: "krishiv.history.literals",
    value_type: ValueType::Enum(&["keep", "mask"]),
    default: Some(ConfigValue::String(Cow::Borrowed("mask"))),
    doc: "`mask` (the default) replaces every string and number literal with `?` in the \
          statement text and in the plan lines of the profiles stored under \
          `krishiv.history.path`, so a stored profile carries no data values. `keep` stores \
          them as `EXPLAIN ANALYZE` prints them. Credentials in a statement are redacted either \
          way.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Most bytes the profile history keeps (P3-T051).
pub static HISTORY_MAX_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.history.maxBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(256 << 20)),
    doc: "Most bytes the profile history under `krishiv.history.path` keeps. When a new file \
          takes the store past this, the oldest files go first, so the newest queries stay.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Whether `krishiv server` serves the web UI backend (design T133).
pub static UI_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.ui.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "When false, `krishiv server` refuses to start: there is no listener and no UI \
          backend, and nothing is recorded beyond the `system` tables. The UI reads those \
          tables and keeps no state of its own.",
    scope: Scope::Cluster,
    version_added: "0.2.0",
    spark_alias: None,
    settable_by: SettableBy::Startup,
};

/// Most bytes of a statement's text `system.queries` shows.
pub static SYSTEM_QUERY_TEXT_MAX_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.system.queryText.maxBytes",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(4096)),
    doc: "Most bytes of a statement's redacted text `system.queries.query_text` shows; a longer \
          text is cut at a character boundary and `query_text_truncated` is true.",
    scope: Scope::Session,
    version_added: "0.2.0",
    spark_alias: None,
    settable_by: SettableBy::User,
};

/// Whether `system.queries` shows a statement's literals or masks them.
pub static SYSTEM_QUERY_TEXT_LITERALS: ConfigEntry = ConfigEntry {
    key: "krishiv.system.queryText.literals",
    value_type: ValueType::Enum(&["keep", "mask"]),
    default: Some(ConfigValue::String(Cow::Borrowed("keep"))),
    doc: "`keep` shows the literals of a statement in `system.queries.query_text` (credentials \
          are redacted either way); `mask` replaces every string and number literal with `?`, so \
          a server can hide data values from the text without waiting for tracing.",
    scope: Scope::Session,
    version_added: "0.2.0",
    spark_alias: None,
    settable_by: SettableBy::User,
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
};

/// How long a request waits for aborted queries to release memory.
pub static MEMORY_ABORT_RELEASE_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.memory.abortReleaseTimeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(30))),
    doc: "How long a memory request waits for queries the arbitrator aborted to release their \
          memory; aborted queries release at their next batch boundary. While their memory \
          covers the request, no other query is aborted. The request fails after this time.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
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
    version_added: "0.1.0",
    spark_alias: None,
};

/// Directory for spill files.
pub static SPILL_DIR: ConfigEntry = ConfigEntry {
    key: "krishiv.spill.dir",
    value_type: ValueType::String,
    default: None,
    doc: "Directory for spill files (operator state written to local disk under memory \
          pressure). Each process creates its own subdirectory and removes it on exit; \
          subdirectories left behind by crashed processes are removed at the next start. \
          When unset: the first of `$XDG_CACHE_HOME` (or `~/.cache`) `/krishiv/spill`, \
          `/var/tmp/krishiv-spill-<uid>` and `<temp dir>/krishiv-spill-<uid>` that this process \
          can write and that is not on a RAM file system (tmpfs); with none on disk (a read-only \
          root), the first writable one. Prefer a local SSD; network and FUSE file systems are \
          refused, and so is a directory owned by another user or writable by group or others \
          (`chmod go-w` it; for a shared sticky directory such as `/tmp`, use a private \
          subdirectory instead: `mkdir -m 700 /tmp/krishiv-spill`).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Byte cap on spill files.
pub static SPILL_MAX_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.spill.maxBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 * 1024 * MIB)),
    doc: "Most bytes spill files may occupy on disk at once, over all queries of the process. \
          A spill that would exceed it fails with `KRISHIV_SPILL_CAP_EXCEEDED`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Spill file compression.
pub static SPILL_COMPRESSION: ConfigEntry = ConfigEntry {
    key: "krishiv.spill.compression",
    value_type: ValueType::Enum(&["lz4", "zstd", "none"]),
    default: Some(ConfigValue::String(Cow::Borrowed("lz4"))),
    doc: "Compression of the Arrow IPC buffers in spill files: `lz4` (fastest), `zstd` \
          (smaller files, more CPU) or `none`. Files are self-describing, so the setting \
          only affects files written afterwards.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Zstandard level for spill files.
pub static SPILL_ZSTD_LEVEL: ConfigEntry = ConfigEntry {
    key: "krishiv.spill.zstd.level",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(1)),
    doc: "Zstandard compression level for spill files when `krishiv.spill.compression` is \
          `zstd`: 1 is fastest; higher levels (up to 22) give smaller files and cost more CPU. \
          Levels from -131072 (ultra-fast) are accepted.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Spill-file page-cache drop-behind window.
pub static SPILL_DROP_BEHIND_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.spill.dropBehindBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(8 << 20)),
    doc: "How many bytes a spill writer writes before it asks the kernel to write them to disk \
          and drop them from the page cache (Linux). Dirty spill pages count against a memory \
          cgroup's limit and cannot be reclaimed until written back, so without this a spilling \
          query can push its cgroup into the OOM killer. A finished file is written back and \
          dropped too. `0` disables it; other platforms ignore it.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Experimental: incremental view maintenance.
pub static EXPERIMENTAL_IVM: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.ivm",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: incremental maintenance of materialized views.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Experimental: the connector SDK.
pub static EXPERIMENTAL_CONNECTOR_SDK: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.connectorSdk",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: read tables through connectors written against the connector SDK \
          (`krishiv-connector-sdk`) and registered with `with_connector`. Off, a name that \
          resolves to a registered connector fails with `KRISHIV_EXPERIMENTAL_FEATURE_DISABLED`. \
          The SDK has no stability promise in 0.4 and runs in embedded and single-process \
          server mode only.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Experimental: unaligned streaming checkpoints.
pub static EXPERIMENTAL_UNALIGNED_CHECKPOINTS: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.unalignedCheckpoints",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: allow unaligned checkpoints under sustained backpressure.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.strictOptions`.
pub static IO_STRICT_OPTIONS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.strictOptions",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "When true, a data source option that the format does not know is an error \
          (`KRISHIV_UNKNOWN_FORMAT_OPTION`). When false (the default, as in Spark), it is \
          ignored with a warning that suggests the closest known option.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.sql.files.maxPartitionBytes`.
pub static FILES_MAX_PARTITION_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.files.maxPartitionBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(128 * MIB)),
    doc: "Most bytes packed into one file-scan partition (Spark's split planning).",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.files.maxPartitionBytes"),
};

/// `krishiv.sql.files.openCostInBytes`.
pub static FILES_OPEN_COST_IN_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.files.openCostInBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(4 * MIB)),
    doc: "Estimated cost of opening a file, in bytes that could be scanned in the same time; \
          added per file when files are packed into scan partitions.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.files.openCostInBytes"),
};

/// `krishiv.sql.files.minPartitionNum`.
pub static FILES_MIN_PARTITION_NUM: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.files.minPartitionNum",
    value_type: ValueType::PositiveInt,
    default: None,
    doc: "Suggested minimum number of file-scan partitions. When unset: \
          `krishiv.sql.leafNodeDefaultParallelism`, else the number of worker slots.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.files.minPartitionNum"),
};

/// `krishiv.sql.files.maxPartitionNum`.
pub static FILES_MAX_PARTITION_NUM: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.files.maxPartitionNum",
    value_type: ValueType::PositiveInt,
    default: None,
    doc: "Suggested maximum number of file-scan partitions: when splitting yields more, the \
          split size is raised so that about this many remain. Unset: no maximum.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.files.maxPartitionNum"),
};

/// `spark.sql.sources.bucketing.maxBuckets` (Spark's default: 100,000).
pub static BUCKETING_MAX_BUCKETS: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.sources.bucketing.maxBuckets",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(100_000)),
    doc: "Maximum `CLUSTERED BY ... INTO n BUCKETS` bucket count: a count above it fails \
          with `INVALID_BUCKET_COUNT`.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.sources.bucketing.maxBuckets"),
};

/// `krishiv.sql.leafNodeDefaultParallelism`.
pub static LEAF_NODE_DEFAULT_PARALLELISM: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.leafNodeDefaultParallelism",
    value_type: ValueType::PositiveInt,
    default: None,
    doc: "Default parallelism of leaf scans (used when `krishiv.sql.files.minPartitionNum` is \
          unset). When unset: the number of worker slots.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.leafNodeDefaultParallelism"),
};

/// `krishiv.io.maxConcurrentRequests`.
pub static IO_MAX_CONCURRENT_REQUESTS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.maxConcurrentRequests",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(64)),
    doc: "Most object-store requests in flight at once per store, over all queries of the process. \
          The local file store also runs each request on a blocking thread of the I/O runtime, so \
          at most `krishiv.io.blockingThreads` of them run at once.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.blockingThreads`.
pub static IO_BLOCKING_THREADS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.blockingThreads",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(8)),
    doc: "Most blocking threads of the I/O runtime, where local-file reads and writes run: at most \
          this many local-file requests run at once per executor (`krishiv.io.maxConcurrentRequests` \
          still bounds those in flight). Each such thread keeps freed read buffers in its own \
          allocator cache, so the bound also bounds that memory. Read when the session starts its \
          executor.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.coalesceBytes`.
pub static IO_COALESCE_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.coalesceBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(MIB)),
    doc: "Byte ranges of one file closer than this are fetched with one request, as long as \
          the request reads few enough bytes outside the ranges \
          (`krishiv.io.coalesceWasteBytes`, `krishiv.io.coalesceWasteDivisor`).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Gap bytes any coalesced request may read.
pub static IO_COALESCE_WASTE_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.coalesceWasteBytes",
    value_type: ValueType::Size,
    default: None,
    doc: "Bytes outside the requested ranges that any coalesced read may fetch (besides \
          `krishiv.io.coalesceWasteDivisor`'s share). A read's whole span is reserved while it is \
          in flight, so this trades bytes read for fewer requests. When unset: 64 KiB for local \
          files, 1 MiB for object stores and HTTP, where a request costs latency.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// A coalesced request's share of gap bytes.
pub static IO_COALESCE_WASTE_DIVISOR: ConfigEntry = ConfigEntry {
    key: "krishiv.io.coalesceWasteDivisor",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(16)),
    doc: "A coalesced read may fetch up to 1/this of its bytes outside the requested ranges \
          (or `krishiv.io.coalesceWasteBytes`, whichever is larger).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.maxRequestBytes`.
pub static IO_MAX_REQUEST_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.maxRequestBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(16 * MIB)),
    doc: "Ranges are not coalesced into requests larger than this (a single larger range is \
          still fetched whole).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.prefetchBytes`.
pub static IO_PREFETCH_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.prefetchBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 * MIB)),
    doc: "Bytes a file scan may fetch ahead of decoding, per scan driver. Prefetched bytes are \
          reserved from the query's memory pool and dropped first under memory pressure.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.parquet.pageIndex.enabled`.
pub static IO_PARQUET_PAGE_INDEX_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.pageIndex.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a Parquet scan reads the page index of the row groups its statistics could not \
          decide and skips the pages the pushed filter rules out. Returned rows are the same \
          either way: the index only prunes, and an index that fails a check is ignored. Files \
          without a page index pay nothing.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.parquet.bloomFilter.enabled`.
pub static IO_PARQUET_BLOOM_FILTER_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.bloomFilter.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a Parquet scan reads the stored Bloom filters of the row groups its statistics \
          could not decide and skips a row group when a pushed equality or IN literal cannot be \
          in it. Returned rows are the same either way: the filter only prunes, and a filter \
          that fails a check is ignored. Files without Bloom filters pay nothing.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.parquet.dictionaryFilter.enabled`.
pub static IO_PARQUET_DICTIONARY_FILTER_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.dictionaryFilter.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a Parquet scan reads the dictionary page of a column chunk whose data pages \
          are all dictionary encoded, for the row groups its statistics could not decide, and \
          skips a row group when the dictionary holds no literal of a pushed equality or IN. \
          Returned rows are the same either way: the dictionary only prunes, and a page that \
          fails a check is ignored. Dictionary pages above 16 MiB are not read.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.2.0",
    spark_alias: None,
};

/// `krishiv.io.lateMaterialization`.
pub static IO_LATE_MATERIALIZATION: ConfigEntry = ConfigEntry {
    key: "krishiv.io.lateMaterialization",
    value_type: ValueType::Enum(&["auto", "on", "off"]),
    default: Some(ConfigValue::String(Cow::Borrowed("auto"))),
    doc: "Whether a Parquet scan evaluates its pushed filter on the filter's columns before \
          decoding the others for the rows that pass: `auto` decides per row group from the \
          fraction of rows the filter kept before, `on` and `off` force it. Returned rows are \
          the same either way; with the filter, decode errors confined to rows it rejects \
          (a corrupt page or invalid UTF-8 in a column it does not read) are not raised.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.footerReadBytes`.
pub static IO_FOOTER_READ_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.footerReadBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 * 1024)),
    doc: "Size of the speculative read at the end of a file that fetches its footer in one \
          request; a format may ask for more (up to 1 MiB).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.metadataCacheBytes`.
pub static IO_METADATA_CACHE_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.metadataCacheBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 * MIB)),
    doc: "Size of the in-memory cache of decoded file footers and metadata (least recently used \
          entries are evicted). `0` disables it.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.cache.enabled`.
pub static IO_CACHE_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.cache.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Cache the byte ranges read from remote object stores (data pages, footers and page indexes alike) in aligned blocks on local disk, with a small in-memory tier in front. A block is keyed by the store, the path, the object's version (ETag or modification time) and the block index, so an overwritten object never serves old bytes. The disk part starts empty and is removed when the session ends. Any cache failure falls back to the store. Local files are never cached.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.cache.path`.
pub static IO_CACHE_PATH: ConfigEntry = ConfigEntry {
    key: "krishiv.io.cache.path",
    value_type: ValueType::String,
    default: None,
    doc: "Directory of the block cache's disk part (a local SSD). Each cache uses a subdirectory of its own, empties it when created and removes it when dropped; subdirectories no running cache holds any longer are removed too. When unset: `krishiv-block-cache-<uid>` under the system temp directory (a directory this user does not own is refused).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.local.allowedRoots`.
pub static IO_LOCAL_ALLOWED_ROOTS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.local.allowedRoots",
    value_type: ValueType::String,
    default: None,
    doc: "Server mode (authentication configured): a comma-separated list of absolute paths of \
          existing local directories (a path holding a comma cannot be listed) that reads and \
          writes by path may use, for every role, admin included. A path is \
          compared after `.`, `..` and symbolic links are resolved, and a glob or directory \
          read below a root fails at a link out of every root. Unset or empty: no local path is \
          allowed in server mode. Embedded use is not confined by path; set there, the key only \
          makes listings refuse links out of the roots.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.2.0",
    spark_alias: None,
};

/// `krishiv.io.objectStore.allowedPrefixes`.
pub static IO_OBJECT_STORE_ALLOWED_PREFIXES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.objectStore.allowedPrefixes",
    value_type: ValueType::String,
    default: None,
    doc: "Server mode (authentication configured) only: a comma-separated list of object-store \
          prefixes (`s3://bucket/prefix`, `gs://bucket`, \
          `abfss://container@account.dfs.core.windows.net/prefix`; an Azure prefix names its \
          account host) that reads and writes by path may use, for every role, admin included. \
          A prefix matches whole key segments (`s3://b/data` does not match \
          `s3://b/data2`) and holds no glob character; `s3` and `s3a` name the same store; a \
          path holding `%`, `?` or `#` is never allowed, so `?` globs are refused. It is the one \
          opt-in for the server's own (ambient) credentials and for `http(s)://` locations, which \
          are refused unless listed. Any `fs.*` store option but an inline access key, secret, \
          token or SAS (so endpoints, regions, accounts, key files, the GCS key JSON and tuning \
          keys alike), per read, on a table or set in a session, needs admin; a \
          table's options stored by an admin are not asked about again when others read or \
          insert. Unset or empty: no object-store path \
          is allowed. Embedded use and a server without authentication do not read it.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.2.0",
    spark_alias: None,
};

/// `krishiv.io.cache.diskBytes`.
pub static IO_CACHE_DISK_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.cache.diskBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(10 * 1024 * MIB)),
    doc: "Size cap of the block cache's disk part; the least recently used blocks are removed to stay under it (it may exceed the cap by one block while a block is written).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.cache.blockBytes`.
pub static IO_CACHE_BLOCK_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.cache.blockBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(MIB)),
    doc: "Size of the aligned blocks the cache stores and fetches; a read is served from the blocks it overlaps.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.cache.memoryBytes`.
pub static IO_CACHE_MEMORY_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.cache.memoryBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 * MIB)),
    doc: "Size of the block cache's in-memory tier (least recently used blocks). `0` keeps blocks on disk only.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.multipartPartBytes`.
pub static IO_MULTIPART_PART_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.multipartPartBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(8 * MIB)),
    doc: "Part size of multipart uploads (at least 5 MiB; doubled every 1,000 parts so a file \
          never needs more than the 10,000 parts object stores allow).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.maxRetries`.
pub static IO_MAX_RETRIES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.maxRetries",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(5)),
    doc: "Retries of an object-store request that failed transiently (throttling, unavailable, \
          timeout), with jittered exponential backoff honouring `Retry-After`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.requestTimeout`.
pub static IO_REQUEST_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.io.requestTimeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(30))),
    doc: "Timeout of one object-store request attempt; a timed-out attempt is retried.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.credentials.refreshSkew`.
pub static IO_CREDENTIALS_REFRESH_SKEW: ConfigEntry = ConfigEntry {
    key: "krishiv.io.credentials.refreshSkew",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(300))),
    doc: "How long before its expiry a short-lived object-store credential (vended by a catalog \
          or a token service) is refreshed. A request that arrives inside this window fetches a \
          new credential first; an expired credential is never used. `0s` refreshes only at \
          expiry.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `spark.sql.optimizer.windowGroupLimitThreshold`.
pub static WINDOW_GROUP_LIMIT_THRESHOLD: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.optimizer.windowGroupLimitThreshold",
    value_type: ValueType::Int32 { min: -1 },
    default: Some(ConfigValue::Int(1000)),
    doc: "Highest rank a filter on row_number, rank or dense_rank may keep for the rows past it \
          in each window partition to be dropped before the window is evaluated (Spark's window \
          group limit); -1 turns it off. Results are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.optimizer.windowGroupLimitThreshold"),
};

/// `spark.sql.unionOutputPartitioning`.
pub static UNION_OUTPUT_PARTITIONING: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.unionOutputPartitioning",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "A UNION ALL whose inputs are each one partition (Spark's SinglePartition: a range of \
          one slice with rows or a global aggregate, through projections, filters, samples, \
          generators and LIMITs) is one partition, its inputs read in turn, as Spark's UnionExec \
          reports its output partitioning: partition-indexed functions above it \
          (spark_partition_id, rand with a seed, monotonically_increasing_id) see index 0 and one \
          stream. Not applied when the inputs run together (a hash-join probe above the union). \
          Off: the union's partitions follow one another, one per input partition.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.unionOutputPartitioning"),
};

/// `krishiv.connect.maxPlanDepth`.
pub static CONNECT_MAX_PLAN_DEPTH: ConfigEntry = ConfigEntry {
    key: "krishiv.connect.maxPlanDepth",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(1024)),
    doc: "Deepest message nesting a Spark Connect plan may have: a plan nested deeper is rejected \
          while it is decoded, before anything recurses into it (Spark's default for \
          `spark.connect.grpc.marshallerRecursionLimit` is also 1024). A relation or expression \
          costs two levels, so the default allows about 500 chained operators. Values above 4096 are \
          lowered to 4096, the most the decode stack is sized for.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.3.0",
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
    version_added: "0.1.0",
    spark_alias: None,
};

/// `spark.sql.cteRecursionLevelLimit`.
pub static CTE_RECURSION_LEVEL_LIMIT: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.cteRecursionLevelLimit",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(100)),
    doc: "Most rounds a recursive common table expression may run before the query fails with \
          RECURSION_LEVEL_LIMIT_EXCEEDED; -1 removes the limit. A MAX RECURSION LEVEL clause on \
          the expression overrides it.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.cteRecursionLevelLimit"),
};

/// `spark.sql.cteRecursionRowLimit`.
pub static CTE_RECURSION_ROW_LIMIT: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.cteRecursionRowLimit",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(1_000_000)),
    doc: "Most rows a recursive common table expression may produce in all rounds before the \
          query fails with RECURSION_ROW_LIMIT_EXCEEDED; -1 removes the limit.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.cteRecursionRowLimit"),
};

/// `spark.sql.legacy.codingErrorAction`.
pub static LEGACY_CODING_ERROR_ACTION: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.codingErrorAction",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "When true, `encode` writes `?` for a character the charset cannot hold and `decode` \
          reads malformed input as U+FFFD; when false both raise \
          `MALFORMED_CHARACTER_CODING`. The session sets it from its Spark profile: `true` under \
          the 3.5 profile.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.codingErrorAction"),
};

/// `spark.sql.legacy.javaCharsets`.
pub static LEGACY_JAVA_CHARSETS: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.javaCharsets",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "When true, `encode` and `decode` also accept `windows-1252` and the ISO-8859 family \
          under Java's names; other Java charsets are not supported. When false they accept \
          only Spark's default seven. The session sets it from its Spark profile: `true` under \
          the 3.5 profile.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.javaCharsets"),
};

/// `spark.sql.binaryOutputStyle`.
pub static BINARY_OUTPUT_STYLE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.binaryOutputStyle",
    value_type: ValueType::Enum(&["UTF-8", "BASIC", "BASE64", "HEX", "HEX_DISCRETE"]),
    default: None,
    doc: "How `to_csv` and `to_xml` print a `BINARY` value: `UTF-8` text, `BASIC` signed byte \
          values (`[69, 97]`), `BASE64` without padding, `HEX` (`4561`) or `HEX_DISCRETE` \
          (`[45 61]`). When unset the values print as `HEX_DISCRETE`, as in Spark. \
          `CAST(binary AS STRING)` ignores the setting.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.2.0",
    spark_alias: Some("spark.sql.binaryOutputStyle"),
};

/// `spark.sql.legacy.timeParserPolicy`.
pub static LEGACY_TIME_PARSER_POLICY: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.timeParserPolicy",
    value_type: ValueType::Enum(&["EXCEPTION", "LEGACY", "CORRECTED"]),
    default: Some(ConfigValue::String(Cow::Borrowed("CORRECTED"))),
    doc: "How the datetime pattern functions (`date_format`, `to_date`, `to_timestamp`, \
          `unix_timestamp`, `from_unixtime`) and the JSON, CSV and XML functions read and print \
          patterns. `LEGACY` is the pre-3.0 behaviour: `SimpleDateFormat` for the datetime \
          functions, and a lenient commons-lang `FastDateFormat` for the `DATE` and `TIMESTAMP` \
          fields of the JSON, CSV and XML functions; `CORRECTED` and `EXCEPTION` use the \
          `DateTimeFormatter` patterns. Under `EXCEPTION` (the Spark 3.5 profile's default) JSON \
          and CSV file reads and `from_json`, `from_csv` and `from_xml` fail with \
          `INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER` on a `DATE`, \
          `TIMESTAMP` or (with `timestampNTZFormat` named) `TIMESTAMP_NTZ` text that the \
          `DateTimeFormatter` pattern and the parsing fallback refuse and the legacy \
          `FastDateFormat` one reads; a JSON map value is NULL instead and its record malformed. \
          Nanosecond timestamps (`TIMESTAMP_LTZ(p)`, `TIMESTAMP_NTZ(p)`) are checked the same way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.timeParserPolicy"),
};

/// `spark.sql.legacy.statisticalAggregate`.
pub static LEGACY_STATISTICAL_AGGREGATE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.statisticalAggregate",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "When true, `stddev_samp`, `var_samp`, `covar_samp` and `corr` of a single row, and \
          `skewness` and `kurtosis` of values without variance, return NaN; when false they \
          return NULL, as Spark 4 does.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.statisticalAggregate"),
};

/// `spark.sql.legacy.viewSchemaBindingMode`.
pub static LEGACY_VIEW_SCHEMA_BINDING_MODE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.viewSchemaBindingMode",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "When true, a permanent view may take `WITH SCHEMA BINDING | COMPENSATION | TYPE \
          EVOLUTION | EVOLUTION`, records its schema binding mode (shown by `DESCRIBE EXTENDED` \
          and `SHOW CREATE TABLE`) and reads by it; a view stored without a mode reads as \
          `BINDING`. When false, the clause is `FEATURE_NOT_ENABLED` and every view reads as \
          before the modes existed (see `viewSchemaCompensation`).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.viewSchemaBindingMode"),
};

/// `spark.sql.legacy.viewSchemaCompensation`.
pub static LEGACY_VIEW_SCHEMA_COMPENSATION: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.legacy.viewSchemaCompensation",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "When true, a view created without `WITH SCHEMA` is `COMPENSATION` (a changed column \
          type is cast to the stored one with an ANSI cast) and a view without a mode casts so \
          when `viewSchemaBindingMode` is false; when false, such views are `BINDING` (only \
          up-casts are allowed).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.legacy.viewSchemaCompensation"),
};

/// `krishiv.metrics.enabled`.
pub static METRICS_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.metrics.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "When true, every query that reaches execution folds its metrics into the engine's \
          metrics registry once, at query end (`Session::metrics`, `krishiv.metrics()`); \
          when false the fold is skipped entirely. Engine gauges (memory, spill disk, \
          metadata cache size, build info) are evaluated when the snapshot is read either way.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `spark.sql.avro.compression.codec`.
pub static AVRO_COMPRESSION_CODEC: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.avro.compression.codec",
    // The order Spark prints (a Scala `Set` of six, so hash order), which the error text shows.
    value_type: ValueType::Enum(&[
        "bzip2",
        "deflate",
        "uncompressed",
        "xz",
        "snappy",
        "zstandard",
    ]),
    default: Some(ConfigValue::String(Cow::Borrowed("snappy"))),
    doc: "The block codec of Avro files written without a `compression` option. Writing with \
          `bzip2`, `xz` or `zstandard` is refused.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.avro.compression.codec"),
};

/// `spark.sql.avro.datetimeRebaseModeInRead`.
pub static AVRO_DATETIME_REBASE_MODE_IN_READ: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.avro.datetimeRebaseModeInRead",
    value_type: ValueType::Enum(&["EXCEPTION", "LEGACY", "CORRECTED"]),
    default: Some(ConfigValue::String(Cow::Borrowed("EXCEPTION"))),
    doc: "How an Avro read treats dates and timestamps before 1582-10-15 in files whose writer \
          is unknown (files written by Spark 3.0 or later say how they were written): \
          `EXCEPTION` fails, `CORRECTED` reads the stored values, `LEGACY` is refused. Used when \
          the `datetimeRebaseMode` option is not given.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.avro.datetimeRebaseModeInRead"),
};

/// `spark.sql.sources.partitionOverwriteMode`.
pub static PARTITION_OVERWRITE_MODE: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.sources.partitionOverwriteMode",
    value_type: ValueType::Enum(&["STATIC", "DYNAMIC"]),
    default: Some(ConfigValue::String(Cow::Borrowed("STATIC"))),
    doc: "Which partitions an overwrite of partitioned output replaces: `STATIC` (the default, \
          as in Spark) replaces the whole output directory once the new files are complete; \
          `DYNAMIC` replaces only the partition directories the write produced.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: Some("spark.sql.sources.partitionOverwriteMode"),
};

/// `krishiv.sql.files.commitProtocol`.
pub static FILES_COMMIT_PROTOCOL: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.files.commitProtocol",
    value_type: ValueType::Enum(&["AUTO", "LOG", "NONE"]),
    default: Some(ConfigValue::String(Cow::Borrowed("AUTO"))),
    doc: "How a write to a plain directory is committed: `LOG` records every commit in \
          `_krishiv_log/` (put-if-absent, so concurrent writers cannot both take a version), and \
          Krishiv readers of the directory then see only committed files; `NONE` is Spark's plain \
          commit (files under their final names, `_SUCCESS`); `AUTO` (the default) uses the log \
          where the store supports put-if-absent and the plain commit, with a warning, where it \
          does not. A directory that already has a `_krishiv_log/` keeps being written through \
          it, whatever this is set to (`NONE` does not switch an existing log off).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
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
    version_added: "0.1.0",
    spark_alias: None,
};

/// Plan-time distinct-value samples (`krishiv.optimizer.ndvSampling.enabled`, P2-T164 U6).
pub static NDV_SAMPLING_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.ndvSampling.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Before a query is optimized, count the distinct values of the file columns an equality or IN \
          compares with values, when the files store no distinct count, from the first rows of the \
          table's files. The count steers join ordering and build-side choice; results are the same \
          either way. Samples are kept per file version.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Rows a distinct-value sample reads (`krishiv.optimizer.ndvSampling.rows`).
pub static NDV_SAMPLING_ROWS: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.ndvSampling.rows",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(131_072)),
    doc: "The most rows a distinct-value sample of a table reads, from its first files in order. A table \
          no larger than this is counted exactly.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Time a query's distinct-value samples may take (`krishiv.optimizer.ndvSampling.timeout`).
pub static NDV_SAMPLING_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.ndvSampling.timeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(5))),
    doc: "The time one query's distinct-value samples may take together: its tables are sampled \
          in turn, each with what the ones before it left. A table that runs out of time, or \
          gets none, keeps its default estimates; EXPLAIN COST and EXPLAIN VERBOSE say which \
          (\"Distinct-Value Samples\"). The row limit is what bounds a sample; this only guards \
          against slow storage, so that how fast the machine is does not decide the plan.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Grouping sets aggregate their input before the expansion
/// (`krishiv.optimizer.preAggregateExpand`).
pub static PRE_AGGREGATE_EXPAND: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.preAggregateExpand",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Where an aggregate reads an expansion (GROUP BY ROLLUP, CUBE and GROUPING SETS, and the \
          rewrite of several DISTINCT calls), aggregate the input rows into their finest groups before \
          each row is repeated once per projection, and merge those groups' states per projection. \
          Only calls whose result cannot depend on row order are moved; it runs with \
          krishiv.optimizer.eagerAggregation. Results are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Eager aggregation below joins (`krishiv.optimizer.eagerAggregation`).
pub static EAGER_AGGREGATION: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.eagerAggregation",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Run an aggregate's calls below a join and merge their states above it, when statistics \
          show the join keeps most rows and the join keys group them well. Only calls whose \
          result cannot depend on row order or raise on a row the join would drop are moved. \
          Results are the same either way.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Join enumerator (`krishiv.optimizer.joinEnumerator`).
pub static JOIN_ENUMERATOR: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.joinEnumerator",
    value_type: ValueType::Enum(&["dpsub", "greedy"]),
    default: Some(ConfigValue::String(Cow::Borrowed("dpsub"))),
    doc: "How the join optimizer orders each tree of inner joins. `dpsub`: dynamic programming \
          over every split of every subset of the inputs, for trees of at most \
          `krishiv.optimizer.joinDpLimit` inputs, greedy above. `greedy`: always join the connected \
          pair with the fewest result rows. Results are the same either way; for comparing plans \
          and planning time.",
    scope: Scope::Session,
    version_added: "0.1.0",
    spark_alias: None,
    settable_by: SettableBy::User,
};

/// `krishiv.optimizer.joinDpLimit`.
pub static JOIN_DP_LIMIT: ConfigEntry = ConfigEntry {
    key: "krishiv.optimizer.joinDpLimit",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(10)),
    doc: "Most inputs of an inner-join tree the `dpsub` join enumerator plans exactly; larger \
          trees are planned greedily. Values above 14 count as 14: the work grows as 3 to the \
          power of the inputs. Results are the same either way.",
    scope: Scope::Session,
    version_added: "0.1.0",
    spark_alias: None,
    settable_by: SettableBy::User,
};

/// `krishiv.sql.optimizer.shareCteInstances`.
pub static SHARE_CTE_INSTANCES: ConfigEntry = ConfigEntry {
    key: "krishiv.sql.optimizer.shareCteInstances",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Compute a deterministic CTE body once per query when two or more references to it are \
          identical after optimization and the body holds a pipeline breaker (an aggregate, join, \
          window, sort, distinct or set operation); every reference reads the one result. A group \
          is kept as separate copies when a runtime filter reaches one of its members. Results \
          are the same either way. Nondeterministic CTE bodies referenced twice or more are \
          always computed once, as Spark does: this switch does not affect them.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.1.0",
    spark_alias: None,
};

mod index;
pub use index::INDEX;
