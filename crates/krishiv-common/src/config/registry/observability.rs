// SPDX-License-Identifier: Apache-2.0
//! The query history, event log, system table, metrics and web UI entries.

use crate::config::{ConfigEntry, ConfigValue, Scope, SettableBy, ValueType};
use std::borrow::Cow;

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &SYSTEM_QUERIES_CAPACITY,
    &HISTORY_PATH,
    &COMPUTE_ID,
    &EVENTS_FILE_PATH,
    &EVENTS_FILE_MAX_BYTES,
    &EVENTS_FILE_MAX_FILES,
    &EVENTS_TEXT_MAX_BYTES,
    &EVENTS_QUEUE_CAPACITY,
    &HISTORY_LITERALS,
    &HISTORY_MAX_BYTES,
    &UI_ENABLED,
    &SYSTEM_QUERY_TEXT_MAX_BYTES,
    &SYSTEM_QUERY_TEXT_LITERALS,
    &METRICS_ENABLED,
];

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
    doc: "The compute (cluster or warehouse) this engine runtime bills to. Every usage record in the query events carries it as `compute_id`. Unset, it is the host name. With OIDC on, a set id also makes every listener accept tokens whose audience is `krishiv:cmp:<id>` (tokens bound to this compute); unset or empty, no such audience is accepted.",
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
