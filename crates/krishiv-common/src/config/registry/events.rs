// SPDX-License-Identifier: Apache-2.0
//! The query event sinks: the `krishiv.events.*` and `krishiv.openlineage.*` settings.

use std::borrow::Cow;
use std::time::Duration;

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// Where the JSON-lines event sink writes (P3 E9).
pub static EVENTS_FILE_PATH: ConfigEntry = ConfigEntry {
    key: "krishiv.events.file.path",
    value_type: ValueType::String,
    default: None,
    doc: "A path prefix for the JSON-lines event file: one event per line, schema `krishiv.event.v1`, rotated at `krishiv.events.file.maxBytes`. When unset, no file is written.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.3.0",
    spark_alias: None,
};

/// Where OpenLineage events are posted (B2).
pub static OPENLINEAGE_URL: ConfigEntry = ConfigEntry {
    key: "krishiv.openlineage.url",
    value_type: ValueType::String,
    default: None,
    doc: "The full URL OpenLineage run events are posted to, for example `https://lineage.example.com/api/v1/lineage`. `https` only, except to this machine; no credentials in it, and redirects are not followed. The names of tables, buckets and paths leave the machine. When unset, nothing is sent.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Egress,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Where OpenLineage events are written (B2).
pub static OPENLINEAGE_FILE_PATH: ConfigEntry = ConfigEntry {
    key: "krishiv.openlineage.file.path",
    value_type: ValueType::String,
    default: None,
    doc: "A path prefix for a file of OpenLineage run events, one JSON document per line, rotated at `krishiv.events.file.maxBytes` and kept to `krishiv.events.file.maxFiles` segments. When unset, no file is written.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The namespace of OpenLineage jobs (B2).
pub static OPENLINEAGE_NAMESPACE: ConfigEntry = ConfigEntry {
    key: "krishiv.openlineage.namespace",
    value_type: ValueType::String,
    default: None,
    doc: "The job namespace of the OpenLineage events. When unset, it is `krishiv`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The credential for the OpenLineage receiver (B2).
pub static OPENLINEAGE_AUTH_HEADER_FILE: ConfigEntry = ConfigEntry {
    key: "krishiv.openlineage.authHeaderFile",
    value_type: ValueType::String,
    default: None,
    doc: "A file with the value of the `Authorization` header sent to `krishiv.openlineage.url`, for example `Bearer <token>`. It is read again for each event, so a rotated token needs no restart.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Credential,
    version_added: "0.4.0",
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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
    version_added: "0.3.0",
    spark_alias: None,
};

/// How often a running query reports its usage so far (EN-B2).
pub static EVENTS_PROGRESS_INTERVAL: ConfigEntry = ConfigEntry {
    key: "krishiv.events.progressInterval",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(10))),
    doc: "How often each running query sends a `progress` event with its usage so far to the query event sinks. `0` sends none; other values below `1s` are refused. Without an event sink nothing is sampled.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Experimental: the HTTP sender of usage records (EN-B1). The settings are `krishiv.events.http.*`.
pub static EXPERIMENTAL_EVENTS_HTTP: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.events.http",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: post the query events of the event file to the HTTP endpoint `krishiv.events.http.endpoint`. Needs `krishiv.events.file.path` and the `events-http` feature. The wire contract may change before this key is promoted.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Endpoint of the HTTP sender (EN-B1).
pub static EVENTS_HTTP_ENDPOINT: ConfigEntry = ConfigEntry {
    key: "krishiv.events.http.endpoint",
    value_type: ValueType::String,
    default: None,
    doc: "Experimental (needs `krishiv.experimental.events.http`): the full URL the event file's lines are posted to. `https` only, except `http` to a loopback address; a URL with user-info is refused.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Egress,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Token file of the HTTP sender (EN-B1).
pub static EVENTS_HTTP_TOKEN_FILE: ConfigEntry = ConfigEntry {
    key: "krishiv.events.http.tokenFile",
    value_type: ValueType::String,
    default: None,
    doc: "Experimental: a file holding the bearer token of the HTTP sender; read again for each request. Required with the endpoint.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Credential,
    version_added: "0.4.0",
    spark_alias: None,
};

/// CA roots of the HTTP sender (EN-B1).
pub static EVENTS_HTTP_CA_FILE: ConfigEntry = ConfigEntry {
    key: "krishiv.events.http.caFile",
    value_type: ValueType::String,
    default: None,
    doc: "Experimental: a PEM file of root certificates. When set, only these are trusted by the HTTP sender.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Which events the HTTP sender posts (EN-B1).
pub static EVENTS_HTTP_KINDS: ConfigEntry = ConfigEntry {
    key: "krishiv.events.http.kinds",
    value_type: ValueType::String,
    default: Some(ConfigValue::String(Cow::Borrowed("usage"))),
    doc: "Experimental: `usage` posts the `finished`, `cancelled` and `progress` events; `all` posts every event.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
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
    group: ConfigGroup::General,
    version_added: "0.3.0",
    spark_alias: None,
};
