// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.events.http.*` settings and their experimental switch (EN-B1).

use std::borrow::Cow;

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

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
