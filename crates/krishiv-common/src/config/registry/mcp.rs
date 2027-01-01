// SPDX-License-Identifier: Apache-2.0
//! The config entries of the MCP endpoint `krishiv server` serves over HTTP.
use std::time::Duration;

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &MCP_HTTP_ENABLED,
    &MCP_AUDIENCE,
    &MCP_ISSUER_ENABLED,
    &MCP_ISSUER_URL,
    &MCP_ISSUER_KEY_FILE,
    &MCP_ISSUER_PREVIOUS_KEY_FILE,
    &MCP_REVOCATION_FILE,
    &MCP_LIMITS_MAX_ROWS,
    &MCP_LIMITS_MAX_BYTES,
    &MCP_LIMITS_MAX_COST,
    &MCP_LIMITS_TIMEOUT,
    &MCP_LIMITS_CONCURRENT,
    &MCP_LIMITS_PER_MINUTE,
    &MCP_LIMITS_PER_TOKEN,
    &MCP_HTTP_WRITE_TOOLS,
];

/// Serve the read-only MCP tools over streamable HTTP at `/mcp` on the admin listener of `krishiv server`.
pub static MCP_HTTP_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.http.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether `krishiv server` serves the read-only MCP tools over streamable HTTP at `/mcp` on its admin listener. Every call needs a short-lived signed bearer token. It needs `krishiv.mcp.audience`, `krishiv.mcp.revocation.file` and a token issuer: OIDC (`krishiv.auth.oidc.issuer`), the local issuer (`krishiv.mcp.issuer.enabled`) or both.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The audience a token must name to be accepted at `/mcp`.
pub static MCP_AUDIENCE: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.audience",
    value_type: ValueType::String,
    default: None,
    doc: "The audience a bearer token must name, exactly, to be accepted at `/mcp`; `krishiv:engine:<name>:mcp` is recommended. Required when `krishiv.mcp.http.enabled` is true. It must differ from `krishiv.auth.oidc.audience` and must not start with `krishiv:cmp:` or `krishiv:ws:`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Accept tokens this server signs itself at `/mcp`.
pub static MCP_ISSUER_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.issuer.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether the server signs MCP tokens itself (`krishiv auth mcp-token`) and accepts them at `/mcp`. These tokens are refused on every other surface. It needs `krishiv.mcp.issuer.url` and `krishiv.mcp.issuer.keyFile`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The `iss` claim of the tokens the server signs.
pub static MCP_ISSUER_URL: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.issuer.url",
    value_type: ValueType::String,
    default: None,
    doc: "The issuer (`iss`) named in the MCP tokens this server signs. It must differ from `krishiv.auth.oidc.issuer`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The private key that signs local MCP tokens.
pub static MCP_ISSUER_KEY_FILE: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.issuer.keyFile",
    value_type: ValueType::String,
    default: None,
    doc: "The PKCS#8 PEM file with the ES256 private key that signs local MCP tokens. `krishiv auth mcp-key init` writes one; the server never does. Startup refuses a file that its group or others can read.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Credential,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The signing key before the last rotation, used only to verify.
pub static MCP_ISSUER_PREVIOUS_KEY_FILE: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.issuer.previousKeyFile",
    value_type: ValueType::String,
    default: None,
    doc: "The signing key that was in use before the last key rotation. It verifies tokens that are still valid and signs none.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Credential,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The file that keeps MCP token revocations across restarts.
pub static MCP_REVOCATION_FILE: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.revocation.file",
    value_type: ValueType::String,
    default: None,
    doc: "The file that keeps revoked MCP tokens and principals across restarts. Required when `krishiv.mcp.http.enabled` is true. It holds the server's one revocation list: if `krishiv.auth.revocation.file` is also set, both must name the same file. Startup creates a missing file and refuses one it cannot read or that its group or others can write.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Most rows one MCP call over HTTP returns.
pub static MCP_LIMITS_MAX_ROWS: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.limits.maxRows",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(10_000)),
    doc: "The most rows one MCP call over HTTP returns. A longer result is cut and marked `truncated`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Most result bytes one MCP call over HTTP returns.
pub static MCP_LIMITS_MAX_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.limits.maxBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(16 * MIB)),
    doc: "The most result bytes one MCP call over HTTP returns. A larger result is cut and marked `truncated`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Highest optimizer estimate a query over MCP HTTP may have.
pub static MCP_LIMITS_MAX_COST: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.limits.maxCost",
    value_type: ValueType::PositiveInt,
    default: None,
    doc: "The most data an MCP query over HTTP may read, in bytes, by the optimizer's estimate. A query over it is refused before it runs, with KRISHIV_MCP_COST_LIMIT. A query on a table without statistics has no estimate and runs, under the time and result limits. Unset means no such limit.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Longest one MCP call over HTTP may run.
pub static MCP_LIMITS_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.limits.timeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_mins(1))),
    doc: "The longest one MCP call over HTTP may run before it is cancelled.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Calls one principal may have running over MCP HTTP.
pub static MCP_LIMITS_CONCURRENT: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.limits.concurrent",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(4)),
    doc: "How many MCP calls over HTTP one principal may have running at the same time, over all its tokens. A further call is answered 429.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Calls one principal may make over MCP HTTP in a minute.
pub static MCP_LIMITS_PER_MINUTE: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.limits.perMinute",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(120)),
    doc: "How many MCP calls over HTTP one principal may make in a minute, over all its tokens. A further call is answered 429 with `Retry-After`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Calls one token may make over MCP HTTP in a minute.
pub static MCP_LIMITS_PER_TOKEN: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.limits.perToken",
    value_type: ValueType::PositiveInt,
    default: None,
    doc: "How many MCP calls over HTTP one token may make in a minute, in addition to the limits of its principal. Unset: no limit per token.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The write tools the MCP endpoint offers over HTTP.
pub static MCP_HTTP_WRITE_TOOLS: ConfigEntry = ConfigEntry {
    key: "krishiv.mcp.http.writeTools",
    value_type: ValueType::String,
    default: None,
    doc: "The write tools the MCP endpoint offers over HTTP, separated by commas. The one tool there is: `run_write`, which runs an `INSERT INTO` or a `CREATE TABLE ... AS SELECT` with the caller's own privileges, after the caller confirmed its plan. Unset: MCP callers only read.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};
