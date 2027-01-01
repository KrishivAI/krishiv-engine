// SPDX-License-Identifier: Apache-2.0
//! The config entries of WebAssembly UDFs: the switch and the limits only an operator sets.

use std::time::Duration;

use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &UDF_WASM_ENABLED,
    &UDF_WASM_MEMORY_LIMIT,
    &UDF_WASM_BATCH_TIMEOUT,
    &UDF_JAVASCRIPT_MEMORY_LIMIT,
];

/// `krishiv.udf.wasm.enabled`: whether a session may create WebAssembly functions.
pub static UDF_WASM_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.udf.wasm.enabled",
    value_type: ValueType::Bool,
    default: None,
    doc: "Whether CREATE TEMPORARY FUNCTION may create functions that run as WebAssembly \
          (LANGUAGE WASM, JAVASCRIPT or TYPESCRIPT). When not set, they are allowed except in a \
          session of a tenant of a multi-tenant server. Needs a build with the extensions-wasm \
          feature, and extensions-js for JavaScript and TypeScript.",
    scope: Scope::Cluster,
    version_added: "0.4.0",
    spark_alias: None,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Sandbox,
};

/// `krishiv.udf.wasm.memoryLimit`: the linear memory one instance may use.
pub static UDF_WASM_MEMORY_LIMIT: ConfigEntry = ConfigEntry {
    key: "krishiv.udf.wasm.memoryLimit",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 << 20)),
    doc: "Most memory one running instance of a WebAssembly function may use. A function that \
          needs more fails. The memory is charged to the query. Applies to functions created \
          after the change.",
    scope: Scope::Cluster,
    version_added: "0.4.0",
    spark_alias: None,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Sandbox,
};

/// `krishiv.udf.javascript.memoryLimit`: the linear memory one JavaScript instance may use.
pub static UDF_JAVASCRIPT_MEMORY_LIMIT: ConfigEntry = ConfigEntry {
    key: "krishiv.udf.javascript.memoryLimit",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(128 << 20)),
    doc: "Most memory one running instance of a JavaScript or TypeScript function may use, the \
          JavaScript engine included. The script itself gets at most 80 MiB of it, so a value above \
          the default gives a script no more. A function that needs more fails. The memory is \
          charged to the query. Applies to functions created after the change. The switch and the time \
          limit are those of WebAssembly functions (krishiv.udf.wasm.enabled and \
          krishiv.udf.wasm.batchTimeout).",
    scope: Scope::Cluster,
    version_added: "0.4.0",
    spark_alias: None,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Sandbox,
};

/// `krishiv.udf.wasm.batchTimeout`: the time one batch may take.
pub static UDF_WASM_BATCH_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.udf.wasm.batchTimeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(30))),
    doc: "Longest time a WebAssembly function may take for one batch of rows, and for its \
          start. A function that takes longer is stopped and the query fails.",
    scope: Scope::Cluster,
    version_added: "0.4.0",
    spark_alias: None,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Sandbox,
};
