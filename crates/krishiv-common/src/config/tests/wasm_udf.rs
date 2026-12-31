// SPDX-License-Identifier: Apache-2.0
//! The WebAssembly UDF limits an operator sets.

use std::time::Duration;

use super::*;

#[test]
fn wasm_udf_limits_are_the_operators() {
    let mut c = Config::new();
    assert_eq!(c.get(&UDF_WASM_ENABLED), None);
    let limits = |c: &Config| {
        (
            c.get(&UDF_WASM_MEMORY_LIMIT).and_then(ConfigValue::as_size),
            c.get(&UDF_WASM_BATCH_TIMEOUT)
                .and_then(ConfigValue::as_duration),
        )
    };
    let js_limit = |c: &Config| {
        c.get(&UDF_JAVASCRIPT_MEMORY_LIMIT)
            .and_then(ConfigValue::as_size)
    };
    assert_eq!(js_limit(&c), Some(128 << 20));
    c.set("krishiv.udf.javascript.memoryLimit", "256m").unwrap();
    assert_eq!(js_limit(&c), Some(256 << 20));
    assert_eq!(limits(&c), (Some(64 << 20), Some(Duration::from_secs(30))));
    c.set("krishiv.udf.wasm.memoryLimit", "128m").unwrap();
    c.set("krishiv.udf.wasm.batchTimeout", "5s").unwrap();
    assert_eq!(limits(&c), (Some(128 << 20), Some(Duration::from_secs(5))));
    for entry in [
        &UDF_WASM_ENABLED,
        &UDF_WASM_MEMORY_LIMIT,
        &UDF_WASM_BATCH_TIMEOUT,
        &UDF_JAVASCRIPT_MEMORY_LIMIT,
    ] {
        assert_eq!(entry.scope, Scope::Cluster);
        assert_eq!(entry.settable_by, SettableBy::Startup);
    }
}
