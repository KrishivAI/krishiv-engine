// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.state.*` keys: defaults, parsing and refused values.

use super::super::*;

#[test]
fn the_state_store_has_no_default_so_that_a_restart_can_tell() {
    let mut c = Config::new();
    assert_eq!(c.get(&STATE_STORE), None);
    for store in ["slatedb", "native"] {
        c.set("krishiv.state.store", store).unwrap();
        assert_eq!(
            c.get(&STATE_STORE).and_then(ConfigValue::as_str),
            Some(store)
        );
    }
    assert!(c.set("krishiv.state.store", "rocksdb").is_err());
}

#[test]
fn state_entries_parse_and_default() {
    let mut c = Config::new();
    let get = |c: &Config| {
        (
            c.get(&STATE_MAX_INSTANCES_PER_WORKER)
                .and_then(ConfigValue::as_int),
            c.get(&STATE_PUT_BUFFER_BYTES)
                .and_then(ConfigValue::as_size),
            c.get(&STATE_BLOCK_CACHE_BYTES)
                .and_then(ConfigValue::as_size),
        )
    };
    assert_eq!(get(&c), (Some(1024), Some(64 << 20), Some(256 << 20)));
    c.set("krishiv.state.maxInstancesPerWorker", "16").unwrap();
    c.set("krishiv.state.putBufferBytes", "8m").unwrap();
    c.set("krishiv.state.blockCacheBytes", "1g").unwrap();
    assert_eq!(get(&c), (Some(16), Some(8 << 20), Some(1 << 30)));
    assert!(c.set("krishiv.state.maxInstancesPerWorker", "0").is_err());
    assert!(c.set("krishiv.state.putBufferBytes", "lots").is_err());
}
