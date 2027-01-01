// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.state.*` config entries: the durable state of stateful streaming operators (ADR
//! 0019; the SlateDB backend of krishiv-state). All are fixed when the worker starts.

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &STATE_MAX_INSTANCES_PER_WORKER,
    &STATE_PUT_BUFFER_BYTES,
    &STATE_BLOCK_CACHE_BYTES,
];

const fn startup(
    key: &'static str,
    group: ConfigGroup,
    value_type: ValueType,
    default: ConfigValue,
    doc: &'static str,
) -> ConfigEntry {
    ConfigEntry {
        key,
        group,
        value_type,
        default: Some(default),
        doc,
        scope: Scope::Cluster,
        settable_by: SettableBy::Startup,
        version_added: "0.4.0",
        spark_alias: None,
    }
}

/// Most state store instances one worker keeps open.
pub static STATE_MAX_INSTANCES_PER_WORKER: ConfigEntry = startup(
    "krishiv.state.maxInstancesPerWorker",
    ConfigGroup::General,
    ValueType::PositiveInt,
    ConfigValue::Int(1024),
    "Most state store instances one worker keeps open at once. A stateful streaming operator opens \
     one instance per state and shuffle partition; a query that needs more instances than are \
     free is refused when it starts. Each open instance costs memory for its write buffer and a \
     background task.",
);

/// The write-buffer size at which a stateful operator flushes its state writes.
pub static STATE_PUT_BUFFER_BYTES: ConfigEntry = startup(
    "krishiv.state.putBufferBytes",
    ConfigGroup::General,
    ValueType::Size,
    ConfigValue::Size(64 * MIB),
    "Bytes of state writes a stateful streaming operator buffers in memory before it writes them \
     to the state store (they become visible at the next checkpoint either way). The buffer is \
     charged to the task's memory; a smaller value writes smaller, more frequent objects. Not used yet: \
     read once stateful streaming operators run on the SlateDB backend.",
);

/// The state store block cache.
pub static STATE_BLOCK_CACHE_BYTES: ConfigEntry = startup(
    "krishiv.state.blockCacheBytes",
    ConfigGroup::General,
    ValueType::Size,
    ConfigValue::Size(256 * MIB),
    "Bytes of memory one worker uses to cache blocks of state store files read back from the \
     object store, shared by all its state store instances. It is reserved from the engine's \
     memory while a query with durable state runs, and is at most a quarter of \
     `krishiv.memory.limit`.",
);
