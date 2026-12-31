// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.memory.*` entries and the session memory limit.

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};
use std::time::Duration;

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &MEMORY_LIMIT,
    &MEMORY_RESERVATION_QUANTUM,
    &MEMORY_SPILL_WAIT_TIMEOUT,
    &MEMORY_SPILL_SCRATCH_RESERVE,
    &MEMORY_RELEASE_AT_QUERY_END,
    &MEMORY_RESIDENT_GUARD,
    &SESSION_MEMORY_LIMIT,
    &MEMORY_ABORT_RELEASE_TIMEOUT,
];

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
          used instead, with a warning. A value at or under the effective limit that leaves \
          less than 384 MiB under it once the eighth and 64 MiB the process may hold beyond \
          the pool (allocator overhead, memory used without a reservation) are added is \
          lowered to the largest value that leaves it, but never under half of the effective \
          limit, with a warning: a limit equal to a container's memory cap becomes about \
          1.39 GiB in 2 GiB and 4.94 GiB in 6 GiB, instead of an OOM kill.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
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
          A spill that has begun is awaited to its end. Also the longest a spill write refused its \
          scratch memory waits for other spill writes to give it back.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};
