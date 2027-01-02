// SPDX-License-Identifier: Apache-2.0
//! The spill entries (`krishiv.spill.*`), re-exported by `registry.rs`: where operators spill, how much, and how the files are compressed and kept out of the page cache.

use std::borrow::Cow;

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &SPILL_DIR,
    &SPILL_MAX_BYTES,
    &SPILL_COMPRESSION,
    &SPILL_ZSTD_LEVEL,
    &SPILL_DROP_BEHIND_BYTES,
];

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
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Byte cap on spill files and shuffle files.
pub static SPILL_MAX_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.spill.maxBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 * 1024 * MIB)),
    doc: "Most bytes spill files and shuffle files together may occupy on disk at once, over \
          all queries of the process. A write that would exceed it fails with `KRISHIV_SPILL_CAP_EXCEEDED`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};
