// SPDX-License-Identifier: Apache-2.0
//! The config entries of the SQL statement API (`/api/sql/v1/`, ADR 0067): where kept results live, their chunk size, age and total size, and the per-caller limit.

use std::time::Duration;

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &STATEMENT_ENABLED,
    &STATEMENT_RESULT_DIR,
    &STATEMENT_RESULT_URL,
    &STATEMENT_CHUNK_BYTES,
    &STATEMENT_RESULT_TTL,
    &STATEMENT_MAX_STORE_BYTES,
    &STATEMENT_MAX_RESULT_BYTES,
    &STATEMENT_MAX_ACTIVE_PER_CALLER,
    &STATEMENT_STREAM_IDLE_TIMEOUT,
];

/// Whether the statement API is served on the Spark Connect listener.
pub static STATEMENT_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.statement.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether the SQL statement API (`/api/sql/v1/statements`: run a statement over HTTP and \
          read its result as Arrow or JSON) is served on the Spark Connect listener. Every \
          request needs the same bearer token a Spark Connect client sends. False leaves the \
          API's paths unserved: they answer as any other unknown path of the listener.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.3.3",
    spark_alias: None,
};

/// The directory of the statement API's kept results.
pub static STATEMENT_RESULT_DIR: ConfigEntry = ConfigEntry {
    key: "krishiv.statement.resultDir",
    value_type: ValueType::String,
    default: None,
    doc: "Directory where the statement API keeps results (Arrow IPC files, one directory a \
          statement). It is created private to the server's user (0700); an existing \
          directory others may read, write or enter is refused at start. It is emptied at \
          start-up: results do not survive a restart. Unset: `krishiv server` uses a `statement-results-<port>` \
          directory (the Spark Connect port) inside the spill directory (`krishiv.spill.dir`). Prefer a local disk: the directory is locked with `flock`, which on a network file system \
          may not keep a second host out of it.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.3.3",
    spark_alias: None,
};

/// The object-store prefix finished results are also kept under.
pub static STATEMENT_RESULT_URL: ConfigEntry = ConfigEntry {
    key: "krishiv.statement.resultUrl",
    value_type: ValueType::String,
    default: None,
    doc: "An object-store prefix (`s3://bucket/results`, `gs://`, `abfss://`) the statement API \
          also uploads finished kept results to, with the server's own `fs.*` settings. Such a \
          result can be read after a restart, until `krishiv.statement.resultTtl`, by the same \
          caller with the same role while the access policy's version is unchanged. A failed \
          upload fails the statement. Set a lifecycle rule on the bucket as a backstop. Unset: \
          results do not survive a restart.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The size at which a kept result is cut into the next chunk.
pub static STATEMENT_CHUNK_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.statement.chunkBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(16 * MIB)),
    doc: "A kept result is cut into chunks, each a complete Arrow IPC stream read by \
          `GET .../result?chunk=N`: a chunk ends at the first batch boundary at or past this size.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.3.3",
    spark_alias: None,
};

/// How long a kept result stays after its statement finished.
pub static STATEMENT_RESULT_TTL: ConfigEntry = ConfigEntry {
    key: "krishiv.statement.resultTtl",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(3600))),
    doc: "How long the statement API keeps a result after its statement finished. Reading it \
          does not extend it. After that the statement reads `closed` and its result answers \
          410 `KRISHIV_STATEMENT_EXPIRED`; a stop of the server removes every result at once.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.3.3",
    spark_alias: None,
};

/// The most bytes all kept results may take together.
pub static STATEMENT_MAX_STORE_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.statement.maxStoreBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(50 * 1024 * MIB)),
    doc: "The most bytes the statement API's kept results may take on disk together. A \
          statement whose result would pass it fails with `KRISHIV_STATEMENT_RESULT_TOO_LARGE` \
          and its files are removed; write large results with `INSERT INTO` or an export.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.3.3",
    spark_alias: None,
};

/// The most bytes one statement's result may take.
pub static STATEMENT_MAX_RESULT_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.statement.maxResultBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(10 * 1024 * MIB)),
    doc: "The most bytes one statement's result may take through the statement API, kept on disk \
          or streamed (Arrow IPC bytes). A statement whose result passes it (checked after each \
          batch, so by at most one batch) fails with `KRISHIV_STATEMENT_RESULT_TOO_LARGE`, its \
          kept files are removed and a streamed body ends early; write large results with `INSERT INTO` or an export. \
          `krishiv.statement.maxStoreBytes` still bounds all results together.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.3.3",
    spark_alias: None,
};

/// The most statements one caller may have pending or running.
pub static STATEMENT_MAX_ACTIVE_PER_CALLER: ConfigEntry = ConfigEntry {
    key: "krishiv.statement.maxActivePerCaller",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(20)),
    doc: "The most statements of the statement API one caller (the token's subject and tenant) \
          may have pending or running at once. One more answers 429 \
          `KRISHIV_STATEMENT_TOO_MANY` with `Retry-After`. At least 1: 0 or less is refused at start-up.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.3.3",
    spark_alias: None,
};

/// How long a streamed result may go unread before its statement is cancelled.
pub static STATEMENT_STREAM_IDLE_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.statement.streamIdleTimeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(300))),
    doc: "A statement whose result is streamed (`disposition: stream`) is cancelled when its \
          client reads nothing for this long, or drops the connection.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.3.3",
    spark_alias: None,
};
