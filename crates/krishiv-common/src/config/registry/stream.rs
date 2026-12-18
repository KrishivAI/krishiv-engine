// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.stream.*` config entries read when a streaming query starts: checkpoint retention
//! and the recovery rules of its start (S0 §5.4, §5.5; design 0.4-S6-S7 D3-D5). Each is fixed for
//! the query when it starts; a later `SET` applies to the next start.

use std::borrow::Cow;
use std::time::Duration;

use crate::config::{ConfigEntry, ConfigValue, Scope, SettableBy, ValueType};

const fn per_query(
    key: &'static str,
    value_type: ValueType,
    default: Option<ConfigValue>,
    doc: &'static str,
    spark_alias: Option<&'static str>,
) -> ConfigEntry {
    ConfigEntry {
        key,
        value_type,
        default,
        doc,
        scope: Scope::Session,
        settable_by: SettableBy::User,
        version_added: "0.4.0",
        spark_alias,
    }
}

/// How many checkpoints a streaming query keeps (Spark's `minBatchesToRetain`).
pub static STREAM_MIN_EPOCHS_TO_RETAIN: ConfigEntry = per_query(
    "krishiv.stream.minEpochsToRetain",
    ValueType::Int32 { min: 1 },
    Some(ConfigValue::Int(100)),
    "How many of its newest usable checkpoints a streaming query keeps; older ones and the state \
     only they name are deleted. A query that may fall back to an older checkpoint \
     (`krishiv.stream.recovery.onCorruptCheckpoint` = `previous`) needs at least 2.",
    Some("spark.sql.streaming.minBatchesToRetain"),
);

/// What a start does when the newest checkpoint is damaged.
pub static STREAM_RECOVERY_ON_CORRUPT_CHECKPOINT: ConfigEntry = per_query(
    "krishiv.stream.recovery.onCorruptCheckpoint",
    ValueType::Enum(&["previous", "fail"]),
    None,
    "What a streaming query does at start when its newest checkpoint is damaged (a bad checksum, \
     a file cut short or lost): `previous` restarts from the newest retained checkpoint that \
     verifies and replays its input from there, logging each one it skipped; `fail` stops with an \
     error, as Spark does. Unset, queries started through the Spark API use `fail` and pipelines, \
     materialized views and Krishiv-API streams use `previous`. A file from a newer Krishiv \
     version and an object-store error are never treated as damage.",
    None,
);

/// How much of the restored state a start verifies before the query runs.
pub static STREAM_RECOVERY_VERIFY_STATE: ConfigEntry = per_query(
    "krishiv.stream.recovery.verifyState",
    ValueType::Enum(&["structure", "full"]),
    Some(ConfigValue::String(Cow::Borrowed("structure"))),
    "How much of the restored state a streaming query checks before it runs: `structure` checks \
     that every state file exists with its size and that its index passes its checksum, and checks \
     every block in the background when the query may fall back; `full` reads every block first. \
     A start after a crash or a state read error checks every block whatever the setting.",
    None,
);

/// Most failed starts in a row before a start refuses.
pub static STREAM_RECOVERY_MAX_FAILED_STARTS: ConfigEntry = per_query(
    "krishiv.stream.recovery.maxFailedStarts",
    ValueType::Int32 { min: 0 },
    None,
    "Most starts in a row that died without a checkpoint (a kill, out of memory) before the next \
     start refuses with an error naming the count and the last cause; 0 means no limit. Each such \
     death leaves state behind that only a later checkpoint cleans up. To start once more, fix the \
     cause and set the key above the count (or 0); the first checkpoint resets the count. Unset, \
     queries started through the Spark API have no limit (as Spark) and pipelines stop at 100.",
    None,
);

/// Most generations of restored state an instance may chain before a start refuses.
pub static STREAM_RECOVERY_MAX_ANCESTORS: ConfigEntry = per_query(
    "krishiv.stream.recovery.maxAncestors",
    ValueType::Int32 { min: 0 },
    None,
    "Most earlier state stores one state store of a streaming query may still read from after \
     restarts before a start refuses (0 means no limit). Each restart reads the state of the run \
     before until a compaction rewrites it; restarts faster than compaction lengthen the chain. \
     Unset, queries started through the Spark API have no limit (as Spark) and pipelines stop at \
     64.",
    None,
);

/// How long a stopping query waits for each task to close its state.
pub static STREAM_RECOVERY_CLOSE_TIMEOUT: ConfigEntry = per_query(
    "krishiv.stream.recovery.closeTimeout",
    ValueType::Duration,
    Some(ConfigValue::Duration(Duration::from_secs(30))),
    "How long a streaming query that fails before its first checkpoint waits for each task to \
     close its state before it deletes the state the attempt wrote. A task that does not close in \
     time keeps its state until a later checkpoint cleans it up. Counted inside the recovery time \
     of a retry.",
    None,
);
