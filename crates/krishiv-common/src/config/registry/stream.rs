// SPDX-License-Identifier: Apache-2.0
//! The config entries of the streaming runtime: the credit budget of a
//! stream receiver and the largest frame a sender cuts (S0 §1.3, S3), the
//! adaptive epoch's ceiling and switch (S3-B), the epoch coordinator's
//! cadences and bounds (S0 §2.4, S2 §4.3), and unaligned checkpoints.

use std::time::Duration;

use super::MIB;
use crate::config::{ConfigEntry, ConfigValue, Scope, SettableBy, ValueType};

/// The credit floor each input of a stream receiver keeps (S0 §1.3).
pub static STREAM_MIN_INPUT_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.minInputBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(256 * 1024)),
    doc: "Bytes of credit each input of a streaming task's receiver always keeps, reserved from \
          the task's memory when the receiver is built, so a slow input cannot starve the \
          others. A sender holding less credit than this waits; a single row larger than it \
          is still sent alone. Must be above zero and at most \
          `krishiv.stream.maxFrameBytes`. Fixed for a run when it starts.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The credit a stream receiver shares among its inputs (S0 §1.3).
pub static STREAM_RECEIVER_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.receiverBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(8 * MIB)),
    doc: "Bytes of credit a streaming task's receiver shares among its busy inputs, on top of \
          each input's `krishiv.stream.minInputBytes`, reserved from the task's memory. When \
          the receiver's operator is slower than its inputs, the senders wait for credit, \
          and the wait reaches back to the sources (backpressure). Zero leaves only the \
          per-input floors. Fixed for a run when it starts.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The largest data frame a stream sender cuts (S0 §1.3).
pub static STREAM_MAX_FRAME_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.maxFrameBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(4 * MIB)),
    doc: "Largest frame of rows a streaming task sends to the next one. A larger batch is cut \
          into frames of at most this size, or of the credit the receiver granted when that \
          is smaller. Must be at least `krishiv.stream.minInputBytes`. Fixed for a run when \
          it starts.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Experimental: unaligned streaming checkpoints.
pub static EXPERIMENTAL_UNALIGNED_CHECKPOINTS: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.unalignedCheckpoints",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: allow unaligned checkpoints under sustained backpressure.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    version_added: "0.1.0",
    spark_alias: None,
};

/// The longest epoch the adaptive epoch sizing grows to (S3-B, ADR 0015 §6).
pub static STREAM_MAX_EPOCH_INTERVAL: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.maxEpochInterval",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(10))),
    doc: "Longest interval between a streaming query's barriers when its epochs grow under \
          load: the per-epoch work of its slowest task doubles the interval while that work \
          takes over half of it and a task is backpressured, and halves it back toward \
          `krishiv.stream.epochInterval` once the load is gone. At most \
          `krishiv.checkpointInterval`, and at least `krishiv.stream.epochInterval`, when \
          set; the default is lowered to `krishiv.checkpointInterval` when that is shorter. \
          Continuous queries adapt; epoch-batched ones only with \
          `krishiv.experimental.stream.adaptEpochs`. Fixed for a run when it starts. Nothing \
          reads it yet: it takes effect when streaming queries run on the epoch coordinator \
          (0.4).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Experimental: adaptive epoch sizing in the epoch-batched profile (S3-B).
pub static EXPERIMENTAL_STREAM_ADAPT_EPOCHS: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.stream.adaptEpochs",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental: let an epoch-batched streaming query's epochs grow under load, as a \
          continuous query's do (see `krishiv.stream.maxEpochInterval`). Off by default \
          because the trigger interval is observable there: batch ids and \
          `processingTime` follow it as in Spark. Nothing reads it yet: it takes effect with \
          the epoch coordinator (0.4 S2).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The interval between a continuous query's barriers (S0 §2.4, S2 §4.3).
pub static STREAM_EPOCH_INTERVAL: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.epochInterval",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(1))),
    doc: "Interval between the barriers of a continuous streaming query: each barrier closes an \
          epoch, so its rows are emitted and its watermark advances. A barrier is a checkpoint \
          barrier only when `krishiv.checkpointInterval` has passed since the last one. An \
          epoch-batched query cuts its epochs at its trigger's interval instead, and every \
          barrier there is a checkpoint. Must be above zero. Fixed for a run when it starts. \
          Provisional default, to be tuned by the epoch interval experiment (E16). Nothing reads it yet: it takes effect when streaming queries run on \
          the epoch coordinator (0.4).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The time between a continuous query's checkpoints (S0 §2.4 as amended by S3-B).
pub static STREAM_CHECKPOINT_INTERVAL: ConfigEntry = ConfigEntry {
    key: "krishiv.checkpointInterval",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(10))),
    doc: "Time between the checkpoints of a continuous streaming query: a barrier is a \
          checkpoint barrier, which commits state and prepares the sinks, when this much time \
          has passed since the last checkpoint barrier, whatever the epochs' length. A barrier \
          records its kind, so a replay cuts the same checkpoints. Epoch-batched queries \
          checkpoint every epoch, as Spark commits each micro-batch. Must be above zero. Fixed \
          for a run when it starts. Provisional default, to be tuned by the checkpoint \
          interval experiment (E16). Nothing reads it yet: it takes effect when streaming queries run on \
          the epoch coordinator (0.4).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// How many checkpoints make one lake commit (S0 §2.4, §5.2).
pub static STREAM_COMMIT_EVERY_CHECKPOINTS: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.commitEveryCheckpoints",
    value_type: ValueType::Int32 { min: 1 },
    default: Some(ConfigValue::Int(1)),
    doc: "Number of checkpoints whose prepared sink transactions a streaming query commits to \
          its lake tables together. One grouping holds for every sink of the query, so a \
          commit group means the same checkpoints on each of them. 1 commits every \
          checkpoint. At least 1. Fixed for a run when it starts. Provisional default, to be \
          tuned by the lake commit cadence experiment (E26). Nothing reads it yet: it takes effect when streaming queries run on \
          the epoch coordinator (0.4).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// How many checkpoint epochs may await their manifest at once (S2 R11).
pub static STREAM_MAX_IN_FLIGHT_CHECKPOINTS: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.maxInFlightCheckpoints",
    value_type: ValueType::Int32 { min: 1 },
    default: Some(ConfigValue::Int(1)),
    doc: "Most checkpoint epochs of a continuous streaming query whose barrier was requested \
          and whose checkpoint is not yet durable. At the bound the next checkpoint barrier \
          waits; barriers that only close an epoch do not. An epoch that waits only for its \
          group's lake commit does not count. At least 1. Fixed for a run when it starts. Nothing reads it yet: it takes effect when streaming queries run on \
          the epoch coordinator (0.4).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// How many times an epoch is attempted before the query fails (S0 §2.7, S2 R17).
pub static STREAM_MAX_EPOCH_ATTEMPTS: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.maxEpochAttempts",
    value_type: ValueType::Int32 { min: 1 },
    default: Some(ConfigValue::Int(4)),
    doc: "Most attempts a streaming query makes at one epoch, counted since its newest durable \
          checkpoint, before it fails with the last failure as the cause; as \
          `spark.task.maxFailures`, the first run counts. A new durable checkpoint resets the \
          count. At least 1. Fixed for a run when it starts. Nothing reads it yet: it takes effect when streaming queries run on \
          the epoch coordinator (0.4).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// How many checkpoints a streaming query keeps to fall back to (S0 §5.5, S2 R16 (b)).
pub static STREAM_MIN_EPOCHS_TO_RETAIN: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.minEpochsToRetain",
    // Spark accepts any int when it is set and refuses one below 1 when the query starts
    // ("minBatchesToRetain has to be positive"); the coordinator refuses it there too.
    value_type: ValueType::Int32 { min: i32::MIN },
    default: Some(ConfigValue::Int(100)),
    doc: "Number of the newest readable checkpoints a streaming query keeps, so a restart can \
          fall back to an older one when the newest cannot be restored; an older checkpoint is \
          deleted, and its state released, once a newer one is durable. At least 1, checked when \
          the query starts. Spark's `spark.sql.streaming.minBatchesToRetain`. Fixed for a run \
          when it starts. Nothing reads it yet: it takes effect when streaming queries run on \
          the epoch coordinator (0.4).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.streaming.minBatchesToRetain"),
};

/// How long a recovering streaming query waits for its old tasks to close (S2 R16 (a)).
pub static STREAM_RECOVERY_CLOSE_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.recovery.closeTimeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(10))),
    doc: "Time a streaming query that restarts after a failure waits for the tasks of its \
          previous attempt to report that they closed before it starts the new attempt. A task \
          on a worker known to be dead is not waited for. When the time runs out the new \
          attempt starts anyway. Fixed for a run when it starts. Nothing reads it yet: it takes \
          effect when streaming queries run on the epoch coordinator (0.4).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// How long a cancelled streaming task has to stop (S0 §2.7, S2 R17).
pub static STREAM_CANCEL_GRACE_PERIOD: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.cancelGracePeriod",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(30))),
    doc: "Time a streaming task has to stop after its query cancels it, for a retry or a stop. \
          A task still running after it counts as lost: the query retries without it, or, \
          after a second grace period, fails. Fixed for a run when it starts. Nothing reads it yet: it takes effect when streaming queries run on \
          the epoch coordinator (0.4).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};
