// SPDX-License-Identifier: Apache-2.0
//! The config entries of the streaming runtime: the credit budget of a
//! stream receiver and the largest frame a sender cuts (S0 §1.3, S3), the
//! adaptive epoch's ceiling and switch (S3-B), and unaligned checkpoints.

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
          reads it yet: it takes effect with the epoch coordinator (0.4 S2), which also adds \
          `krishiv.stream.epochInterval` and `krishiv.checkpointInterval`.",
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
