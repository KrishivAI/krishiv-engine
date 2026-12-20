// SPDX-License-Identifier: Apache-2.0
//! The config entries of the streaming runtime: the credit budget of a
//! stream receiver and the largest frame a sender cuts (S0 §1.3, S3), the
//! adaptive epoch's ceiling and switch (S3-B), late rows, delivery and unaligned checkpoints.

use std::borrow::Cow;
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

/// `krishiv.stream.lateRows`.
pub static STREAM_LATE_ROWS: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.lateRows",
    value_type: ValueType::Enum(&["auto", "drop", "side_output"]),
    default: Some(ConfigValue::String(Cow::Borrowed("auto"))),
    doc: "What a stateful streaming operator does with a row that arrives at or below the \
          watermark. Every late row is counted per operator either way (`system.streams` \
          `late_rows_dropped`). `drop` drops it, as Spark does. `side_output` also writes it to \
          the table `<target>__late` beside the query's target, with the columns `_epoch`, \
          `_operator` and `_watermark_us` added. `auto` is `side_output` for pipelines and \
          incremental views and `drop` for Spark-API (`writeStream`) queries, which keep \
          Spark's behaviour unless this is set.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.stream.delivery`.
pub static STREAM_DELIVERY: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.delivery",
    value_type: ValueType::Enum(&["auto", "exactly_once", "at_least_once"]),
    default: Some(ConfigValue::String(Cow::Borrowed("auto"))),
    doc: "The delivery guarantee a streaming query asks of its sinks. The sink option \
          `krishiv.delivery` sets it for one sink and wins over this key. `auto` takes what the \
          sink provides: `exactly_once` for the two-phase-commit sinks (Iceberg, Delta), \
          `at_least_once` for the others (Kafka, `foreach`, `foreachBatch`, console, memory). \
          `exactly_once` on a sink that provides only at-least-once delivery fails the query at \
          start. `at_least_once` is a lower bound: a two-phase-commit sink still commits exactly \
          once.",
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
