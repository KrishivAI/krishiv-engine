// SPDX-License-Identifier: Apache-2.0
//! The config entries of the streaming runtime (`krishiv.stream.*`, unaligned checkpoints).

use std::borrow::Cow;

use crate::config::{ConfigEntry, ConfigValue, Scope, SettableBy, ValueType};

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
