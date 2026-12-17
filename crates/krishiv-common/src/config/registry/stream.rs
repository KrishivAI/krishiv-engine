// SPDX-License-Identifier: Apache-2.0
//! The config entries of the streaming runtime (`krishiv.stream.*`).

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
