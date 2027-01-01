// SPDX-License-Identifier: Apache-2.0
//! The `spark.sql.streaming.*` settings the engine reads outside the config registry (F-10).
//!
//! The query writer, the reader and the stream coordinator read these from the session's or the query's confs, so a
//! `SET` of one is stored without the unknown-key warning. `docs/reference/streaming/support.md` lists every
//! streaming setting; `krishiv-session`'s `streaming_support_table` test keeps that page and this list together.

/// The settings the engine reads, sorted. A registered alias (`minBatchesToRetain`) is not listed: the registry
/// finds it first.
pub const HONOURED_STREAMING_CONFS: &[&str] = &[
    "spark.sql.streaming.checkpointLocation",
    "spark.sql.streaming.forceDeleteTempCheckpointLocation",
    "spark.sql.streaming.multipleWatermarkPolicy",
    "spark.sql.streaming.noDataMicroBatches.enabled",
    "spark.sql.streaming.noDataProgressEventInterval",
    "spark.sql.streaming.numRecentProgressUpdates",
    "spark.sql.streaming.pollingDelay",
    "spark.sql.streaming.realTimeMode.allowlistCheck",
    "spark.sql.streaming.realTimeMode.asyncProgressTrackingByDefault.enabled",
    "spark.sql.streaming.realTimeMode.dangerouslyAllowCheckpointV1.enabled",
    "spark.sql.streaming.realTimeMode.minBatchDuration",
    "spark.sql.streaming.schemaInference",
    "spark.sql.streaming.stateStore.checkpointFormatVersion",
    "spark.sql.streaming.stateStore.encodingFormat",
    "spark.sql.streaming.stateStore.providerClass",
    "spark.sql.streaming.statefulOperator.checkCorrectness.enabled",
    "spark.sql.streaming.stopActiveRunOnRestart",
    "spark.sql.streaming.stopTimeout",
    "spark.sql.streaming.triggerAvailableNowWrapper.enabled",
    "spark.sql.streaming.unsupportedOperationCheck",
];
