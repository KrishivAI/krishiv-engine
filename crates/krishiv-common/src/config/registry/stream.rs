// SPDX-License-Identifier: Apache-2.0
//! The config entries of the streaming runtime: the credit budget of a
//! stream receiver and the largest frame a sender cuts (S0 §1.3, S3), the
//! adaptive epoch's ceiling and switch (S3-B), late rows, future rows, delivery, unaligned checkpoints, and the
//! entries read when a streaming query starts: checkpoint retention and the
//! recovery rules of its start (S0 §5.4, §5.5; design 0.4-S6-S7 D3-D5), each
//! fixed for the query when it starts (a later `SET` applies to the next start);
//! and the operator's limits on active queries (design 0.4-DS-2 §4), set at start-up.

use std::borrow::Cow;
use std::time::Duration;

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &STREAM_MIN_INPUT_BYTES,
    &STREAM_RECEIVER_BYTES,
    &STREAM_MAX_FRAME_BYTES,
    &STREAM_LATE_ROWS,
    &SUBSCRIBE_RETENTION,
    &STREAM_FUTURE_ROWS_MAX_AHEAD,
    &STREAM_FUTURE_ROWS_ACTION,
    &STREAM_DELIVERY,
    &EXPERIMENTAL_UNALIGNED_CHECKPOINTS,
    &STREAM_MAX_EPOCH_INTERVAL,
    &EXPERIMENTAL_STREAM_ADAPT_EPOCHS,
    &STREAM_MIN_EPOCHS_TO_RETAIN,
    &STREAM_RECOVERY_ON_CORRUPT_CHECKPOINT,
    &STREAM_RESTORE_ON_DEFINITION_CHANGE,
    &STREAM_RECOVERY_VERIFY_STATE,
    &STREAM_RECOVERY_MAX_FAILED_STARTS,
    &STREAM_RECOVERY_MAX_ANCESTORS,
    &STREAM_RECOVERY_CLOSE_TIMEOUT,
    &STREAM_SINK_COMMIT_RETRY_TIMEOUT,
    &STREAM_WRITER_TOKEN,
    &STREAM_WRITER_SCOPE,
    &PIPELINES_REQUEST_ID,
    &STREAM_STATE_FORMAT_UPGRADE,
    &STREAM_JOIN_STATE_BUCKET_MS,
    &STREAM_MODE,
    &STREAM_TRIGGERED_KIND,
    &STREAM_EPOCH_INTERVAL,
    &STREAM_CHECKPOINT_INTERVAL,
    &STREAM_COMMIT_EVERY_CHECKPOINTS,
    &STREAM_MAX_IN_FLIGHT_CHECKPOINTS,
    &STREAM_MAX_EPOCH_ATTEMPTS,
    &STREAM_CANCEL_GRACE_PERIOD,
    &STREAM_MAX_ACTIVE_QUERIES,
    &STREAM_MAX_ACTIVE_QUERIES_PER_PRINCIPAL,
    &STREAM_AUTHORIZATION_INTERVAL,
    &STREAM_STATE_TTL,
    &STREAM_STATE_TTL_CLOCK,
];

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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.stream.lateRows`.
pub static STREAM_LATE_ROWS: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.lateRows",
    value_type: ValueType::Enum(&["auto", "drop", "side_output"]),
    default: Some(ConfigValue::String(Cow::Borrowed("auto"))),
    doc: "What a stateful streaming operator does with a row that arrives at or below the \
          watermark. Every late row is counted per operator either way. `drop` drops it, as \
          Spark does. `side_output` also writes it to the table `<target>__late` beside the \
          query's target, with the columns `_epoch`, `_operator` and `_watermark_us` added. \
          `auto` is `side_output` for pipelines and incremental views and `drop` for Spark-API \
          (`writeStream`) queries, which keep Spark's behaviour unless this is set. The side \
          table needs exactly-once sinks and one input schema for all late rows: without them \
          `auto` falls back to `drop`, and an explicit `side_output` is refused before the query \
          starts. Queries started from SQL, Python or Spark Connect do not write the side table \
          yet, and `system.streams` does not show the counts yet.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.stream.futureRows.maxAhead`.
pub static STREAM_FUTURE_ROWS_MAX_AHEAD: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.futureRows.maxAhead",
    value_type: ValueType::Duration,
    default: None,
    doc: "How far ahead of its epoch's timestamp the event time of a streaming row may be. A row \
          further ahead is a future row: it is counted per watermark and handled as \
          `krishiv.stream.futureRows.action` says, so one record with a wrong clock cannot move \
          the watermark past every open window. Unset, the default, there is no such limit, as \
          in Spark. The epoch's recorded timestamp is used, so a replayed epoch judges its rows \
          alike. In the continuous profile the value must be at least \
          `krishiv.stream.maxEpochInterval`. Fixed for a run when it starts; a restart takes the \
          session's value, and replays an epoch of the last run under the value that run had.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.stream.futureRows.action`.
pub static STREAM_FUTURE_ROWS_ACTION: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.futureRows.action",
    value_type: ValueType::Enum(&["ignore", "cap", "side_output"]),
    default: Some(ConfigValue::String(Cow::Borrowed("ignore"))),
    doc: "What happens to a row further ahead than `krishiv.stream.futureRows.maxAhead`; without \
          that limit this has no effect. `ignore` keeps the row in the query but does not count \
          it for the watermark. `cap` keeps the row and counts it as if its event time were at \
          the limit, which can close windows early when the limit is larger than the watermark \
          delay. `side_output` does not count it and writes it to the table `<target>__future` \
          instead of passing it on. Under `ignore` and `cap` a row dated 2099 still opens a 2099 \
          window, whose state stays until the watermark gets there; use `side_output` to keep \
          such rows out of the state.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// Experimental: unaligned streaming checkpoints.
pub static EXPERIMENTAL_UNALIGNED_CHECKPOINTS: ConfigEntry = ConfigEntry {
    key: "krishiv.experimental.unalignedCheckpoints",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Experimental, no effect yet: allow unaligned checkpoints under sustained backpressure.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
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
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

const fn per_query(
    key: &'static str,
    group: ConfigGroup,
    value_type: ValueType,
    default: Option<ConfigValue>,
    doc: &'static str,
    spark_alias: Option<&'static str>,
) -> ConfigEntry {
    ConfigEntry {
        key,
        group,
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
    ConfigGroup::General,
    // Spark 4.2.0 accepts any int when it is set and refuses one below 1 when the query starts
    // ("minBatchesToRetain has to be positive"); so does the coordinator (S2 R16 (b)).
    ValueType::Int32 { min: i32::MIN },
    Some(ConfigValue::Int(100)),
    "No effect yet. How many of its newest usable checkpoints a streaming query keeps; older ones and the state \
     only they name are deleted. A query that may fall back to an older checkpoint \
     (`krishiv.stream.recovery.onCorruptCheckpoint` = `previous`) needs at least 2. A value below 1 is \
     accepted when set and refused when the query starts, as in Spark.",
    Some("spark.sql.streaming.minBatchesToRetain"),
);

/// What a start does when the newest checkpoint is damaged.
pub static STREAM_RECOVERY_ON_CORRUPT_CHECKPOINT: ConfigEntry = per_query(
    "krishiv.stream.recovery.onCorruptCheckpoint",
    ConfigGroup::General,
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

/// What a start does when an operator's definition changed since the checkpoint was written.
pub static STREAM_RESTORE_ON_DEFINITION_CHANGE: ConfigEntry = per_query(
    "krishiv.stream.restore.onDefinitionChange",
    ConfigGroup::General,
    ValueType::Enum(&["spark", "error"]),
    Some(ConfigValue::String(Cow::Borrowed("spark"))),
    "What a query started through the Spark API does at start when a stateful operator's kind and \
     schemas match its checkpoint but its definition does not (other functions, arguments, keys or \
     inputs, for example `min` changed to `max`, or two aggregates that swapped places): `spark` \
     restores the state as Spark does and logs a warning, so the query may continue from state \
     that means something else; `error` refuses to start. Pipelines always refuse.",
    None,
);

/// How much of the restored state a start verifies before the query runs.
pub static STREAM_RECOVERY_VERIFY_STATE: ConfigEntry = per_query(
    "krishiv.stream.recovery.verifyState",
    ConfigGroup::General,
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
    ConfigGroup::General,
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
    ConfigGroup::General,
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
    ConfigGroup::General,
    ValueType::Duration,
    Some(ConfigValue::Duration(Duration::from_secs(10))),
    "How long a streaming query waits for its tasks to close their state when a run ends, and \
     how long closing a session waits for its queries to end. A task that does not close in time \
     keeps its state until a later checkpoint cleans it up.",
    None,
);
/// How long a failed sink commit is retried before the query fails.
pub static STREAM_SINK_COMMIT_RETRY_TIMEOUT: ConfigEntry = per_query(
    "krishiv.stream.sinkCommitRetryTimeout",
    ConfigGroup::General,
    ValueType::Duration,
    Some(ConfigValue::Duration(Duration::from_secs(60))),
    "How long a streaming query repeats a sink commit that failed, with growing waits between the \
     attempts, before the query fails with the last error. The checkpoint is already durable, so \
     only the commit is repeated and no data is read or computed again. Any error is repeated \
     except that another writer took over the query. `0s` fails the query at the first error.",
    None,
);
/// The writer token of a start: orders the starts of one query across processes.
pub static STREAM_WRITER_TOKEN: ConfigEntry = per_query(
    "krishiv.stream.writerToken",
    // A fence between deployments, not a setting of a query: a pipeline must not store one.
    ConfigGroup::Security,
    ValueType::PositiveInt,
    None,
    "A number that whoever starts a streaming query raises with every new deployment of it. The \
     checkpoint location stores the highest one it has seen: a start with a lower number is \
     refused, and an older run of the query stops at its next checkpoint. An equal number is a \
     restart of the same deployment; when both starts have a `krishiv.pipelines.requestId`, the \
     two must be the same. Once a location has a token, every start needs one. Unset, \
     the later of two runs replaces the earlier one, as in Spark.",
    None,
);

/// The pipeline a writer token belongs to.
pub static STREAM_WRITER_SCOPE: ConfigEntry = per_query(
    "krishiv.stream.writerScope",
    // As the token: it belongs to one start, and a pipeline must not store one.
    ConfigGroup::Security,
    ValueType::String,
    None,
    "What `krishiv.stream.writerToken` counts the starts of: the id of the pipeline that is \
     started. The first start of a pipeline chooses the id: a UUID in lower case that no pipeline \
     has. A pipeline run is refused when it names another pipeline, and when only some of the \
     token, this key and `krishiv.pipelines.requestId` are set.",
    None,
);

/// The request that starts a pipeline run.
pub static PIPELINES_REQUEST_ID: ConfigEntry = per_query(
    "krishiv.pipelines.requestId",
    // As the token: it belongs to one start, and a pipeline must not store one.
    ConfigGroup::Security,
    ValueType::String,
    None,
    "An id that whoever starts a pipeline run makes for each start. A repeat with the same id, \
     for example after a lost answer, returns the run that exists instead of starting another; \
     the same id with another `krishiv.stream.writerToken` is refused, and so is a repeat after \
     the run left the history (`krishiv.pipeline.historyRetention`). Set together with the token \
     and `krishiv.stream.writerScope`.",
    None,
);

/// Whether a start may raise the format of the files in its checkpoint location.
pub static STREAM_STATE_FORMAT_UPGRADE: ConfigEntry = per_query(
    "krishiv.stream.stateFormatUpgrade",
    ConfigGroup::General,
    ValueType::Enum(&["allow", "refuse"]),
    None,
    "Whether a streaming query may start on a checkpoint location whose files are in an older \
     format than this build writes. After such a start the older build cannot use the location \
     again. `refuse` stops the start before it writes anything, naming both versions; copy the \
     location and start on the copy instead. Unset, a start with `krishiv.stream.writerToken` \
     uses `refuse` and one without uses `allow`.",
    None,
);

/// The bucket width of a stream-stream join's new state (S13 D2).
pub static STREAM_JOIN_STATE_BUCKET_MS: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.join.stateBucketMs",
    value_type: ValueType::PositiveInt,
    default: None,
    doc: "Width in milliseconds of the event-time buckets that hold the buffered rows of a \
          stream-stream join with a time bound on both ends. A bucket is dropped once all of it \
          is behind the watermark, so a wider bucket keeps rows longer and a narrower one makes \
          an input row read more buckets. Unset: a quarter of the join's time interval, at least \
          one second. A query restarted from a checkpoint keeps the width its state was written \
          with. Joins on a window ignore it: their bucket is the window. SQL and \
          DataFrame queries cannot plan a stream-stream join yet, so it has no effect on them so far.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
    group: ConfigGroup::General,
};

/// How a streaming query runs (S4 §1).
pub static STREAM_MODE: ConfigEntry = ConfigEntry {
    key: "krishiv.mode",
    value_type: ValueType::Enum(&["continuous", "epoch-batched", "triggered"]),
    default: None,
    doc: "How a streaming query runs. `continuous` passes rows on as they arrive and checkpoints \
          by time; `epoch-batched` runs micro-batches, as Spark's processing-time trigger; \
          `triggered` processes the data that exists and ends. Set it as an option of \
          `writeStream`; together with a trigger that runs the query another way the start fails \
          with `KRISHIV_STREAM_MODE_CONFLICT`. `writeStream` does not read the session setting, \
          so that a query without a trigger runs as in Spark: the setting is the default for \
          streaming queries defined in SQL, which do not exist yet.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// What `krishiv.mode=triggered` runs (S4 §1).
pub static STREAM_TRIGGERED_KIND: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.triggeredKind",
    value_type: ValueType::Enum(&["availableNow", "once"]),
    default: Some(ConfigValue::String(Cow::Borrowed("availableNow"))),
    doc: "What a streaming query with `krishiv.mode=triggered` and no trigger runs. \
          `availableNow` processes the data that exists at the start in epochs of the sources' \
          read limits; `once` processes all of it in one epoch.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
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
          Provisional default, to be tuned by the epoch interval experiment (E16). Read by queries with `krishiv.mode=continuous`; a \
          real-time trigger fixes the interval itself.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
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
          interval experiment (E16). Read by queries with `krishiv.mode=continuous`; a \
          real-time trigger fixes the interval itself.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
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
          tuned by the lake commit cadence experiment (E26).",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
    group: ConfigGroup::General,
};

/// How many checkpoint epochs may await their manifest at once (S2 R11).
pub static STREAM_MAX_IN_FLIGHT_CHECKPOINTS: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.maxInFlightCheckpoints",
    value_type: ValueType::Int32 { min: 1 },
    default: Some(ConfigValue::Int(1)),
    doc: "Most checkpoint epochs of a continuous streaming query whose barrier was requested \
          and whose checkpoint is not yet durable. At the bound the next checkpoint barrier \
          waits; barriers that only close an epoch do not. An epoch that waits only for its \
          group's lake commit does not count. At least 1. Fixed for a run when it starts.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
    group: ConfigGroup::General,
};

/// How many times an epoch is attempted before the query fails (S0 §2.7, S2 R17).
pub static STREAM_MAX_EPOCH_ATTEMPTS: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.maxEpochAttempts",
    value_type: ValueType::Int32 { min: 1 },
    default: Some(ConfigValue::Int(4)),
    doc: "Most attempts a streaming query makes at one epoch, counted since its newest durable \
          checkpoint, before it fails with the last failure as the cause; as \
          `spark.task.maxFailures`, the first run counts. A new durable checkpoint resets the \
          count. At least 1. Fixed for a run when it starts. Nothing reads it yet: a failed \
          query ends, and its next start goes on from the newest checkpoint.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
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
          after a second grace period, fails. Fixed for a run when it starts.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The most streaming queries one process runs at a time (DS-2 §4).
pub static STREAM_MAX_ACTIVE_QUERIES: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.maxActiveQueries",
    value_type: ValueType::Int32 { min: 1 },
    default: Some(ConfigValue::Int(64)),
    doc: "Most streaming queries active in one process at a time. Each holds a thread and its own \
          query memory until it stops. A start past the limit is refused with \
          `KRISHIV_STREAM_TOO_MANY_QUERIES`. At least 1.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The most streaming queries one principal runs at a time (DS-2 §4).
pub static STREAM_MAX_ACTIVE_QUERIES_PER_PRINCIPAL: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.maxActiveQueriesPerPrincipal",
    value_type: ValueType::Int32 { min: 1 },
    default: Some(ConfigValue::Int(16)),
    doc: "Most streaming queries one principal has active in one process at a time, over all of \
          its sessions; `krishiv.stream.maxActiveQueries` still bounds them together. A start \
          past the limit is refused with `KRISHIV_STREAM_TOO_MANY_QUERIES`. At least 1.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// How long a running query goes without its rights checked again (DS-2 §4).
pub static STREAM_AUTHORIZATION_INTERVAL: ConfigEntry = ConfigEntry {
    key: "krishiv.stream.authorizationInterval",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(60))),
    doc: "Longest time a running streaming query goes on without its principal's rights to its \
          source and sink being checked again. They are also checked at every start and at the \
          first epoch after a grant changes. A check runs between two epochs; a query whose \
          right is gone fails there. Zero checks before every epoch.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.subscribe.retention` (design 0.4-S19): the oldest position a subscription resumes.
pub static SUBSCRIBE_RETENTION: ConfigEntry = ConfigEntry {
    key: "krishiv.subscribe.retention",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(24 * 60 * 60))),
    doc: "How old the first change after a resumed position may be for a changelog \
          subscription to resume there. An older position is refused with \
          `KRISHIV_SUBSCRIPTION_EXPIRED`. A subscription may ask for its own value. Read when \
          the subscription opens.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: None,
};

/// How long the state of an unbounded stateful operator is kept (S14).
pub static STREAM_STATE_TTL: ConfigEntry = per_query(
    "krishiv.stream.stateTtl",
    ConfigGroup::General,
    ValueType::Duration,
    None,
    "How long a streaming query keeps a key of a stateful operator that no watermark bounds \
     (deduplication without a watermark column, aggregation without a window) after the key was \
     last written. A key that expires is forgotten: a later row with it counts as new, so results \
     can differ from the same query run as a batch. Unset, such state is kept for ever, as in \
     Spark. The clock is `krishiv.stream.stateTtl.clock`. No operator applies it yet.",
    None,
);

/// The clock a state time-to-live is measured on (S14).
pub static STREAM_STATE_TTL_CLOCK: ConfigEntry = per_query(
    "krishiv.stream.stateTtl.clock",
    ConfigGroup::General,
    ValueType::Enum(&["event", "processing"]),
    Some(ConfigValue::String(Cow::Borrowed("event"))),
    "The clock `krishiv.stream.stateTtl` is measured on: `event` is the query's watermark, so a \
     replay expires the same keys, and the query must have one; `processing` is the start time \
     recorded for each epoch. A checkpoint keeps its clock: a query cannot restart from it with \
     the other one. It has no effect until an operator applies `krishiv.stream.stateTtl`.",
    None,
);
