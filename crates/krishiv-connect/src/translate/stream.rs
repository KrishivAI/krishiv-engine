// SPDX-License-Identifier: Apache-2.0
//! Structured Streaming over Connect (P4 S20): what a streaming `Read` and `write_stream_operation_start` ask of the
//! session (Spark's `SparkConnectPlanner` `handleWriteStreamOperationStart`). The query commands need no translation:
//! the server reads the proto's `oneof` itself.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_types::StructType;

use super::Result;
use super::errors::{not_set, unsupported_field};
use crate::proto::v4_3 as pb;
use crate::proto::v4_3::streaming_foreach_function::Function;
use crate::proto::v4_3::write_stream_operation_start::{SinkDestination, Trigger};

/// A `Read` with `is_streaming`: the state of PySpark's `DataStreamReader` when `load` or `table` is called.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamRead {
    /// The source's format as the client wrote it.
    pub format: String,
    /// The user's schema, if set.
    pub schema: Option<StructType>,
    /// The paths of `load(path)`.
    pub paths: Vec<String>,
    /// The reader's options.
    pub options: BTreeMap<String, String>,
    /// The name of `readStream.table(name)`; then the format, schema and paths are not used.
    pub table: Option<String>,
}

/// How often a started query runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamTriggerSpec {
    /// `processingTime`.
    ProcessingTime(Duration),
    /// `once`.
    Once,
    /// `availableNow`.
    AvailableNow,
    /// `continuous`.
    Continuous(Duration),
    /// `realTime`.
    RealTime(Duration),
}

/// Where a started query writes besides its format and options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamDestination {
    /// `start()`.
    None,
    /// `start(path)`.
    Path(String),
    /// `toTable(name)`.
    Table(String),
}

/// The pickled function of `DataStreamWriter.foreach` or `foreachBatch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamForeachSpec {
    /// The client's pickled function.
    pub command: Vec<u8>,
    /// The client's Python `major.minor`.
    pub python_ver: String,
}

/// The state of PySpark's `DataStreamWriter` when the query is started (without the input relation).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamStartSpec {
    /// The sink's format; empty for the session's default.
    pub format: String,
    /// The writer's options.
    pub options: BTreeMap<String, String>,
    /// `partitionBy`.
    pub partition_by: Vec<String>,
    /// `outputMode`; empty for the default.
    pub output_mode: String,
    /// `queryName`; empty for none.
    pub query_name: String,
    /// The trigger; `None` for the default.
    pub trigger: Option<StreamTriggerSpec>,
    /// The path or table.
    pub destination: StreamDestination,
    /// `foreach(f)`: the query calls `f` for each row instead of writing to `format`.
    pub foreach: Option<StreamForeachSpec>,
    /// `foreachBatch(f)`: the query calls `f` for each micro-batch instead of writing to `format`.
    pub foreach_batch: Option<StreamForeachSpec>,
}

/// The writer state of a `write_stream_operation_start`.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a Scala `foreach` or `foreachBatch`, `clusterBy` and an interval that does
/// not parse.
pub fn stream_start_spec(w: &pb::WriteStreamOperationStart) -> Result<StreamStartSpec> {
    const MESSAGE: &str = "WriteStreamOperationStart";
    let python = |field: &'static str, what: &str, f: Option<&pb::StreamingForeachFunction>| match f
        .and_then(|f| f.function.as_ref())
    {
        None => Ok(None),
        Some(Function::PythonFunction(f)) => Ok(Some(StreamForeachSpec {
            command: f.command.clone(),
            python_ver: f.python_ver.clone(),
        })),
        Some(Function::ScalaFunction(_)) => Err(unsupported_field(MESSAGE, field, what)),
    };
    let foreach = python(
        "foreach_writer",
        "a Scala foreach writer",
        w.foreach_writer.as_ref(),
    )?;
    let foreach_batch = python(
        "foreach_batch",
        "a Scala foreachBatch function",
        w.foreach_batch.as_ref(),
    )?;
    if !w.clustering_column_names.is_empty() {
        return Err(unsupported_field(
            MESSAGE,
            "clustering_column_names",
            "clusterBy for streams",
        ));
    }
    let interval = |field: &'static str, text: &str| {
        interval(text).ok_or_else(|| unsupported_field(MESSAGE, field, "this trigger interval"))
    };
    let trigger = match &w.trigger {
        None => None,
        Some(Trigger::ProcessingTimeInterval(t)) => Some(StreamTriggerSpec::ProcessingTime(
            interval("processing_time_interval", t)?,
        )),
        Some(Trigger::AvailableNow(_)) => Some(StreamTriggerSpec::AvailableNow),
        Some(Trigger::Once(_)) => Some(StreamTriggerSpec::Once),
        Some(Trigger::ContinuousCheckpointInterval(t)) => Some(StreamTriggerSpec::Continuous(
            interval("continuous_checkpoint_interval", t)?,
        )),
        Some(Trigger::RealTimeBatchDuration(t)) => Some(StreamTriggerSpec::RealTime(interval(
            "real_time_batch_duration",
            t,
        )?)),
    };
    let destination = match &w.sink_destination {
        None => StreamDestination::None,
        Some(SinkDestination::Path(p)) => StreamDestination::Path(p.clone()),
        Some(SinkDestination::TableName(t)) => {
            if t.is_empty() {
                return Err(not_set(
                    "spark.connect.WriteStreamOperationStart",
                    "TABLE_NAME_NOT_SET",
                ));
            }
            StreamDestination::Table(t.clone())
        }
    };
    Ok(StreamStartSpec {
        format: w.format.clone(),
        options: w.options.clone(),
        partition_by: w.partitioning_column_names.clone(),
        output_mode: w.output_mode.clone(),
        query_name: w.query_name.clone(),
        trigger,
        destination,
        foreach,
        foreach_batch,
    })
}

/// A trigger's interval as Spark writes it: `10 seconds`, `1 minute 30 seconds`, `interval 5 seconds` or `500ms`.
/// Months and years are not fixed lengths and do not parse.
fn interval(text: &str) -> Option<Duration> {
    let lower = text.trim().to_ascii_lowercase();
    let lower = lower.strip_prefix("interval ").unwrap_or(&lower);
    let mut words = lower.split_whitespace();
    let mut total = Duration::ZERO;
    let mut any = false;
    while let Some(word) = words.next() {
        let digits = word
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(word.len());
        let (n, attached) = word.split_at(digits);
        let n: u64 = n.parse().ok()?;
        let unit = if attached.is_empty() {
            words.next()?
        } else {
            attached
        };
        let micros: u64 = match unit {
            "us" | "microsecond" | "microseconds" => 1,
            "ms" | "millisecond" | "milliseconds" => 1_000,
            "s" | "second" | "seconds" => 1_000_000,
            "m" | "min" | "minute" | "minutes" => 60_000_000,
            "h" | "hour" | "hours" => 3_600_000_000,
            "d" | "day" | "days" => 86_400_000_000,
            "week" | "weeks" => 604_800_000_000,
            _ => return None,
        };
        total = total.checked_add(Duration::from_micros(n.checked_mul(micros)?))?;
        any = true;
    }
    any.then_some(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intervals() {
        let secs = |s| Some(Duration::from_secs(s));
        assert_eq!(interval("10 seconds"), secs(10));
        assert_eq!(interval("interval 1 minute 30 seconds"), secs(90));
        assert_eq!(interval("500ms"), Some(Duration::from_millis(500)));
        assert_eq!(interval("1 month"), None);
        assert_eq!(interval(""), None);
    }

    #[test]
    fn a_python_foreach_batch_is_kept_and_so_is_a_path() {
        let mut w = pb::WriteStreamOperationStart {
            format: "noop".to_owned(),
            sink_destination: Some(SinkDestination::Path("/a".to_owned())),
            ..Default::default()
        };
        let spec = stream_start_spec(&w).unwrap();
        assert_eq!(spec.destination, StreamDestination::Path("/a".to_owned()));
        assert_eq!(spec.foreach_batch, None);
        w.foreach_batch = Some(pb::StreamingForeachFunction {
            function: Some(Function::PythonFunction(pb::PythonUdf {
                command: vec![1],
                python_ver: "3.12".to_owned(),
                ..Default::default()
            })),
        });
        let spec = stream_start_spec(&w).unwrap();
        assert_eq!(spec.foreach_batch.map(|f| f.command), Some(vec![1]));
        assert_eq!(spec.foreach, None);
    }

    #[test]
    fn a_python_foreach_is_kept_and_a_scala_one_refused() {
        let writer = |function| pb::WriteStreamOperationStart {
            foreach_writer: Some(pb::StreamingForeachFunction {
                function: Some(function),
            }),
            ..Default::default()
        };
        let python = writer(Function::PythonFunction(pb::PythonUdf {
            command: b"f".to_vec(),
            python_ver: "3.12".to_owned(),
            ..Default::default()
        }));
        let spec = stream_start_spec(&python).unwrap().foreach.unwrap();
        assert_eq!(
            (spec.command, spec.python_ver.as_str()),
            (b"f".to_vec(), "3.12")
        );
        let scala = writer(Function::ScalaFunction(Default::default()));
        assert!(stream_start_spec(&scala).is_err());
    }
}
