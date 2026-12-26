// SPDX-License-Identifier: Apache-2.0
//! `DataStreamWriter` (`df.writeStream`): the sink, output mode and names of a streaming query, and
//! the checks Spark makes before it starts one, in Spark's order.

use krishiv_common::error::{
    DataSourceNotFound, KrishivError, LegacyErrorTemp1194, LegacyErrorTemp1298,
    LegacyErrorTemp2047, StreamingOutputModeUnsupportedDatasource, WriteStreamNotAllowed,
};
use krishiv_plan::analyzer::{OutputMode, StreamingRules, check_streaming};

use super::{Options, flag, is_file_format, is_known, one_path, option, set_option};
use crate::DataFrame;

const CHECKPOINT: &str = "spark.sql.streaming.checkpointLocation";

/// Writes a streaming query ([`DataFrame::write_stream`]; PySpark's `DataStreamWriter`).
#[derive(Debug, Clone)]
#[must_use]
pub struct DataStreamWriter {
    df: DataFrame,
    format: String,
    mode: String,
    query_name: Option<String>,
    partition_by: Vec<String>,
    options: Options,
}

impl DataStreamWriter {
    pub(super) fn new(df: DataFrame) -> Self {
        Self {
            df,
            format: "parquet".to_owned(),
            mode: "append".to_owned(),
            query_name: None,
            partition_by: Vec::new(),
            options: Options::new(),
        }
    }

    /// The sink, ignoring case (default `parquet`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let writer = s.read_stream().format("rate").load()?.write_stream().format("console");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn format(mut self, format: &str) -> Self {
        format.clone_into(&mut self.format);
        self
    }

    /// One option of the sink; keys ignore case and the last value wins.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let writer = ticks.write_stream().option("checkpointLocation", "/data/checkpoint");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn option(mut self, key: &str, value: &str) -> Self {
        set_option(&mut self.options, key, value);
        self
    }

    /// Several options, as [`Self::option`].
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let writer = ticks.write_stream().options([("checkpointLocation", "/data/checkpoint")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn options<'a>(self, options: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        options
            .into_iter()
            .fold(self, |writer, (key, value)| writer.option(key, value))
    }

    /// The name of the query, and of the table a `memory` sink fills.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let writer = ticks.write_stream().format("memory").query_name("ticks");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn query_name(mut self, name: &str) -> Self {
        self.query_name = Some(name.to_owned());
        self
    }

    /// `append` (the default), `update` or `complete`, ignoring case. Another word is refused by
    /// [`Self::start`], as `DataFrameWriter::mode` leaves its word to the write.
    ///
    /// ```
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let e = ticks.write_stream().output_mode("foo").start().await.unwrap_err();
    /// assert_eq!(e.error_class().name(), "STREAMING_OUTPUT_MODE.INVALID");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// # }).unwrap();
    /// ```
    pub fn output_mode(mut self, mode: &str) -> Self {
        mode.clone_into(&mut self.mode);
        self
    }

    /// The columns a file sink lays its folders out by.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let writer = ticks.write_stream().partition_by(["value"]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn partition_by<S: AsRef<str>>(mut self, columns: impl IntoIterator<Item = S>) -> Self {
        self.partition_by = columns.into_iter().map(|c| c.as_ref().to_owned()).collect();
        self
    }

    /// Checks the query as Spark does before it starts one. Running it is not supported yet, so a
    /// query that passes every check is refused last.
    ///
    /// ```
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let writer = ticks.write_stream().format("noop").output_mode("complete");
    /// let e = writer.start().await.unwrap_err();
    /// assert_eq!(e.error_class().name(), "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Errors
    /// `WRITE_STREAM_NOT_ALLOWED` for a batch frame, before anything else is checked;
    /// `STREAMING_OUTPUT_MODE.INVALID` for an unknown output mode; Spark's errors for the sink, its path, the
    /// checkpoint location and the operators of the query; else `KRISHIV_UNSUPPORTED_FEATURE`.
    pub async fn start(self) -> Result<(), KrishivError> {
        self.check(None).await
    }

    /// [`Self::start`] writing to `path`.
    ///
    /// ```
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let e = ticks.write_stream().option("path", "/a").start_path("/b").await.unwrap_err();
    /// assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_1188");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Errors
    /// Those of [`Self::start`], and Spark's error for a `path` option beside the argument unless
    /// `spark.sql.legacy.pathOptionBehavior.enabled` is true.
    pub async fn start_path(self, path: &str) -> Result<(), KrishivError> {
        self.check(Some(path)).await
    }

    async fn check(mut self, path: Option<&str>) -> Result<(), KrishivError> {
        let df = self.df.clone();
        let session = df.session.clone();
        let analysis = session
            .on_executor(async move { df.analysis().await })
            .await?;
        let root = analysis.analyzed.plan.root();
        if !root.is_streaming() {
            return Err(WriteStreamNotAllowed {}.into());
        }
        let mode = OutputMode::parse(&self.mode)?;
        if let Some(path) = path {
            one_path(&session, &self.options, "start")?;
            set_option(&mut self.options, "path", path);
        }
        let sink = super::provider(&self.format);
        if sink == "memory" && self.query_name.is_none() {
            return Err(LegacyErrorTemp1194 {}.into());
        }
        if !is_known(&sink) {
            return Err(DataSourceNotFound {
                provider: self.format,
            }
            .into());
        }
        if is_file_format(&sink) {
            if option(&self.options, "path").is_none() {
                return Err(LegacyErrorTemp2047 {}.into());
            }
            if mode != OutputMode::Append {
                return Err(StreamingOutputModeUnsupportedDatasource {
                    class_name: sink,
                    output_mode: mode.name().to_owned(),
                }
                .into());
            }
        }
        // These sinks take a temporary checkpoint folder.
        let temporary = ["memory", "console", "noop"].contains(&sink.as_str());
        if !temporary
            && option(&self.options, "checkpointLocation").is_none()
            && session.conf().get(CHECKPOINT).is_none()
        {
            return Err(LegacyErrorTemp1298 {
                config: CHECKPOINT.to_owned(),
            }
            .into());
        }
        let rules = StreamingRules {
            unsupported_operations: flag(&session, "spark.sql.streaming.unsupportedOperationCheck"),
            correctness: flag(
                &session,
                "spark.sql.streaming.statefulOperator.checkCorrectness.enabled",
            ),
            avro_state: session
                .conf()
                .get("spark.sql.streaming.stateStore.encodingFormat")
                .is_some_and(|v| v.eq_ignore_ascii_case("avro")),
        };
        check_streaming(root, mode, rules)?;
        let partitioned = if self.partition_by.is_empty() {
            ""
        } else {
            " with partition columns"
        };
        Err(super::unsupported(format!(
            "running a streaming query into `{sink}`{partitioned}"
        )))
    }
}
