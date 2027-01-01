// SPDX-License-Identifier: Apache-2.0
//! `DataStreamWriter` (`df.writeStream`): the sink, output mode and names of a streaming query, and
//! the checks Spark makes before it starts one, in Spark's order.

use std::sync::Arc;

use krishiv_common::error::{
    DataSourceNotFound, KrishivError, LegacyErrorTemp1194, LegacyErrorTemp1195,
    LegacyErrorTemp1197, LegacyErrorTemp1298, LegacyErrorTemp2047,
    StreamingOutputModeUnsupportedDatasource, WriteStreamNotAllowed,
};
use krishiv_plan::analyzer::{OutputMode, StreamingRules, check_streaming};
use krishiv_stream::sinks::foreach::ForeachWriter;

use super::{Options, flag, is_file_format, is_known, one_path, option, set_option};
use krishiv_stream::trigger::StreamTrigger as Trigger;

use crate::pipelines::flow_start::FlowStart;
use crate::stream::{Request, StreamingQuery, Target};
use crate::{DataFrame, Session};

const CHECKPOINT: &str = "spark.sql.streaming.checkpointLocation";

/// The engine's own streaming sink into PostgreSQL (`jdbc_stream.rs`).
const POSTGRESQL: &str = "postgresql";

/// Writes a streaming query ([`DataFrame::write_stream`]; PySpark's `DataStreamWriter`).
#[derive(Debug, Clone)]
#[must_use]
pub struct DataStreamWriter {
    df: DataFrame,
    format: String,
    mode: String,
    query_name: Option<String>,
    partition_by: Vec<String>,
    clustered: bool,
    options: Options,
    trigger: Trigger,
    /// The function of `foreach` or `foreach_batch`, which takes the place of the format.
    function: Option<Target>,
}

impl DataStreamWriter {
    pub(super) fn new(df: DataFrame) -> Self {
        Self {
            df,
            format: "parquet".to_owned(),
            mode: "append".to_owned(),
            query_name: None,
            partition_by: Vec::new(),
            clustered: false,
            options: Options::new(),
            trigger: Trigger::default(),
            function: None,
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
        self.function = None;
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

    /// Clusters the output by `columns` (Spark's `clusterBy`). No streaming sink clusters yet:
    /// starting such a query is refused.
    ///
    /// ```
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let e = ticks.write_stream().cluster_by(["value"]).start().await.unwrap_err();
    /// assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// # }).unwrap();
    /// ```
    pub fn cluster_by<S: AsRef<str>>(mut self, columns: impl IntoIterator<Item = S>) -> Self {
        self.clustered = columns.into_iter().next().is_some();
        self
    }

    /// When the query runs its batches. The default is `ProcessingTime` with interval 0: the next batch starts as
    /// soon as the last one ended.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let writer = ticks.write_stream().trigger(krishiv_session::Trigger::AvailableNow);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn trigger(mut self, trigger: Trigger) -> Self {
        self.trigger = trigger;
        self
    }

    /// Hands every row to a writer of the caller's, one from `writer` for each task. A row can come again after a
    /// failure (at least once). Replaces the format, as a later [`Self::format`] replaces this.
    ///
    /// ```
    /// use krishiv_session::ForeachWriter;
    ///
    /// struct Print;
    /// impl ForeachWriter for Print {
    ///     fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
    ///         Ok(true)
    ///     }
    ///     fn process(&mut self, batch: &arrow_array::RecordBatch, row: usize) -> Result<(), String> {
    ///         println!("{:?}", batch.slice(row, 1));
    ///         Ok(())
    ///     }
    ///     fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
    ///         Ok(())
    ///     }
    /// }
    /// # let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let writer = ticks.write_stream().foreach(|| Print);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn foreach<W: ForeachWriter + 'static>(
        mut self,
        writer: impl Fn() -> W + Send + Sync + 'static,
    ) -> Self {
        self.function = Some(Target::Foreach(Arc::new(move || Box::new(writer()))));
        self
    }

    /// Calls `function` once for each batch, with its rows as a batch frame of this session and the batch's id.
    /// After a failure the same batch comes again with the same id (at least once). It runs on the query's own
    /// thread: waiting there for the query itself is refused. An error ends the query.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let writer = ticks.write_stream().foreach_batch(|batch, id| {
    ///     let rows = futures::executor::block_on(batch.count())?;
    ///     println!("batch {id}: {rows} rows");
    ///     Ok(())
    /// });
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn foreach_batch(
        mut self,
        function: impl Fn(DataFrame, u64) -> Result<(), KrishivError> + Send + Sync + 'static,
    ) -> Self {
        self.function = Some(Target::ForeachBatch(Arc::new(function)));
        self
    }

    /// Checks the query as Spark does, then starts it on a thread of its own. The sources and sinks that run are
    /// `rate`, `rate-micro-batch` and `socket` into `memory`, `console`, `noop`, [`Self::foreach`] and
    /// [`Self::foreach_batch`], and the tables of [`Self::to_table`], through projections and filters; anything else
    /// is refused by its name.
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
    /// checkpoint location and the operators of the query; `KRISHIV_UNSUPPORTED_FEATURE` for what cannot run yet;
    /// `KRISHIV_STREAM_QUERY_NAME_ACTIVE` when the session runs a query of that name.
    pub async fn start(self) -> Result<StreamingQuery, KrishivError> {
        self.check(None, None).await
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
    pub async fn start_path(self, path: &str) -> Result<StreamingQuery, KrishivError> {
        self.check(Some(path), None).await
    }

    /// Starts the query into the table `name` (PySpark's `toTable`): an existing Iceberg table of a declared
    /// catalog, appended to exactly once. The query's columns are matched to the table's by name and must have its
    /// types; nothing is cast, and unlike Spark a missing table is not created.
    ///
    /// Two options say what happens when the table changed under the query. `onLostCommitMark`: a restart that
    /// finds no record of its last commit in the table fails (`fail`, the default), writes it again (`commit`) or
    /// leaves it out (`skip`). `onIncompatibleGroup`: files a changed table cannot take fail the query (`fail`, the
    /// default) or are left out (`skip`).
    ///
    /// ```
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// let e = ticks.write_stream().to_table("t").await.unwrap_err();
    /// assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_1298");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Errors
    /// Those of [`Self::start`]; `_LEGACY_ERROR_TEMP_1298` without a checkpoint location;
    /// `TABLE_OR_VIEW_NOT_FOUND`; `INCOMPATIBLE_DATA_FOR_TABLE` for columns that do not fit;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for any other table.
    pub async fn to_table(mut self, name: &str) -> Result<StreamingQuery, KrishivError> {
        self.function = Some(Target::Table(name.to_owned()));
        self.check(None, None).await
    }

    /// Starts the query as `flow` of a pipeline run, into `target` or, without one, the format's sink.
    ///
    /// # Errors
    /// Those of [`Self::start`] and [`Self::to_table`], and `OPERATION_CANCELED` when the run has ended.
    pub(crate) async fn start_flow(
        mut self,
        target: Option<Target>,
        flow: FlowStart,
    ) -> Result<StreamingQuery, KrishivError> {
        self.function = target;
        self.check(None, Some(flow)).await
    }

    /// Checks that the query into the table `target` can start, and starts nothing.
    ///
    /// # Errors
    /// Those of [`Self::start_flow`] before the query runs.
    pub(crate) async fn can_start_flow(mut self, target: Target) -> Result<(), KrishivError> {
        self.function = Some(target);
        let (df, request) = self.request(None, None).await?;
        let session = df.session.clone();
        session
            .on_executor(crate::stream::can_start(df, request))
            .await
    }

    async fn check(
        self,
        path: Option<&str>,
        flow: Option<FlowStart>,
    ) -> Result<StreamingQuery, KrishivError> {
        let (df, request) = self.request(path, flow).await?;
        let session = df.session.clone();
        session.on_executor(crate::stream::start(df, request)).await
    }

    /// Spark's checks of the writer's settings, and the request they make.
    async fn request(
        mut self,
        path: Option<&str>,
        flow: Option<FlowStart>,
    ) -> Result<(DataFrame, Request), KrishivError> {
        let df = self.df.clone();
        let session = df.session.clone();
        // A streaming query writes: its checkpoint, and mostly its sink.
        if session.state.mode.reads_only() {
            return Err(session.refuse_read_only(krishiv_sql::StatementClass::Write));
        }
        let analysis = session
            .on_executor(async move { df.analysis().await })
            .await?;
        let root = analysis.analyzed.plan.root();
        if !root.is_streaming() {
            return Err(WriteStreamNotAllowed {}.into());
        }
        let mode = OutputMode::parse(&self.mode)?;
        if self.clustered {
            return Err(super::unsupported(
                "`clusterBy` of a streaming query".to_owned(),
            ));
        }
        if let Some(path) = path {
            one_path(&session, &self.options, "start")?;
            set_option(&mut self.options, "path", path);
        }
        let sink = match &self.function {
            Some(function) => function.name().to_owned(),
            None if self.format.eq_ignore_ascii_case(POSTGRESQL) => POSTGRESQL.to_owned(),
            None => super::provider(&self.format),
        };
        let connector = match &self.function {
            Some(_) => None,
            None => session.runtime().stream_sinks.get(&sink).cloned(),
        };
        let partitioned = !self.partition_by.is_empty();
        if partitioned && ["memory", "foreach", "foreachBatch"].contains(&sink.as_str()) {
            return Err(LegacyErrorTemp1197 { operation: sink }.into());
        }
        if matches!(
            self.function,
            Some(Target::ForeachBatch(_) | Target::AutoCdc(_))
        ) && matches!(self.trigger, Trigger::Continuous { .. })
        {
            return Err(LegacyErrorTemp1195 { source: sink }.into());
        }
        if sink == "memory" && self.query_name.is_none() {
            return Err(LegacyErrorTemp1194 {}.into());
        }
        if self.function.is_none() && connector.is_none() && !is_known(&sink) && sink != POSTGRESQL
        {
            return Err(DataSourceNotFound {
                provider: self.format,
            }
            .into());
        }
        if self.function.is_none() && is_file_format(&sink) {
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
        if matches!(self.function, Some(Target::Table(_) | Target::AutoCdc(_)))
            && mode != OutputMode::Append
        {
            // The table is made in the session's default format, as Spark's is.
            let format = session.conf().get("spark.sql.sources.default");
            return Err(StreamingOutputModeUnsupportedDatasource {
                class_name: format.unwrap_or_else(|| "parquet".to_owned()),
                output_mode: mode.name().to_owned(),
            }
            .into());
        }
        // These sinks take a temporary checkpoint folder.
        let temporary = match &self.function {
            Some(function) => !matches!(function, Target::Table(_) | Target::AutoCdc(_)),
            None => ["memory", "console", "noop"].contains(&sink.as_str()),
        };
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
        for setting in [super::SOURCE_EVOLUTION, super::SINK_EVOLUTION] {
            if flag(&session, setting) {
                return Err(super::unsupported(format!(
                    "running a streaming query with `{setting}`"
                )));
            }
        }
        let target = match (self.function, sink.as_str()) {
            (Some(function), _) => function,
            (None, "memory") => Target::Memory,
            (None, "console") => Target::Console,
            (None, "noop") => Target::Noop,
            #[cfg(feature = "jdbc")]
            (None, POSTGRESQL) => Target::Postgres,
            #[cfg(not(feature = "jdbc"))]
            (None, POSTGRESQL) => {
                return Err(super::unsupported(
                    "the `postgresql` streaming sink in a build without the feature `jdbc`"
                        .to_owned(),
                ));
            }
            _ => match connector {
                Some(factory) => Target::Connector(factory),
                None => return Err(refused(&sink, partitioned)),
            },
        };
        // The caller's own code, and a view in the session: neither is for a session with limits.
        if session.state.mode.restricted()
            && matches!(
                target,
                Target::Foreach(_) | Target::ForeachBatch(_) | Target::Memory
            )
        {
            return Err(session.refuse_read_only(krishiv_sql::StatementClass::Session));
        }
        if partitioned {
            return Err(refused(&sink, partitioned));
        }
        let checkpoint = checkpoint(&session, &self.options, self.query_name.as_deref())?;
        let request = Request {
            name: self.query_name,
            mode,
            target,
            options: self.options,
            trigger: self.trigger,
            checkpoint,
            flow,
        };
        Ok((self.df, request))
    }
}

/// The query's checkpoint folder: the option, or a folder of the query's name (a random one without a name) below
/// the configured location, as Spark's `resolveCheckpointLocation`.
fn checkpoint(
    session: &Session,
    options: &Options,
    name: Option<&str>,
) -> Result<Option<String>, KrishivError> {
    if let Some(given) = option(options, "checkpointLocation") {
        return match given.as_plain() {
            Some(text) => Ok(Some(text.to_owned())),
            None => Err(super::unsupported(
                "a secret in the streaming option `checkpointLocation`".to_owned(),
            )),
        };
    }
    Ok(session.conf().get(CHECKPOINT).map(|root| {
        let folder = name.map_or_else(|| uuid::Uuid::new_v4().to_string(), ToOwned::to_owned);
        format!("{}/{folder}", root.trim_end_matches('/'))
    }))
}

fn refused(sink: &str, partitioned: bool) -> KrishivError {
    let with = if partitioned {
        " with partition columns"
    } else {
        ""
    };
    super::unsupported(format!("running a streaming query into `{sink}`{with}"))
}
