// SPDX-License-Identifier: Apache-2.0
//! `DataStreamReader` (`spark.readStream`): a stream as a plan leaf, with Spark's checks at `load`.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use krishiv_common::error::{
    DataSourceNotFound, KrishivError, LegacyErrorTemp1008, LegacyErrorTemp2047,
    LegacyErrorTemp2048, LegacyErrorTemp2242, StreamingQueryEvolutionErrorInvalidSourceName,
    StreamingQueryEvolutionErrorSourceNamingNotSupported,
};
use krishiv_plan::{AttrId, BoundColumn, LogicalPlan, PlanNode, ReadSource, StreamScan};
use krishiv_stream::StreamSource;
use krishiv_stream::sources::socket::SocketSource;
use krishiv_types::stream::SourceId;
use krishiv_types::{DataType, StructField, StructType};

use super::{Options, STREAMS_READ, is_file_format, is_known, one_path, option, set_option};
use crate::{DataFrame, Session};

/// Reads a stream ([`Session::read_stream`]; PySpark's `DataStreamReader`).
#[derive(Debug, Clone)]
#[must_use]
pub struct DataStreamReader {
    session: Session,
    format: String,
    options: Options,
    schema: Option<StructType>,
    name: Option<String>,
}

impl DataStreamReader {
    pub(super) fn new(session: Session) -> Self {
        Self {
            session,
            format: "parquet".to_owned(),
            options: Options::new(),
            schema: None,
            name: None,
        }
    }

    /// The source: `rate`, `rate-micro-batch`, `socket` (for tests only: a restarted query cannot read its lines
    /// again), a file format, or `lance` with the feature `lance`, ignoring case (default `parquet`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn format(mut self, format: &str) -> Self {
        format.clone_into(&mut self.format);
        self
    }

    /// One option of the source; keys ignore case and the last value wins.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").option("rowsPerSecond", "10").load()?;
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
    /// let ticks = s.read_stream().format("rate").options([("rowsPerSecond", "10")]).load()?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn options<'a>(self, options: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        options
            .into_iter()
            .fold(self, |reader, (key, value)| reader.option(key, value))
    }

    /// The schema of the files. Every column reads as nullable, whatever the schema says.
    ///
    /// ```
    /// use krishiv_types::{DataType, StructField, StructType};
    /// # let s = krishiv_session::Session::new()?;
    /// let schema = StructType::new([StructField::new("a", DataType::Integer, true)]);
    /// let df = s.read_stream().schema(schema).format("json").load_path("/data/in")?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn schema(mut self, schema: StructType) -> Self {
        self.schema = Some(schema);
        self
    }

    /// [`Self::schema`] from a DDL string (`"a INT, b STRING"`).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.read_stream().schema_ddl("a INT")?.format("json").load_path("/data/in")?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// The parser's errors for a string that is no table schema, and the type errors of its columns.
    pub fn schema_ddl(self, ddl: &str) -> Result<Self, KrishivError> {
        let schema = crate::dataframe::parse_schema_ddl(ddl, &self.session.parser_options())?;
        Ok(self.schema(schema))
    }

    /// The source's name in the query's checkpoint (`DataStreamReader.name`): ASCII letters, digits and `_`; the last
    /// one wins. Spark takes it only with `spark.sql.streaming.queryEvolution.enableSourceEvolution`, under which
    /// this engine cannot run a stream yet.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let e = s.read_stream().format("rate").name("ticks").load().unwrap_err();
    /// assert_eq!(e.error_class().name(), "STREAMING_QUERY_EVOLUTION_ERROR.SOURCE_NAMING_NOT_SUPPORTED");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn name(mut self, name: &str) -> Self {
        self.name = Some(name.to_owned());
        self
    }

    /// Spark's refusal of an invalid name, and whether a valid one would count: with source
    /// evolution on. The caller refuses that; the start refuses the setting for every query,
    /// so an unnamed stream loads as in Spark.
    fn check_name(&self) -> Result<bool, KrishivError> {
        if let Some(name) = &self.name
            && (name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
        {
            return Err(StreamingQueryEvolutionErrorInvalidSourceName {
                source_name: name.clone(),
            }
            .into());
        }
        Ok(self.name.is_some() && super::flag(&self.session, super::SOURCE_EVOLUTION))
    }

    /// The stream as a frame, with a file source's folder or a Lance table in the option `path`. A Lance table is
    /// opened here, for its columns, and the call waits for that.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let e = s.read_stream().format("nope").load().unwrap_err();
    /// assert_eq!(e.error_class().name(), "DATA_SOURCE_NOT_FOUND");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As Spark at `load`: `DATA_SOURCE_NOT_FOUND`; a file source with no path or no schema; a schema
    /// for a source that has its own; `socket` without a `host` or `port`. The option errors of a
    /// connector's source ([`crate::stream_sources`]). `KRISHIV_UNSUPPORTED_FEATURE` for a source
    /// that cannot be streamed yet, or whose connector this runtime does not have.
    pub fn load(mut self) -> Result<DataFrame, KrishivError> {
        let name = super::provider(&self.format);
        // A connector's name is matched ignoring case, also one Spark does not know.
        let lower = name.to_ascii_lowercase();
        let connector = self.session.runtime().stream_sources.get(&lower).cloned();
        if connector.is_none() && !is_known(&name) {
            return Err(DataSourceNotFound {
                provider: self.format,
            }
            .into());
        }
        if self.check_name()? {
            return Err(super::unsupported(format!(
                "a named stream with `{}`",
                super::SOURCE_EVOLUTION
            )));
        }
        if let Some(name) = self.name {
            return Err(StreamingQueryEvolutionErrorSourceNamingNotSupported { name }.into());
        }
        let (source, schema) = if let Some(class) = rate_class(&name) {
            if self.schema.is_some() {
                return Err(LegacyErrorTemp2242 {
                    provider: class.to_owned(),
                }
                .into());
            }
            let schema = StructType::new([
                StructField::new("timestamp", DataType::Timestamp, true),
                StructField::new("value", DataType::Long, true),
            ]);
            (ReadSource::files(name, Vec::new(), self.options), schema)
        } else if name == "socket" {
            // A connection to any address the caller names, which no path rule covers.
            if self.session.state.mode.restricted() {
                return Err(self
                    .session
                    .refuse_read_only(krishiv_sql::StatementClass::Session));
            }
            if self.schema.is_some() {
                return Err(LegacyErrorTemp2242 {
                    provider: "TextSocketSourceProvider".to_owned(),
                }
                .into());
            }
            // Checks the options, as Spark does at `load`. It connects only when a query runs.
            let options = crate::stream::plain(&self.options)?;
            let source = SocketSource::try_new(SourceId(0), &options)?;
            let mut fields = vec![StructField::new("value", DataType::String, true)];
            if source.schema().fields().len() > 1 {
                fields.push(StructField::new("timestamp", DataType::Timestamp, true));
            }
            let source = ReadSource::files(name, Vec::new(), self.options);
            (source, StructType::new(fields))
        } else if is_file_format(&name) {
            let Some(path) = option(&self.options, "path").cloned() else {
                return Err(LegacyErrorTemp2047 {}.into());
            };
            let schema = self.file_schema(&name)?;
            self.options.retain(|k, _| !k.eq_ignore_ascii_case("path"));
            let source =
                ReadSource::files(name, vec![path], self.options).with_schema(schema.clone());
            (source, schema)
        } else if let Some(factory) = connector {
            let schema = factory.schema(&self.options, self.schema.as_ref())?;
            let mut source = ReadSource::connector(lower, self.options);
            if let Some(user) = self.schema {
                source = source.with_schema(user);
            }
            (source, schema)
        } else if crate::lance::handles(&name) {
            self.lance()?
        } else {
            return Err(super::unsupported(format!("reading a stream of `{name}`")));
        };
        let output = (0u32..)
            .zip(schema.fields())
            .map(|(id, f)| BoundColumn {
                id: AttrId(id.into()),
                name: f.name().into(),
                data_type: f.data_type().clone(),
                nullable: f.nullable(),
            })
            .collect();
        Ok(stream(self.session, StreamScan { source, output }))
    }

    /// The Lance table at the option `path`, with the columns it has now.
    #[cfg(feature = "lance")]
    fn lance(&mut self) -> Result<(ReadSource, StructType), KrishivError> {
        /// Options that pick one version, which a stream does not read.
        const ONE_VERSION: [&str; 5] = ["version", "tag", "branch", "versionAsOf", "timestampAsOf"];
        let Some(path) = option(&self.options, "path").cloned() else {
            return Err(LegacyErrorTemp2047 {}.into());
        };
        if self.schema.is_some() {
            return Err(super::unsupported(
                "a user schema on a stream of a Lance table".to_owned(),
            ));
        }
        if let Some(key) = ONE_VERSION
            .iter()
            .find(|key| option(&self.options, key).is_some())
        {
            return Err(super::unsupported(format!(
                "the option `{key}` on a stream of a Lance table (use `startingVersion`)"
            )));
        }
        krishiv_connectors_lance::LanceStreamOptions::parse(&self.options)?;
        self.options.retain(|k, _| !k.eq_ignore_ascii_case("path"));
        let source = ReadSource::files(
            crate::lance::LANCE,
            vec![path],
            std::mem::take(&mut self.options),
        );
        // A batch read of the table: the policy is asked for the path before the table is opened.
        let plan = LogicalPlan::new(PlanNode::Read(source.clone()));
        let batch = crate::DataFrame::new(self.session.clone(), Arc::new(plan));
        let columns = self
            .session
            .wait_on_executor(async move { batch.analysis().await })?
            .analyzed
            .plan
            .root()
            .resolved_output()
            .ok_or_else(|| crate::session::internal("a Lance table was not analyzed".to_owned()))?;
        let schema = StructType::new(
            columns
                .iter()
                .map(|c| StructField::new(c.name.as_str(), c.data_type.clone(), c.nullable)),
        );
        Ok((source, schema))
    }

    /// Never reached: without the feature `lance` is not a known source.
    #[cfg(not(feature = "lance"))]
    fn lance(&mut self) -> Result<(ReadSource, StructType), KrishivError> {
        Err(super::unsupported("reading a stream of `lance`".to_owned()))
    }

    /// The columns of a file stream: the user's, nullable; `value STRING` for `text` without them.
    fn file_schema(&self, format: &str) -> Result<StructType, KrishivError> {
        const INFER: &str = "spark.sql.streaming.schemaInference";
        match &self.schema {
            Some(s) => Ok(StructType::new(s.fields().iter().map(|f| {
                StructField::new(f.name(), f.data_type().as_nullable(), true)
            }))),
            None if format == "text" => Ok(StructType::new([StructField::new(
                "value",
                DataType::String,
                true,
            )])),
            None if super::flag(&self.session, INFER) => {
                Err(super::unsupported(format!("`{INFER}` = true")))
            }
            None => Err(LegacyErrorTemp2048 {}.into()),
        }
    }

    /// [`Self::load`] of `path`.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let lines = s.read_stream().format("text").load_path("/data/in")?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Those of [`Self::load`], and Spark's error for a `path` option beside the argument unless
    /// `spark.sql.legacy.pathOptionBehavior.enabled` is true.
    pub fn load_path(self, path: &str) -> Result<DataFrame, KrishivError> {
        one_path(&self.session, &self.options, "load")?;
        self.option("path", path).load()
    }

    /// The row-level changes of the table `name` as a stream (Spark's `readStream.changes`),
    /// which cannot be read yet.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let e = s.read_stream().changes("t").unwrap_err();
    /// assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Always `KRISHIV_UNSUPPORTED_FEATURE`.
    pub fn changes(self, name: &str) -> Result<DataFrame, KrishivError> {
        Err(super::unsupported(format!(
            "reading the changes of `{name}` as a stream (`readStream.changes`)"
        )))
    }

    /// The changes of a table as a stream (PySpark's `readStream.table`), or a temporary view over
    /// a stream.
    ///
    /// ```
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let s = krishiv_session::Session::new()?;
    /// let e = s.read_stream().table("nope").await.unwrap_err();
    /// assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Errors
    /// The errors of naming the table; Spark's error for a view over no stream;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a user schema.
    pub async fn table(self, name: &str) -> Result<DataFrame, KrishivError> {
        if self.schema.is_some() {
            return Err(super::unsupported(
                "a user schema with `readStream.table`".to_owned(),
            ));
        }
        // Without source evolution Spark takes a name here and ignores it.
        if self.check_name()? {
            return Err(super::unsupported(format!(
                "a named stream with `{}`",
                super::SOURCE_EVOLUTION
            )));
        }
        let table = self.session.table(name);
        let df = table.clone();
        let analysis = self
            .session
            .on_executor(async move { df.analysis().await })
            .await?;
        let mut at = analysis.analyzed.plan.root();
        if at.is_streaming() {
            return Ok(table);
        }
        while let PlanNode::SubqueryAlias { input, .. } = &at.node {
            at = input;
        }
        let PlanNode::Scan(scan) = &at.node else {
            return Err(not_a_stream(name));
        };
        let ReadSource::Table { name: parts, .. } = &scan.source else {
            return Err(not_a_stream(name));
        };
        let output = (0u32..)
            .zip(&scan.output)
            .map(|(id, c)| BoundColumn {
                id: AttrId(id.into()),
                ..c.clone()
            })
            .collect();
        let source = ReadSource::table(parts.clone(), self.options);
        Ok(stream(self.session, StreamScan { source, output }))
    }
}

/// Spark's provider class of a rate source, which names it in the error for a user schema.
fn rate_class(name: &str) -> Option<&'static str> {
    match name {
        "rate" => Some("RateStreamProvider"),
        "rate-micro-batch" => Some("RatePerMicroBatchProvider"),
        _ => None,
    }
}

fn not_a_stream(name: &str) -> KrishivError {
    LegacyErrorTemp1008 {
        quoted: name.to_owned(),
    }
    .into()
}

fn stream(session: Session, scan: StreamScan) -> DataFrame {
    STREAMS_READ.store(true, Ordering::Release);
    DataFrame::new(
        session,
        Arc::new(LogicalPlan::new(PlanNode::StreamScan(scan))),
    )
}
