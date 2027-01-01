// SPDX-License-Identifier: Apache-2.0
//! Structured Streaming's builders (DS-2a, ADR 0070): `Session::read_stream`,
//! `DataFrame::write_stream` and what a batch call over a stream is refused with.

use std::sync::atomic::{AtomicBool, Ordering};

use krishiv_common::error::{
    CallOnStreamingDatasetUnsupported, KrishivError, KrishivUnsupportedFeature, LegacyErrorTemp1188,
};
use krishiv_common::secret::OptionValue;

use crate::{DataFrame, Session};

mod reader;
mod sdk_source;
mod writer;

pub use reader::DataStreamReader;
pub use writer::DataStreamWriter;

/// Set by the first streaming read of the process. A stream enters a plan only through
/// [`DataStreamReader`], so until then a batch write need not be analysed for one.
static STREAMS_READ: AtomicBool = AtomicBool::new(false);

pub(crate) use sdk_source::TaskHost;
pub(crate) use sdk_source::factory as source_factory;

/// The options of a builder, keyed as written and matched ignoring case.
type Options = std::collections::BTreeMap<String, OptionValue>;

/// Sets `key`, replacing it in any case.
fn set_option(options: &mut Options, key: &str, value: &str) {
    options.retain(|k, _| !k.eq_ignore_ascii_case(key));
    options.insert(key.to_owned(), OptionValue::from_user(key, value));
}

/// The value of `key` in any case.
fn option<'a>(options: &'a Options, key: &str) -> Option<&'a OptionValue> {
    options
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v)
}

/// The short name of a source or sink; `rate-micro-batch` is registered for streams only.
fn provider(written: &str) -> String {
    if written.eq_ignore_ascii_case("rate-micro-batch") {
        "rate-micro-batch".to_owned()
    } else {
        crate::table_commands::provider::short_provider(written)
    }
}

/// Whether `name` (from [`provider`]) is a source or sink this engine has heard of.
fn is_known(name: &str) -> bool {
    name == "rate-micro-batch" || crate::table_commands::provider::SHORT_NAMES.contains(&name)
}

/// Whether the engine itself reads `name` as a stream, so that no connector can take the name.
pub(crate) fn is_built_in(name: &str) -> bool {
    matches!(name, "rate" | "rate-micro-batch" | "socket") || is_file_format(name)
}

/// Whether `name` (from [`provider`]) is a file format.
fn is_file_format(name: &str) -> bool {
    [
        "parquet",
        "csv",
        "json",
        "text",
        "orc",
        "avro",
        "binaryfile",
        "xml",
    ]
    .contains(&name)
}

/// The settings under which a query keeps its sources' and sinks' names in the checkpoint; this engine cannot yet.
const SOURCE_EVOLUTION: &str = "spark.sql.streaming.queryEvolution.enableSourceEvolution";
const SINK_EVOLUTION: &str = "spark.sql.streaming.queryEvolution.enableSinkEvolution";

/// Whether the session has the boolean `key` set to true (its default when unset).
fn flag(session: &Session, key: &str) -> bool {
    match session.conf().get_as_spark(key) {
        crate::SparkConfValue::Value(v) => v.trim().eq_ignore_ascii_case("true"),
        _ => false,
    }
}

/// Spark's `legacyPathOptionBehavior` check: `path` as an option and as an argument of `method`.
fn one_path(session: &Session, options: &Options, method: &str) -> Result<(), KrishivError> {
    const LEGACY: &str = "spark.sql.legacy.pathOptionBehavior.enabled";
    if option(options, "path").is_some() && !flag(session, LEGACY) {
        return Err(LegacyErrorTemp1188 {
            method: method.to_owned(),
            config: LEGACY.to_owned(),
        }
        .into());
    }
    Ok(())
}

pub(crate) fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

impl Session {
    /// Starts a streaming read (PySpark's `spark.readStream`).
    ///
    /// ```
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let s = krishiv_session::Session::new()?;
    /// let ticks = s.read_stream().format("rate").load()?;
    /// assert!(ticks.is_streaming().await?);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// # }).unwrap();
    /// ```
    pub fn read_stream(&self) -> DataStreamReader {
        DataStreamReader::new(self.clone())
    }
}

impl DataFrame {
    /// Whether any source of the query is a stream (PySpark's `DataFrame.isStreaming`). It analyses
    /// the frame, as Spark does when the frame is built, for metadata only: as for
    /// [`Self::schema_for_metadata`], the catalog tables and views it reads need `Browse`, not `Select`.
    ///
    /// ```
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let s = krishiv_session::Session::new()?;
    /// assert!(!s.sql("SELECT 1").await?.is_streaming().await?);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// # }).unwrap();
    /// ```
    ///
    /// # Errors
    /// The analysis errors of the query.
    pub async fn is_streaming(&self) -> Result<bool, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                let analysis = df.metadata_analysis().await?;
                Ok(analysis.analyzed.plan.root().is_streaming())
            })
            .await
    }

    /// Starts writing the streaming query (PySpark's `DataFrame.writeStream`). The frame is not
    /// analysed yet, so a batch frame is refused by [`DataStreamWriter::start`], before its other
    /// checks; Spark refuses the property itself.
    ///
    /// ```
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// let s = krishiv_session::Session::new()?;
    /// let one = s.sql("SELECT 1").await?;
    /// let e = one.write_stream().format("noop").start().await.unwrap_err();
    /// assert_eq!(e.error_class().name(), "WRITE_STREAM_NOT_ALLOWED");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// # }).unwrap();
    /// ```
    pub fn write_stream(&self) -> DataStreamWriter {
        DataStreamWriter::new(self.clone())
    }

    /// Refuses a batch write (`write`, `writeTo`) of a streaming frame, before anything of the write
    /// is checked, as Spark refuses the call itself.
    pub(crate) async fn refuse_batch_write(&self, method: &str) -> Result<(), KrishivError> {
        if !STREAMS_READ.load(Ordering::Acquire) {
            return Ok(());
        }
        // An analysis error is the write's to report, in its own order, and a denied read the
        // write's to audit: this analysis is quiet.
        let df = self.clone();
        let streaming = self
            .session
            .on_executor(async move {
                Ok(df
                    .trial_analysis()
                    .await?
                    .analyzed
                    .plan
                    .root()
                    .is_streaming())
            })
            .await;
        if matches!(streaming, Ok(true)) {
            return Err(CallOnStreamingDatasetUnsupported {
                method_name: format!("`{method}`"),
            }
            .into());
        }
        Ok(())
    }
}
