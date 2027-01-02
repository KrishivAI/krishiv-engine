// SPDX-License-Identifier: Apache-2.0
//! Krishiv: a Spark-compatible query engine, embedded.
//!
//! A [`Session`] runs Spark SQL ([`Session::sql`]) and DataFrames
//! ([`DataFrame`], built with [`functions`] and [`Column`]) in this
//! process. Results are Arrow record batches ([`arrow`]). Errors are
//! [`Error`]s carrying Spark's error class and SQLSTATE: match on
//! [`Error::error_class`] against [`ErrorClass`] variants, or compare
//! `error_class().name()` with Spark's class name.
//!
//! # Cargo features
//!
//! Every feature links something. `iceberg` (`catalogs`: declared `iceberg-rest` catalogs), `connect`
//! (`connect`: Spark Connect server), `flight-sql` (`flight_sql`, implies `connect`), `kafka` (`kafka`,
//! implies `streaming`: the Kafka source of `readStream`) and `mcp` (`mcp`) re-export the crate of that name, which
//! keeps its own semver. The others are `delta`, `streaming`, `cloud`, `extensions-wasm`
//! (`LANGUAGE WASM` functions; not in `full`), `extensions-js` (`LANGUAGE JAVASCRIPT` and `TYPESCRIPT`, implies
//! `extensions-wasm`; not in `full`), `collations-icu` (on by
//! default), `ui`, `unstable-ir`, `tokio-console`, `telemetry-logs` and `telemetry-otlp`; `full` turns on the
//! optional backends together. The 0.3 names `cdc`, `python`, `celeborn`, `mimalloc` and `wasm-udf` did nothing and are
//! gone: a `Cargo.toml` that names one fails with "feature not found".
//!
//! ```
//! use std::sync::Arc;
//! use krishiv::arrow::array::{Int32Array, RecordBatch};
//! use krishiv::arrow::datatypes::{DataType, Field, Schema};
//! use krishiv::functions::col;
//! use krishiv::Session;
//!
//! let session = Session::new()?;
//! let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
//! let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![3, 1, 2]))]).unwrap();
//! session.register_batches("t", schema, vec![batch])?;
//!
//! let df = session.table("t").order_by([col("a").desc()]).limit(2);
//! let rows: Vec<RecordBatch> = futures::executor::block_on(df.collect())?;
//! assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
//! # Ok::<(), krishiv::Error>(())
//! ```
//!
//! Actions are `async` and run on the session's own executor, so any
//! runtime (or none, with `futures::executor::block_on`) can await them.

#![forbid(unsafe_code)]

// The crate README is a doc test: its example is compiled and run by `cargo test --doc`.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

pub use krishiv_common::error::{ErrorClass, ErrorQueryContext, KrishivError as Error};
/// A pipeline read from a `spark-pipeline.yml` spec and SQL files, and its start:
/// [`PipelineSpec`](pipeline_graph::PipelineSpec), [`PipelineStart`](pipeline_graph::PipelineStart).
pub use krishiv_session::pipeline_graph;
/// Declarative pipelines: [`Session::pipelines`] with its requests, plans, statuses and run records.
pub use krishiv_session::pipelines;
/// The handle of a streaming query, its reports, and the queries of a session (feature `streaming`).
#[cfg(feature = "streaming")]
pub use krishiv_session::stream::{
    SinkProgress, SourceProgress, StreamingQuery, StreamingQueryManager, StreamingQueryProgress,
    StreamingQueryStatus,
};
pub use krishiv_session::{
    AggregateProperties, AggregateUdf, ArgField, CancelReason, Column, CounterSample, DataFrame,
    DataFrameReader, DataFrameWriter, EngineRuntime, EngineRuntimeBuilder, Estimate, ExplainMode,
    ExplainVerbose, GaugeSample, GraphFormat, GroupedData, GroupsAccumulator, HistogramBucket,
    HistogramSample, InvokeContext, JoinType, MetricDict, MetricsSnapshot, NullHandling,
    OptimizerStep, QueryId, QueryOptions, QueryProfile, RecordBatchStream, ReturnField,
    RuntimeConf, ScalarUdf, Session, SessionBuilder, Signature, StateField, StorageLevel,
    TextOptions, UdfArg, UdfError, UdfInputType, UdfLibrary, UdfProperties, agent, dot_of_profile,
    functions, mermaid_of_profile, register_build_features,
};
/// Structured Streaming's builders and what they take (feature `streaming`).
#[cfg(feature = "streaming")]
pub use krishiv_session::{DataStreamReader, DataStreamWriter, ForeachWriter, Trigger};
/// Spark SQL data types, for [`Column::cast`].
pub use krishiv_types::DataType;

/// The connector SDK (experimental, `krishiv.experimental.connectorSdk`): write a source or sink in Rust and
/// register it with [`Session::with_connector`].
pub use krishiv_connector_sdk as connector;

/// A result with Krishiv's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// The Arrow types of results, at the version Krishiv is built with.
pub mod arrow {
    /// Arrays and record batches (`arrow-array`).
    pub use arrow_array as array;
    /// Schemas, fields and Arrow data types (`arrow-schema`).
    pub use arrow_schema as datatypes;
}

/// Declared catalogs on the session builder (features `iceberg`, `unity`, `hive`, `glue`).
#[cfg(any(
    feature = "iceberg",
    feature = "unity",
    feature = "hive",
    feature = "glue"
))]
pub use krishiv_catalogs as catalogs;
/// The Spark Connect server (feature `connect`). It hosts the Python UDF worker pool, which an embedder builds with
/// the `krishiv-udf-pool` crate: the binary must call `krishiv_udf_pool::run_trampoline_if_requested()` first thing in
/// `main`.
#[cfg(feature = "connect")]
pub use krishiv_connect_server as connect;
/// The MCP server (feature `mcp`).
#[cfg(feature = "kafka")]
pub use krishiv_connectors_kafka as kafka;
/// Arrow Flight SQL on the Connect port (feature `flight-sql`, implies `connect`).
#[cfg(feature = "flight-sql")]
pub use krishiv_flight_sql as flight_sql;
#[cfg(feature = "mcp")]
pub use krishiv_mcp as mcp;

/// Admin and UI server (feature `ui`).
#[cfg(feature = "ui")]
pub use krishiv_server as server;

#[cfg(feature = "ui")]
mod console;
#[cfg(feature = "ui")]
pub use console::{Console, ConsoleError, ui, ui_on_port};

/// Starts the tokio-console subscriber when the `tokio-console` feature is
/// on and `KRISHIV_TOKIO_CONSOLE=1` (see `krishiv_exec::console`); a no-op
/// otherwise. The CLI calls this at startup; embedders call it before
/// building a session.
#[cfg(feature = "tokio-console")]
pub use krishiv_exec::maybe_init_tokio_console;
