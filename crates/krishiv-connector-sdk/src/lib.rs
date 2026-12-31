// SPDX-License-Identifier: Apache-2.0
//! Experimental connector SDK (ADR 0065, design `0.4-IE-11d-connector-sdk.md`).
//!
//! A connector is a [`Connector`] that opens a [`Table`]; a table reports its schema, takes filters,
//! plans partitions, reads them as Arrow batches and (optionally) writes. Everything in a signature is
//! plain data: Arrow types, `std` types and SDK-owned structs. **No semver promise**: the crate is
//! `publish = false` at `0.0.x`, and any trait change or Arrow major bumps `0.0.x`.
//!
//! 0.4 scope: batch read, batch write (append, overwrite) and streaming reads ([`StreamSource`], opened
//! with [`Connector::open_stream`]).

#![forbid(unsafe_code)]

mod check;
mod connector;
mod context;
mod error;
mod eval;
mod filter;
mod lookup;
mod manifest;
mod options;
mod scan;
mod secret;
mod storage;
mod stream;
mod write;

/// The Arrow arrays the SDK is built against (re-exported so a connector uses the same major).
pub use arrow_array as arrow;
/// The Arrow schema crate the SDK is built against.
pub use arrow_schema;

pub use check::{
    CheckOutcome, CheckRequest, CheckResult, DiscoverRequest, DiscoveredObject, ObjectKind,
};
pub use connector::{Connector, ConnectorVersion, OpenMode, OpenRequest, Table};
pub use context::{
    Background, ContextHost, JavaPattern, Lease, LeaseGuard, PlanContext, ReadContext,
    StreamContext, WriteContext,
};
pub use error::{ConnectorError, ConnectorErrorKind};
pub use filter::{CompareOp, Filter, FilterSupport, Literal, PushdownResult};
pub use lookup::{LookupAnswer, LookupSource};
pub use manifest::{
    AuthMethod, ConnectorProfile, ConnectorStatus, MANIFEST_VERSION, Manifest, NetworkPath,
};
pub use options::{OptionKind, OptionSpec, OptionValue, Options};
pub use scan::{Partition, ReadTask, ScanPlan, ScanRequest, Statistics};
pub use secret::Secret;
pub use storage::{SpoolFile, SpoolStore, StateFiles, StateRecord};
pub use stream::{
    ReadLimit, ReadUnit, SourceOffset, SplitEvent, SplitId, SplitReader, StreamSource,
};
pub use write::{
    CommitError, CommitMessage, CommitSemantics, TaskWriter, Write, WriteCapabilities, WriteHandle,
    WriteMode, WriteRequest,
};

use std::future::Future;
use std::pin::Pin;

/// The cause of an error, of any type.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
/// A boxed, sendable future (no `async-trait`, no runtime in the API).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
/// A boxed, sendable stream.
pub type BoxStream<'a, T> = Pin<Box<dyn futures_core::Stream<Item = T> + Send + 'a>>;
