// SPDX-License-Identifier: Apache-2.0
//! What a declared catalog gives a streaming query that writes one of its tables
//! ([`DeclaredTable::open_stream_target`](crate::catalog_registry::DeclaredTable::open_stream_target)).

use std::fmt;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_exec::mv_table::{OnLostMark, SinkCommitObserver};
pub use krishiv_stream::StreamSink;
use krishiv_types::stream::{QueryId, SinkId};

/// The run that writes a table, and what it does when the table changed under it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StreamWrite {
    /// The query's id from its checkpoint, the same after a restart.
    pub query_id: QueryId,
    /// The sink's id in the query.
    pub sink_id: SinkId,
    /// The run's writer token (`krishiv.stream.writerToken`).
    pub token: Option<u64>,
    /// What tokens are compared in (`krishiv.stream.writerScope`); the query's id when unset.
    pub scope: Option<String>,
    /// What a restart does when the table lost the record of the query's last commit.
    pub on_lost_mark: OnLostMark,
    /// Leaves files out that a changed table cannot take, instead of failing the query.
    pub skip_incompatible: bool,
    /// Told about every commit of the query that added files to the table.
    pub observer: Option<Arc<dyn SinkCommitObserver>>,
}

impl StreamWrite {
    /// A write of `sink_id` in `query_id` without a token, which fails on a lost mark and on files
    /// the table cannot take.
    #[must_use]
    pub fn new(query_id: QueryId, sink_id: SinkId) -> Self {
        Self {
            query_id,
            sink_id,
            token: None,
            scope: None,
            on_lost_mark: OnLostMark::Fail,
            skip_incompatible: false,
            observer: None,
        }
    }
}

/// A table opened as the target of a streaming query. The query appends to it exactly once.
pub trait StreamTarget: fmt::Debug + Send + Sync {
    /// The sink of the run `write`.
    ///
    /// # Errors
    /// A table the catalog serves read-only; a scope or an id the table cannot record.
    fn sink(self: Arc<Self>, write: StreamWrite) -> Result<Arc<dyn StreamSink>, KrishivError>;
}
