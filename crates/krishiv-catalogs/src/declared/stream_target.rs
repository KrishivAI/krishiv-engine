// SPDX-License-Identifier: Apache-2.0
//! A declared Iceberg table as the target of a streaming query (`toTable`).

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::{IcebergTableProvider, StreamSinkOptions};
use krishiv_session::catalog_registry::{StreamSink, StreamTarget, StreamWrite};

use super::table::RestTable;

/// The open table of one start.
#[derive(Debug)]
struct Target {
    provider: IcebergTableProvider,
    /// Holds the table's storage registration, which the sink reads and writes through.
    table: Arc<RestTable>,
}

/// `provider`, opened for writing from `table`, as a streaming target.
pub(super) fn open(table: Arc<RestTable>, provider: IcebergTableProvider) -> Arc<dyn StreamTarget> {
    Arc::new(Target { provider, table })
}

impl StreamTarget for Target {
    fn sink(self: Arc<Self>, write: StreamWrite) -> Result<Arc<dyn StreamSink>, KrishivError> {
        let mut options = StreamSinkOptions::new(write.query_id, write.sink_id);
        options.token = write.token;
        options.scope = write.scope;
        options.on_lost_mark = write.on_lost_mark;
        options.skip_incompatible = write.skip_incompatible;
        options.observer = write.observer;
        let sink = self.provider.stream_sink(options)?;
        // The target goes once the query has its sink.
        Ok(Arc::new(sink.holding(Arc::clone(&self.table) as _)))
    }
}
