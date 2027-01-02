// SPDX-License-Identifier: Apache-2.0
//! What a declared table is opened with as the source of a streaming query (`readStream.table`):
//! the seam between the session and the catalog crates, re-exported from
//! [`catalog_registry`](crate::catalog_registry).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_exec::Source;
use krishiv_types::batch::Batch;
use krishiv_types::stream::SourceId;

/// Runs one scan of the table on the query's executor and returns its rows. Each call is a query
/// of its own, cancelled when its stream is dropped.
pub type StreamScanRunner = Arc<
    dyn Fn(
            Arc<dyn Source>,
        ) -> BoxFuture<
            'static,
            krishiv_exec::Result<BoxStream<'static, krishiv_exec::Result<Batch>>>,
        > + Send
        + Sync,
>;

/// How a streaming query reads a declared table.
#[derive(Clone)]
#[non_exhaustive]
pub struct StreamRead {
    /// The source's id in the query.
    pub id: SourceId,
    /// The reader's options with the keys in lower case, as Spark passes them to a table's scan.
    pub options: BTreeMap<String, String>,
    /// Runs the scans of each micro-batch.
    pub runner: StreamScanRunner,
}

impl StreamRead {
    /// Source `id`, read with `options`, whose keys are put in lower case.
    #[must_use]
    pub fn new(id: SourceId, options: BTreeMap<String, String>, runner: StreamScanRunner) -> Self {
        Self {
            id,
            options: options
                .into_iter()
                .map(|(key, value)| (key.to_ascii_lowercase(), value))
                .collect(),
            runner,
        }
    }
}

impl fmt::Debug for StreamRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamRead")
            .field("id", &self.id)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn option_keys_are_in_lower_case_and_values_as_written() {
        let runner: StreamScanRunner = Arc::new(|_| {
            Box::pin(async { Ok(Box::pin(futures::stream::empty()) as BoxStream<'_, _>) })
        });
        let written = BTreeMap::from([("Stream-From-Timestamp".to_owned(), "As Is".to_owned())]);
        let read = StreamRead::new(SourceId(0), written, runner);
        let expected = BTreeMap::from([("stream-from-timestamp".to_owned(), "As Is".to_owned())]);
        assert_eq!(read.options, expected);
    }
}
