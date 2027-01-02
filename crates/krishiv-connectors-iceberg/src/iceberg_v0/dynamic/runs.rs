// SPDX-License-Identifier: Apache-2.0
//! The runs a [`TaskWriter`](super::writer::TaskWriter) holds back on disk, as Krishiv spill
//! files.
//!
//! Every file operation runs on the bounded blocking pool ([`Blocking`]). A run's file is
//! deleted when the run, or its reader, is dropped.
use std::future::Future;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Blocking;
use krishiv_memory::{ConsumerHandle, SpillFile, SpillReader, SpillScope, SpillWriter};
use krishiv_types::batch::Batch;

use super::writer::Runs;

type Result<T> = std::result::Result<T, KrishivError>;

/// Runs in the spill directory of a query.
#[derive(Clone)]
pub(crate) struct SpillRuns {
    blocking: Blocking,
    scope: SpillScope,
    consumer: Arc<ConsumerHandle>,
}

impl SpillRuns {
    /// Runs in `scope`; their buffers are charged to `consumer`.
    pub(crate) fn new(
        blocking: Blocking,
        scope: SpillScope,
        consumer: Arc<ConsumerHandle>,
    ) -> Self {
        Self {
            blocking,
            scope,
            consumer,
        }
    }
}

/// A run being written. Empty after a call that failed or was dropped midway: what the file
/// holds is then unknown.
pub(crate) struct RunWriter(Option<SpillWriter>);

/// A run being read, with the file it reads. Empty after a call that failed or was dropped
/// midway.
pub(crate) struct RunReader(Option<(SpillReader, SpillFile)>);

impl Runs for SpillRuns {
    type Writer = RunWriter;
    type Run = SpillFile;
    type Reader = RunReader;

    fn create(&self, schema: SchemaRef) -> impl Future<Output = Result<RunWriter>> + Send {
        let scope = self.scope.clone();
        let mem = self.consumer.reservation().for_spill_scratch();
        self.blocking
            .run(move || Ok(RunWriter(Some(scope.writer(schema, mem)?))))
    }

    async fn put(&self, to: &mut RunWriter, rows: &RecordBatch) -> Result<()> {
        let mut writer = to.0.take().ok_or_else(|| broken("written"))?;
        let rows = Batch::new(rows.clone());
        to.0 = Some(
            self.blocking
                .run(move || {
                    writer.write(&rows)?;
                    Ok(writer)
                })
                .await?,
        );
        Ok(())
    }

    async fn close(&self, writer: RunWriter) -> Result<SpillFile> {
        let writer = writer.0.ok_or_else(|| broken("closed"))?;
        self.blocking.run(move || Ok(writer.finish()?)).await
    }

    fn read(&self, run: SpillFile) -> impl Future<Output = Result<RunReader>> + Send {
        let mem = self.consumer.reservation();
        self.blocking.run(move || {
            let reader = run.reader(mem)?;
            Ok(RunReader(Some((reader, run))))
        })
    }

    async fn next(&self, from: &mut RunReader) -> Result<Option<RecordBatch>> {
        let (mut reader, file) = from.0.take().ok_or_else(|| broken("read"))?;
        let (rows, open) = self
            .blocking
            .run(move || {
                let rows = reader.next().transpose()?;
                Ok((rows, (reader, file)))
            })
            .await?;
        from.0 = Some(open);
        Ok(rows.map(|b| b.into_parts().0))
    }

    fn release(&self, from: &mut RunReader) {
        if let Some((reader, _)) = &mut from.0 {
            reader.release();
        }
    }
}

fn broken(what: &str) -> KrishivError {
    KrishivError::from(InternalError {
        message: format!(
            "a spilled run of the dynamic Iceberg sink is {what} after a call on it failed"
        ),
    })
}

#[cfg(test)]
mod tests;
