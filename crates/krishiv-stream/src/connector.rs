// SPDX-License-Identifier: Apache-2.0
//! A streaming source written on the connector SDK, run as an engine [`StreamSource`].
//!
//! The adapter holds what the SDK leaves to the engine: the query's [`SourceId`], and the
//! connector's name and options, which every error is reported with. It changes no offset, unit or
//! descriptor: the bytes a connector returns are the bytes the epoch records and checkpoints hold.

pub mod storage;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_connector_sdk as sdk;
use krishiv_connector_sdk::{
    Background, ConnectorError, ContextHost, JavaPattern, Lease, SpoolStore, StateFiles,
};
use krishiv_exec::Result;
use krishiv_exec::connector::{krishiv_error, sdk_error};
use krishiv_functions::scalar::Find;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

/// What the engine reports a connector's errors with. The options are kept for their secrets,
/// which are taken out of every message.
#[derive(Debug)]
struct Origin {
    connector: String,
    options: sdk::Options,
}

impl Origin {
    fn error(&self, e: &ConnectorError) -> KrishivError {
        krishiv_error(&self.connector, &self.options, e)
    }
}

/// An SDK streaming source as an engine source.
#[derive(Debug)]
pub struct ConnectorSource {
    id: SourceId,
    origin: Arc<Origin>,
    inner: Arc<dyn sdk::StreamSource>,
}

impl ConnectorSource {
    /// The source `id` of a query, read through `inner`, which the connector named `connector`
    /// opened with `options`.
    #[must_use]
    pub fn new(
        id: SourceId,
        connector: &str,
        options: sdk::Options,
        inner: Arc<dyn sdk::StreamSource>,
    ) -> Self {
        Self {
            id,
            origin: Arc::new(Origin {
                connector: connector.to_owned(),
                options,
            }),
            inner,
        }
    }
}

fn split_to_sdk(split: &SplitId) -> sdk::SplitId {
    sdk::SplitId::new(&split.0)
}

fn split_from_sdk(split: &sdk::SplitId) -> SplitId {
    SplitId(Arc::from(split.as_str()))
}

fn offset_to_sdk(offset: &SourceOffset) -> sdk::SourceOffset {
    sdk::SourceOffset::new(offset.version, &offset.bytes)
}

fn offset_from_sdk(offset: &sdk::SourceOffset) -> SourceOffset {
    SourceOffset {
        version: offset.version,
        bytes: offset.bytes.to_vec().into(),
    }
}

fn unit_to_sdk(unit: &ReadUnit) -> sdk::ReadUnit {
    sdk::ReadUnit::new(
        split_to_sdk(&unit.split),
        unit.index,
        unit.version,
        &unit.descriptor,
    )
}

fn unit_from_sdk(unit: sdk::ReadUnit) -> ReadUnit {
    ReadUnit {
        split: split_from_sdk(&unit.split),
        index: unit.index,
        version: unit.version,
        descriptor: unit.descriptor,
    }
}

fn offsets_to_sdk(
    offsets: &BTreeMap<SplitId, SourceOffset>,
) -> BTreeMap<sdk::SplitId, sdk::SourceOffset> {
    offsets
        .iter()
        .map(|(split, offset)| (split_to_sdk(split), offset_to_sdk(offset)))
        .collect()
}

fn offsets_from_sdk(
    offsets: &BTreeMap<sdk::SplitId, sdk::SourceOffset>,
) -> BTreeMap<SplitId, SourceOffset> {
    offsets
        .iter()
        .map(|(split, offset)| (split_from_sdk(split), offset_from_sdk(offset)))
        .collect()
}

fn limit_to_sdk(limit: &ReadLimit) -> sdk::ReadLimit {
    match limit {
        ReadLimit::SourceDefault => sdk::ReadLimit::SourceDefault,
        ReadLimit::All => sdk::ReadLimit::All,
        ReadLimit::MaxRows(n) => sdk::ReadLimit::MaxRows(*n),
        ReadLimit::MaxFiles(n) => sdk::ReadLimit::MaxFiles(*n),
        ReadLimit::MaxBytes(n) => sdk::ReadLimit::MaxBytes(*n),
        ReadLimit::Composite(all) => {
            sdk::ReadLimit::Composite(all.iter().map(limit_to_sdk).collect())
        }
    }
}

impl StreamSource for ConnectorSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn replayable(&self) -> bool {
        self.inner.replayable()
    }

    fn may_lose(&self) -> bool {
        self.inner.may_lose()
    }

    fn refuses_bounded_triggers(&self) -> bool {
        self.inner.refuses_bounded_triggers()
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        Box::pin(async move {
            let splits = self.inner.splits().await;
            let splits = splits.map_err(|e| self.origin.error(&e))?;
            Ok(splits.iter().map(split_from_sdk).collect())
        })
    }

    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        Box::pin(async move {
            self.inner
                .initial_offset(split_to_sdk(&split), at_query_start)
                .await
                .map(|o| offset_from_sdk(&o))
                .map_err(|e| self.origin.error(&e))
        })
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        Box::pin(async move {
            let (start, limit) = (offsets_to_sdk(start), limit_to_sdk(limit));
            let end = self.inner.latest_offset(&start, &limit).await;
            end.map(|end| offsets_from_sdk(&end))
                .map_err(|e| self.origin.error(&e))
        })
    }

    fn supports_available_now(&self) -> bool {
        self.inner.supports_available_now()
    }

    fn prepare_available_now<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        Box::pin(async move {
            let until = self
                .inner
                .prepare_available_now(&offsets_to_sdk(start))
                .await;
            until
                .map(|until| offsets_from_sdk(&until))
                .map_err(|e| self.origin.error(&e))
        })
    }

    fn latest_offset_until<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
        until: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        Box::pin(async move {
            let (start, until) = (offsets_to_sdk(start), offsets_to_sdk(until));
            let limit = limit_to_sdk(limit);
            let end = self.inner.latest_offset_until(&start, &limit, &until).await;
            end.map(|end| offsets_from_sdk(&end))
                .map_err(|e| self.origin.error(&e))
        })
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        Box::pin(async move {
            let to = to.as_ref().map(offset_to_sdk);
            let units = self
                .inner
                .read_units(split_to_sdk(&split), offset_to_sdk(&from), to)
                .await
                .map_err(|e| self.origin.error(&e))?;
            Ok(units.into_iter().map(unit_from_sdk).collect())
        })
    }

    fn read_epoch_units<'a>(
        &'a self,
        ranges: &'a BTreeMap<SplitId, (SourceOffset, SourceOffset)>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>>> {
        Box::pin(async move {
            let ranges = ranges
                .iter()
                .map(|(split, (from, to))| {
                    (
                        split_to_sdk(split),
                        (offset_to_sdk(from), offset_to_sdk(to)),
                    )
                })
                .collect();
            let units = self.inner.read_epoch_units(&ranges).await;
            let units = units.map_err(|e| self.origin.error(&e))?;
            Ok(units.into_iter().map(unit_from_sdk).collect())
        })
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        Box::pin(async move {
            let reader = self.inner.reader(unit_to_sdk(&unit)).await;
            let inner = reader.map_err(|e| self.origin.error(&e))?;
            Ok(Box::new(ConnectorReader {
                origin: Arc::clone(&self.origin),
                schema: self.inner.schema(),
                inner,
            }) as Box<dyn SplitReader>)
        })
    }

    fn combine_positions(
        &self,
        split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        let units: Vec<_> = units
            .iter()
            .map(|(unit, offset)| (unit_to_sdk(unit), offset_to_sdk(offset)))
            .collect();
        self.inner
            .combine_positions(&split_to_sdk(&split), &units)
            .map(|o| offset_from_sdk(&o))
            .map_err(|e| self.origin.error(&e))
    }

    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let offsets = offsets_to_sdk(offsets);
            let done = self.inner.committed(&offsets).await;
            done.map_err(|e| self.origin.error(&e))
        })
    }

    fn committed_is_destructive(&self) -> bool {
        self.inner.committed_is_destructive()
    }
}

/// The reader of one unit. A batch of another schema than the source's is an error here, before an
/// operator reads a column that is not what the plan says.
struct ConnectorReader {
    origin: Arc<Origin>,
    schema: SchemaRef,
    inner: Box<dyn sdk::SplitReader>,
}

impl SplitReader for ConnectorReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        Box::pin(async move {
            let event = self.inner.next().await;
            Ok(match event.map_err(|e| self.origin.error(&e))? {
                sdk::SplitEvent::Data(rows) => {
                    if !Arc::ptr_eq(rows.schema_ref(), &self.schema)
                        && rows.schema_ref() != &self.schema
                    {
                        return Err(self.origin.error(&ConnectorError::io(
                            "the reader returned a batch of another schema than the source's",
                        )));
                    }
                    SplitEvent::Data(Batch::new(rows))
                }
                sdk::SplitEvent::Watermark(at) => SplitEvent::Watermark(at),
                sdk::SplitEvent::Idle => SplitEvent::Idle,
                sdk::SplitEvent::End => SplitEvent::End,
                sdk::SplitEvent::SplitEnd => SplitEvent::SplitEnd,
                // An event of a newer SDK: dropping it could lose rows.
                other => {
                    return Err(InternalError {
                        message: format!(
                            "the stream engine does not know the event {other:?} of connector {}",
                            self.origin.connector
                        ),
                    }
                    .into());
                }
            })
        })
    }

    fn position(&self) -> SourceOffset {
        offset_from_sdk(&self.inner.position())
    }
}

/// The context of a streaming source: the services of `host` (see
/// [`krishiv_exec::connector::context_host`]), with Spark's Java patterns and time strings and the
/// engine's redaction of a client's own text.
#[must_use]
pub fn stream_context(host: Arc<dyn ContextHost>) -> sdk::StreamContext {
    sdk::StreamContext::new(Arc::new(StreamHost { host, files: None }))
}

/// The files the engine keeps for one source.
#[derive(Debug, Clone)]
pub struct SourceFiles {
    /// The files that outlive the query, usually [`storage::CheckpointState`].
    pub state: Arc<dyn StateFiles>,
    /// The files of this run, usually [`storage::ObjectSpool`].
    pub spool: Arc<dyn SpoolStore>,
}

/// [`stream_context`] for a source that keeps `files`.
#[must_use]
pub fn stream_context_with_files(
    host: Arc<dyn ContextHost>,
    files: SourceFiles,
) -> sdk::StreamContext {
    let files = Some(files);
    sdk::StreamContext::new(Arc::new(StreamHost { host, files }))
}

struct StreamHost {
    host: Arc<dyn ContextHost>,
    files: Option<SourceFiles>,
}

impl StreamHost {
    fn files(&self) -> std::result::Result<&SourceFiles, ConnectorError> {
        let files = self.files.as_ref();
        files.ok_or_else(|| ConnectorError::unsupported("files of a source without a checkpoint"))
    }
}

/// Stops a spawned task when it is dropped.
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl ContextHost for StreamHost {
    fn cancelled(&self) -> sdk::BoxFuture<'static, ()> {
        self.host.cancelled()
    }

    fn run_blocking(
        &self,
        job: Box<dyn FnOnce() + Send>,
    ) -> sdk::BoxFuture<'static, std::result::Result<(), ConnectorError>> {
        // The engine counts the job here, before the check: a stopped stream cancels its query
        // and then waits for the counted jobs, so a job is either waited for or refused. A
        // background task can still be asking while it is aborted.
        let done = self.host.run_blocking(job);
        if tokio::task::unconstrained(self.host.cancelled())
            .now_or_never()
            .is_some()
        {
            return Box::pin(async { Err(ConnectorError::cancelled()) });
        }
        done
    }

    fn add_metric(&self, name: &str, delta: u64) {
        self.host.add_metric(name, delta);
    }

    fn reserve(&self, bytes: usize) -> std::result::Result<Lease, ConnectorError> {
        self.host.reserve(bytes)
    }

    fn java_pattern(&self, pattern: &str) -> std::result::Result<JavaPattern, ConnectorError> {
        let find = Find::new(pattern, "`java_pattern`").map_err(|e| sdk_error(&e))?;
        Ok(JavaPattern::new(move |text| {
            find.is_match(text).map_err(|e| sdk_error(&e))
        }))
    }

    fn duration_ms(&self, text: &str) -> std::result::Result<i64, ConnectorError> {
        // The message alone: the connector names the option.
        crate::sources::time_string_ms(text)
            .map_err(|message| ConnectorError::other("INVALID_FORMAT", "22023", message))
    }

    fn redact(&self, text: &str) -> String {
        krishiv_common::redact::redact(text).to_string()
    }

    fn state(&self) -> std::result::Result<Arc<dyn StateFiles>, ConnectorError> {
        Ok(Arc::clone(&self.files()?.state))
    }

    fn spool(&self) -> std::result::Result<Arc<dyn SpoolStore>, ConnectorError> {
        Ok(Arc::clone(&self.files()?.spool))
    }

    fn spawn(
        &self,
        work: sdk::BoxFuture<'static, ()>,
    ) -> std::result::Result<Background, ConnectorError> {
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|e| ConnectorError::io("background work needs a runtime").with_source(e))?;
        let cancelled = self.host.cancelled();
        let task = runtime.spawn(async move {
            futures::future::select(work, cancelled).await;
        });
        Ok(Background::new(Box::new(AbortOnDrop(task.abort_handle()))))
    }
}

#[cfg(test)]
mod tests;
