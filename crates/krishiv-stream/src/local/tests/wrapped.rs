// SPDX-License-Identifier: Apache-2.0
//! [`Wrapped`]: the memory source with other answers, for tests of what a run does with them.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::source::{ReadLimit, ReadUnit, SplitReader, StreamSource};
use crate::sources::memory::MemorySource;

/// A memory source with other answers to what a run asks of its source.
#[derive(Debug)]
pub(crate) struct Wrapped {
    pub(crate) source: Arc<MemorySource>,
    pub(crate) refuses_bounded_triggers: bool,
    pub(crate) may_lose: bool,
    pub(crate) refuses_continuous: bool,
}

impl Wrapped {
    /// Answers as `source` does.
    pub(crate) fn new(source: &Arc<MemorySource>) -> Self {
        Self {
            source: Arc::clone(source),
            refuses_bounded_triggers: source.refuses_bounded_triggers(),
            may_lose: source.may_lose(),
            refuses_continuous: false,
        }
    }
}

type Offsets = BTreeMap<SplitId, SourceOffset>;

impl StreamSource for Wrapped {
    fn id(&self) -> SourceId {
        self.source.id()
    }
    fn schema(&self) -> SchemaRef {
        self.source.schema()
    }
    fn replayable(&self) -> bool {
        self.source.replayable()
    }
    fn may_lose(&self) -> bool {
        self.may_lose
    }
    fn refuses_bounded_triggers(&self) -> bool {
        self.refuses_bounded_triggers
    }
    fn check_continuous(&self) -> Result<(), KrishivError> {
        if self.refuses_continuous {
            return Err(KrishivUnsupportedFeature {
                feature: "a continuous run over this source".to_owned(),
            }
            .into());
        }
        self.source.check_continuous()
    }
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>, KrishivError>> {
        self.source.splits()
    }
    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset, KrishivError>> {
        self.source.initial_offset(split, at_query_start)
    }
    fn latest_offset<'a>(
        &'a self,
        start: &'a Offsets,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        self.source.latest_offset(start, limit)
    }
    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>, KrishivError>> {
        self.source.read_units(split, from, to)
    }
    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>, KrishivError>> {
        self.source.reader(unit)
    }
    fn combine_positions(
        &self,
        split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, KrishivError> {
        self.source.combine_positions(split, units)
    }
    fn committed<'a>(&'a self, offsets: &'a Offsets) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.source.committed(offsets)
    }
    fn committed_is_destructive(&self) -> bool {
        self.source.committed_is_destructive()
    }
}
