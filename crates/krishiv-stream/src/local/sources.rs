// SPDX-License-Identifier: Apache-2.0
//! The sources of a query in this process, by id: which source answers for a split, and the
//! coordinator's calls about several splits divided over the sources they belong to.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_types::stream::{SourceId, SourceIdentity, SourceOffset, SourceSplit, SplitId};

use super::internal;
use crate::coordinator::io::Offsets;
use crate::source::{ReadUnit, StreamSource};

/// The sources of one run; never empty.
#[derive(Debug, Clone)]
pub(super) struct LocalSources(BTreeMap<SourceId, Arc<dyn StreamSource>>);

impl LocalSources {
    /// # Errors
    /// `INTERNAL_ERROR` when there is no source, or two have the same id.
    pub(super) fn new(sources: Vec<Arc<dyn StreamSource>>) -> Result<Self, KrishivError> {
        let mut by_id = BTreeMap::new();
        for source in sources {
            let id = source.id();
            if by_id.insert(id, source).is_some() {
                return Err(internal(format!(
                    "source {} of the streaming query is listed twice",
                    id.0
                )));
            }
        }
        if by_id.is_empty() {
            return Err(internal("a streaming query needs a source".to_owned()));
        }
        Ok(Self(by_id))
    }

    pub(super) fn ids(&self) -> impl Iterator<Item = SourceId> + '_ {
        self.0.keys().copied()
    }

    /// The source `id`, if the query reads it.
    pub(super) fn find(&self, id: SourceId) -> Option<&Arc<dyn StreamSource>> {
        self.0.get(&id)
    }

    /// The source `id`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the query does not read it.
    pub(super) fn get(&self, id: SourceId) -> Result<&Arc<dyn StreamSource>, KrishivError> {
        self.find(id).ok_or_else(|| {
            let known: Vec<_> = self.ids().map(|known| known.0.to_string()).collect();
            internal(format!(
                "the query reads source {}, not source {}",
                known.join(", "),
                id.0
            ))
        })
    }

    /// `offsets`, all of `source`, by split.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when a split belongs to another source.
    pub(super) fn by_split(
        source: SourceId,
        offsets: &Offsets,
    ) -> Result<BTreeMap<SplitId, SourceOffset>, KrishivError> {
        offsets
            .iter()
            .map(|(split, offset)| {
                if split.source != source {
                    return Err(internal(format!(
                        "a call to source {} names a split of source {}",
                        source.0, split.source.0
                    )));
                }
                Ok((split.split.clone(), offset.clone()))
            })
            .collect()
    }

    /// `offsets` of `source`, with the source in each key.
    pub(super) fn with_source(
        source: SourceId,
        offsets: BTreeMap<SplitId, SourceOffset>,
    ) -> Offsets {
        offsets
            .into_iter()
            .map(|(split, offset)| (SourceSplit { source, split }, offset))
            .collect()
    }

    /// The units of an epoch. Each source is asked once, for its own ranges together, because it
    /// may cut by the size of the epoch.
    pub(super) async fn read_epoch_units(
        &self,
        ranges: &BTreeMap<SourceSplit, (SourceOffset, SourceOffset)>,
    ) -> Result<Vec<(SourceSplit, ReadUnit)>, KrishivError> {
        let mut own: BTreeMap<SourceId, BTreeMap<SplitId, (SourceOffset, SourceOffset)>> =
            BTreeMap::new();
        for (split, range) in ranges {
            own.entry(split.source)
                .or_default()
                .insert(split.split.clone(), range.clone());
        }
        let mut units = Vec::new();
        for (source, ranges) in own {
            let read = self.get(source)?.read_epoch_units(&ranges).await?;
            units.extend(read.into_iter().map(|unit| {
                let split = unit.split.clone();
                (SourceSplit { source, split }, unit)
            }));
        }
        Ok(units)
    }

    /// What each source that says so holds now. See [`StreamSource::identity`].
    pub(super) async fn identities(
        &self,
    ) -> Result<BTreeMap<SourceId, SourceIdentity>, KrishivError> {
        let mut identities = BTreeMap::new();
        for (id, source) in &self.0 {
            if let Some(identity) = source.identity().await? {
                identities.insert(*id, identity);
            }
        }
        Ok(identities)
    }

    /// The high-water offsets of every source. See [`StreamSource::high_water`].
    pub(super) async fn high_water(&self) -> Result<Offsets, KrishivError> {
        let mut all = Offsets::new();
        for (id, source) in &self.0 {
            all.extend(Self::with_source(*id, source.high_water().await?));
        }
        Ok(all)
    }
}
