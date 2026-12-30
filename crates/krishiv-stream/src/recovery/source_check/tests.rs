// SPDX-License-Identifier: Apache-2.0
//! Tests of the source check of a restart (design 0.4-state-format-1 §5), over a source whose
//! identity and high water offsets the test sets.

use std::collections::BTreeMap;

use arrow_schema::{Schema, SchemaRef};
use futures::future::{BoxFuture, pending, ready};
use krishiv_common::error::{ErrorClass, InternalError};
use krishiv_types::stream::{EpochId, SourceId, SourceSplit};

use super::*;
use crate::manifest::tests::sample;
use crate::source::{ReadLimit, ReadUnit, SplitReader};

type Result<T> = std::result::Result<T, KrishivError>;

/// A source over a broker that names its topic by `topic_id` (0: it has no ids) and holds
/// `end` rows in split `p0`.
#[derive(Debug)]
pub(in crate::recovery) struct Broker {
    pub(in crate::recovery) topic_id: u8,
    pub(in crate::recovery) end: u8,
    pub(in crate::recovery) may_lose: bool,
}

impl StreamSource for Broker {
    fn id(&self) -> SourceId {
        SourceId(0)
    }
    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::empty())
    }
    fn replayable(&self) -> bool {
        true
    }
    fn may_lose(&self) -> bool {
        self.may_lose
    }
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        Box::pin(pending())
    }
    fn initial_offset(&self, _: SplitId, _: bool) -> BoxFuture<'_, Result<SourceOffset>> {
        Box::pin(pending())
    }
    fn latest_offset<'a>(
        &'a self,
        _: &'a BTreeMap<SplitId, SourceOffset>,
        _: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        Box::pin(pending())
    }
    fn read_units(
        &self,
        _: SplitId,
        _: SourceOffset,
        _: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        Box::pin(pending())
    }
    fn reader(&self, _: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        Box::pin(pending())
    }
    fn combine_positions(
        &self,
        _: SplitId,
        _: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(InternalError {
            message: "not used".into(),
        }
        .into())
    }
    fn committed<'a>(
        &'a self,
        _: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(pending())
    }
    fn committed_is_destructive(&self) -> bool {
        false
    }
    fn identity(&self) -> BoxFuture<'_, Result<Option<SourceIdentity>>> {
        Box::pin(ready(Ok(identity(self.topic_id))))
    }
    fn high_water(&self) -> BoxFuture<'_, Result<BTreeMap<SplitId, SourceOffset>>> {
        Box::pin(ready(Ok(BTreeMap::from([(p0(), offset(self.end))]))))
    }
    fn is_behind(
        &self,
        _: &SplitId,
        current: &SourceOffset,
        stored: &SourceOffset,
    ) -> Result<bool> {
        Ok(current.bytes < stored.bytes)
    }
}

fn p0() -> SplitId {
    SplitId::new("p0")
}

fn offset(rows: u8) -> SourceOffset {
    SourceOffset::new(1, &[rows])
}

fn identity(topic_id: u8) -> Option<SourceIdentity> {
    (topic_id != 0).then(|| SourceIdentity::new(1, &[topic_id]))
}

/// Puts into `manifest` what a checkpoint over [`Broker`] stores.
pub(in crate::recovery) fn store_facts(manifest: &mut Manifest, topic_id: u8, end: u8) {
    manifest.source_identities = identity(topic_id)
        .into_iter()
        .map(|i| (SourceId(0), i))
        .collect();
    let split = SourceSplit {
        source: SourceId(0),
        split: p0(),
    };
    manifest.high_water = BTreeMap::from([(split, offset(end))]);
}

/// What the check says about a checkpoint of `stored` (topic id, end) over a topic that is
/// `current` now.
async fn check(stored: (u8, u8), current: (u8, u8), may_lose: bool) -> (Result<()>, Vec<String>) {
    let mut manifest = sample();
    manifest.epoch = EpochId(7);
    store_facts(&mut manifest, stored.0, stored.1);
    let broker = Broker {
        topic_id: current.0,
        end: current.1,
        may_lose,
    };
    let facts = [SourceFacts::read(Arc::new(broker), "Kafka[t]")
        .await
        .unwrap()];
    (
        check_sources(&facts, &manifest),
        changed_sources(&facts, &manifest).unwrap(),
    )
}

/// Another topic id, or an earlier end where an id is missing, refuses the start and says why;
/// a source that may lose rows gets the same reason as a warning.
#[tokio::test]
async fn a_changed_source_is_refused_or_reported() {
    for (stored, current, reason) in [
        ((1, 5), (2, 9), "deleted and created again"),
        ((0, 5), (0, 4), "split p0 now ends before"),
        // A broker that got ids, or lost them, since the checkpoint: the ends decide.
        ((0, 5), (2, 4), "split p0 now ends before"),
        ((1, 5), (0, 4), "split p0 now ends before"),
    ] {
        let (refused, warned) = check(stored, current, false).await;
        let e = refused.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivStreamSourceChanged);
        let text = e.to_string();
        for part in ["Kafka[t]", "epoch 7", reason, "failOnDataLoss"] {
            assert!(text.contains(part), "{part}: {text}");
        }
        assert!(warned.is_empty());

        let (refused, warned) = check(stored, current, true).await;
        refused.unwrap();
        assert_eq!(warned.len(), 1);
        assert!(warned[0].contains("Kafka[t]") && warned[0].contains(reason));
    }
}

/// The same id decides alone; without two ids, an end that did not go back is accepted, which
/// is the case the check cannot see (created again and already longer).
#[tokio::test]
async fn an_unchanged_source_passes() {
    for (stored, current) in [
        ((1, 5), (1, 9)),
        ((1, 5), (1, 4)),
        ((0, 5), (0, 5)),
        ((0, 5), (0, 9)),
        ((0, 5), (2, 9)),
    ] {
        for may_lose in [false, true] {
            let (result, warned) = check(stored, current, may_lose).await;
            result.unwrap();
            assert!(warned.is_empty(), "{warned:?}");
        }
    }
}

/// A checkpoint of a source with neither fact, or of another source, has nothing to compare.
#[tokio::test]
async fn a_checkpoint_without_facts_of_the_source_passes() {
    let broker = Broker {
        topic_id: 2,
        end: 0,
        may_lose: false,
    };
    let facts = [SourceFacts::read(Arc::new(broker), "Kafka[t]")
        .await
        .unwrap()];
    let mut manifest = sample();
    manifest.source_identities.clear();
    manifest.high_water.clear();
    check_sources(&facts, &manifest).unwrap();
    manifest.source_identities = BTreeMap::from([(SourceId(1), SourceIdentity::new(1, &[1]))]);
    let other = SourceSplit {
        source: SourceId(1),
        split: p0(),
    };
    manifest.high_water = BTreeMap::from([(other, offset(9))]);
    check_sources(&facts, &manifest).unwrap();
}
