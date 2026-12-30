// SPDX-License-Identifier: Apache-2.0
//! Whether the sources of a restarted query still hold what its checkpoint read (design
//! 0.4-state-format-1 §5): a Kafka topic deleted and created again under its name keeps none of the
//! old rows, but the stored offsets may well exist in it.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivStreamSourceChanged};
use krishiv_types::stream::{SourceIdentity, SourceOffset, SplitId};

use crate::manifest::Manifest;
use crate::source::StreamSource;

/// A source of the starting query with what it holds now. Read it anew for every start.
#[derive(Debug, Clone)]
pub struct SourceFacts {
    source: Arc<dyn StreamSource>,
    name: String,
    identity: Option<SourceIdentity>,
    high_water: BTreeMap<SplitId, SourceOffset>,
}

impl SourceFacts {
    /// Asks `source` what it holds. `name` is what a refusal or a warning calls it.
    ///
    /// # Errors
    /// The source's, when it cannot be read.
    pub async fn read(
        source: Arc<dyn StreamSource>,
        name: impl Into<String>,
    ) -> Result<Self, KrishivError> {
        let identity = source.identity().await?;
        let high_water = source.high_water().await?;
        Ok(Self {
            source,
            name: name.into(),
            identity,
            high_water,
        })
    }

    /// What shows that the source no longer holds the data `manifest` read; `None` when nothing
    /// does. The high water offsets count only without two identities to compare: one that grew
    /// past the stored offset is not noticed.
    fn change(&self, manifest: &Manifest) -> Result<Option<String>, KrishivError> {
        let id = self.source.id();
        if let (Some(stored), Some(current)) = (manifest.source_identities.get(&id), &self.identity)
        {
            let same = self.source.same_identity(stored, current)?;
            return Ok((!same).then(|| {
                "it was deleted and created again under the same name (its id is another one)"
                    .to_owned()
            }));
        }
        for (at, stored) in manifest.high_water.iter().filter(|(at, _)| at.source == id) {
            // A split that is gone is the source's own to report when it reads.
            let Some(current) = self.high_water.get(&at.split) else {
                continue;
            };
            if self.source.is_behind(&at.split, current, stored)? {
                return Ok(Some(format!(
                    "split {} now ends before the end it had then",
                    at.split.as_str()
                )));
            }
        }
        Ok(None)
    }
}

/// Refuses a restore of `manifest` when a source that may not lose rows holds other data now.
pub(crate) fn check_sources(
    sources: &[SourceFacts],
    manifest: &Manifest,
) -> Result<(), KrishivError> {
    for facts in sources.iter().filter(|f| !f.source.may_lose()) {
        if let Some(reason) = facts.change(manifest)? {
            return Err(KrishivStreamSourceChanged {
                source: facts.name.clone(),
                epoch: manifest.epoch.0.to_string(),
                reason,
            }
            .into());
        }
    }
    Ok(())
}

/// The sources that may lose rows and hold other data now, each with its reason.
fn changed_sources(
    sources: &[SourceFacts],
    manifest: &Manifest,
) -> Result<Vec<String>, KrishivError> {
    let mut changed = Vec::new();
    for facts in sources.iter().filter(|f| f.source.may_lose()) {
        if let Some(reason) = facts.change(manifest)? {
            changed.push(format!("source {}: {reason}", facts.name));
        }
    }
    Ok(changed)
}

/// The WARN text for a start that goes on although a source now holds other data, `None` when no
/// source changed.
pub(crate) fn source_warning(
    sources: &[SourceFacts],
    manifest: &Manifest,
) -> Result<Option<String>, KrishivError> {
    let changed = changed_sources(sources, manifest)?;
    Ok((!changed.is_empty()).then(|| {
        format!(
            "The query continues from the offsets of checkpoint epoch {}, but they belong to data \
             that is gone ({}). Rows may be missed. failOnDataLoss is false, so the query starts.",
            manifest.epoch.0,
            changed.join("; ")
        )
    }))
}

#[cfg(test)]
pub(super) mod tests;
