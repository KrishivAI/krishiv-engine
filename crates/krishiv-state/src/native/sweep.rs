// SPDX-License-Identifier: Apache-2.0
//! The sweep of older generations (`docs/own-store.md`, 5.4): it deletes what a crashed or replaced process left and
//! no retained checkpoint names. The caller has checked that this generation is the newest and has a checkpoint.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures::stream::{self, StreamExt as _, TryStreamExt as _};

use super::files::{Doomed, StateFiles, StoreError};
use super::handle::{self, Target};
use super::manifest::{SHARED_DIR, StoreDir};
use super::release::{DELETES, InUse};
use super::restore::Loads;
use crate::backend::{SweepReport, internal};
use crate::snapshot::StateSnapshot;

/// A staging file this old belongs to no running create. Nothing breaks if one does.
const STAGING_AGE: Duration = Duration::from_secs(60 * 60);

/// See [`StateBackend::sweep`](crate::StateBackend::sweep).
pub(crate) async fn sweep(
    files: &dyn StateFiles,
    loads: &Loads,
    uses: &InUse,
    generation: u32,
    retained: &[StateSnapshot],
) -> Result<SweepReport, StoreError> {
    let mut manifests = Vec::new();
    let mut names = BTreeSet::new();
    for snapshot in retained {
        match handle::target(snapshot)? {
            Target::Sealed(at) => {
                if names.insert(Arc::clone(&at.name)) {
                    manifests.push(at);
                }
            }
            Target::Provisional { .. } => {
                return Err(StoreError::Store(internal(format!(
                    "a checkpoint names a snapshot of {:?} that was never sealed",
                    snapshot.namespace
                ))));
            }
        }
    }
    loads.retain(&names);
    // One after the other, because each can have 16 MiB. One that cannot be read, or that the pool has no memory for, ends
    // the sweep before anything is deleted.
    for at in &manifests {
        let manifest = loads.look(at).await?;
        names.extend(manifest.version.files.iter().map(|f| Arc::clone(&f.name)));
    }

    let old = |name: &str| {
        ["m", "f"].iter().any(|kind| {
            StoreDir::parse(name, kind).is_some_and(|(dir, _)| dir.generation < generation)
        })
    };
    let candidates: BTreeSet<Arc<str>> = files
        .list(SHARED_DIR)
        .try_filter_map(|f| std::future::ready(Ok(old(&f.name).then_some(f.name))))
        .try_filter(|name| std::future::ready(!names.contains(name)))
        .try_collect()
        .await?;
    let mut report = SweepReport::default();
    let (manifests, data): (Vec<_>, Vec<_>) =
        (candidates.into_iter()).partition(|name| StoreDir::parse(name, "m").is_some());
    // In steps, so that the look at what is in use is never old. Manifests first: none may name a file that is gone.
    for names in manifests.chunks(256).chain(data.chunks(256)) {
        let used = uses.of(&names.iter().cloned().collect());
        report.files_pinned += used.len() as u64;
        let doomed: Vec<_> = (names.iter())
            .filter(|n| !used.contains(*n))
            .cloned()
            .collect();
        let mut done = stream::iter(doomed)
            .map(|name| async move { files.delete(&name).await })
            .buffered(DELETES);
        while let Some(deleted) = done.next().await {
            match deleted {
                Ok(()) => report.files_deleted += 1,
                Err(e) => {
                    report.failed += 1;
                    report.first_failure.get_or_insert(e.to_string());
                }
            }
        }
    }
    let doomed: Doomed = Arc::new(move |name, changed| staging_doomed(generation, name, changed));
    if let Err(e) = files.sweep_staging(SHARED_DIR, doomed).await {
        report.failed += 1;
        report.first_failure.get_or_insert(e.to_string());
    }
    Ok(report)
}

/// Whether the staging file `name`, last written at `changed`, is a leftover of a generation before `generation`.
fn staging_doomed(generation: u32, name: &str, changed: SystemTime) -> bool {
    let inside = name
        .strip_prefix(SHARED_DIR)
        .and_then(|n| n.strip_prefix("/g"));
    let of = inside.and_then(|n| n.split_once('-')?.0.parse::<u32>().ok());
    of.is_some_and(|g| g < generation) && changed.elapsed().is_ok_and(|age| age > STAGING_AGE)
}

#[cfg(test)]
mod tests;
