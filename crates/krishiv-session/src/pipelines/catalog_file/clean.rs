// SPDX-License-Identifier: Apache-2.0
//! Deletes the files of a durable pipeline catalog that nothing names any more, in three steps, so that the writer
//! waits for none of the store's answers: [`list`], [`CatalogFile::stale`], [`delete`].

use std::collections::BTreeSet;

use futures::stream::{StreamExt, TryStreamExt};
use krishiv_common::error::KrishivError;

use super::files::{Files, Listed};
use super::{CatalogFile, DEPLOYMENTS, HEADS, PARALLEL, PIPELINES, RUNS, head_number};

/// How long a file stays that no head names: a commit writes its files before the head that names them.
const MIN_AGE_MS: i64 = 24 * 60 * 60 * 1000;

/// How many of the newest heads stay, for an operator who looks back. The newest one has to: it is the catalog.
const KEPT_HEADS: usize = 10;

/// The files of a catalog at one moment.
pub(crate) struct Listing {
    /// Milliseconds since the Unix epoch, before the first file was listed.
    at: i64,
    files: Vec<Listed>,
}

/// Lists the catalog in `files`; `now` is in milliseconds since the Unix epoch.
///
/// # Errors
/// `KRISHIV_PIPELINE_CATALOG_UNAVAILABLE` when the store fails.
pub(crate) async fn list(files: &Files, now: i64) -> Result<Listing, KrishivError> {
    let mut listed = Vec::new();
    // The heads first: then a newer server whose files are in the listing has its head there too, or wrote them after
    // `now`, so they are too young to delete.
    for dir in [HEADS, PIPELINES, DEPLOYMENTS, RUNS] {
        listed.extend(files.list(dir).await?);
    }
    Ok(Listing {
        at: now,
        files: listed,
    })
}

impl CatalogFile {
    /// The files of `listing` to delete: those older than a day that this server's last head does not name, and all
    /// but the newest heads. None when the listing has a head after that one, which is of a newer server, and none
    /// while the newest head can be the one of a commit that was reported as failed: a restart would read it, and the
    /// next commit that succeeds makes its files stale.
    pub(crate) fn stale(&self, listing: Listing) -> Vec<String> {
        let mut heads: Vec<u64> = listing
            .files
            .iter()
            .filter_map(|file| head_number(&file.path))
            .collect();
        heads.sort_unstable();
        if self.replaced
            || self.unsettled
            || heads.last().is_none_or(|newest| *newest > self.number)
        {
            return Vec::new();
        }
        heads.truncate(heads.len().saturating_sub(KEPT_HEADS));
        let old_heads: BTreeSet<u64> = heads.into_iter().collect();

        let mut named = BTreeSet::new();
        for (id, file) in &self.head.pipelines {
            named.insert(format!("{PIPELINES}/{id}/{}", file.name));
        }
        for (id, written) in &self.written {
            for file in written.deployments.values() {
                named.insert(format!("{DEPLOYMENTS}/{id}/{}", file.name));
            }
            for file in written.runs.values().filter_map(|run| run.file.as_ref()) {
                named.insert(format!("{RUNS}/{id}/{}", file.name));
            }
        }
        let oldest = listing.at.saturating_sub(MIN_AGE_MS);
        listing
            .files
            .into_iter()
            .filter(|file| match head_number(&file.path) {
                Some(number) => old_heads.contains(&number),
                None => file.modified < oldest && !named.contains(&file.path),
            })
            .map(|file| file.path)
            .collect()
    }
}

/// Deletes the files `paths` of [`CatalogFile::stale`]. They stay stale whatever is committed meanwhile.
///
/// # Errors
/// `KRISHIV_PIPELINE_CATALOG_UNAVAILABLE` when the store fails; the next cleaning finds what is left.
pub(crate) async fn delete(files: &Files, paths: &[String]) -> Result<(), KrishivError> {
    // Made outside the stream, whose closure would keep this future from being `Send`.
    let deletes: Vec<_> = paths.iter().map(|path| files.delete(path)).collect();
    futures::stream::iter(deletes)
        .buffer_unordered(PARALLEL)
        .try_collect()
        .await
}
