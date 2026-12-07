// SPDX-License-Identifier: Apache-2.0
//! VACUUM's deletes (design `0.4-delta-D1.md` §3.2 "Deletes"): files first, then directories
//! deepest first, a bounded number at once, cancellation checked between batches.
//!
//! The count is delta-spark's `filesDeleted` (`tryDeleteNonRecursive`): a removal that reports
//! `false` (a directory not empty, a path already gone on a local root) is not counted and is
//! not an error; an error stops the run.

use std::future::Future;

use futures::stream::{self, StreamExt, TryStreamExt};
use krishiv_common::error::KrishivError;
use krishiv_io::{IoContext, PinnedStore};
use object_store::path::Path;

use super::{DeleteSet, Doomed};

/// Paths started between two cancellation checks, per unit of concurrency.
const BATCH_PER_SLOT: usize = 16;

/// Removes every entry of `set` through `remove`, `concurrency` at a time (at least one), and
/// returns how many removals reported `true`.
///
/// Files go first, then directories one depth at a time, deepest first, so a directory left
/// empty by a deeper one goes in the same run. `check` runs before every batch.
///
/// # Errors
/// The first error of `check` or `remove`; removals already started in that batch finish or
/// are dropped, none of a later batch starts.
pub async fn run_deletes<F, Fut>(
    set: &DeleteSet,
    concurrency: usize,
    check: impl Fn() -> Result<(), KrishivError>,
    remove: F,
) -> Result<u64, KrishivError>
where
    F: Fn(Doomed) -> Fut,
    Fut: Future<Output = Result<bool, KrishivError>>,
{
    let concurrency = concurrency.max(1);
    let batch = concurrency.saturating_mul(BATCH_PER_SLOT);
    let mut deleted = 0u64;
    for group in groups(&set.entries) {
        for chunk in group.chunks(batch) {
            check()?;
            deleted += stream::iter(chunk.iter().cloned().map(&remove))
                .buffer_unordered(concurrency)
                .try_fold(0u64, |n, gone| async move { Ok(n + u64::from(gone)) })
                .await?;
        }
    }
    Ok(deleted)
}

/// The files, then each depth of directories, deepest first.
fn groups(entries: &[Doomed]) -> Vec<Vec<Doomed>> {
    let mut files = Vec::new();
    let mut dirs: Vec<(usize, Doomed)> = Vec::new();
    for e in entries {
        if e.is_dir {
            dirs.push((e.path.parts().count(), e.clone()));
        } else {
            files.push(e.clone());
        }
    }
    dirs.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.path.cmp(&b.1.path)));
    let mut out = vec![files];
    let mut depth = None;
    for (d, e) in dirs {
        if depth != Some(d) {
            depth = Some(d);
            out.push(Vec::new());
        }
        if let Some(last) = out.last_mut() {
            last.push(e);
        }
    }
    out.retain(|g| !g.is_empty());
    out
}

/// `root` joined with the root-relative `path`.
#[must_use]
pub fn under(root: &Path, path: &Path) -> Path {
    let mut parts: Vec<_> = root.parts().collect();
    parts.extend(path.parts());
    Path::from_iter(parts)
}

/// One removal on an object store: a file is deleted (a missing key counts as deleted: the
/// store's DELETE succeeds, no HEAD is made); a directory row is a prefix with no object, so
/// no request is made and it counts as not deleted (§3.2 "Directories").
///
/// # Errors
/// `TASK_WRITE_FAILED` when the store refuses the delete after retries.
pub async fn remove_object(
    io: &IoContext,
    store: &PinnedStore,
    root: &Path,
    doomed: Doomed,
) -> Result<bool, KrishivError> {
    if doomed.is_dir {
        return Ok(false);
    }
    io.delete_pinned(store, &under(root, &doomed.path)).await?;
    Ok(true)
}

#[cfg(unix)]
pub use local::remove_local;

#[cfg(unix)]
mod local {
    use krishiv_common::error::KrishivError;

    use super::{Doomed, under};
    use crate::vacuum::LocalListing;
    use crate::vacuum::listing::local::failed;

    /// One removal below a local root, through the listing's anchored store: an empty
    /// directory or a file; `false` for a directory not empty or a path already gone.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` naming the path for any other failure (a link on
    /// the way, a directory where a file was listed, a refused removal).
    pub async fn remove_local(
        listing: &LocalListing,
        doomed: Doomed,
    ) -> Result<bool, KrishivError> {
        let location = under(&listing.root, &doomed.path);
        let removed = if doomed.is_dir {
            listing.store.remove_empty_dir(&location).await
        } else {
            listing.store.remove_file(&location).await
        };
        removed.map_err(|e| failed(location.as_ref(), &e.to_string()))
    }
}
