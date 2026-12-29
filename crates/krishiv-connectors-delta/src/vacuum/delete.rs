// SPDX-License-Identifier: Apache-2.0
//! VACUUM's deletes (design `0.4-delta-D1.md` §3.2 "Deletes"): files first, then directories
//! deepest first, a bounded number at once, cancellation checked between batches.
//!
//! The count is delta-spark's `filesDeleted` (`tryDeleteNonRecursive`): a removal that reports
//! `false` (a directory not empty, a path already gone on a local root, a path the store refuses
//! to remove, which is logged) is not counted and is not an error. Cancellation and a fault that
//! is not about one path stop the run.

use std::future::Future;

use futures::stream::{self, StreamExt, TryStreamExt};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_io::{IoContext, PinnedStore};
use object_store::path::Path;

use super::{DeleteSet, Doomed, Origin};

/// Paths started between two cancellation checks, per unit of concurrency.
const BATCH_PER_SLOT: usize = 16;

/// Removes every entry of `set` through `remove`, `concurrency` at a time (at least one), and
/// returns how many removals reported `true`.
///
/// Files go first, then directories one depth at a time, deepest first, so a directory left
/// empty by a deeper one goes in the same run. An inventory's directories go before its files, so
/// one that holds a file of the inventory stays, as in delta-spark. `check` runs before every batch.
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
    for group in groups(set) {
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

/// The files, then each depth of directories, deepest first; an inventory's files come last.
fn groups(set: &DeleteSet) -> Vec<Vec<Doomed>> {
    let mut files = Vec::new();
    let mut dirs: Vec<(usize, Doomed)> = Vec::new();
    for e in &set.entries {
        if e.is_dir {
            dirs.push((e.path.parts().count(), e.clone()));
        } else {
            files.push(e.clone());
        }
    }
    dirs.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.path.cmp(&b.1.path)));
    let mut out = Vec::new();
    let files_last = if set.origin == Origin::Inventory {
        Some(files)
    } else {
        out.push(files);
        None
    };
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
    out.extend(files_last);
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
/// A delete the store still refuses after retries is logged and not counted.
///
/// # Errors
/// Anything but the store's refusal (`TASK_WRITE_FAILED`), such as `OPERATION_CANCELED`.
pub async fn remove_object(
    io: &IoContext,
    store: &PinnedStore,
    root: &Path,
    doomed: Doomed,
) -> Result<bool, KrishivError> {
    if doomed.is_dir {
        return Ok(false);
    }
    let key = under(root, &doomed.path);
    match io.delete_pinned(store, &key).await {
        Ok(()) => Ok(true),
        Err(e) if e.error_class() == ErrorClass::TaskWriteFailed => {
            refused(key.as_ref(), &e.to_string());
            Ok(false)
        }
        Err(e) => Err(e),
    }
}

/// Logs a path that could not be removed; the run goes on without it.
fn refused(path: &str, reason: &str) {
    let reason = krishiv_common::redact::redact(reason);
    tracing::warn!(path, reason = &*reason, "VACUUM could not delete a path");
}

#[cfg(unix)]
pub use local::remove_local;

#[cfg(unix)]
mod local {
    use krishiv_common::error::KrishivError;

    use super::{Doomed, Origin, refused, under};
    use crate::vacuum::LocalListing;
    use crate::vacuum::listing::local::failed;

    /// One removal below a local root, through the listing's anchored store: an empty
    /// directory or a file; `false` for a directory not empty or a path already gone, and, logged,
    /// for one that cannot be removed (no permission, a link on the way, a directory where a file
    /// was listed).
    ///
    /// An inventory's directory row that names a file removes the file, as Hadoop's non-recursive
    /// `delete` does. (An object store is not asked: [`super::remove_object`].)
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` naming the path when the removal did not run to its
    /// end (the runtime is shutting down).
    pub async fn remove_local(
        listing: &LocalListing,
        origin: Origin,
        doomed: Doomed,
    ) -> Result<bool, KrishivError> {
        let location = under(&listing.root, &doomed.path);
        let removed = if doomed.is_dir {
            match listing.store.remove_empty_dir(&location).await {
                // Not empty, gone, or a file: only a file goes here, and a directory's refusal is
                // the `false` it already was.
                Ok(false) if origin == Origin::Inventory && !doomed.young => {
                    match listing.store.remove_file(&location).await {
                        // A runtime shutting down is an error of the run, not a refusal.
                        Err(object_store::Error::Generic { store, source })
                            if source.is::<tokio::task::JoinError>() =>
                        {
                            Err(object_store::Error::Generic { store, source })
                        }
                        other => Ok(other.unwrap_or(false)),
                    }
                }
                other => other,
            }
        } else {
            listing.store.remove_file(&location).await
        };
        match removed {
            Ok(gone) => Ok(gone),
            Err(object_store::Error::Generic { source, .. })
                if source.is::<tokio::task::JoinError>() =>
            {
                Err(failed(location.as_ref(), &source.to_string()))
            }
            Err(e) => {
                refused(location.as_ref(), &e.to_string());
                Ok(false)
            }
        }
    }
}
