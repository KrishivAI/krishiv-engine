// SPDX-License-Identifier: Apache-2.0
//! The upload-staging files of the local stores (PY-054).
//!
//! A local store stages an upload as `.<name>#<digits>` (`<name>#<digits>` where `LocalFileSystem`
//! or an older version stages it) until it completes, and hides the file from its listings. A file
//! of any other name that ends in `#<digits>` is data, as it is to Spark (`is_staging`). Of a name too
//! long for the digits `BeneathStore` leaves out the end. A write
//! killed mid-file leaves the partial file behind, where no listing finds it and a reader of the
//! directory (pyarrow) still takes it. The store that staged a file is the one that deletes it:
//! [`StagingSweep`] is implemented by the local stores, registered next to them
//! ([`IoScheduler::register_staging_sweeper`]), and called through [`IoContext::sweep_staging`]. A
//! store without a sweeper has nothing to sweep.
//!
//! Embedded mode (`SettledLocalFileSystem`) keeps `LocalFileSystem`'s staging names, `<name>#<n>`
//! with no dot, so only the staging file of a part file (`is_part_name`) is hidden and swept.
//! That of any other put (`_SUCCESS`, a commit-log entry, a writer record, a Delta or Iceberg
//! file) is listed while the upload runs, and one a killed write leaves stays. No reader takes
//! one today: these files sit under `_` names or in hidden directories, or in directories no
//! read lists, and the commit log reads only `<digits>.json`. `BeneathStore` stages every put
//! under a dot name.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use object_store::path::Path;

use super::{IoContext, IoScheduler, StoreId};

/// What decides that a staging file goes: its name (`<base>#<digits>`, the whole name) and its
/// modification time.
pub type StagingDoomed<'a> = dyn Fn(&str, DateTime<Utc>) -> bool + Send + Sync + 'a;

/// A local store that deletes the staging files it hides from listings. Blocking.
pub trait StagingSweep: Send + Sync {
    /// Deletes, below the directory `dir` (links are never followed), each staging file for which
    /// `doomed` says so. `Ok(())` only when every directory was read and every doomed file removed
    /// (a file or directory that vanished meanwhile is no failure).
    ///
    /// # Errors
    /// The first failure to read a directory or to remove a file; the rest of the walk still ran.
    fn sweep_staging(&self, dir: &Path, doomed: &StagingDoomed<'_>) -> std::io::Result<()>;
}

/// Whether `name` is the staging file of an upload in flight: `.<name>#<digits>`, or
/// `<name>#<digits>` where `<name>` is a data file an engine writes ([`is_part_name`]). Any other
/// `<name>#<digits>` is a file somebody else named so, which Spark lists and reads.
#[cfg(unix)]
pub(crate) fn is_staging(name: &str) -> bool {
    // As `LocalFileSystem` reads a name: the text after the first `#`.
    name.split_once('#').is_some_and(|(base, n)| {
        !n.is_empty()
            && n.bytes().all(|b| b.is_ascii_digit())
            && (base.starts_with('.') || is_part_name(base))
    })
}

/// Whether `name` has the form of a data file a write names: `part-<digits>-<job>`, then `-c` or
/// `.c` and a digit.
pub(crate) fn is_part_name(name: &str) -> bool {
    let Some((task, rest)) = name.strip_prefix("part-").and_then(|r| r.split_once('-')) else {
        return false;
    };
    !task.is_empty()
        && task.bytes().all(|b| b.is_ascii_digit())
        && rest
            .as_bytes()
            .windows(3)
            .any(|w| matches!(w[0], b'-' | b'.') && w[1] == b'c' && w[2].is_ascii_digit())
}

impl IoScheduler {
    /// Registers the sweeper of the store `id` (removed with the store, by
    /// [`Self::unregister_store`]).
    pub fn register_staging_sweeper(&self, id: StoreId, sweeper: Arc<dyn StagingSweep>) {
        self.sweepers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id, sweeper);
    }
}

impl IoContext {
    /// Deletes the staging files below `dir` in the store `store` that `doomed` selects. Returns
    /// whether the sweep finished clean: `true` also when the store has no sweeper (nothing staged
    /// there is hidden).
    pub async fn sweep_staging(
        &self,
        store: &StoreId,
        dir: &Path,
        doomed: impl Fn(&str, DateTime<Utc>) -> bool + Send + Sync + 'static,
    ) -> bool {
        let sweeper = self
            .sched
            .sweepers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(store)
            .cloned();
        let Some(sweeper) = sweeper else { return true };
        let dir = dir.clone();
        tokio::task::spawn_blocking(move || sweeper.sweep_staging(&dir, &doomed))
            .await
            .is_ok_and(|r| r.is_ok())
    }
}

#[cfg(test)]
mod tests {
    use super::is_part_name;
    use crate::{spark_bucketed_file_name, spark_file_name, spark_partitioned_file_name};

    const JOB: &str = "5e1c2f3a-0b4d-4c6e-8f9a-1b2c3d4e5f60";

    /// Every name a write gives a data file is a part name, so its upload in flight is hidden.
    #[test]
    fn every_data_file_name_a_write_gives_is_a_part_name() {
        for suffix in ["", ".snappy.parquet", ".csv"] {
            let names = [
                spark_file_name(0, JOB, 0, suffix),
                spark_file_name(12_345, JOB, 7, suffix),
                spark_bucketed_file_name(3, JOB, 3, 0, suffix),
                spark_partitioned_file_name(1, JOB, 2, suffix),
            ];
            for (i, name) in names.iter().enumerate() {
                assert!(is_part_name(name), "name {i} with suffix {suffix:?}");
            }
        }
    }

    #[test]
    fn other_names_are_not_part_names() {
        for name in [
            "x",
            "_SUCCESS",
            "part-",
            "part-x-y-c000",
            "part-00000-job",
            "a#b",
        ] {
            assert!(!is_part_name(name), "{name}");
        }
    }
}
