// SPDX-License-Identifier: Apache-2.0
//! A read of the output of Spark's streaming file sink: the files its `_spark_metadata` log
//! lists, and no others (Spark 4.2.0, `FileStreamSink.hasMetadata`, `MetadataLogFileIndex`).

use std::collections::BTreeSet;

use krishiv_common::error::{FailedReadFileFileNotExist, KrishivConcurrentCommit};
use krishiv_io::spark_sink_log;
use object_store::ObjectMeta;

use super::{FileReads, LocatedPath, hidden};
use crate::error::Result;

/// Spark's session key that reads such a directory as any other.
const IGNORE: &str = "spark.sql.streaming.fileStreamSink.ignoreMetadata";
const COMPACT_INTERVAL: &str = "spark.sql.streaming.fileSink.log.compactInterval";

impl FileReads {
    /// Whether a read of one directory honours its sink log.
    pub(super) fn honours_sink_logs(&self) -> bool {
        !self
            .session
            .get_unregistered(IGNORE)
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
    }

    /// The files, relative to the directory `at`, that its sink log lists, or `None` when it has
    /// no log. `listed` is the recursive listing of `at`. A listed file that reading would skip
    /// by its name or place, and one outside `at`, is left out.
    ///
    /// # Errors
    /// The log's own errors (`krishiv_io::spark_sink_log`), and
    /// `FAILED_READ_FILE.FILE_NOT_EXIST` for a listed file that is not there.
    pub(super) async fn sink_log_files(
        &self,
        at: &LocatedPath,
        listed: &[ObjectMeta],
        ignore_missing: bool,
    ) -> Result<Option<BTreeSet<String>>> {
        let base = at.path.parts().count();
        let mut names = Vec::new();
        let mut paths = Vec::new();
        for meta in listed {
            let mut below = meta.location.parts().skip(base);
            if below
                .next()
                .is_some_and(|p| p.as_ref() == spark_sink_log::DIR)
                && let (Some(name), None) = (below.next(), below.next())
            {
                names.push(name.as_ref().to_owned());
                paths.push(meta.location.clone());
            }
        }
        if names.is_empty() {
            // The log directory may still be empty (no batch committed yet): the read then has
            // no files. Local disks and Azure hierarchical namespaces have empty directories,
            // which only the store can name; a bucket shows one as an empty marker object, which
            // the listing holds. An ordinary file of that name is no log.
            let dir = at.path.clone().join(spark_sink_log::DIR);
            let exists = if self.io.has_empty_directories(&at.store) {
                self.io.is_directory(&at.store, &dir).await?
            } else {
                listed.iter().any(|m| m.location == dir && m.size == 0)
            };
            return Ok(exists.then(BTreeSet::new));
        }
        let interval = self
            .session
            .get_unregistered(COMPACT_INTERVAL)
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(spark_sink_log::DEFAULT_COMPACT_INTERVAL);
        let dir = format!(
            "{}/{}",
            at.display.trim_end_matches('/'),
            spark_sink_log::DIR
        );
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut logged = Vec::new();
        for name in spark_sink_log::batches_to_read(&refs, interval, &dir)? {
            let Some(path) = refs.iter().position(|n| *n == name).map(|i| &paths[i]) else {
                continue;
            };
            let bytes = self.io.get_object(&at.store, path).await?;
            // Listed and then gone: the log was cleaned up (a compaction), so list again.
            let Some(bytes) = bytes else {
                return Err(KrishivConcurrentCommit {
                    root: at.display.clone(),
                    version: "the version this read started at".to_owned(),
                }
                .into());
            };
            spark_sink_log::parse_batch(&bytes, &mut logged)?;
        }
        let root: Vec<_> = at.path.parts().collect();
        let root: Vec<&str> = root.iter().map(AsRef::as_ref).collect();
        let present: BTreeSet<String> = listed
            .iter()
            .map(|meta| {
                let below: Vec<_> = meta.location.parts().skip(base).collect();
                below
                    .iter()
                    .map(AsRef::as_ref)
                    .collect::<Vec<_>>()
                    .join("/")
            })
            .collect();
        let mut files = BTreeSet::new();
        for entry in logged {
            let Some(rel) = spark_sink_log::below_root(&entry, &root) else {
                continue;
            };
            if rel.split('/').any(hidden) {
                continue;
            }
            if !present.contains(&rel) {
                if ignore_missing {
                    continue;
                }
                return Err(FailedReadFileFileNotExist { path: entry }.into());
            }
            files.insert(rel);
        }
        Ok(Some(files))
    }
}
