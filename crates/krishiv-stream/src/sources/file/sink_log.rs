// SPDX-License-Identifier: Apache-2.0
//! A stream over the output of Spark's streaming file sink: it reads the files the directory's
//! `_spark_metadata` log lists, and no others (Spark 4.2.0, `FileStreamSource.fetchAllFiles`).
//!
//! The source decides once. A log at the first listing that finds one, or files without a log,
//! settle it for the life of the source; an empty listing does not. A glob input path never
//! uses the log. A [`FileStore`](super::FileStore) lists files only, so a log directory with no
//! batch in it yet is not seen (Spark reads nothing from such a directory).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, PoisonError};

use krishiv_common::error::{FailedReadFileFileNotExist, LegacyErrorTemp2261};
use krishiv_exec::Result;
use krishiv_io::spark_sink_log;

use super::{CleanSource, FileEntry, FileSource, is_hidden_name, is_hidden_path, path_parts};

/// Whether the source reads through a sink log.
#[derive(Debug)]
pub(super) struct SinkLog {
    /// The input path as given.
    input_path: String,
    compact_interval: u64,
    /// `None` until the source has decided.
    used: Mutex<Option<bool>>,
}

impl SinkLog {
    /// `never` for a `cloudFiles` source, which lists the files itself.
    pub(super) fn new(input_path: &str, never: bool) -> Self {
        let glob = input_path.contains(['{', '}', '[', ']', '*', '?', '\\']);
        Self {
            input_path: input_path.to_owned(),
            compact_interval: spark_sink_log::DEFAULT_COMPACT_INTERVAL,
            used: Mutex::new((glob || never).then_some(false)),
        }
    }

    pub(super) fn used(&self) -> Option<bool> {
        *self.used.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn decide(&self, used: bool) {
        *self.used.lock().unwrap_or_else(PoisonError::into_inner) = Some(used);
    }
}

impl FileSource {
    /// Applies the session's sink log settings:
    /// `spark.sql.streaming.fileStreamSink.ignoreMetadata` and
    /// `spark.sql.streaming.fileSink.log.compactInterval`.
    #[must_use]
    pub fn with_sink_log_conf(mut self, ignore_metadata: bool, compact_interval: u64) -> Self {
        self.sink_log.compact_interval = compact_interval;
        if ignore_metadata {
            self.sink_log.decide(false);
        }
        self
    }

    /// The files of `listed` this source may select from: all of them, or those the sink log
    /// lists.
    ///
    /// # Errors
    /// The log's own errors (`krishiv_io::spark_sink_log`); `_LEGACY_ERROR_TEMP_2261` for a
    /// log with `cleanSource` set; `FAILED_READ_FILE.FILE_NOT_EXIST` for a listed file that
    /// was not read yet and is not there.
    pub(super) async fn through_sink_log(&self, listed: Vec<FileEntry>) -> Result<Vec<FileEntry>> {
        let used = self.sink_log.used();
        if used == Some(false) {
            return Ok(listed);
        }
        let mut batches = BTreeMap::new();
        let mut files = BTreeMap::new();
        for file in listed {
            let parts = path_parts(&file.path);
            let below = parts.strip_prefix(&*self.input_parts).unwrap_or(&parts);
            match below {
                [dir, name] if dir == spark_sink_log::DIR => {
                    batches.insert(name.clone(), file.path);
                }
                _ => {
                    files.insert(below.join("/"), file);
                }
            }
        }
        let dir = format!(
            "{}/{}",
            self.sink_log.input_path.trim_end_matches('/'),
            spark_sink_log::DIR
        );
        // An empty metadata directory still means the log decides: nothing is committed yet.
        if batches.is_empty() && used.is_none() && !self.store.is_dir(&dir).await? {
            let visible = files
                .values()
                .any(|f| !is_hidden_path(&f.path, &self.input_parts));
            if visible {
                self.sink_log.decide(false);
            }
            return Ok(files.into_values().collect());
        }
        if self.options.clean_source != CleanSource::Off {
            return Err(LegacyErrorTemp2261 {}.into());
        }
        self.sink_log.decide(true);
        let names: Vec<&str> = batches.keys().map(String::as_str).collect();
        let mut logged = Vec::new();
        for name in spark_sink_log::batches_to_read(&names, self.sink_log.compact_interval, &dir)? {
            if let Some(path) = batches.get(&name) {
                let bytes = self.store.read(path).await?;
                spark_sink_log::parse_batch(&bytes, &mut logged)?;
            }
        }
        // The input path as the log's URIs name it: absolute, without scheme and authority.
        let input = absolute_local(&self.sink_log.input_path);
        let root = spark_sink_log::below_root(&input, &[]).unwrap_or_default();
        let mut parts: Vec<&str> = Vec::new();
        for part in root.split('/') {
            match part {
                "" | "." => {}
                ".." => {
                    parts.pop();
                }
                part => parts.push(part),
            }
        }
        let root = parts;
        let mut kept = Vec::new();
        let mut named = BTreeSet::new();
        for entry in logged {
            let Some(rel) = spark_sink_log::below_root(&entry, &root) else {
                continue;
            };
            if !named.insert(rel.clone()) {
                continue;
            }
            match files.remove(&rel) {
                Some(file) => kept.push(file),
                None if is_hidden_name(&rel) || self.was_read(&rel) => {}
                None => return Err(FailedReadFileFileNotExist { path: entry }.into()),
            }
        }
        Ok(kept)
    }
}

/// A relative local path resolved against the working directory, as the sink that wrote the log
/// resolved it; a URI or an absolute path is kept.
fn absolute_local(path: &str) -> String {
    if path.contains(':') {
        return path.to_owned();
    }
    std::path::absolute(path).map_or_else(
        |_| path.to_owned(),
        |full| full.to_string_lossy().into_owned(),
    )
}
