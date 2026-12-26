// SPDX-License-Identifier: Apache-2.0
//! The log of a file source, `sources/<id>/<n>` (S0 §5.1): entry `n` holds the files the source
//! found as its batch `n`. The entries are a dense sequence from 0, each created once and never
//! rewritten or deleted. A run that finds its next number taken **adopts** that entry (it says which
//! input was found, not what was done with it): it restarts in-run, reads the log to its end and goes
//! on with the next number.
//!
//! An entry carries the hash of the options that decide which files belong to the source
//! ([`options_hash`]). Entries that the restored positions do not cover are replayed, so a start
//! under other options refuses them ([`SourceLog::check_options`]) before it writes anything. One of
//! an update that was rolled back is **voided** instead: its number stays used, its files do not
//! count. The next entry the run writes names it in `voids`, so later runs need not judge it again.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::error::KrishivError;
use krishiv_types::stream::SourceId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::checkpoint_file::{
    self, CheckpointFileError, RawFile, WriterId, hex, parse, refused_file,
};
use crate::checkpoint_root::CheckpointRoot;
use crate::sources::file::FileEntry;

/// The source log entry format version this build writes and reads.
pub const SOURCE_LOG_FORMAT_VERSION: u16 = 1;
const KIND: &str = "source_log";

/// The options, in lower case, that decide which files belong to a file source. Those that only
/// decide how much goes into one entry, or in which order (`maxFilesPerTrigger`,
/// `maxBytesPerTrigger`, `latestFirst`, `maxFileAge`), stay out: lowering a limit after a crash must
/// not refuse the start.
const MEMBERSHIP_OPTIONS: [&str; 5] = [
    "filenameonly",
    "modifiedafter",
    "modifiedbefore",
    "pathglobfilter",
    "recursivefilelookup",
];
/// The boolean ones: `false` is the same as not given.
const BOOLEAN_OPTIONS: [&str; 2] = ["filenameonly", "recursivefilelookup"];

/// The path of entry `n` of `source`'s log under the checkpoint root.
#[must_use]
pub fn source_log_path(source: SourceId, n: u64) -> String {
    format!("sources/{}/{n}", source.0)
}

/// The hash of what decides which files belong to a source: its input `path` and, of its `options`
/// (names in any case), those that select files.
#[must_use]
pub fn options_hash<'a>(
    path: &str,
    options: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> String {
    let mut selected = BTreeMap::new();
    for (name, value) in options {
        let name = name.to_ascii_lowercase();
        if !MEMBERSHIP_OPTIONS.contains(&name.as_str()) {
            continue;
        }
        let value = if BOOLEAN_OPTIONS.contains(&name.as_str()) {
            let value = value.trim().to_ascii_lowercase();
            if value == "false" {
                continue;
            }
            value
        } else {
            value.to_owned()
        };
        selected.insert(name, value);
    }
    let mut hash = Sha256::new();
    // Each part with its length, so no two lists of parts give the same bytes.
    let mut part = |text: &str| {
        hash.update((text.len() as u64).to_le_bytes());
        hash.update(text.as_bytes());
    };
    part(path);
    for (name, value) in &selected {
        part(name);
        part(value);
    }
    hex(&hash.finalize())
}

/// One entry of a file source's log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceLogEntry {
    /// The slot of the log entry of the start that wrote it.
    pub start_slot: u64,
    /// [`options_hash`] of the source that found the files.
    pub options_hash: String,
    /// The earlier entries that no longer count.
    pub voids: BTreeSet<u64>,
    /// The files found.
    pub files: Vec<FileEntry>,
}

#[derive(Serialize, Deserialize)]
struct Fields {
    start_slot: u64,
    options_hash: String,
    voids: BTreeSet<u64>,
}

#[derive(Serialize, Deserialize)]
struct Body {
    files: Vec<FileJson>,
}

#[derive(Serialize, Deserialize)]
struct FileJson {
    path: String,
    size: u64,
    modified_ms: i64,
}

impl SourceLogEntry {
    /// The entry file's bytes, written by the generation's `writer`.
    ///
    /// # Errors
    /// Only when the file cannot be serialized (a bug).
    pub fn encode(&self, writer: WriterId) -> Result<Vec<u8>, CheckpointFileError> {
        let files = self.files.iter().map(|f| FileJson {
            path: f.path.clone(),
            size: f.size,
            modified_ms: f.modified_ms,
        });
        checkpoint_file::encode_with(
            KIND,
            SOURCE_LOG_FORMAT_VERSION,
            writer,
            &Fields {
                start_slot: self.start_slot,
                options_hash: self.options_hash.clone(),
                voids: self.voids.clone(),
            },
            &Body {
                files: files.collect(),
            },
        )
    }

    /// Reads the file of entry `n`.
    ///
    /// # Errors
    /// [`CheckpointFileError`] for a damaged file, another kind of file, an unreadable version, or
    /// an entry that voids itself or a later one.
    pub fn decode(n: u64, bytes: &[u8]) -> Result<Self, CheckpointFileError> {
        let file = RawFile::open(bytes)?;
        file.check(
            KIND,
            &(SOURCE_LOG_FORMAT_VERSION..=SOURCE_LOG_FORMAT_VERSION),
        )?;
        let fields: Fields = file.fields(KIND)?;
        if let Some(void) = fields.voids.last().filter(|void| **void >= n) {
            return Err(CheckpointFileError::Body {
                kind: KIND,
                message: format!("source log entry {n} voids entry {void}"),
                written_by: None,
            });
        }
        let body: Body = parse(KIND, file.body(KIND)?)?;
        Ok(Self {
            start_slot: fields.start_slot,
            options_hash: fields.options_hash,
            voids: fields.voids,
            files: body
                .files
                .into_iter()
                .map(|f| FileEntry {
                    path: f.path,
                    size: f.size,
                    modified_ms: f.modified_ms,
                })
                .collect(),
        })
    }
}

/// The log of one source, read to its end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceLog {
    source: SourceId,
    entries: Vec<SourceLogEntry>,
    voided: BTreeSet<u64>,
    /// The voided entries that no entry of the log names yet.
    unwritten_voids: BTreeSet<u64>,
}

impl SourceLog {
    /// Reads the whole log of `source` under `root`; a source without files has an empty one.
    ///
    /// # Errors
    /// The store's error; a refusal naming the file when an entry is missing below a later one or
    /// does not read. Without it, the files it holds would be read a second time.
    pub async fn read(root: &CheckpointRoot, source: SourceId) -> Result<Self, KrishivError> {
        let mut numbers: Vec<u64> = root
            .list(&format!("sources/{}", source.0))
            .await?
            .iter()
            .filter_map(|name| name.parse().ok())
            .collect();
        numbers.sort_unstable();
        let mut log = Self {
            source,
            entries: Vec::with_capacity(numbers.len()),
            voided: BTreeSet::new(),
            unwritten_voids: BTreeSet::new(),
        };
        for (n, found) in (0_u64..).zip(numbers) {
            let path = source_log_path(source, n);
            let bytes = if found == n {
                root.get(&path).await?
            } else {
                None
            };
            let Some(bytes) = bytes else {
                return Err(refused_file(
                    format!("the source log entry {path} is missing, but later entries exist"),
                    None,
                ));
            };
            let entry = SourceLogEntry::decode(n, &bytes).map_err(|e| {
                refused_file(
                    format!("the source log entry {path} cannot be read: {e}"),
                    Some(e),
                )
            })?;
            log.voided.extend(&entry.voids);
            log.entries.push(entry);
        }
        Ok(log)
    }

    /// The number of the next entry.
    #[must_use]
    pub fn next(&self) -> u64 {
        self.entries.len() as u64
    }

    /// The batches as the source restores them, one per entry; a voided entry's batch is empty.
    #[must_use]
    pub fn batches(&self) -> Vec<Vec<FileEntry>> {
        (0_u64..)
            .zip(&self.entries)
            .map(|(n, entry)| {
                if self.voided.contains(&n) {
                    Vec::new()
                } else {
                    entry.files.clone()
                }
            })
            .collect()
    }

    /// Judges the entries still to be read that were found under other options than those of
    /// `options_hash`: one written by a start below `rollback_slot` belongs to an update that was
    /// rolled back and is voided, any other refuses the start. `covered` is the newest entry that
    /// the restored positions cover; the entries up to it are done with, whatever options they were
    /// found under. A refusal voids nothing.
    ///
    /// # Errors
    /// A refusal that names the source, the entry and the way out.
    pub fn check_options(
        &mut self,
        options_hash: &str,
        covered: Option<u64>,
        rollback_slot: Option<u64>,
    ) -> Result<(), KrishivError> {
        let (rolled_back, kept): (Vec<_>, Vec<_>) = (0_u64..)
            .zip(&self.entries)
            .filter(|(n, entry)| {
                covered.is_none_or(|covered| *n > covered)
                    && !self.voided.contains(n)
                    && entry.options_hash != options_hash
            })
            .map(|(n, entry)| (n, entry.start_slot))
            .partition(|(_, start)| rollback_slot.is_some_and(|rollback| *start < rollback));
        match kept.first() {
            None => {
                for (n, _) in rolled_back {
                    self.voided.insert(n);
                    self.unwritten_voids.insert(n);
                }
                Ok(())
            }
            Some((n, _)) => Err(refused_file(
                format!(
                    "source {} has input that is not processed yet, found under another path or \
                     other file filters ({}). Start the query with the old options until that input \
                     is processed, or give the source a new id",
                    self.source,
                    source_log_path(self.source, *n)
                ),
                None,
            )),
        }
    }

    /// Creates `entry` as the log's next one and keeps it, with the entries voided since the last
    /// one added to its `voids`; `false` when the number is taken by another run's entry, which is
    /// then to be adopted by reading the log again: the caller ends the attempt with
    /// `concurrent_update` of the entry's path, and the in-run restart reads the log to its end.
    ///
    /// # Errors
    /// The store's error.
    pub async fn append(
        &mut self,
        root: &CheckpointRoot,
        mut entry: SourceLogEntry,
        writer: WriterId,
    ) -> Result<bool, KrishivError> {
        let path = source_log_path(self.source, self.next());
        entry.voids.extend(&self.unwritten_voids);
        let created = root.create_if_free(&path, entry.encode(writer)?).await?;
        if created {
            self.unwritten_voids.clear();
            self.voided.extend(&entry.voids);
            self.entries.push(entry);
        }
        Ok(created)
    }
}

#[cfg(test)]
mod tests;
