// SPDX-License-Identifier: Apache-2.0
//! The content fingerprint of the file source (`krishiv.fileSource.skipDuplicateContent`): a file
//! with the content of one that was loaded is not loaded again, whatever its name.
//!
//! Two files are the same when their bytes have the same SHA-256, their sizes are equal and so are
//! the partition values in their paths (`day=1/`); a copy in another partition is other rows. An
//! `ETag` or a store's checksum is never compared: it depends on how the file was uploaded.
//!
//! - A file is hashed only when another one of its size and partition is known, so a new file of
//!   a size not seen before costs no extra read.
//! - **In doubt the file is loaded.** A hash counts only for the size and modification time the
//!   source log has: when the original is gone or was replaced before it was hashed, its copy is
//!   loaded.
//! - The hashes are kept beside the source log, in `sources/<id>/<k>.hashes`: versioned files,
//!   created once. They only save work, except for a file that is gone; so a file that could not
//!   be written is not an error for a cut, but it is one for `cleanSource`, which hashes a file
//!   before it removes it.
//! - Which files were skipped is decided once and stored in the source log's entry. A replay does
//!   not decide again.
//!
//! Limits: hashing reads whole files, a few at a time, through [`FileStore::digest`]; the hashes
//! live as long as the source log.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::{StreamExt, TryStreamExt, stream};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Result;
use krishiv_types::stream::SourceId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::file::{FileEntry, FileStore, invalid_for, path_parts};
use super::source_log::SkippedCopy;
use crate::checkpoint_file::{self, CheckpointFileError, WriterId};
use crate::checkpoint_root::CheckpointRoot;

/// The option that turns the fingerprint on.
pub const SKIP_DUPLICATE_CONTENT: &str = "krishiv.fileSource.skipDuplicateContent";

/// The format version of a file of hashes.
pub const HASHES_FORMAT_VERSION: u16 = 1;
/// The oldest format of a file of hashes this build reads.
pub const HASHES_MIN_FORMAT_VERSION: u16 = 1;

const KIND: &str = "source_hashes";
const SUFFIX: &str = ".hashes";
/// How many files are hashed at a time; each may be in memory as a whole.
const PARALLEL: usize = 4;
/// How many files of hashes a start reads at a time.
const READ_AHEAD: usize = 16;

/// Spark's options that let a query go on without a file it selected. With one of them a copy
/// could be skipped for an original that is then never read.
const IGNORING: [&str; 2] = ["ignoreMissingFiles", "ignoreCorruptFiles"];

/// The length and the SHA-256 (lower-case hex) of a file's bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContentDigest {
    /// How many bytes were hashed.
    pub size: u64,
    /// Their SHA-256 in lower-case hex.
    pub sha256: String,
}

impl ContentDigest {
    /// The digest of `bytes`.
    #[must_use]
    pub fn of(bytes: &[u8]) -> Self {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut sha256 = String::with_capacity(64);
        for byte in Sha256::digest(bytes) {
            for nibble in [byte >> 4, byte & 0xf] {
                sha256.extend(HEX.get(usize::from(nibble)).map(|c| char::from(*c)));
            }
        }
        Self {
            size: bytes.len() as u64,
            sha256,
        }
    }
}

/// The value of [`SKIP_DUPLICATE_CONTENT`] in the reader's `options`; names are case-insensitive.
/// The caller refuses the session configurations of the same meaning as the two options refused
/// here (`spark.sql.files.ignoreMissingFiles`, `spark.sql.files.ignoreCorruptFiles`).
///
/// # Errors
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value that is not a boolean, or when the option is
/// on together with `ignoreMissingFiles` or `ignoreCorruptFiles`.
pub(super) fn parse_option(format: &str, options: &BTreeMap<String, String>) -> Result<bool> {
    let get = |name: &str| {
        let found = options.iter().rev();
        let mut found = found.filter(|(k, _)| k.eq_ignore_ascii_case(name));
        found.next().map(|(_, v)| v.as_str())
    };
    let Some(text) = get(SKIP_DUPLICATE_CONTENT) else {
        return Ok(false);
    };
    let on = match text.trim().to_ascii_lowercase().as_str() {
        "true" => true,
        "false" => false,
        _ => {
            let reason = "it must be 'true' or 'false'";
            return Err(invalid_for(format, SKIP_DUPLICATE_CONTENT, text, reason));
        }
    };
    for name in IGNORING.iter().filter(|_| on) {
        if get(name).is_some_and(|v| v.trim().eq_ignore_ascii_case("true")) {
            return Err(invalid_for(
                format,
                SKIP_DUPLICATE_CONTENT,
                text,
                &format!(
                    "it cannot be used with '{name}': a copy could be skipped for a file that is then not read"
                ),
            ));
        }
    }
    Ok(on)
}

/// What two files share when they can be copies: the size and the partition values, in order.
type Group = (u64, Vec<String>);

fn group_of(file: &FileEntry) -> Group {
    let mut parts = path_parts(&file.path);
    parts.pop();
    parts.retain(|p| p.contains('='));
    (file.size, parts)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HashRecord {
    file: FileEntry,
    sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HashFile {
    hashes: Vec<HashRecord>,
}

#[derive(Debug, Default)]
struct State {
    /// The files that were loaded with the fingerprint on.
    loaded: HashMap<Group, Vec<FileEntry>>,
    hashes: HashMap<FileEntry, String>,
    /// The hashes no file holds yet.
    unsaved: Vec<HashRecord>,
    /// The number of the next file of hashes.
    next: u64,
}

#[derive(Debug, Clone)]
struct Durable {
    root: CheckpointRoot,
    dir: String,
    writer: WriterId,
}

/// The fingerprints of one source's files.
#[derive(Debug)]
pub struct Fingerprints {
    store: Arc<dyn FileStore>,
    durable: Option<Durable>,
    state: Mutex<State>,
}

/// What a look at a file for its hash gave.
enum Hashed {
    Is(String),
    /// The file is gone or was replaced: its hash can no longer be had.
    Lost,
    /// The store failed.
    Unknown,
}

impl Fingerprints {
    /// The fingerprints of files in `store`, kept in memory only.
    #[must_use]
    pub fn new(store: Arc<dyn FileStore>) -> Self {
        Self {
            store,
            durable: None,
            state: Mutex::default(),
        }
    }

    /// The fingerprints kept beside the log of source `id` under `root`, written by `writer`.
    #[must_use]
    pub fn with_log(mut self, root: CheckpointRoot, id: SourceId, writer: WriterId) -> Self {
        let dir = format!("sources/{id}");
        self.durable = Some(Durable { root, dir, writer });
        self
    }

    /// Reads the stored hashes at a start.
    ///
    /// # Errors
    /// A damaged file; `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION` for one a newer build wrote;
    /// the store's error.
    pub async fn open(&self) -> Result<()> {
        let Some(durable) = &self.durable else {
            return Ok(());
        };
        let names = durable.root.list(&durable.dir).await?;
        let mut numbers: Vec<u64> = names
            .iter()
            .filter_map(|name| name.strip_suffix(SUFFIX))
            .filter_map(|n| n.parse().ok().filter(|k: &u64| k.to_string() == n))
            .collect();
        numbers.sort_unstable();
        let next = numbers.last().map_or(0, |n| n.saturating_add(1));
        let files: Vec<HashFile> = stream::iter(numbers)
            .map(|k| durable.read(k))
            .buffered(READ_AHEAD)
            .try_collect()
            .await?;
        let records = files.into_iter().flat_map(|f| f.hashes);
        let hashes = records.map(|r| (r.file, r.sha256)).collect();
        *self.lock() = State {
            hashes,
            next,
            ..State::default()
        };
        Ok(())
    }

    /// Forgets the loaded files, not their hashes: the log is about to be read again.
    pub(super) fn clear_loaded(&self) {
        self.lock().loaded.clear();
    }

    /// Records that `files` are loaded: later copies of them are skipped.
    pub(super) fn add_loaded(&self, files: &[FileEntry]) {
        let mut state = self.lock();
        for file in files {
            let group = state.loaded.entry(group_of(file)).or_default();
            group.push(file.clone());
        }
    }

    /// Splits newly selected `files` into those to load and the copies to skip, both in order. A
    /// file that cannot be hashed is loaded.
    pub(super) async fn split(&self, files: Vec<FileEntry>) -> (Vec<FileEntry>, Vec<SkippedCopy>) {
        let to_hash = {
            let state = self.lock();
            let mut groups: HashMap<Group, Vec<&FileEntry>> = HashMap::new();
            for file in &files {
                groups.entry(group_of(file)).or_default().push(file);
            }
            let mut to_hash: Vec<FileEntry> = Vec::new();
            for (group, new) in groups {
                let known = state.loaded.get(&group).map_or(&[][..], Vec::as_slice);
                if new.len() + known.len() > 1 {
                    to_hash.extend(new.into_iter().chain(known).cloned());
                }
            }
            to_hash
        };
        self.hash(to_hash).await;

        let state = self.lock();
        let mut kept: Vec<FileEntry> = Vec::new();
        let mut kept_by_hash: HashMap<(Group, &str), String> = HashMap::new();
        let mut skipped = Vec::new();
        for file in files {
            let Some(hash) = state.hashes.get(&file) else {
                kept.push(file);
                continue;
            };
            let group = group_of(&file);
            let loaded = state.loaded.get(&group).and_then(|known| {
                let same = |k: &&FileEntry| state.hashes.get(*k) == Some(hash);
                known.iter().find(same).map(|k| k.path.clone())
            });
            let key = (group, hash.as_str());
            if let Some(copy_of) = loaded.or_else(|| kept_by_hash.get(&key).cloned()) {
                skipped.push(SkippedCopy { file, copy_of });
            } else {
                kept_by_hash.insert(key, file.path.clone());
                kept.push(file);
            }
        }
        (kept, skipped)
    }

    /// Hashes those of `files` that were loaded with the fingerprint on and have no hash yet, and
    /// stores the hashes: to call before the files are removed. One that cannot be hashed is
    /// passed over; a later copy of it is loaded.
    ///
    /// # Errors
    /// When the hashes cannot be stored.
    pub async fn before_removal(&self, files: &[FileEntry]) -> Result<()> {
        let loaded: Vec<FileEntry> = {
            let state = self.lock();
            let is_loaded = |f: &&FileEntry| {
                let group = state.loaded.get(&group_of(f));
                group.is_some_and(|known| known.contains(f))
            };
            files.iter().filter(is_loaded).cloned().collect()
        };
        self.hash(loaded).await;
        self.save().await
    }

    /// Writes the hashes that no file holds yet.
    ///
    /// # Errors
    /// The store's; the hashes are kept for the next call.
    pub async fn save(&self) -> Result<()> {
        let (number, hashes) = {
            let mut state = self.lock();
            if state.unsaved.is_empty() {
                return Ok(());
            }
            let number = state.next;
            // Used up even if the write fails: the file may exist all the same.
            state.next = number.saturating_add(1);
            (number, std::mem::take(&mut state.unsaved))
        };
        let Some(durable) = &self.durable else {
            return Ok(());
        };
        let file = HashFile { hashes };
        let outcome = durable.create(number, &file).await;
        if outcome.is_err() {
            self.lock().unsaved.extend(file.hashes);
        }
        outcome
    }

    /// Hashes those of `files` that have no hash yet.
    async fn hash(&self, mut files: Vec<FileEntry>) {
        {
            let state = self.lock();
            files.retain(|f| !state.hashes.contains_key(f));
        }
        let mut hashed = stream::iter(files)
            .map(|file| async move {
                let hash = hash_one(self.store.as_ref(), &file).await;
                (file, hash)
            })
            .buffer_unordered(PARALLEL);
        while let Some((file, hash)) = hashed.next().await {
            let mut state = self.lock();
            match hash {
                Hashed::Is(sha256) => {
                    state.unsaved.push(HashRecord {
                        file: file.clone(),
                        sha256: sha256.clone(),
                    });
                    state.hashes.insert(file, sha256);
                }
                // No use in looking at it again at every cut.
                Hashed::Lost => {
                    if let Some(known) = state.loaded.get_mut(&group_of(&file)) {
                        known.retain(|k| *k != file);
                    }
                }
                Hashed::Unknown => {}
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The hash of `file` in the form its entry names.
async fn hash_one(store: &dyn FileStore, file: &FileEntry) -> Hashed {
    // Before and after: a file replaced while it was read has the hash of neither form.
    match store.stat(&file.path).await {
        Ok(Some(now)) if same_form(&now, file) => {}
        Ok(_) => return Hashed::Lost,
        Err(_) => return Hashed::Unknown,
    }
    let Ok(digest) = store.digest(&file.path).await else {
        return Hashed::Unknown;
    };
    match store.stat(&file.path).await {
        Ok(Some(now)) if same_form(&now, file) && digest.size == file.size => {
            Hashed::Is(digest.sha256)
        }
        Ok(Some(now)) if same_form(&now, file) => Hashed::Unknown,
        Ok(_) => Hashed::Lost,
        Err(_) => Hashed::Unknown,
    }
}

fn same_form(now: &FileEntry, logged: &FileEntry) -> bool {
    now.size == logged.size && now.modified_ms == logged.modified_ms
}

impl Durable {
    fn path(&self, number: u64) -> String {
        format!("{}/{number}{SUFFIX}", self.dir)
    }

    async fn create(&self, number: u64, file: &HashFile) -> Result<()> {
        let bytes = checkpoint_file::encode(KIND, HASHES_FORMAT_VERSION, self.writer, file)?;
        self.root.create(&self.path(number), bytes).await
    }

    async fn read(&self, number: u64) -> Result<HashFile> {
        let broken = |what: &str| -> KrishivError {
            InternalError {
                message: format!("the file of hashes `{}` {what}", self.path(number)),
            }
            .into()
        };
        let bytes = self.root.get(&self.path(number)).await?;
        let bytes = bytes.ok_or_else(|| broken("is missing"))?;
        let versions = HASHES_MIN_FORMAT_VERSION..=HASHES_FORMAT_VERSION;
        let (_, file) = checkpoint_file::decode(KIND, versions, &bytes).map_err(|e| match e {
            CheckpointFileError::Version { .. } => e.into(),
            e => broken(&format!("cannot be read: {e}")),
        })?;
        Ok(file)
    }
}
