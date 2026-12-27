// SPDX-License-Identifier: Apache-2.0
//! The typed layer over a [`CheckpointRoot`] (design D7): manifests and the three generation
//! files, each created once by one generation's writer, listed and read back for a start
//! (S0 §5.4). After S2 merges, S2's record and cut codec moves in here and the root becomes the
//! object-store implementation of its `CheckpointStore`; this layer's API stays.
//!
//! A read keeps two failures apart: the store's error (the start fails, nothing is decided) and a
//! file that does not decode (a [`CheckpointFileError`], which recovery weighs: a damaged manifest
//! may be fallen back from, an intact newer one may not).

use std::collections::BTreeMap;

use krishiv_common::error::{KrishivError, StreamingCheckpointMissingMetadataFile};
use krishiv_types::stream::{EpochId, EpochRecord};

use crate::checkpoint_file::{CheckpointFileError, WriterId};
use crate::checkpoint_root::CheckpointRoot;
use crate::generation::{self, GenerationEnd, GenerationFiles, GenerationRestore, GenerationStart};
use crate::manifest::Manifest;
use crate::metadata::{CheckpointMetadata, METADATA_PATH, decode_metadata, encode_metadata};
use crate::record::{decode_record, record_path};

/// Why a listed epoch record could not be read.
#[derive(Debug, thiserror::Error)]
pub enum RecordUnread {
    /// It was listed and is not there any more.
    #[error("it was listed but is gone")]
    Gone,
    /// Its bytes are damaged or of another version.
    #[error("{0}")]
    Damaged(CheckpointFileError),
}

/// A checkpoint root as one generation sees it: every file it creates carries `writer`.
#[derive(Debug, Clone)]
pub struct CheckpointLog {
    root: CheckpointRoot,
    writer: WriterId,
}

impl CheckpointLog {
    /// The log of `root`, written by the generation whose id is `writer`.
    #[must_use]
    pub fn new(root: CheckpointRoot, writer: WriterId) -> Self {
        Self { root, writer }
    }

    /// The writing generation's id.
    #[must_use]
    pub fn writer(&self) -> WriterId {
        self.writer
    }

    /// Creates `manifests/<e>.json` (S0 §5.3).
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when another writer created it; the store's error.
    pub async fn create_manifest(&self, manifest: &Manifest) -> Result<(), KrishivError> {
        let bytes = manifest.encode(self.writer)?;
        self.root
            .create(&Manifest::path(manifest.epoch), bytes)
            .await
    }

    /// The epochs that have a manifest file, ascending. Other names in `manifests/` are ignored.
    ///
    /// # Errors
    /// The store's error.
    pub async fn manifest_epochs(&self) -> Result<Vec<u64>, KrishivError> {
        let mut epochs: Vec<u64> = self
            .root
            .list("manifests")
            .await?
            .iter()
            .filter_map(|name| name.strip_suffix(".json")?.parse().ok())
            .collect();
        epochs.sort_unstable();
        Ok(epochs)
    }

    /// Reads `manifests/<epoch>.json`: `None` when absent, the decode error when it does not read.
    ///
    /// # Errors
    /// The store's error.
    pub async fn manifest(
        &self,
        epoch: u64,
    ) -> Result<Option<Result<Manifest, CheckpointFileError>>, KrishivError> {
        let path = format!("manifests/{epoch}.json");
        Ok(self.root.get(&path).await?.map(|b| Manifest::decode(&b)))
    }

    /// Creates `generations/<g>` (S0 §5.4 step 2).
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when another start took generation `g`; the store's error.
    pub async fn create_start(&self, g: u32, start: &GenerationStart) -> Result<(), KrishivError> {
        let bytes = start.encode(self.writer)?;
        self.root.create(&GenerationStart::path(g), bytes).await
    }

    /// Creates `generations/<g>.restore` (step 3a's outcome).
    ///
    /// # Errors
    /// As [`create_start`](Self::create_start).
    pub async fn create_restore(
        &self,
        g: u32,
        restore: &GenerationRestore,
    ) -> Result<(), KrishivError> {
        let bytes = restore.encode(self.writer)?;
        self.root.create(&GenerationRestore::path(g), bytes).await
    }

    /// Creates `generations/<g>.end`.
    ///
    /// # Errors
    /// As [`create_start`](Self::create_start).
    pub async fn create_end(&self, g: u32, end: &GenerationEnd) -> Result<(), KrishivError> {
        let bytes = end.encode(self.writer)?;
        self.root.create(&GenerationEnd::path(g), bytes).await
    }

    /// The generations above `after` (all of them for `None`), ascending, with `generations/<g>`
    /// decoded and whether its `.restore` and `.end` exist; for a generation listed with an `.end`
    /// and no `.restore`, the `.restore` is read once after the listing, since a listing need not
    /// be in key order (a generation that wrote both during it). Records at or below `after` are not
    /// read, so an old damaged one does not stop a start. A `.restore` or `.end` without its
    /// `generations/<g>` (always created first) reads as a damaged record.
    ///
    /// # Errors
    /// The store's error.
    pub async fn generations(
        &self,
        after: Option<u32>,
    ) -> Result<Vec<GenerationFiles>, KrishivError> {
        let mut seen = std::collections::BTreeMap::<u32, (bool, bool, bool)>::new();
        for name in self.root.list("generations").await? {
            let (g, which) = match name.split_once('.') {
                None => (name.as_str(), 0),
                Some((g, "restore")) => (g, 1),
                Some((g, "end")) => (g, 2),
                Some(_) => continue,
            };
            let Ok(g) = g.parse::<u32>() else { continue };
            if after.is_some_and(|a| g <= a) {
                continue;
            }
            let e = seen.entry(g).or_default();
            match which {
                0 => e.0 = true,
                1 => e.1 = true,
                _ => e.2 = true,
            }
        }
        let mut out = Vec::with_capacity(seen.len());
        for (g, (has_start, mut restored, ended)) in seen {
            if ended && !restored {
                // The generation would be skipped as one that cloned nothing (D5 r5). A listing
                // is not ordered on every store (a local root), so `.restore` written before the
                // `.end` may be missed: look for it once more (Fable r1 P3 3).
                restored = self.root.get(&GenerationRestore::path(g)).await?.is_some();
            }
            let start = if has_start {
                match self.root.get(&GenerationStart::path(g)).await? {
                    Some(b) => GenerationStart::decode(&b),
                    None => Err(missing_start()),
                }
            } else {
                Err(missing_start())
            };
            let end = if ended {
                self.root
                    .get(&GenerationEnd::path(g))
                    .await?
                    .map(|b| GenerationEnd::decode(&b))
            } else {
                None
            };
            out.push(GenerationFiles {
                generation: g,
                start,
                restored,
                end,
            });
        }
        Ok(out)
    }

    /// The root's location in its store, for error messages.
    #[must_use]
    pub fn location(&self) -> String {
        self.root.location()
    }

    /// Whether the query's `metadata` file exists (S0 §5.4 step 1).
    ///
    /// # Errors
    /// The store's error.
    pub async fn has_metadata(&self) -> Result<bool, KrishivError> {
        Ok(self.root.get(METADATA_PATH).await?.is_some())
    }

    /// The checkpoint's metadata; a new checkpoint gets `new`. Called before the first generation.
    ///
    /// # Errors
    /// `STREAMING_CHECKPOINT_MISSING_METADATA_FILE` when the file is missing from a checkpoint that
    /// holds epochs, `CONCURRENT_STREAM_LOG_UPDATE` when another start created it first, an
    /// unreadable file, or the store's error.
    pub async fn open_metadata(
        &self,
        new: CheckpointMetadata,
    ) -> Result<CheckpointMetadata, KrishivError> {
        if let Some(bytes) = self.root.get(METADATA_PATH).await? {
            return Ok(decode_metadata(&bytes)?.body);
        }
        self.check_no_epochs().await?;
        self.root
            .create(METADATA_PATH, encode_metadata(&new, self.writer)?)
            .await?;
        Ok(new)
    }

    /// Refuses a checkpoint that holds epochs, for a caller that found no `metadata` (S0 §5.4
    /// step 1).
    ///
    /// # Errors
    /// `STREAMING_CHECKPOINT_MISSING_METADATA_FILE`, or the store's error.
    pub(crate) async fn check_no_epochs(&self) -> Result<(), KrishivError> {
        if self.has_epoch_records().await? || !self.manifest_epochs().await?.is_empty() {
            return Err(StreamingCheckpointMissingMetadataFile {
                checkpoint_location: self.location(),
            }
            .into());
        }
        Ok(())
    }

    /// Whether `epochs/` holds any file (S0 §5.4 step 1).
    ///
    /// # Errors
    /// The store's error.
    pub async fn has_epoch_records(&self) -> Result<bool, KrishivError> {
        Ok(!self.root.list("epochs").await?.is_empty())
    }

    /// Whether the epoch record of `epoch` exists now.
    ///
    /// # Errors
    /// The store's error.
    pub async fn has_record(&self, epoch: EpochId) -> Result<bool, KrishivError> {
        Ok(self.root.get(&record_path(epoch)).await?.is_some())
    }

    /// The epoch records above `after`, ascending, each read back. A listed record that is gone
    /// again or cannot be read is an error of its own epoch, for the caller to judge.
    ///
    /// # Errors
    /// The store's error.
    pub async fn records_above(
        &self,
        after: Option<EpochId>,
    ) -> Result<BTreeMap<EpochId, Result<EpochRecord, RecordUnread>>, KrishivError> {
        let mut records = BTreeMap::new();
        for name in self.root.list("epochs").await? {
            let Some(epoch) = name.strip_suffix(".json").and_then(|n| n.parse().ok()) else {
                continue;
            };
            let epoch = EpochId(epoch);
            if after.is_some_and(|m| epoch <= m) {
                continue;
            }
            let record = match self.root.get(&record_path(epoch)).await? {
                None => Err(RecordUnread::Gone),
                Some(bytes) => decode_record(epoch, &bytes)
                    .map(|decoded| decoded.body)
                    .map_err(RecordUnread::Damaged),
            };
            records.insert(epoch, record);
        }
        Ok(records)
    }

    /// The start file of generation `g`; `None` when there is none.
    ///
    /// # Errors
    /// The store's error; a damaged file is the inner error.
    pub async fn start(
        &self,
        g: u32,
    ) -> Result<Option<Result<GenerationStart, CheckpointFileError>>, KrishivError> {
        Ok(self
            .root
            .get(&GenerationStart::path(g))
            .await?
            .map(|b| GenerationStart::decode(&b)))
    }

    /// The epochs that have a commit marker `commits/<c>` (S0 §5.4 step 3), ascending.
    ///
    /// # Errors
    /// The store's error.
    pub async fn commit_epochs(&self) -> Result<Vec<u64>, KrishivError> {
        let mut epochs: Vec<u64> = self
            .root
            .list("commits")
            .await?
            .iter()
            .filter_map(|name| name.strip_suffix(".json").unwrap_or(name).parse().ok())
            .collect();
        epochs.sort_unstable();
        Ok(epochs)
    }

    /// The highest generation that has a record of any of its three files, from the listing only.
    ///
    /// # Errors
    /// The store's error.
    pub async fn newest_generation(&self) -> Result<Option<u32>, KrishivError> {
        Ok(self
            .root
            .list("generations")
            .await?
            .iter()
            .filter_map(|name| {
                let g = name.split_once('.').map_or(name.as_str(), |(g, _)| g);
                g.parse::<u32>().ok()
            })
            .max())
    }

    /// The newest generation with a `generations/<g>.restore`, and that file; the decode error
    /// when it does not read.
    ///
    /// # Errors
    /// The store's error.
    pub async fn newest_restore(
        &self,
    ) -> Result<Option<(u32, Result<GenerationRestore, CheckpointFileError>)>, KrishivError> {
        let names = self.root.list("generations").await?;
        let Some(g) = names
            .iter()
            .filter_map(|n| n.strip_suffix(".restore")?.parse::<u32>().ok())
            .max()
        else {
            return Ok(None);
        };
        Ok(self
            .root
            .get(&GenerationRestore::path(g))
            .await?
            .map(|b| (g, GenerationRestore::decode(&b))))
    }

    /// The newest epoch record, and its epoch; the decode error when it does not read.
    ///
    /// # Errors
    /// The store's error.
    pub async fn newest_record(
        &self,
    ) -> Result<Option<(EpochId, Result<EpochRecord, CheckpointFileError>)>, KrishivError> {
        let names = self.root.list("epochs").await?;
        // `<e>.cut.json` does not parse as a number.
        let Some(epoch) = names
            .iter()
            .filter_map(|n| n.strip_suffix(".json")?.parse::<u64>().ok())
            .max()
            .map(EpochId)
        else {
            return Ok(None);
        };
        Ok(self
            .root
            .get(&record_path(epoch))
            .await?
            .map(|b| (epoch, decode_record(epoch, &b).map(|d| d.body))))
    }

    /// Reads `generations/<g>.end`: `None` when absent, the decode error when it does not read.
    ///
    /// # Errors
    /// The store's error.
    pub async fn end(
        &self,
        g: u32,
    ) -> Result<Option<Result<GenerationEnd, CheckpointFileError>>, KrishivError> {
        Ok(self
            .root
            .get(&GenerationEnd::path(g))
            .await?
            .map(|b| GenerationEnd::decode(&b)))
    }

    /// The downgrade check (S0 §5.4 step 3, design D5) against the store: the generations above
    /// `after`, the generation of the newest readable manifest.
    ///
    /// # Errors
    /// As [`generation::check_downgrade`], and the store's error.
    pub async fn check_downgrade(
        &self,
        after: Option<u32>,
        reads: u16,
    ) -> Result<(), KrishivError> {
        generation::check_downgrade(&self.generations(after).await?, after, reads)
    }
}

fn missing_start() -> CheckpointFileError {
    CheckpointFileError::Header("the generation record is missing".to_owned())
}

#[cfg(test)]
mod tests;
