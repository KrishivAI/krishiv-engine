// SPDX-License-Identifier: Apache-2.0
//! The background `Full` check of a `Structure` start (S0 §5.4 step 3a r28-r30, §5.5; design D4).
//!
//! Under an effective `previous`, a `Structure` start that restores state reads every file of the
//! manifest it restored from (M) in full while the query runs. Until the check passes the
//! coordinator retires none of the manifests listed at the start ([`BackgroundCheck::holds`]),
//! so a bad cold block found later can still be fallen back from. A bad file ends the generation
//! as a state read error with `verify = pending` ([`BackgroundOutcome::end`]): the next start runs
//! `Full` and falls back below M. State files are immutable, so the files read in full are kept
//! across in-run retries in one process ([`VerifiedFiles`]) and a retry's check reads only the
//! files its manifest adds.

use std::collections::BTreeSet;
use std::future::Future;

use krishiv_common::error::KrishivError;
use krishiv_state::StateSnapshot;

use super::VerifyError;
use crate::generation::{EndReason, GenerationEnd, VerifyOutcome};
use crate::manifest::Manifest;

/// A state file: its name and size. Files are immutable, so a file read in full once stays good.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StateFile {
    /// The object's name under the state root.
    pub name: String,
    /// Its size in bytes.
    pub size: u64,
}

/// What the background check needs from the state backend.
pub trait FullCheckFiles {
    /// The files `snapshot` reads (S6: the SSTs its checkpoint names, ancestors' included).
    fn files(
        &self,
        snapshot: &StateSnapshot,
    ) -> impl Future<Output = Result<Vec<StateFile>, VerifyError>> + Send;

    /// Reads `file` in full and checks every block. Writes nothing.
    fn read_file(&self, file: &StateFile) -> impl Future<Output = Result<(), VerifyError>> + Send;
}

/// The files a background check read in full, kept by the coordinator across in-run retries in
/// the same process (r30). A new process starts empty.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerifiedFiles(BTreeSet<StateFile>);

impl VerifiedFiles {
    /// How many files were read in full.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether none was.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether `file` was read in full.
    #[must_use]
    pub fn contains(&self, file: &StateFile) -> bool {
        self.0.contains(file)
    }
}

/// The background check a start owes, from [`super::Started::background`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundCheck {
    /// The manifest the start restored from (M).
    pub restored_from: u64,
    /// The manifests listed at the start, held until the check passes (S0 §5.5); `held_manifests`
    /// in `system.streams` is their number.
    pub held: BTreeSet<u64>,
}

/// How a background check ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackgroundOutcome {
    /// Every file of M read in full: the hold ends and the generation's `verify` becomes `full`.
    Passed,
    /// A file is damaged or missing.
    Bad {
        /// The file.
        file: String,
        /// What failed.
        cause: String,
    },
}

impl BackgroundOutcome {
    /// The end record a failed check leaves: `state_read_error` with a `Full` read still owed, so
    /// the next start runs `Full` and falls back below M. `None` when the check passed.
    #[must_use]
    pub fn end(&self, state_removed: bool, last_manifest: Option<u64>) -> Option<GenerationEnd> {
        match self {
            Self::Passed => None,
            Self::Bad { file, cause } => Some(GenerationEnd {
                reason: EndReason::StateReadError {
                    file: file.clone(),
                    cause: cause.clone(),
                },
                verify: VerifyOutcome::Pending,
                state_removed,
                last_manifest,
                closed_at: None,
            }),
        }
    }
}

impl BackgroundCheck {
    /// Whether retention keeps `epoch` while the check has not passed.
    #[must_use]
    pub fn holds(&self, epoch: u64) -> bool {
        self.held.contains(&epoch)
    }

    /// Reads every file of `manifest` (M) not in `verified`, each once; a file that passes joins
    /// `verified`, so a check stopped by an in-run retry is resumed, not restarted.
    ///
    /// # Errors
    /// The store's error after its retries: the check has not passed and the hold stays.
    pub async fn run<C: FullCheckFiles + Sync>(
        &self,
        checks: &C,
        manifest: &Manifest,
        verified: &mut VerifiedFiles,
    ) -> Result<BackgroundOutcome, KrishivError> {
        for snapshot in manifest.state.values().flatten() {
            let files = match checks.files(snapshot).await {
                Ok(files) => files,
                Err(e) => return bad(e),
            };
            for file in files {
                if verified.0.contains(&file) {
                    continue;
                }
                if let Err(e) = checks.read_file(&file).await {
                    return bad(e);
                }
                verified.0.insert(file);
            }
        }
        Ok(BackgroundOutcome::Passed)
    }
}

fn bad(e: VerifyError) -> Result<BackgroundOutcome, KrishivError> {
    match e {
        VerifyError::Damaged { file, cause } => Ok(BackgroundOutcome::Bad { file, cause }),
        VerifyError::Missing { file } => Ok(BackgroundOutcome::Bad {
            file,
            cause: "missing".to_owned(),
        }),
        VerifyError::Store(e) => Err(e),
    }
}

#[cfg(test)]
mod tests;
