// SPDX-License-Identifier: Apache-2.0
//! What checking a state snapshot before a restore means (S0 §5.4 step 3a, design D4): how deep
//! [`StateBackend::verify`](crate::StateBackend::verify) looks and why it refuses a snapshot.

use krishiv_common::error::KrishivError;
use serde::{Deserialize, Serialize};

/// How much of each restored state snapshot a start verifies (S0 §5.4 step 3a, design D4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifyDepth {
    /// Every file the handle names exists with its size; footers and indexes pass their checksums.
    Structure,
    /// Every block.
    Full,
}

/// Why a snapshot cannot be used, from [`StateBackend::verify`](crate::StateBackend::verify).
#[derive(Debug)]
pub enum VerifyError {
    /// A file read in full failed its checksum, format or decode: the manifest may be fallen back
    /// from.
    Damaged {
        /// The file.
        file: String,
        /// What failed.
        cause: String,
    },
    /// A file the snapshot references is missing, and no other file is damaged. The start lists `manifests/` again before it
    /// treats the file as lost (D3's race with a live older coordinator).
    Missing {
        /// The file.
        file: String,
    },
    /// The store failed after its retries, or a newer build or another backend wrote the snapshot:
    /// the start fails and never discards progress.
    Store(KrishivError),
}
