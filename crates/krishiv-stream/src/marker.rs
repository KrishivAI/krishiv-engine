// SPDX-License-Identifier: Apache-2.0
//! The commit marker `commits/<c>` (S0 §5.2, §5.3 step 4): written once every sink returned from
//! `commit` of lake-commit group `c`, in the [`checkpoint_file`] form and created once
//! (create-if-absent). Markers exist only for groups, not for other checkpoint epochs. The body
//! names its group, so a marker copied to another path reads as corrupt, never as that group's.

use krishiv_types::stream::EpochId;
use serde::{Deserialize, Serialize};

use crate::checkpoint_file::{self, CheckpointFileError, Decoded, WriterId};

/// The marker format version this build writes and reads.
pub const MARKER_FORMAT_VERSION: u16 = 1;
const KIND: &str = "commit_marker";

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkerJson {
    c: u64,
}

/// The path of group `c`'s marker under the checkpoint root.
#[must_use]
pub fn marker_path(c: EpochId) -> String {
    format!("commits/{}", c.0)
}

/// The marker's bytes for group `c`, written by the generation's `writer`.
///
/// # Errors
/// The body could not be serialized.
pub fn encode_marker(c: EpochId, writer: WriterId) -> Result<Vec<u8>, CheckpointFileError> {
    checkpoint_file::encode(KIND, MARKER_FORMAT_VERSION, writer, &MarkerJson { c: c.0 })
}

/// Reads the marker at `marker_path(c)`: its group must be `c`.
///
/// # Errors
/// An unreadable or corrupt file, or a marker of another group.
pub fn decode_marker(c: EpochId, bytes: &[u8]) -> Result<Decoded<EpochId>, CheckpointFileError> {
    let (format_version, file_body): (u16, MarkerJson) =
        checkpoint_file::decode(KIND, MARKER_FORMAT_VERSION..=MARKER_FORMAT_VERSION, bytes)?;
    if file_body.c != c.0 {
        return Err(CheckpointFileError::Body {
            kind: KIND,
            message: format!("the marker of group {} names group {}", c.0, file_body.c),
            written_by: None,
        });
    }
    Ok(Decoded {
        format_version,
        body: c,
    })
}

#[cfg(test)]
mod tests;
