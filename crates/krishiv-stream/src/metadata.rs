// SPDX-License-Identifier: Apache-2.0
//! The checkpoint's `metadata` file (S0 §5.1): the query id that stays the same across restarts, and
//! when the checkpoint was made. It is the first file of a checkpoint, in the [`checkpoint_file`]
//! form and created once (create-if-absent).

use krishiv_types::stream::QueryId;
use serde::{Deserialize, Serialize};

use crate::checkpoint_file::{self, CheckpointFileError, Decoded, WriterId};

/// The metadata format version this build writes and reads.
pub const METADATA_FORMAT_VERSION: u16 = 1;
/// The file's path under the checkpoint root.
pub const METADATA_PATH: &str = "metadata";
const KIND: &str = "metadata";

/// What a checkpoint knows about its query from the first start on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointMetadata {
    /// The query's id (Spark's `id`).
    pub query_id: QueryId,
    /// When the checkpoint was made, in milliseconds since the epoch.
    pub created_at_ms: i64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MetadataJson {
    id: String,
    created_at_ms: i64,
}

/// The file's bytes, written by the generation's `writer`.
///
/// # Errors
/// The body could not be serialized.
pub fn encode_metadata(
    metadata: &CheckpointMetadata,
    writer: WriterId,
) -> Result<Vec<u8>, CheckpointFileError> {
    checkpoint_file::encode(
        KIND,
        METADATA_FORMAT_VERSION,
        writer,
        &MetadataJson {
            id: metadata.query_id.to_string(),
            created_at_ms: metadata.created_at_ms,
        },
    )
}

/// Reads the file's bytes.
///
/// # Errors
/// An unreadable or corrupt file, or an id that is not a hyphenated lower-case UUID.
pub fn decode_metadata(bytes: &[u8]) -> Result<Decoded<CheckpointMetadata>, CheckpointFileError> {
    let (format_version, file_body): (u16, MetadataJson) = checkpoint_file::decode(
        KIND,
        METADATA_FORMAT_VERSION..=METADATA_FORMAT_VERSION,
        bytes,
    )?;
    let query_id = parse_id(&file_body.id).ok_or_else(|| CheckpointFileError::Body {
        kind: KIND,
        message: format!("`{}` is not a query id", file_body.id),
        written_by: None,
    })?;
    Ok(Decoded {
        format_version,
        body: CheckpointMetadata {
            query_id,
            created_at_ms: file_body.created_at_ms,
        },
    })
}

/// The id whose text form is exactly `text`.
fn parse_id(text: &str) -> Option<QueryId> {
    let digits: String = text.chars().filter(|c| *c != '-').collect();
    let id = QueryId(u128::from_str_radix(&digits, 16).ok()?);
    (id.to_string() == text).then_some(id)
}

/// A new random id, for a query without a checkpoint and for each run of one.
#[must_use]
pub fn new_query_id() -> QueryId {
    QueryId(uuid::Uuid::new_v4().as_u128())
}

#[cfg(test)]
mod tests;
