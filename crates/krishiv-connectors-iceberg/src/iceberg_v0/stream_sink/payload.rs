// SPDX-License-Identifier: Apache-2.0
//! The content of one task's prepared transaction, as the checkpoint's manifest holds it.
//!
//! JSON: the table, the branch and the epoch's data files. Its version is
//! [`PreparedTxn::format_version`], so the JSON has none of its own. A later process commits from
//! this alone: the files were written with the schema and the spec that it names, not with those
//! that the table has at the commit.

use std::sync::Arc;

use krishiv_common::error::{
    InternalError, InvalidLogVersionMaxSupportedVersion, KrishivError, KrishivStreamSinkChanged,
};
use krishiv_stream::{PreparedTxn, TxnPayload};
use krishiv_types::stream::{EpochId, SinkId};
use serde::{Deserialize, Serialize};

use super::super::dynamic::defer::Files;
use super::super::dynamic::staged::StagedFile;

/// The format that this version writes, and the newest that it reads.
const VERSION: u8 = 1;

/// What one task prepared for the table in one epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub(super) struct Payload {
    /// The table's uuid: a table made again under the same name is another table.
    pub(super) table: String,
    /// The branch that the query writes.
    pub(super) branch: String,
    /// The files.
    pub(super) files: Files<StagedFile>,
}

impl Payload {
    /// The transaction that carries the payload.
    ///
    /// # Errors
    /// An internal error when the payload cannot be written as JSON.
    pub(super) fn into_txn(
        self,
        sink_id: SinkId,
        generation: u32,
    ) -> Result<PreparedTxn, KrishivError> {
        let bytes = serde_json::to_vec(&self).map_err(|e| internal(&sink_id, &e.to_string()))?;
        Ok(PreparedTxn {
            sink_id,
            epoch: EpochId(self.files.epoch),
            generation,
            format_version: VERSION,
            has_file_actions: !self.files.files.is_empty(),
            payload: TxnPayload::Inline(Arc::from(bytes)),
        })
    }

    /// Reads the payloads of `txns`. An epoch without rows that another sink prepared waits for
    /// nothing and is left out.
    ///
    /// # Errors
    /// As [`Self::of`].
    pub(super) fn all(txns: &[PreparedTxn]) -> Result<Vec<Self>, KrishivError> {
        txns.iter()
            .filter(|txn| txn.has_file_actions || !foreign(txn))
            .map(Self::of)
            .collect()
    }

    /// Reads the payload of `txn`.
    ///
    /// # Errors
    /// `KRISHIV_STREAM_SINK_CHANGED` for the rows of another sink; Spark's error for a log of a newer
    /// version; an internal error when the transaction is not one of this sink or contradicts its payload.
    pub(super) fn of(txn: &PreparedTxn) -> Result<Self, KrishivError> {
        let internal = |message: &str| internal(&txn.sink_id, message);
        // Before the version, which each sink counts on its own.
        if foreign(txn) {
            return Err(KrishivStreamSinkChanged {
                epoch: txn.epoch.0.to_string(),
                staged: "a sink of another kind".to_owned(),
                now: "an Iceberg table".to_owned(),
            }
            .into());
        }
        // The version first: a newer payload may have another shape.
        if txn.format_version > VERSION {
            return Err(InvalidLogVersionMaxSupportedVersion {
                max_supported_version: VERSION.to_string(),
                version: txn.format_version.to_string(),
            }
            .into());
        }
        if txn.format_version == 0 {
            return Err(internal("it has no format version"));
        }
        let TxnPayload::Inline(bytes) = &txn.payload else {
            return Err(internal("its content is not in the manifest"));
        };
        let payload: Self = serde_json::from_slice(bytes).map_err(|e| internal(&e.to_string()))?;
        if payload.files.epoch != txn.epoch.0 {
            return Err(internal(&format!(
                "it is of epoch {}, its content of epoch {}",
                txn.epoch.0, payload.files.epoch
            )));
        }
        if payload.files.files.is_empty() == txn.has_file_actions {
            return Err(internal("its content and its file flag disagree"));
        }
        Ok(payload)
    }
}

/// Whether a sink of another kind prepared `txn`. Every version of this sink writes a JSON object into
/// the manifest. The sink of many tables writes a JSON array, or a file; the other sinks a binary form.
pub(super) fn foreign(txn: &PreparedTxn) -> bool {
    match &txn.payload {
        TxnPayload::None => false,
        TxnPayload::Inline(bytes) => !(txn.payload.is_json() && bytes.starts_with(b"{")),
        TxnPayload::Staged(_) => true,
    }
}

fn internal(sink: &SinkId, message: &str) -> KrishivError {
    let sink = sink.as_str();
    let message = format!("prepared transaction of the Iceberg sink {sink}: {message}");
    KrishivError::from(InternalError { message })
}

#[cfg(test)]
mod tests;
