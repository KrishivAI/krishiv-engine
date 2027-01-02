// SPDX-License-Identifier: Apache-2.0
//! What a task of the sink hands to the commit: the payload of its prepared transaction.
//!
//! The payload lists the files of each table that got rows ([`Section`]); a quiet table is not in
//! it. It names all that a commit needs, so another process can commit it. Up to [`INLINE_BYTES`]
//! it travels in the checkpoint's manifest, otherwise in the file
//! `sinks/<sink id>/txns/g<generation>/e<epoch>/<task>-<attempt>` below the checkpoint root.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_stream::sink::{PreparedTxn, TxnPayload};
use krishiv_types::stream::{EpochId, SinkId};
use serde::{Deserialize, Serialize};

use super::defer::Files;
use super::records::{Records, RecordsError};
use super::route::Target;
use super::spread::Volume;
use super::staged::StagedFile;
use super::task::Staged;

type Result<T> = std::result::Result<T, KrishivError>;

/// The format that this version writes, and the newest that it reads.
pub(crate) const FORMAT: u8 = 1;

/// The largest payload that goes into the manifest itself.
pub(crate) const INLINE_BYTES: usize = 64 << 10;

/// The files of one table with one schema and one partition spec.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Section {
    /// The table's uuid. A table that was dropped and created again is another table.
    pub(crate) uuid: String,
    pub(crate) namespace: Vec<String>,
    pub(crate) table: String,
    /// The branch the sink wrote to: the option can change before the commit.
    pub(crate) branch: String,
    /// The target file size, for the next epochs' [`Spread`](super::spread::Spread).
    pub(crate) target: u64,
    pub(crate) files: Files<StagedFile>,
}

impl Section {
    pub(crate) fn new(staged: Staged) -> Self {
        Self {
            uuid: staged.uuid.to_string(),
            namespace: staged.table.namespace,
            table: staged.table.table,
            branch: staged.branch,
            target: staged.volume.target,
            files: staged.files,
        }
    }
}

/// Who prepares a transaction. No two transactions have the same.
#[derive(Debug, Clone)]
pub(crate) struct Preparer {
    pub(crate) sink: SinkId,
    pub(crate) generation: u32,
    pub(crate) task: u32,
    pub(crate) attempt: u64,
}

impl Preparer {
    /// The transaction of `sections`. After it returns, it survives a crash with the manifest.
    pub(crate) async fn prepare(
        &self,
        records: &Records,
        epoch: EpochId,
        sections: &[Section],
    ) -> Result<PreparedTxn> {
        let bytes = serde_json::to_vec(sections)
            .map_err(|e| internal(&format!("it cannot be written: {e}")))?;
        let payload = if bytes.len() <= INLINE_BYTES {
            TxnPayload::Inline(bytes.into())
        } else {
            let name = format!(
                "g{}/e{}/{}-{}",
                self.generation, epoch.0, self.task, self.attempt
            );
            records.write_txn(&name, bytes).await.map_err(failed)?;
            TxnPayload::Staged(Arc::from(format!("{}{name}", folder(&self.sink))))
        };
        Ok(PreparedTxn {
            sink_id: self.sink.clone(),
            epoch,
            generation: self.generation,
            format_version: FORMAT,
            has_file_actions: !sections.is_empty(),
            payload,
        })
    }
}

/// Whether this kind of sink prepared `txn`: its content is a JSON array, inline or in a file below
/// the checkpoint root. The other sinks write a JSON object or a binary form, always inline.
pub(crate) fn is_own(txn: &PreparedTxn) -> bool {
    match &txn.payload {
        TxnPayload::None => false,
        TxnPayload::Inline(bytes) => txn.payload.is_json() && bytes.starts_with(b"["),
        TxnPayload::Staged(path) => path.starts_with(&folder(&txn.sink_id)),
    }
}

/// Reads the sections of a transaction.
pub(crate) async fn sections(records: &Records, txn: &PreparedTxn) -> Result<Vec<Section>> {
    if txn.format_version == 0 || txn.format_version > FORMAT {
        return Err(internal(&format!(
            "it has format version {}, this version reads up to {FORMAT}",
            txn.format_version
        )));
    }
    let read;
    let bytes = match &txn.payload {
        TxnPayload::None => return Err(internal("it has no payload")),
        TxnPayload::Inline(bytes) => &bytes[..],
        TxnPayload::Staged(path) => {
            let name = path
                .strip_prefix(&folder(&txn.sink_id))
                .filter(|name| !name.split('/').any(|part| matches!(part, "" | "." | "..")))
                .ok_or_else(|| internal(&format!("{path} is not a file of this sink")))?;
            let found = records.read_txn(name).await.map_err(failed)?;
            read = found.ok_or_else(|| internal(&format!("{path} is missing")))?;
            &read[..]
        }
    };
    serde_json::from_slice(bytes).map_err(|e| internal(&format!("it cannot be read: {e}")))
}

/// What each table wrote in all of `sections`, those of every task of an epoch.
pub(crate) fn volumes(sections: &[Section]) -> HashMap<Target, Volume> {
    let mut volumes = HashMap::<Target, Volume>::new();
    for section in sections {
        let files = section.files.files.iter();
        let volume = Volume {
            bytes: files.map(StagedFile::size).sum(),
            target: section.target,
        };
        let table = Target {
            namespace: section.namespace.clone(),
            table: section.table.clone(),
        };
        match volumes.entry(table) {
            Entry::Vacant(at) => {
                at.insert(volume);
            }
            Entry::Occupied(mut at) => {
                let sum = at.get_mut();
                sum.bytes = sum.bytes.saturating_add(volume.bytes);
                sum.target = sum.target.max(volume.target);
            }
        }
    }
    volumes
}

/// The folder of a sink's transactions, below the checkpoint root.
fn folder(sink: &SinkId) -> String {
    format!("sinks/{sink}/txns/")
}

fn failed(error: RecordsError) -> KrishivError {
    match error {
        RecordsError::Storage(error) => error,
        error => internal(&error.to_string()),
    }
}

fn internal(what: &str) -> KrishivError {
    InternalError {
        message: format!("dynamic sink, prepared transaction: {what}"),
    }
    .into()
}

#[cfg(test)]
mod tests;
