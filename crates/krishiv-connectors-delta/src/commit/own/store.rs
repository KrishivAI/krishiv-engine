// SPDX-License-Identifier: Apache-2.0
//! Where the own commit path writes a commit file, and what became of it (design §2 and §4).
//!
//! A [`LogStore`] puts `N.json` when no such file exists. Its answer may be unclear: the request
//! timed out, or the connection was lost, and the file may still appear. [`OwnPut`] keeps the
//! version and the bytes from the first send, so a resend is the same commit, and settles an
//! unclear answer by reading `N.json` by name: a commit with our write id landed, one with
//! another's id took the version for good. A missing or cut-off file settles nothing.

use arrow_array::RecordBatch;
use bytes::Bytes;
use delta_kernel::{FilteredEngineData, KernelError};
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};
use serde_json::{Map, Value};

use crate::commit::WRITE_ID_TAG;
use crate::commit::winner::{commit_url, read_bytes};
use crate::engine::json::{check_size, encode};
use crate::engine::{DeltaEngine, KrishivEngineData};
use crate::error::from_kernel;

/// The answer to one put of a commit file.
#[derive(Debug)]
pub(in crate::commit) enum Put {
    /// The file was not there, and is now.
    Written,
    /// A file of that version is there. It may be this commit, from an earlier send.
    Exists,
    /// No clear answer: the file may be there now or appear later.
    Unknown(KrishivError),
}

/// The commit files of one table.
///
/// An implementation for another store must read back every finished put.
pub(in crate::commit) trait LogStore {
    /// Creates the commit file of `version`, never replacing one.
    ///
    /// # Errors
    /// Only when nothing was sent; every failure after that is [`Put::Unknown`].
    fn put(&self, version: u64, bytes: Bytes) -> Result<Put, KrishivError>;

    /// The commit file of `version`, read by name; none when there is no such file.
    ///
    /// # Errors
    /// The store's.
    fn read(&self, version: u64) -> Result<Option<Bytes>, KrishivError>;
}

/// The table's own `_delta_log`, on a store with a conditional put.
pub(in crate::commit) struct TableLog<'a> {
    engine: &'a DeltaEngine,
    table: &'a str,
}

impl<'a> TableLog<'a> {
    pub(in crate::commit) fn new(engine: &'a DeltaEngine, table: &'a str) -> Self {
        Self { engine, table }
    }
}

impl LogStore for TableLog<'_> {
    fn put(&self, version: u64, bytes: Bytes) -> Result<Put, KrishivError> {
        let url = commit_url(self.engine.table_root(), version)?;
        // A file over the limit could not be read again.
        check_size(self.engine.limits(), url.as_str(), bytes.len() as u64)?;
        let Err(e) = self.engine.storage().put_bytes(&url, bytes, false) else {
            return Ok(Put::Written);
        };
        let error = from_kernel(&e, self.table);
        match e.without_backtrace() {
            KernelError::FileAlreadyExists(_) => Ok(Put::Exists),
            // The handler checks cancellation before it sends, never after.
            KernelError::Cancelled => Err(error),
            _ if error.error_class() == ErrorClass::KrishivUnsupportedFeature => Err(error),
            _ => Ok(Put::Unknown(error)),
        }
    }

    fn read(&self, version: u64) -> Result<Option<Bytes>, KrishivError> {
        Ok(read_bytes(self.engine, version, self.table)?.map(|(_, bytes)| bytes))
    }
}

/// The commit file of the action batches `actions`.
///
/// # Errors
/// A batch the JSON writer cannot encode.
pub(in crate::commit) fn commit_bytes(
    actions: Vec<RecordBatch>,
    table: &str,
) -> Result<Bytes, KrishivError> {
    let rows = actions.into_iter().map(|batch| {
        let data = Box::new(KrishivEngineData::new(batch));
        Ok(FilteredEngineData::with_all_rows_selected(data))
    });
    encode(Box::new(rows))
        .map(Bytes::from)
        .map_err(|e| from_kernel(&e, table))
}

/// Whose commit a commit file holds.
#[derive(Debug, PartialEq, Eq)]
enum Owner {
    Ours,
    Other,
    /// Its first action is not complete: the file is cut off, or still being written.
    Unreadable,
}

/// Whose commit `bytes` is, by its first action: this path always writes `commitInfo` first.
fn owner(bytes: &[u8], write_id: &str) -> Owner {
    let first = bytes
        .split(|b| *b == b'\n')
        .find(|line| !line.iter().all(u8::is_ascii_whitespace));
    // The start of a JSON object is never a JSON object, so a cut-off line does not parse.
    let Some(Ok(action)) = first.map(serde_json::from_slice::<Map<String, Value>>) else {
        return Owner::Unreadable;
    };
    let id = action
        .get("commitInfo")
        .and_then(|info| info.get("tags")?.get(WRITE_ID_TAG)?.as_str());
    if id == Some(write_id) {
        Owner::Ours
    } else {
        Owner::Other
    }
}

/// What is known of a commit after a send.
#[derive(Debug)]
pub(in crate::commit) enum Sent {
    /// It is the table's commit of its version. `read_back`: known from the file itself, not from
    /// the put's answer, so an earlier send or call may have written it.
    Landed { read_back: bool },
    /// Another writer's commit has the version: this one can never land there.
    Lost,
    /// It may have landed or may still land. Only the same bytes may be sent again.
    Unresolved(KrishivError),
}

/// One commit file on its way to version `version`, with the same bytes on every send.
pub(in crate::commit) struct OwnPut {
    version: u64,
    write_id: String,
    bytes: Bytes,
    /// A send had no clear answer yet.
    unclear: bool,
}

impl OwnPut {
    /// `bytes` must hold a first action `commitInfo` with the tag `write_id`.
    pub(in crate::commit) fn new(version: u64, write_id: &str, bytes: Bytes) -> Self {
        Self {
            version,
            write_id: write_id.to_owned(),
            bytes,
            unclear: false,
        }
    }

    /// Sends the file, for the first time or again, and settles what became of it.
    ///
    /// # Errors
    /// Only when no send can have written the file; the commit has not landed and never will.
    pub(in crate::commit) fn send(&mut self, log: &dyn LogStore) -> Result<Sent, KrishivError> {
        match log.put(self.version, self.bytes.clone()) {
            Ok(Put::Written) => Ok(Sent::Landed { read_back: false }),
            Ok(Put::Exists) => {
                self.unclear = true;
                Ok(self.resolve(log, None))
            }
            Ok(Put::Unknown(error)) => {
                self.unclear = true;
                Ok(self.resolve(log, Some(error)))
            }
            // Not sent this time, but an earlier send may have landed.
            Err(error) if self.unclear => Ok(self.resolve(log, Some(error))),
            Err(error) => Err(error),
        }
    }

    /// Settles an earlier unclear send from the version's file alone; nothing is sent.
    pub(in crate::commit) fn settle(&self, log: &dyn LogStore) -> Sent {
        self.resolve(log, None)
    }

    /// Reads the version's file by name. `cause` is the put's own error, kept over a read's.
    fn resolve(&self, log: &dyn LogStore, cause: Option<KrishivError>) -> Sent {
        let why = match log.read(self.version) {
            Ok(Some(bytes)) => match owner(&bytes, &self.write_id) {
                Owner::Ours => return Sent::Landed { read_back: true },
                Owner::Other => return Sent::Lost,
                Owner::Unreadable => unreadable(
                    self.version,
                    "its first action is not a complete JSON object",
                ),
            },
            Ok(None) => unreadable(self.version, "the store has no such file"),
            Err(error) => error,
        };
        Sent::Unresolved(cause.unwrap_or(why))
    }
}

fn unreadable(version: u64, why: &str) -> KrishivError {
    InternalError {
        message: format!("the commit file of version {version} cannot be read back: {why}"),
    }
    .into()
}
