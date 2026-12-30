// SPDX-License-Identifier: Apache-2.0
//! Files the engine keeps for a stream: [`StateFiles`], which outlive the query, and [`SpoolStore`], which do not.
//!
//! The engine implements these traits and decides where the files are; a connector only names them. A name is
//! a file name, without `/`.

use crate::{BoxFuture, ConnectorError};
use std::fmt::Debug;
use std::ops::Range;

/// A state file as it was read.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StateRecord {
    /// The format version it was written with.
    pub version: u16,
    /// The connector's text, byte for byte as it was given to [`StateFiles::create`].
    pub json: String,
}

impl StateRecord {
    /// A record of `version`.
    #[must_use]
    pub fn new(version: u16, json: String) -> Self {
        Self { version, json }
    }
}

/// Durable files of a source, each written once and never changed.
///
/// The engine wraps every record in an envelope with its kind, version, checksum and writer, and checks it on
/// the way back: a connector sees only whole records of its own kind.
pub trait StateFiles: Send + Sync + Debug {
    /// Write `json`, one JSON value, as the file `name`. It is durable when this returns.
    ///
    /// A call repeated on the same handle with the same text succeeds, so a write whose answer was lost can
    /// be tried again. Another handle is another writer.
    /// The error of a file that another process wrote has the class `CONCURRENT_STREAM_LOG_UPDATE`.
    fn create<'a>(
        &'a self,
        name: &'a str,
        kind: &'static str,
        version: u16,
        json: String,
    ) -> BoxFuture<'a, Result<(), ConnectorError>>;

    /// Read the file `name`; none when there is no such file. A damaged file, one of another kind and one with
    /// a version outside `1..=max_version` are errors.
    ///
    /// A failure to reach the store has the kind [`Io`](crate::ConnectorErrorKind::Io); a file that cannot be
    /// decoded has another kind.
    fn get<'a>(
        &'a self,
        name: &'a str,
        kind: &'static str,
        max_version: u16,
    ) -> BoxFuture<'a, Result<Option<StateRecord>, ConnectorError>>;

    /// The names of the files, in no order.
    fn list(&self) -> BoxFuture<'_, Result<Vec<String>, ConnectorError>>;

    /// Where the files are, for messages.
    fn location(&self) -> String;
}

/// Temporary files of one run of a source. They may be large, and may be on another machine.
///
/// A later run gets an empty store. Files a run leaves behind are the engine's to delete.
pub trait SpoolStore: Send + Sync + Debug {
    /// Start the file `name`, which must be new. It can be read once [`SpoolFile::finish`] returns.
    fn create(&self, name: &str) -> Result<Box<dyn SpoolFile>, ConnectorError>;

    /// Read the bytes `range` of a finished file. The answer has all of them, or is an error.
    fn read<'a>(
        &'a self,
        name: &'a str,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Vec<u8>, ConnectorError>>;

    /// Delete files; one that is gone already is fine. After an error, some may be deleted and the call can be
    /// repeated with all of them.
    fn delete(&self, names: Vec<String>) -> BoxFuture<'_, Result<(), ConnectorError>>;

    /// Delete every file, also unfinished ones the store lists.
    fn clear(&self) -> BoxFuture<'_, Result<(), ConnectorError>>;
}

/// A spool file being written.
pub trait SpoolFile: Send + Sync + Debug {
    /// Append `bytes`. The engine may keep them in memory until it has enough to send: see [`Self::held`].
    fn write(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<(), ConnectorError>>;

    /// Send what is left and make the file readable. Nothing may be written after it.
    fn finish(&mut self) -> BoxFuture<'_, Result<(), ConnectorError>>;

    /// Stop writing and drop what was sent. Best effort: it reports nothing.
    fn abort(&mut self) -> BoxFuture<'_, ()>;

    /// The most memory the engine holds for the file now, for the connector's own accounting.
    fn held(&self) -> usize;
}
