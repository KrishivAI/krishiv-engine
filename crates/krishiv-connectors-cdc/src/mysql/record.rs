// SPDX-License-Identifier: Apache-2.0
//! What a reader of a MySQL server knows from one start to the next: which server and which log files it read, and
//! which tables read them.
//!
//! The record is a series of numbered files, each written once. The newest counts. A damaged newest file is an error,
//! never a reason to read the one before: that one may still have a table that has left.

use std::collections::BTreeMap;
use std::fmt;

use krishiv_common::error::KrishivError;
use krishiv_stream::WriterId;
use krishiv_stream::checkpoint_file::{self, CheckpointFileError};
use krishiv_stream::checkpoint_root::CheckpointRoot;
use serde::{Deserialize, Serialize};

use super::position::{FileNames, Place, PlaceError, shown};
use crate::spool::Lsn;

/// The kind that stands in each file of a record.
const KIND: &str = "mysql-reader";

/// The version of the format that this build writes.
const FORMAT_VERSION: u16 = 1;

/// A record that cannot be read, written or gone on from.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RecordError {
    /// There is no record at this place.
    #[error("there is no record of a MySQL reader at {0}")]
    NoRecord(String),
    /// There is one already.
    #[error("there is already a record of a MySQL reader at {0}")]
    Exists(String),
    /// The server is not the one that was read before.
    #[error(
        "the server has another server_uuid than the one that was read before: its log is another one, so every table \
         must be copied again"
    )]
    OtherServer,
    /// The server names its log files differently than before.
    #[error(
        "the server's log files have another name than before: every table must be copied again"
    )]
    OtherNames,
    /// A log file has the number of one that was read before, but was made at another time.
    #[error(
        "log file {file} of the server is not the one that was read before: the log was reset or restored, so every \
         table must be copied again"
    )]
    OtherLog {
        /// The number of the file.
        file: u32,
    },
    /// The log after a table's position is gone.
    #[error("the table {table} was read up to {}, but the server's log starts at {}", shown(*position), shown(*first))]
    Gap {
        /// The table.
        table: String,
        /// The position the table was read up to.
        position: Lsn,
        /// Where the server's log starts now.
        first: Lsn,
    },
    /// A table is further than the server's log.
    #[error(
        "the table {table} was read up to {}, but the server's log ends at {}: the server lost part of its log or was \
         restored, so the table must be copied again",
        shown(*position),
        shown(*end)
    )]
    AheadOfServer {
        /// The table.
        table: String,
        /// The position the table was read up to.
        position: Lsn,
        /// The end of the server's log.
        end: Lsn,
    },
    /// The table is not in a state for this step.
    #[error("the table {table} cannot {step}: it {state}")]
    State {
        /// The table.
        table: String,
        /// What was asked for.
        step: &'static str,
        /// What the table is doing.
        state: &'static str,
    },
    /// A position that no log has.
    #[error(transparent)]
    Place(#[from] PlaceError),
    /// A file of the record cannot be read.
    #[error("the record {name} cannot be used")]
    File {
        /// The file.
        name: String,
        /// What is wrong with it.
        source: CheckpointFileError,
    },
    /// The store failed, or another process wrote the record.
    #[error(transparent)]
    Store(#[from] KrishivError),
}

/// The name of a table of a server.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableName {
    /// Its database.
    pub database: String,
    /// The table.
    pub table: String,
}

impl fmt::Display for TableName {
    /// `shop.orders`; a part with a dot or a backquote is quoted, so no two tables look the same.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (part, end) in [(&self.database, "."), (&self.table, "")] {
            if part.contains(['.', '`']) {
                write!(f, "`{}`{end}", part.replace('`', "``"))?;
            } else {
                write!(f, "{part}{end}")?;
            }
        }
        Ok(())
    }
}

/// What a table does with the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "lowercase")]
#[non_exhaustive]
pub enum TableState {
    /// It reads the log from here on.
    Attached {
        /// The position its first rows came with, or where it began without a copy.
        start: Lsn,
    },
    /// It stopped here, and needs a new copy.
    Stopped {
        /// Everything up to here was read.
        position: Lsn,
    },
}

impl TableState {
    /// What the table is doing, for an error.
    fn doing(self) -> &'static str {
        match self {
            Self::Attached { .. } => "reads the log",
            Self::Stopped { .. } => "has stopped",
        }
    }
}

/// The server a record belongs to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Server {
    /// Its `server_uuid`.
    pub uuid: String,
    /// The name its log files have before the number.
    pub names: FileNames,
    /// The number by which this reader is known to the server.
    pub reader_id: u32,
}

impl Server {
    /// The server with this `server_uuid`, read by a reader of this number.
    #[must_use]
    pub fn new(uuid: String, names: FileNames, reader_id: u32) -> Self {
        Self {
            uuid,
            names,
            reader_id,
        }
    }
}

/// What a file of the record has.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Body {
    server: Server,
    /// The transactions the server had when the last table joined. For checks only.
    gtids: String,
    /// When each log file that a table still needs was made.
    files: BTreeMap<u32, u32>,
    tables: BTreeMap<String, TableState>,
}

/// The record of a reader, open for changes by this process.
#[derive(Debug)]
pub struct Record {
    root: CheckpointRoot,
    writer: WriterId,
    number: u64,
    /// Whether the last write may or may not have happened.
    unsure: bool,
    body: Body,
}

impl Record {
    /// Starts the record of a reader that has none.
    ///
    /// # Errors
    /// [`RecordError`] when there is one already, or the store fails.
    pub async fn create(root: CheckpointRoot, server: Server) -> Result<Self, RecordError> {
        if newest(&root).await?.is_some() {
            return Err(RecordError::Exists(root.location().to_string()));
        }
        let body = Body {
            server,
            gtids: String::new(),
            files: BTreeMap::new(),
            tables: BTreeMap::new(),
        };
        let mut record = Self {
            root,
            writer: WriterId::random(),
            number: 0,
            unsure: false,
            body: body.clone(),
        };
        record.write(body).await?;
        Ok(record)
    }

    /// Opens the record of a reader.
    ///
    /// # Errors
    /// [`RecordError`] when there is none, or its newest file cannot be read.
    pub async fn open(root: CheckpointRoot) -> Result<Self, RecordError> {
        let Some(number) = newest(&root).await? else {
            return Err(RecordError::NoRecord(root.location().to_string()));
        };
        let name = file_name(number);
        let Some(bytes) = root.get(&name).await? else {
            return Err(RecordError::NoRecord(root.location().to_string()));
        };
        let (_, body) = checkpoint_file::decode(KIND, 1..=FORMAT_VERSION, &bytes)
            .map_err(|source| RecordError::File { name, source })?;
        Ok(Self {
            root,
            writer: WriterId::random(),
            number,
            unsure: false,
            body,
        })
    }

    /// The server that was read.
    #[must_use]
    pub fn server(&self) -> &Server {
        &self.body.server
    }

    /// The transactions the server had when the last table joined, as `gtid_executed` gave them.
    #[must_use]
    pub fn gtids(&self) -> &str {
        &self.body.gtids
    }

    /// When each log file that was read was made.
    #[must_use]
    pub fn files(&self) -> &BTreeMap<u32, u32> {
        &self.body.files
    }

    /// The tables and what they do.
    #[must_use]
    pub fn tables(&self) -> &BTreeMap<String, TableState> {
        &self.body.tables
    }

    /// Checks that a server is the one that was read before.
    ///
    /// # Errors
    /// [`RecordError::OtherServer`], or [`RecordError::OtherNames`] when only its files have another name.
    pub fn check_server(&self, uuid: &str, names: &FileNames) -> Result<(), RecordError> {
        if !self.body.server.uuid.eq_ignore_ascii_case(uuid) {
            return Err(RecordError::OtherServer);
        }
        if self.body.server.names != *names {
            return Err(RecordError::OtherNames);
        }
        Ok(())
    }

    /// Lets a table read the log from a position on. A table that stopped or left may join again.
    ///
    /// # Errors
    /// [`RecordError`] when the table reads the log already, or the store fails.
    pub async fn attach(
        &mut self,
        table: &str,
        start: Place,
        gtids: &str,
    ) -> Result<(), RecordError> {
        if let Some(state @ TableState::Attached { .. }) = self.body.tables.get(table) {
            return Err(refused(table, "join", state.doing()));
        }
        let mut body = self.body.clone();
        body.tables.insert(
            table.to_owned(),
            TableState::Attached {
                start: start.position(),
            },
        );
        gtids.clone_into(&mut body.gtids);
        self.write(body).await
    }

    /// Notes that a table stopped at a position and needs a new copy.
    ///
    /// # Errors
    /// [`RecordError`] when the table does not read the log, or the store fails.
    pub async fn stop(&mut self, table: &str, position: Lsn) -> Result<(), RecordError> {
        match self.body.tables.get(table) {
            Some(TableState::Attached { .. }) => {}
            Some(TableState::Stopped { .. }) => return Ok(()),
            None => return Err(refused(table, "stop", "does not read the log")),
        }
        let mut body = self.body.clone();
        body.tables
            .insert(table.to_owned(), TableState::Stopped { position });
        self.write(body).await
    }

    /// Takes a table out. One that is not there is out already.
    ///
    /// # Errors
    /// [`RecordError`] when the store fails.
    pub async fn detach(&mut self, table: &str) -> Result<(), RecordError> {
        if !self.body.tables.contains_key(table) {
            return Ok(());
        }
        let mut body = self.body.clone();
        body.tables.remove(table);
        self.write(body).await
    }

    /// Notes when the log files were made, before any row of them is given out, and forgets the files before `lowest`.
    ///
    /// # Errors
    /// [`RecordError::OtherLog`] when a file was made at another time than the one read before, and when the store
    /// fails.
    pub async fn note_files(
        &mut self,
        files: &BTreeMap<u32, u32>,
        lowest: Lsn,
    ) -> Result<(), RecordError> {
        let lowest = Place::of(lowest)?.file();
        let mut kept = self.body.files.clone();
        let mut new = false;
        for (file, made) in files.range(lowest..) {
            match kept.insert(*file, *made) {
                Some(before) if before != *made => {
                    return Err(RecordError::OtherLog { file: *file });
                }
                Some(_) => {}
                None => new = true,
            }
        }
        if !new {
            return Ok(());
        }
        let mut body = self.body.clone();
        body.files = kept.split_off(&lowest);
        self.write(body).await
    }

    /// Checks that a table can go on from a position, with the log that the server still has.
    ///
    /// # Errors
    /// [`RecordError::Gap`] when the log after the position is gone, [`RecordError::AheadOfServer`] when the server
    /// never got there, [`RecordError::State`] when the table does not read the log.
    pub fn check_resume(
        &self,
        table: &str,
        position: Lsn,
        first: Lsn,
        end: Lsn,
    ) -> Result<(), RecordError> {
        match self.body.tables.get(table) {
            Some(TableState::Attached { start }) if position < *start => {
                return Err(RecordError::Gap {
                    table: table.to_owned(),
                    position,
                    first: *start,
                });
            }
            Some(TableState::Attached { .. }) => {}
            Some(state) => return Err(refused(table, "go on", state.doing())),
            None => return Err(refused(table, "go on", "does not read the log")),
        }
        if position < first {
            return Err(RecordError::Gap {
                table: table.to_owned(),
                position,
                first,
            });
        }
        if position > end {
            return Err(RecordError::AheadOfServer {
                table: table.to_owned(),
                position,
                end,
            });
        }
        Ok(())
    }

    /// Writes a new newest file. The change counts only when that worked.
    async fn write(&mut self, body: Body) -> Result<(), RecordError> {
        if self.unsure {
            // The file of the last write may be there. Only a new start can tell.
            return Err(refused(
                "(every table)",
                "change",
                "waits for a new start after a write that broke off",
            ));
        }
        let number = self.number + 1;
        let name = file_name(number);
        let bytes = checkpoint_file::encode(KIND, FORMAT_VERSION, self.writer, &body).map_err(
            |source| RecordError::File {
                name: name.clone(),
                source,
            },
        )?;
        self.unsure = true;
        self.root.create(&name, bytes).await?;
        self.unsure = false;
        self.number = number;
        self.body = body;
        Ok(())
    }
}

/// The error of a step that does not fit what the table is doing.
fn refused(table: &str, step: &'static str, state: &'static str) -> RecordError {
    RecordError::State {
        table: table.to_owned(),
        step,
        state,
    }
}

/// The name of a file of the record.
fn file_name(number: u64) -> String {
    format!("{number}.json")
}

/// The number of the newest file, if there is one.
async fn newest(root: &CheckpointRoot) -> Result<Option<u64>, RecordError> {
    let names = root.list("").await?;
    Ok(names
        .iter()
        .filter_map(|name| name.strip_suffix(".json")?.parse().ok())
        .max())
}

#[cfg(test)]
#[path = "record_tests.rs"]
mod tests;
