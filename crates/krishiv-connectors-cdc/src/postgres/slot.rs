// SPDX-License-Identifier: Apache-2.0
//! The slot record: which tables read a replication slot, and how far the slot may be confirmed
//! (design `0.4-postgres-cdc.md`, decisions 4 to 6).
//!
//! Confirming a position lets the server drop its log up to there, for every table at once. So the
//! slot is confirmed only up to the lowest position that **every** table of the set has durably
//! committed, and only once each attached table has reported since this process started: the first
//! table back after a restart must not confirm past the others.
//!
//! The set is kept in numbered files under the slot's state path, each written once. A change of
//! the set takes effect only after its file is written.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_connector_sdk::{BoxError, ConnectorError, ConnectorErrorKind, StateFiles};
use serde::{Deserialize, Serialize};

use super::Lsn;
use super::partitions::Partitions;

const KIND: &str = "postgres-slot";
const FORMAT_VERSION: u16 = 1;

/// One creation of a slot. A slot made again under the same name has another id, and what was
/// recorded under the old id says nothing about it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotKey {
    /// The slot's name on the server.
    pub name: String,
    /// The id its creator gave it (the platform's `slot_id`), never used twice.
    pub id: String,
}

/// The server a slot lives on. A restored backup keeps the system identifier but gets another
/// timeline, as a promoted standby does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerId {
    /// `systemid` of `IDENTIFY_SYSTEM`.
    pub system: String,
    /// `timeline` of `IDENTIFY_SYSTEM`.
    pub timeline: u32,
}

/// A table's place in the set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "lowercase")]
pub enum TableState {
    /// Its first copy is running. Nothing above `hold` is confirmed until it is attached.
    Joining {
        /// The slot's confirmed position when the table began to join.
        hold: Lsn,
        /// The copy's consistent point, once its snapshot exists.
        start: Option<Lsn>,
    },
    /// Its query reads the stream.
    Attached {
        /// The position of its first copy: changes up to here are in the copy.
        start: Lsn,
    },
    /// Its query stopped on an error. The slot waits for it at `position`.
    Stopped {
        /// The last position it is known to have committed.
        position: Lsn,
    },
    /// It left. It no longer holds the slot back, and needs a new copy to return.
    Detached,
}

/// The body of a slot file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotRecord {
    /// The slot.
    pub slot: SlotKey,
    /// The server that has the slot.
    pub server: ServerId,
    /// The highest position sent to the server when the file was written. The server may be ahead
    /// of it: a confirm alone writes no file.
    pub confirmed: Lsn,
    /// The tables, by source key.
    pub tables: BTreeMap<String, TableState>,
    /// For each partitioned table, the partitions the target has right.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub partitions: BTreeMap<String, Partitions>,
}

/// Why the slot cannot be used, or a table cannot go on.
#[derive(Debug, thiserror::Error)]
pub enum SlotError {
    /// The slot's state path holds no record.
    #[error("no record of a replication slot at `{0}`")]
    NoRecord(String),
    /// The record is of another slot, or of an earlier creation of this one.
    #[error("the state path has the record of {found:?}, not of {expected:?}")]
    OtherSlot {
        /// The slot asked for.
        expected: SlotKey,
        /// The slot in the record.
        found: SlotKey,
    },
    /// The slot has a record already, so it was not just created.
    #[error("{0:?} already has a record")]
    Exists(SlotKey),
    /// The slot was made on another server or timeline: positions do not compare.
    #[error(
        "the source is not the server the slot was made on: it was {recorded:?}, it is {found:?}; \
         the tables need a new copy"
    )]
    OtherServer {
        /// The server in the record.
        recorded: ServerId,
        /// The server that answered.
        found: ServerId,
    },
    /// The log between a table's position and the slot's is gone. Postgres would start at the
    /// slot's position without an error.
    #[error(
        "table `{table}` is at {position}, but the slot is confirmed up to {confirmed}: the changes \
         in between are lost; the table needs a new copy"
    )]
    Gap {
        /// The table.
        table: String,
        /// Its last durable position.
        position: Lsn,
        /// The slot's confirmed position.
        confirmed: Lsn,
    },
    /// The table has a position the server has not written: the server lost data or was restored.
    #[error(
        "table `{table}` is at {position}, but the server has written only up to {flushed}: the \
         server was restored to an earlier point; the table needs a new copy"
    )]
    AheadOfServer {
        /// The table.
        table: String,
        /// Its last durable position.
        position: Lsn,
        /// The server's flushed position.
        flushed: Lsn,
    },
    /// The table is not in a state that allows the step.
    #[error("table `{table}` cannot {step}: it is {state}")]
    State {
        /// The table.
        table: String,
        /// The step.
        step: &'static str,
        /// The table's state.
        state: String,
    },
    /// A slot file could not be read, or is damaged.
    #[error("slot file `{name}`: {source}")]
    File {
        /// The file.
        name: String,
        /// Why.
        source: BoxError,
    },
    /// The store failed, or another process wrote the slot's record
    /// (`CONCURRENT_STREAM_LOG_UPDATE`).
    #[error(transparent)]
    Store(#[from] ConnectorError),
}

/// The record of one slot with what its tables reported since this process started. One process
/// owns it; a second one fails at its first write.
#[derive(Debug)]
pub struct Slot {
    files: Arc<dyn StateFiles>,
    /// The number of the next file.
    next: u64,
    record: SlotRecord,
    /// Durable positions of attached tables, reported since the start.
    reported: BTreeMap<String, Lsn>,
    /// A write failed or was cancelled, so its file may exist: nothing is confirmed until a write
    /// succeeds.
    unsure: bool,
}

impl Slot {
    /// Starts the record of a slot that was just created at `confirmed`. A record of an earlier
    /// creation in the same place is left behind: its tables and positions do not carry over.
    ///
    /// # Errors
    /// [`SlotError::Exists`] when this creation has a record, [`SlotError::File`] when the newest
    /// one cannot be read, [`SlotError::Store`] when the write fails.
    pub async fn create(
        files: Arc<dyn StateFiles>,
        slot: SlotKey,
        server: ServerId,
        confirmed: Lsn,
    ) -> Result<Self, SlotError> {
        let next = match newest(&*files).await? {
            Some((_, old)) if old.slot == slot => return Err(SlotError::Exists(slot)),
            Some((number, _)) => number.saturating_add(1),
            None => 0,
        };
        let record = SlotRecord {
            slot,
            server,
            confirmed,
            tables: BTreeMap::new(),
            partitions: BTreeMap::new(),
        };
        let mut this = Self {
            files,
            next,
            record: record.clone(),
            reported: BTreeMap::new(),
            unsure: false,
        };
        this.write(record).await?;
        Ok(this)
    }

    /// Reads the newest record of `slot` and checks it against the server: `server` from
    /// `IDENTIFY_SYSTEM`, `confirmed` from `pg_replication_slots.confirmed_flush_lsn`.
    ///
    /// A damaged newest file is an error. Falling back to the one before could miss a table that
    /// joined, and confirm past it.
    ///
    /// # Errors
    /// [`SlotError`] when there is no usable record, or it is of another slot or server.
    pub async fn open(
        files: Arc<dyn StateFiles>,
        slot: &SlotKey,
        server: &ServerId,
        confirmed: Lsn,
    ) -> Result<Self, SlotError> {
        let Some((number, mut record)) = newest(&*files).await? else {
            return Err(SlotError::NoRecord(files.location()));
        };
        if record.slot != *slot {
            return Err(SlotError::OtherSlot {
                expected: slot.clone(),
                found: record.slot,
            });
        }
        if record.server != *server {
            return Err(SlotError::OtherServer {
                recorded: record.server,
                found: server.clone(),
            });
        }
        record.confirmed = record.confirmed.max(confirmed);
        Ok(Self {
            files,
            next: number.saturating_add(1),
            record,
            reported: BTreeMap::new(),
            unsure: false,
        })
    }

    /// The record as last written, with the confirmed position of now.
    #[must_use]
    pub fn record(&self) -> &SlotRecord {
        &self.record
    }

    /// The number of the newest file of the record.
    #[must_use]
    pub fn file(&self) -> u64 {
        // A `Slot` exists only after its first file was written or read.
        self.next.saturating_sub(1)
    }

    /// The position up to which `table` is durable in its target: its last report. An attached table that has not
    /// reported since the start is at least at the end of its copy and at the confirmed position. `None` for a table
    /// that is being copied, is detached or is not in the set.
    #[must_use]
    pub fn position(&self, table: &str) -> Option<Lsn> {
        match *self.record.tables.get(table)? {
            TableState::Attached { start } => Some(self.durable(table, start)),
            TableState::Stopped { position } => Some(position),
            TableState::Joining { .. } | TableState::Detached => None,
        }
    }

    /// Whether `table` can go on from `position`, its last durable one. `flushed` is the server's
    /// own flushed position.
    ///
    /// This is not a report: a restored position may be of an epoch the target does not have yet.
    ///
    /// # Errors
    /// [`SlotError::Gap`] and [`SlotError::AheadOfServer`]: the table needs a new copy.
    pub fn check_resume(&self, table: &str, position: Lsn, flushed: Lsn) -> Result<(), SlotError> {
        self.check_gap(table, position)?;
        if position > flushed {
            return Err(SlotError::AheadOfServer {
                table: table.to_owned(),
                position,
                flushed,
            });
        }
        Ok(())
    }

    /// Records that every change of `table` up to `position` is durable in its target. A table
    /// that restarted from an older checkpoint may report a lower position than before.
    ///
    /// # Errors
    /// [`SlotError::State`] when the table is not attached, [`SlotError::Gap`] when the position
    /// is below the slot's.
    pub fn report(&mut self, table: &str, position: Lsn) -> Result<(), SlotError> {
        let Some(TableState::Attached { .. }) = self.record.tables.get(table) else {
            return Err(self.state_error(table, "report a position"));
        };
        self.check_gap(table, position)?;
        self.reported.insert(table.to_owned(), position);
        Ok(())
    }

    /// The position to confirm to the server now, if it moves the slot: the lowest one over the
    /// set. The caller must send it, and may repeat it (`record().confirmed`) as a keepalive.
    ///
    /// `None` while an attached table has not reported, after a failed write, when another owner
    /// has written the record since, and when no table is left: an empty set says nothing about
    /// what is safe to drop. A table that another owner adds after this call starts its copy at a
    /// later position than the one returned.
    ///
    /// # Errors
    /// [`SlotError::Store`] when the record cannot be looked for; nothing moves.
    pub async fn advance(&mut self) -> Result<Option<Lsn>, SlotError> {
        if self.unsure {
            return Ok(None);
        }
        let mut lowest: Option<Lsn> = None;
        for (table, state) in &self.record.tables {
            let floor = match state {
                TableState::Joining { hold, .. } => *hold,
                TableState::Attached { .. } => match self.reported.get(table) {
                    Some(&position) => position,
                    None => return Ok(None),
                },
                TableState::Stopped { position } => *position,
                TableState::Detached => continue,
            };
            lowest = Some(lowest.map_or(floor, |l| l.min(floor)));
        }
        let Some(lowest) = lowest.filter(|l| *l > self.record.confirmed) else {
            return Ok(None);
        };
        // A newer record can have a table whose hold is below `lowest`.
        let name = file_name(self.next);
        match self.files.get(&name, KIND, FORMAT_VERSION).await {
            Ok(None) => {}
            Err(e) if e.kind == ConnectorErrorKind::Io => return Err(SlotError::Store(e)),
            // A file that is there but cannot be decoded is a newer record too.
            Ok(Some(_)) | Err(_) => {
                self.unsure = true;
                return Ok(None);
            }
        }
        self.record.confirmed = lowest;
        Ok(Some(lowest))
    }

    /// Starts (or starts again) the first copy of `table`: from here on nothing above the current
    /// confirmed position is confirmed. Do this before the table is added to the publication.
    ///
    /// # Errors
    /// [`SlotError::State`] when the table is attached, [`SlotError::Store`] when the write fails.
    pub async fn join(&mut self, table: &str) -> Result<(), SlotError> {
        if let Some(TableState::Attached { .. }) = self.record.tables.get(table) {
            return Err(self.state_error(table, "join"));
        }
        let hold = self.record.confirmed;
        self.set(table, TableState::Joining { hold, start: None })
            .await
    }

    /// Records the consistent point of the copy's snapshot.
    ///
    /// # Errors
    /// [`SlotError::State`] when the table is not joining, [`SlotError::Gap`] when the point is
    /// below the hold, [`SlotError::Store`] when the write fails.
    pub async fn copy_from(&mut self, table: &str, point: Lsn) -> Result<(), SlotError> {
        let Some(&TableState::Joining { hold, .. }) = self.record.tables.get(table) else {
            return Err(self.state_error(table, "start its copy"));
        };
        if point < hold {
            return Err(SlotError::Gap {
                table: table.to_owned(),
                position: point,
                confirmed: hold,
            });
        }
        let start = Some(point);
        self.set(table, TableState::Joining { hold, start }).await
    }

    /// Ends the hold of a table whose copy is durable in its target. The slot stays where it is
    /// until the table reports its first position.
    ///
    /// # Errors
    /// [`SlotError::State`] when the table has no copy, [`SlotError::Store`] when the write fails.
    pub async fn attach(&mut self, table: &str) -> Result<(), SlotError> {
        let Some(&TableState::Joining {
            start: Some(start), ..
        }) = self.record.tables.get(table)
        else {
            return Err(self.state_error(table, "attach"));
        };
        self.set(table, TableState::Attached { start }).await
    }

    /// Records the partitions that the target of `table` has right: those of its copy
    /// ([`TableCopy::partitions`](super::copy::TableCopy::partitions)) before it is attached, and later what
    /// [`compare`](super::partitions::compare) settled or the user accepted. A new copy starts without them.
    ///
    /// # Errors
    /// [`SlotError::State`] when the table has no copy, [`SlotError::Store`] when the write fails.
    pub async fn keep_partitions(
        &mut self,
        table: &str,
        partitions: Partitions,
    ) -> Result<(), SlotError> {
        match self.record.tables.get(table) {
            None | Some(TableState::Detached | TableState::Joining { start: None, .. }) => {
                return Err(self.state_error(table, "keep its partitions"));
            }
            Some(_) => {}
        }
        if self.record.partitions.get(table) == Some(&partitions) {
            return Ok(());
        }
        let mut record = self.record.clone();
        record.partitions.insert(table.to_owned(), partitions);
        self.write(record).await
    }

    /// Records that the query of `table` stopped on an error. The slot waits for the table at its
    /// last reported position. When it has not reported since the start, that is the end of its copy or
    /// the confirmed position, whichever is later.
    ///
    /// # Errors
    /// [`SlotError::State`] when the table is not attached, [`SlotError::Store`] when the write
    /// fails.
    pub async fn stop(&mut self, table: &str) -> Result<(), SlotError> {
        let Some(&TableState::Attached { start }) = self.record.tables.get(table) else {
            return Err(self.state_error(table, "stop"));
        };
        // Changes from before the end of the copy are in the copy: they must not be read again.
        let position = self.durable(table, start);
        self.set(table, TableState::Stopped { position }).await
    }

    /// Takes a stopped table back into the set. It must report again before the slot moves.
    ///
    /// # Errors
    /// [`SlotError::State`] when the table is not stopped, [`SlotError::Store`] when the write
    /// fails.
    pub async fn restart(&mut self, table: &str) -> Result<(), SlotError> {
        let Some(&TableState::Stopped { position }) = self.record.tables.get(table) else {
            return Err(self.state_error(table, "restart"));
        };
        self.set(table, TableState::Attached { start: position })
            .await
    }

    /// Takes `table` out of the set, so that it no longer holds the slot back.
    ///
    /// # Errors
    /// [`SlotError::State`] when the table is not in the set, [`SlotError::Store`] when the write
    /// fails.
    pub async fn detach(&mut self, table: &str) -> Result<(), SlotError> {
        match self.record.tables.get(table) {
            None | Some(TableState::Detached) => Err(self.state_error(table, "leave")),
            Some(_) => self.set(table, TableState::Detached).await,
        }
    }

    /// Where an attached table is, whose copy ended at `start`.
    fn durable(&self, table: &str, start: Lsn) -> Lsn {
        let reported = self.reported.get(table).copied();
        reported.unwrap_or(self.record.confirmed.max(start))
    }

    fn check_gap(&self, table: &str, position: Lsn) -> Result<(), SlotError> {
        if position < self.record.confirmed {
            return Err(SlotError::Gap {
                table: table.to_owned(),
                position,
                confirmed: self.record.confirmed,
            });
        }
        Ok(())
    }

    fn state_error(&self, table: &str, step: &'static str) -> SlotError {
        let state = match self.record.tables.get(table) {
            None => "not in the slot's set".to_owned(),
            Some(state) => format!("{state:?}"),
        };
        SlotError::State {
            table: table.to_owned(),
            step,
            state,
        }
    }

    async fn set(&mut self, table: &str, state: TableState) -> Result<(), SlotError> {
        let mut record = self.record.clone();
        if let TableState::Joining { .. } | TableState::Detached = state {
            record.partitions.remove(table);
        }
        record.tables.insert(table.to_owned(), state);
        self.write(record).await?;
        // A report counts for one stay in the set.
        self.reported.remove(table);
        Ok(())
    }

    async fn write(&mut self, record: SlotRecord) -> Result<(), SlotError> {
        let name = file_name(self.next);
        let json = serde_json::to_string(&record).map_err(|e| SlotError::File {
            name: name.clone(),
            source: e.into(),
        })?;
        self.unsure = true;
        self.files.create(&name, KIND, FORMAT_VERSION, json).await?;
        self.unsure = false;
        self.next = self.next.saturating_add(1);
        self.record = record;
        Ok(())
    }
}

/// The highest-numbered file and its record.
async fn newest(files: &dyn StateFiles) -> Result<Option<(u64, SlotRecord)>, SlotError> {
    let names = files.list().await?;
    let number = names
        .iter()
        .filter_map(|name| name.strip_suffix(".json")?.parse::<u64>().ok())
        .max();
    let Some(number) = number else {
        return Ok(None);
    };
    let name = file_name(number);
    let unreadable = |source: BoxError| SlotError::File {
        name: name.clone(),
        source,
    };
    let found = files.get(&name, KIND, FORMAT_VERSION).await;
    let found = match found {
        Err(e) if e.kind == ConnectorErrorKind::Io => return Err(SlotError::Store(e)),
        found => found.map_err(|e| unreadable(e.into()))?,
    };
    let Some(found) = found else {
        return Err(SlotError::NoRecord(format!("{}/{name}", files.location())));
    };
    let record = serde_json::from_str(&found.json).map_err(|e| unreadable(e.into()))?;
    Ok(Some((number, record)))
}

fn file_name(number: u64) -> String {
    format!("{number}.json")
}

#[cfg(test)]
#[path = "slot_tests.rs"]
mod tests;
