// SPDX-License-Identifier: Apache-2.0
//! What a reader must know of the server before it starts, and how much log a slot holds back.
//!
//! Postgres starts a slot at its confirmed position without a word when it is asked for an older one, and it
//! streams nothing for a table that is not published. So the reader asks first: [`identify`] for the server and
//! its position, [`slot_status`] for the slot, and [`publication`] for the tables.
//!
//! Nothing here creates, changes or drops anything on the server.

use std::time::Duration;

use krishiv_common::error::{KrishivError, KrishivPostgresCdcFailed};
use tokio::io::{AsyncRead, AsyncWrite};

use super::Lsn;
use super::client::{Client, ClientError, Row};
use super::slot::ServerId;

/// Why a reader must not start.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ServerError {
    /// The connection failed or the server refused a query.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// An answer is not what the query asks for.
    #[error("the Postgres server gave no usable {0}")]
    Answer(&'static str),
    /// There is no such slot.
    #[error("the server has no replication slot `{0}`; its tables need a new copy")]
    NoSlot(String),
    /// The server dropped log that the slot still needs.
    #[error("replication slot `{slot}` is lost ({reason}); its tables need a new copy")]
    Lost {
        /// The slot.
        slot: String,
        /// The server's reason, or the slot's `wal_status`.
        reason: String,
    },
    /// The slot is on a standby, and the primary removed rows or log that it needs.
    #[error(
        "replication slot `{0}` conflicts with recovery on the standby; its tables need a new copy"
    )]
    Conflicting(String),
    /// Another client reads the slot.
    #[error("replication slot `{slot}` is in use by server process {pid}")]
    InUse {
        /// The slot.
        slot: String,
        /// The server process that streams it.
        pid: u32,
    },
    /// There is no such publication.
    #[error("the database has no publication `{0}`")]
    NoPublication(String),
    /// The publication leaves out a kind of change, which would be lost without an error.
    #[error("publication `{publication}` does not publish {missing}")]
    LeavesOut {
        /// The publication.
        publication: String,
        /// The missing kinds.
        missing: String,
    },
    /// The publication does not have the table.
    #[error("publication `{publication}` does not have table `{table}`")]
    NotPublished {
        /// The publication.
        publication: String,
        /// The table, with its schema.
        table: String,
    },
    /// The table, or a partition of it, has no replica identity.
    #[error(
        "table `{0}` has no replica identity: the server refuses its updates and deletes while it is \
         published; give it a primary key or set REPLICA IDENTITY"
    )]
    NoIdentity(String),
}

impl From<ServerError> for KrishivError {
    fn from(error: ServerError) -> Self {
        KrishivPostgresCdcFailed {
            reason: super::source::reason(&error),
        }
        .into()
    }
}

/// The server at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    /// Which server it is.
    pub server: ServerId,
    /// The position up to which its log is on disk. A table beyond it has data that the server lost.
    pub flushed: Lsn,
    /// How long the server waits for a status message before it closes the stream; `None` is for ever.
    pub timeout: Option<Duration>,
}

impl Identity {
    /// How often to send a status message: every ten seconds, and at least three times in the server's timeout.
    #[must_use]
    pub fn status_every(&self) -> Duration {
        super::feed::status_interval(self.timeout)
    }
}

/// Whether the server still has the log that a slot needs (`wal_status` in `pg_replication_slots`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalStatus {
    /// Within `max_wal_size`.
    Reserved,
    /// Beyond `max_wal_size`, and kept for the slot.
    Extended,
    /// No longer kept: the next checkpoint may drop it. The reader must catch up now.
    Unreserved,
    /// Dropped.
    Lost,
}

/// A slot at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotStatus {
    /// The slot's name.
    pub slot: String,
    /// The confirmed position: the stream starts here at the earliest.
    pub confirmed: Lsn,
    /// The oldest log the server keeps for the slot; `None` when it keeps none.
    pub restart: Option<Lsn>,
    /// Whether the server still has that log.
    pub wal_status: WalStatus,
    /// How many more bytes of log can be written before the slot may be lost; `None` without a limit
    /// (`max_slot_wal_keep_size`), or when the slot is lost.
    pub safe_wal_size: Option<i64>,
    /// What the server says of a conflict with recovery (Postgres 16 and later). Postgres 16 says it of every slot
    /// that it invalidated, also of one whose log it removed: see [`check`](Self::check).
    pub conflicting: bool,
    /// Why the server invalidated the slot (Postgres 17 and later).
    pub invalidated: Option<String>,
    /// The server process that streams the slot now.
    pub active_pid: Option<u32>,
}

impl SlotStatus {
    /// The bytes of log that the server keeps for the slot when its position is `flushed`.
    #[must_use]
    pub fn kept_bytes(&self, flushed: Lsn) -> u64 {
        self.restart
            .map_or(0, |restart| flushed.0.saturating_sub(restart.0))
    }

    /// What an operator should know about the slot, when the server's position is `flushed`. `limit` is the pipeline's
    /// own: the log the slot may keep before that is worth a warning; `None` is no such warning.
    ///
    /// A slot that is lost already gives none: that is an error of [`check`](Self::check).
    #[must_use]
    pub fn warnings(&self, flushed: Lsn, limit: Option<u64>) -> Vec<SlotWarning> {
        if self.wal_status == WalStatus::Lost {
            return Vec::new();
        }
        let slot = || self.slot.clone();
        let kept = self.kept_bytes(flushed);
        let mut warnings = Vec::new();
        if let Some(limit) = limit.filter(|limit| kept > *limit) {
            warnings.push(SlotWarning::KeepsLog {
                slot: slot(),
                kept,
                limit,
            });
        }
        // A burst of writes takes a slot from `reserved` to `lost` between two looks, so `unreserved` alone can
        // come too late.
        if self.wal_status == WalStatus::Unreserved {
            warnings.push(SlotWarning::Unreserved { slot: slot() });
        } else if let Some(left) = self.safe_wal_size {
            let left = u64::try_from(left).unwrap_or(0);
            if left < kept {
                warnings.push(SlotWarning::LittleLeft {
                    slot: slot(),
                    kept,
                    left,
                });
            }
        }
        warnings
    }

    /// Whether the slot can be read.
    ///
    /// # Errors
    /// [`ServerError::Conflicting`], [`ServerError::Lost`] and [`ServerError::InUse`]. The last can also be this
    /// reader's own earlier connection, which the server has not given up yet.
    pub fn check(&self) -> Result<(), ServerError> {
        let slot = || self.slot.clone();
        // Postgres 16 gives no reason and calls every invalidated slot conflicting. It clears the restart position
        // only when it removed the slot's log, which is no conflict with recovery.
        if self.conflicting && (self.invalidated.is_some() || self.restart.is_some()) {
            return Err(ServerError::Conflicting(slot()));
        }
        if self.wal_status == WalStatus::Lost || self.invalidated.is_some() {
            let reason = self.invalidated.as_deref().unwrap_or("wal_status = lost");
            return Err(ServerError::Lost {
                slot: slot(),
                reason: reason.to_owned(),
            });
        }
        if let Some(pid) = self.active_pid {
            return Err(ServerError::InUse { slot: slot(), pid });
        }
        Ok(())
    }
}

/// Something about a slot that still reads, and that somebody should look at. The engine does not drop a slot for it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SlotWarning {
    /// The slot keeps more log on the server's disk than the pipeline's limit.
    KeepsLog {
        /// The slot.
        slot: String,
        /// The bytes it keeps.
        kept: u64,
        /// The pipeline's limit.
        limit: u64,
    },
    /// More than half of what the server keeps for a slot (`max_slot_wal_keep_size`) is used.
    LittleLeft {
        /// The slot.
        slot: String,
        /// The bytes it keeps.
        kept: u64,
        /// The bytes that can still be written before the slot may be lost.
        left: u64,
    },
    /// The server no longer keeps the log for the slot: the next checkpoint may lose it.
    Unreserved {
        /// The slot.
        slot: String,
    },
}

impl std::fmt::Display for SlotWarning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::KeepsLog { slot, kept, limit } => write!(
                f,
                "replication slot `{slot}` keeps {kept} bytes of log on the server's disk, more than the limit of \
                 {limit}; it lets go of them when every table has committed them"
            ),
            Self::LittleLeft { slot, kept, left } => write!(
                f,
                "replication slot `{slot}` keeps {kept} bytes of log and is lost after about {left} more \
                 (max_slot_wal_keep_size); its tables would need a new copy"
            ),
            Self::Unreserved { slot } => write!(
                f,
                "replication slot `{slot}` is over the server's max_slot_wal_keep_size and may be lost at the next \
                 checkpoint; its tables would need a new copy"
            ),
        }
    }
}

/// Who streams a slot now. What the server hides from this role, or does not know, is `None`: it shows the
/// sessions of other roles only to a member of `pg_read_all_stats`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotReader {
    /// The server process.
    pub pid: u32,
    /// The role it signed in with.
    pub user: Option<String>,
    /// The name the client gave itself.
    pub application_name: Option<String>,
    /// The client's address; `None` also for a local socket.
    pub address: Option<String>,
    /// When its connection began, as the server writes it.
    pub started: Option<String>,
}

/// A table of a publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedTable {
    /// Its number in the server, as the stream names it.
    pub oid: u32,
    /// Its schema.
    pub schema: String,
    /// Its name.
    pub name: String,
    /// Whether updates and deletes can name their row, in every partition.
    pub has_identity: bool,
}

/// A publication and its tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publication {
    /// Its name.
    pub name: String,
    /// The kinds of change it leaves out, and `partitions as their root table` when it names partitions.
    pub leaves_out: Vec<&'static str>,
    /// Its tables, by schema and name.
    pub tables: Vec<PublishedTable>,
}

impl Publication {
    /// The table to read as `schema.name`.
    ///
    /// # Errors
    /// The publication leaves out changes or the table, or the table has no replica identity.
    pub fn table(&self, schema: &str, name: &str) -> Result<&PublishedTable, ServerError> {
        if !self.leaves_out.is_empty() {
            return Err(ServerError::LeavesOut {
                publication: self.name.clone(),
                missing: self.leaves_out.join(", "),
            });
        }
        let table = || format!("{schema}.{name}");
        let found = self
            .tables
            .iter()
            .find(|t| t.schema == schema && t.name == name)
            .ok_or_else(|| ServerError::NotPublished {
                publication: self.name.clone(),
                table: table(),
            })?;
        if found.has_identity {
            Ok(found)
        } else {
            Err(ServerError::NoIdentity(table()))
        }
    }
}

/// Which server this is, how far its log is, and how long it waits for a status message.
///
/// # Errors
/// The query fails.
pub async fn identify<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
) -> Result<Identity, ServerError> {
    let system = client.query("IDENTIFY_SYSTEM").await?;
    let timeout = client
        .query("SELECT setting FROM pg_catalog.pg_settings WHERE name = 'wal_sender_timeout'")
        .await?;
    read_identity(&system, &timeout)
}

/// The state of `slot`.
///
/// # Errors
/// The query fails, or there is no such slot ([`ServerError::NoSlot`]). A slot that cannot be read is no error
/// here: see [`SlotStatus::check`].
pub async fn slot_status<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    slot: &str,
) -> Result<SlotStatus, ServerError> {
    // The last two columns are not in every version: JSON gives null for a missing one.
    let sql = format!(
        "SELECT s.confirmed_flush_lsn, s.restart_lsn, s.wal_status, s.safe_wal_size, s.active_pid, \
         pg_catalog.to_jsonb(s) ->> 'conflicting', pg_catalog.to_jsonb(s) ->> 'invalidation_reason' \
         FROM pg_catalog.pg_replication_slots s WHERE s.slot_name = {}",
        literal(slot)
    );
    read_slot(slot, &client.query(&sql).await?)
}

/// Who reads `slot` now, `None` when nobody does.
///
/// # Errors
/// The query fails, or there is no such slot ([`ServerError::NoSlot`]).
pub async fn slot_reader<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    slot: &str,
) -> Result<Option<SlotReader>, ServerError> {
    let sql = format!(
        "SELECT s.active_pid, a.usename, a.application_name, pg_catalog.host(a.client_addr), a.backend_start \
         FROM pg_catalog.pg_replication_slots s \
         LEFT JOIN pg_catalog.pg_stat_activity a ON a.pid = s.active_pid WHERE s.slot_name = {}",
        literal(slot)
    );
    read_reader(slot, &client.query(&sql).await?)
}

/// Whether updates and deletes of the table `c` (a row of `pg_class`) can be written to the log.
///
/// A change is written to a partition, so the partitions need the identity. The stream describes their root, so
/// without one there it does not say which columns are the key. Postgres does not use a deferrable key.
pub(super) const HAS_IDENTITY: &str = "NOT EXISTS (\
    SELECT FROM (SELECT c.oid UNION SELECT p.relid::pg_catalog.oid \
      FROM pg_catalog.pg_partition_tree(c.oid) p) part \
    JOIN pg_catalog.pg_class l ON l.oid = part.oid \
    WHERE (l.relkind <> 'p' OR l.oid = c.oid) \
    AND l.relreplident <> 'f' \
    AND NOT EXISTS (\
      SELECT FROM pg_catalog.pg_index i \
      WHERE i.indrelid = l.oid AND i.indisvalid AND i.indimmediate \
      AND (l.relreplident = 'd' AND i.indisprimary OR l.relreplident = 'i' AND i.indisreplident)))";

/// The publication `name` of the client's database.
///
/// # Errors
/// The query fails, or there is no such publication ([`ServerError::NoPublication`]).
pub async fn publication<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut Client<S>,
    name: &str,
) -> Result<Publication, ServerError> {
    let name_sql = literal(name);
    let kinds = client
        .query(&format!(
            "SELECT pubinsert, pubupdate, pubdelete, pubtruncate, pubviaroot \
             FROM pg_catalog.pg_publication WHERE pubname = {name_sql}"
        ))
        .await?;
    let tables = client
        .query(&format!(
            "SELECT c.oid, n.nspname, c.relname, {HAS_IDENTITY} \
             FROM pg_catalog.pg_publication_tables t \
             JOIN pg_catalog.pg_namespace n ON n.nspname = t.schemaname \
             JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename \
             WHERE t.pubname = {name_sql} ORDER BY 2, 3"
        ))
        .await?;
    read_publication(name, &kinds, &tables)
}

/// A string constant that means the same whatever `standard_conforming_strings` is.
pub(super) fn literal(text: &str) -> String {
    format!("E'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
}

/// The text of a column, `None` for null.
pub(super) fn text<'a>(
    row: &'a Row,
    column: usize,
    what: &'static str,
) -> Result<Option<&'a str>, ServerError> {
    let value = row.get(column).ok_or(ServerError::Answer(what))?;
    value
        .as_deref()
        .map(std::str::from_utf8)
        .transpose()
        .map_err(|_| ServerError::Answer(what))
}

/// The value of a column, `None` for null.
pub(super) fn parsed<T: std::str::FromStr>(
    row: &Row,
    column: usize,
    what: &'static str,
) -> Result<Option<T>, ServerError> {
    text(row, column, what)?
        .map(str::parse)
        .transpose()
        .map_err(|_| ServerError::Answer(what))
}

/// The value of a column that is never null.
pub(super) fn required<T: std::str::FromStr>(
    row: &Row,
    column: usize,
    what: &'static str,
) -> Result<T, ServerError> {
    parsed(row, column, what)?.ok_or(ServerError::Answer(what))
}

pub(super) fn truth(row: &Row, column: usize, what: &'static str) -> Result<bool, ServerError> {
    match text(row, column, what)? {
        Some("t") => Ok(true),
        Some("f") => Ok(false),
        _ => Err(ServerError::Answer(what)),
    }
}

fn read_identity(system: &[Row], timeout: &[Row]) -> Result<Identity, ServerError> {
    let row = system
        .first()
        .ok_or(ServerError::Answer("system identifier"))?;
    let wait = timeout
        .first()
        .ok_or(ServerError::Answer("wal_sender_timeout"))?;
    let wait: u64 = required(wait, 0, "wal_sender_timeout")?;
    Ok(Identity {
        server: ServerId {
            system: required(row, 0, "system identifier")?,
            timeline: required(row, 1, "timeline")?,
        },
        flushed: required(row, 2, "log position")?,
        timeout: (wait > 0).then(|| Duration::from_millis(wait)),
    })
}

fn read_slot(slot: &str, rows: &[Row]) -> Result<SlotStatus, ServerError> {
    let row = rows
        .first()
        .ok_or_else(|| ServerError::NoSlot(slot.to_owned()))?;
    let wal_status = match text(row, 2, "wal_status")? {
        Some("reserved") => WalStatus::Reserved,
        Some("extended") => WalStatus::Extended,
        Some("unreserved") => WalStatus::Unreserved,
        // Null is a slot without a restart position: it keeps no log.
        Some("lost") | None => WalStatus::Lost,
        Some(_) => return Err(ServerError::Answer("wal_status")),
    };
    Ok(SlotStatus {
        slot: slot.to_owned(),
        confirmed: required(row, 0, "confirmed position (is it a logical slot?)")?,
        restart: parsed(row, 1, "restart position")?,
        wal_status,
        safe_wal_size: parsed(row, 3, "safe_wal_size")?,
        active_pid: parsed(row, 4, "active_pid")?,
        conflicting: text(row, 5, "conflicting")? == Some("true"),
        invalidated: text(row, 6, "invalidation_reason")?.map(str::to_owned),
    })
}

fn read_reader(slot: &str, rows: &[Row]) -> Result<Option<SlotReader>, ServerError> {
    let row = rows
        .first()
        .ok_or_else(|| ServerError::NoSlot(slot.to_owned()))?;
    let Some(pid) = parsed(row, 0, "active_pid")? else {
        return Ok(None);
    };
    let shown = |column, what| {
        let value = text(row, column, what)?;
        Ok::<_, ServerError>(value.filter(|v| !v.is_empty()).map(str::to_owned))
    };
    Ok(Some(SlotReader {
        pid,
        user: shown(1, "usename")?,
        application_name: shown(2, "application_name")?,
        address: shown(3, "client_addr")?,
        started: shown(4, "backend_start")?,
    }))
}

fn read_publication(name: &str, kinds: &[Row], tables: &[Row]) -> Result<Publication, ServerError> {
    let row = kinds
        .first()
        .ok_or_else(|| ServerError::NoPublication(name.to_owned()))?;
    let mut leaves_out = Vec::new();
    for (column, kind) in [
        "inserts",
        "updates",
        "deletes",
        "truncates",
        "partitions as their root table",
    ]
    .into_iter()
    .enumerate()
    {
        if !truth(row, column, "publication")? {
            leaves_out.push(kind);
        }
    }
    let tables = tables
        .iter()
        .map(|row| {
            Ok(PublishedTable {
                oid: required(row, 0, "table number")?,
                schema: required(row, 1, "table schema")?,
                name: required(row, 2, "table name")?,
                has_identity: truth(row, 3, "replica identity")?,
            })
        })
        .collect::<Result<_, ServerError>>()?;
    Ok(Publication {
        name: name.to_owned(),
        leaves_out,
        tables,
    })
}

#[cfg(test)]
#[path = "server_tests.rs"]
mod tests;
