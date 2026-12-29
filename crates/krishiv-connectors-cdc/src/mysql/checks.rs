// SPDX-License-Identifier: Apache-2.0
//! What a server must be set to before its log is read, and which part of its log it still has.
//!
//! Nothing here creates, changes or drops anything on the server. A setting that does not fit is an error with the
//! statement that an administrator can run.

use std::collections::BTreeMap;
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::time::Duration;

use krishiv_common::error::{KrishivError, KrishivMysqlCdcFailed};
use tokio::io::{AsyncRead, AsyncWrite};

use super::client::{Client, ClientError, Row};
use super::position::{FILE_START, FileNames, Place, PlaceError};
use super::record::{Server, TableName};
use super::source::ServerLog;
use super::statement::version_number;

/// MySQL 8.0.11: the first release of the 8.0 line, which names the columns in its log.
const OLDEST: u32 = 80_011;
/// The first version with `SHOW BINARY LOG STATUS`; 8.4 no longer has the older form.
const NEW_STATUS: u32 = 80_200;

/// A server that cannot be read as it is.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ServerError {
    /// The connection failed, or the server refused a question.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// The server's answer has another form than expected.
    #[error("the MySQL server gave no usable {0}")]
    Answer(&'static str),
    /// A log file's name or size cannot be a position.
    #[error(transparent)]
    Place(#[from] PlaceError),
    /// The server is too old.
    #[error("the MySQL server has version {0}, and change capture needs 8.0.11 or later")]
    Version(String),
    /// The server keeps no log.
    #[error("the MySQL server writes no binary log; start it with `log_bin` set")]
    LogOff,
    /// A setting under which changes are not logged in full.
    #[error(
        "the MySQL setting `{name}` is '{value}', and change capture needs '{wanted}'; an administrator can run \
         SET PERSIST {name} = '{wanted}', which counts for connections opened after it (a managed server has the setting in its \
         parameter group)"
    )]
    Setting {
        /// The setting.
        name: &'static str,
        /// What it is.
        value: String,
        /// What it must be.
        wanted: &'static str,
    },
    /// The server leaves a database out of its log.
    #[error(
        "the MySQL server leaves the database `{0}` out of its binary log; change `binlog-do-db` or \
         `binlog-ignore-db` in its configuration and start it again"
    )]
    Filtered(String),
    /// No table of this name can be seen.
    #[error("the table {0} does not exist, or the user has no SELECT permission on it")]
    NoTable(TableName),
    /// A view, or a table of an engine without transactions.
    #[error("{table} is not an InnoDB table (it is {kind}); only InnoDB tables can be followed")]
    NotInnoDb {
        /// The table.
        table: TableName,
        /// Its engine, or that it is a view.
        kind: String,
    },
    /// Changes that a foreign key makes are not in the log.
    #[error(
        "the foreign key `{key}` changes rows of {table} when a row of its parent table changes, and MySQL does not \
         log those changes; use a key without CASCADE and SET NULL, or accept that they are missed"
    )]
    Cascade {
        /// The child table.
        table: TableName,
        /// The key.
        key: String,
    },
    /// The server lacks transactions that were read before.
    #[error(
        "the MySQL server lacks transactions that were read before: it was restored, or another server took its \
         place; the tables need a new copy"
    )]
    MissingTransactions,
}

impl From<ServerError> for KrishivError {
    fn from(error: ServerError) -> Self {
        KrishivMysqlCdcFailed {
            reason: super::source::reason(&error),
        }
        .into()
    }
}

/// Something that does not stop the reader yet.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ServerWarning {
    /// Events carry no checksum.
    NoChecksum,
    /// A managed server removes log files as soon as it can.
    NoRetention,
    /// A table waits at a position whose log may be removed soon.
    Retention {
        /// The table.
        table: TableName,
        /// How old the position is.
        age: Duration,
        /// How long the server keeps its log.
        kept: Duration,
    },
}

impl fmt::Display for ServerWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoChecksum => f.write_str(
                "the MySQL server writes its binary log without checksums, so damage to it may go unseen; an \
                 administrator can run SET PERSIST binlog_checksum = 'CRC32', or set it in the parameter group of a managed \
                 server",
            ),
            Self::NoRetention => f.write_str(
                "the managed MySQL server has no retention set for its binary log and may remove files that were not \
                 read; an administrator can run CALL mysql.rds_set_configuration('binlog retention hours', 168)",
            ),
            Self::Retention { table, age, kept } => write!(
                f,
                "{table} was last read {} hours ago and the MySQL server keeps its binary log for {} hours; when the \
                 log is gone the table needs a new copy",
                age.as_secs() / 3600,
                kept.as_secs() / 3600
            ),
        }
    }
}

/// How long a server keeps its log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retention {
    /// It removes no file by age.
    Forever,
    /// It may remove a file of this age.
    For(Duration),
    /// A managed server that was not told to keep any.
    Unset,
}

/// The server at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerStatus {
    uuid: String,
    id: u32,
    names: FileNames,
    first: Place,
    end: Place,
    fold: bool,
    gtids: String,
    checksum: bool,
    retention: Retention,
    logged: Vec<String>,
    ignored: Vec<String>,
}

impl ServerStatus {
    /// Asks the server, and checks its settings.
    ///
    /// # Errors
    /// [`ServerError`]: a setting that does not fit, a server without a log, or a failed question. It needs the
    /// permission `REPLICATION CLIENT`.
    pub async fn read<S>(client: &mut Client<S>) -> Result<Self, ServerError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let version = version_number(client.version());
        if version < OLDEST {
            return Err(ServerError::Version(client.version().to_owned()));
        }
        let settings = one(
            client,
            "SELECT @@GLOBAL.log_bin, @@GLOBAL.binlog_format, @@GLOBAL.binlog_row_image, \
             @@GLOBAL.binlog_row_metadata, @@GLOBAL.binlog_row_value_options, @@GLOBAL.server_uuid, \
             @@GLOBAL.server_id, @@GLOBAL.lower_case_table_names, @@GLOBAL.gtid_executed, \
             @@GLOBAL.binlog_checksum, @@GLOBAL.binlog_expire_logs_seconds, @@GLOBAL.basedir",
            "settings",
        )
        .await?;
        if text(&settings, 0, "settings")? != "1" {
            return Err(ServerError::LogOff);
        }
        let wanted = [
            ("binlog_format", "ROW"),
            ("binlog_row_image", "FULL"),
            ("binlog_row_metadata", "FULL"),
            ("binlog_row_value_options", ""),
        ];
        for (at, (name, wanted)) in (1..).zip(wanted) {
            let value = text(&settings, at, "settings")?;
            if !value.eq_ignore_ascii_case(wanted) {
                return Err(ServerError::Setting {
                    name,
                    value,
                    wanted,
                });
            }
        }
        let uuid = text(&settings, 5, "server id")?;
        let id = number(&settings, 6, "server id")?;
        let fold = text(&settings, 7, "settings")? != "0";
        let mut gtids = text(&settings, 8, "transaction ids")?;
        gtids.retain(|c| !c.is_whitespace());
        let checksum = !text(&settings, 9, "settings")?.eq_ignore_ascii_case("NONE");
        let managed = text(&settings, 11, "settings")?.starts_with("/rdsdbbin");
        let retention = if managed {
            managed_retention(client).await?
        } else {
            match number(&settings, 10, "settings")? {
                0u64 => Retention::Forever,
                seconds => Retention::For(Duration::from_secs(seconds)),
            }
        };

        // The end is asked for first: a file that starts in between is then not missing from the list.
        let status = one(
            client,
            if version < NEW_STATUS {
                "SHOW MASTER STATUS"
            } else {
                "SHOW BINARY LOG STATUS"
            },
            "log position",
        )
        .await?;
        let (names, file) = FileNames::split(&text(&status, 0, "log position")?)?;
        let end = Place::new(u64::from(file), number(&status, 1, "log position")?)?;
        let logged = databases(&text(&status, 2, "log filter")?);
        let ignored = databases(&text(&status, 3, "log filter")?);

        let oldest = one(client, "SHOW BINARY LOGS", "list of log files").await?;
        let (base, file) = FileNames::split(&text(&oldest, 0, "list of log files")?)?;
        // Files of an older name stay in the list when `log_bin` was changed. Their order is not known then.
        if base != names {
            return Err(ServerError::Answer(
                "list of log files: they have different names, so remove those of the older name with PURGE BINARY LOGS",
            ));
        }
        let first = Place::new(u64::from(file), FILE_START)?;
        Ok(Self {
            uuid,
            id,
            names,
            first,
            end,
            fold,
            gtids,
            checksum,
            retention,
            logged,
            ignored,
        })
    }

    /// The names of the log's files.
    #[must_use]
    pub fn names(&self) -> &FileNames {
        &self.names
    }

    /// The part of the log that the server has.
    #[must_use]
    pub fn log(&self) -> ServerLog {
        ServerLog::new(self.first, self.end)
    }

    /// Whether the server compares the names of tables without case.
    #[must_use]
    pub fn folds_names(&self) -> bool {
        self.fold
    }

    /// The ids of the transactions that the server has made; empty when it gives none.
    #[must_use]
    pub fn gtids(&self) -> &str {
        &self.gtids
    }

    /// Which server this is, for a new record, with an id for its reader. A server ends the connection of a reader when
    /// another comes with the same id, so the id is random, unless the caller chose one.
    #[must_use]
    pub fn identity(&self, reader_id: Option<u32>) -> Server {
        let id = reader_id.unwrap_or_else(|| self.random_id());
        Server::new(self.uuid.clone(), self.names.clone(), id)
    }

    fn random_id(&self) -> u32 {
        // Small numbers are what people give their servers.
        let [a, b, c, d, ..] = RandomState::new().hash_one(self.id).to_le_bytes();
        let id = u32::from_le_bytes([a, b, c, d]) | 1 << 31;
        if id == self.id { id ^ 1 } else { id }
    }

    /// Which server this is.
    #[must_use]
    pub fn uuid(&self) -> &str {
        &self.uuid
    }

    /// Checks that the log has the changes of `table`, that they can be read, and that `accept_cascades` was said when
    /// a foreign key changes its rows without telling the log.
    ///
    /// # Errors
    /// [`ServerError`].
    pub async fn check_table<S>(
        &self,
        client: &mut Client<S>,
        table: &TableName,
        accept_cascades: bool,
    ) -> Result<(), ServerError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let listed = |list: &[String]| {
            list.iter().any(|name| {
                name == &table.database || (self.fold && name.eq_ignore_ascii_case(&table.database))
            })
        };
        if (!self.logged.is_empty() && !listed(&self.logged)) || listed(&self.ignored) {
            return Err(ServerError::Filtered(table.database.clone()));
        }
        let (database, name) = (literal(&table.database), literal(&table.table));
        let found = client
            .first(&format!(
                "SELECT table_type, engine FROM information_schema.tables \
                 WHERE table_schema = {database} AND table_name = {name}"
            ))
            .await?
            .ok_or_else(|| ServerError::NoTable(table.clone()))?;
        let kind = text(&found, 0, "table type")?;
        let engine = optional(&found, 1, "table engine")?.unwrap_or_default();
        if kind != "BASE TABLE" || !engine.eq_ignore_ascii_case("InnoDB") {
            let kind = if kind == "BASE TABLE" { engine } else { kind };
            return Err(ServerError::NotInnoDb {
                table: table.clone(),
                kind,
            });
        }
        if accept_cascades {
            return Ok(());
        }
        let key = client
            .first(&format!(
                "SELECT constraint_name FROM information_schema.referential_constraints \
                 WHERE constraint_schema = {database} AND table_name = {name} \
                 AND (delete_rule IN ('CASCADE', 'SET NULL') OR update_rule IN ('CASCADE', 'SET NULL')) \
                 ORDER BY constraint_name LIMIT 1"
            ))
            .await?;
        match key {
            None => Ok(()),
            Some(key) => Err(ServerError::Cascade {
                table: table.clone(),
                key: text(&key, 0, "foreign key")?,
            }),
        }
    }

    /// Checks that the server still has the transactions `seen`, which a record holds.
    ///
    /// # Errors
    /// [`ServerError::MissingTransactions`], and those of the question.
    pub async fn check_gtids<S>(
        &self,
        client: &mut Client<S>,
        seen: &str,
    ) -> Result<(), ServerError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        if seen.is_empty() {
            return Ok(());
        }
        let ask = format!(
            "SELECT GTID_SUBSET({}, {})",
            literal(seen),
            literal(&self.gtids)
        );
        let answer = one(client, &ask, "transaction ids").await?;
        if text(&answer, 0, "transaction ids")? == "1" {
            Ok(())
        } else {
            Err(ServerError::MissingTransactions)
        }
    }

    /// What an administrator should know. `ages` is how long ago each table's position was the end of the log.
    #[must_use]
    pub fn warnings(&self, ages: &BTreeMap<TableName, Duration>) -> Vec<ServerWarning> {
        let mut warnings = Vec::new();
        if !self.checksum {
            warnings.push(ServerWarning::NoChecksum);
        }
        match self.retention {
            Retention::Forever => {}
            Retention::Unset => warnings.push(ServerWarning::NoRetention),
            Retention::For(kept) => {
                warnings.extend(ages.iter().filter(|(_, age)| **age >= kept / 2).map(
                    |(table, &age)| ServerWarning::Retention {
                        table: table.clone(),
                        age,
                        kept,
                    },
                ));
            }
        }
        warnings
    }
}

/// Amazon RDS and Aurora keep the log for the hours in a table of their own, whatever the server's setting says.
async fn managed_retention<S>(client: &mut Client<S>) -> Result<Retention, ServerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let answer = client
        .first("SELECT value FROM mysql.rds_configuration WHERE name = 'binlog retention hours'")
        .await;
    let row = match answer {
        Ok(row) => row,
        // The user may not read the table. That says nothing about the log, so the warning stands.
        Err(ClientError::Server { .. }) => None,
        Err(error) => return Err(error.into()),
    };
    let hours = match &row {
        Some(row) => optional(row, 0, "retention")?.and_then(|hours| hours.parse::<u64>().ok()),
        None => None,
    };
    Ok(match hours {
        None | Some(0) => Retention::Unset,
        Some(hours) => Retention::For(Duration::from_secs(hours.saturating_mul(3600))),
    })
}

async fn one<S>(client: &mut Client<S>, ask: &str, what: &'static str) -> Result<Row, ServerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    client.first(ask).await?.ok_or(ServerError::Answer(what))
}

fn optional(row: &Row, at: usize, what: &'static str) -> Result<Option<String>, ServerError> {
    match row.get(at) {
        None => Err(ServerError::Answer(what)),
        Some(None) => Ok(None),
        Some(Some(value)) => std::str::from_utf8(value)
            .map(|value| Some(value.to_owned()))
            .map_err(|_| ServerError::Answer(what)),
    }
}

fn text(row: &Row, at: usize, what: &'static str) -> Result<String, ServerError> {
    optional(row, at, what)?.ok_or(ServerError::Answer(what))
}

fn number<T: std::str::FromStr>(
    row: &Row,
    at: usize,
    what: &'static str,
) -> Result<T, ServerError> {
    text(row, at, what)?
        .parse()
        .map_err(|_| ServerError::Answer(what))
}

fn databases(list: &str) -> Vec<String> {
    list.split(',')
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect()
}

/// `value` as a literal that means the same under every SQL mode and character set.
fn literal(value: &str) -> String {
    use fmt::Write as _;
    let mut literal = String::from("_utf8mb4 x'");
    for byte in value.bytes() {
        // Writing to a string does not fail.
        let _ = write!(literal, "{byte:02x}");
    }
    literal.push('\'');
    literal
}

#[cfg(test)]
#[path = "checks_tests.rs"]
mod tests;
