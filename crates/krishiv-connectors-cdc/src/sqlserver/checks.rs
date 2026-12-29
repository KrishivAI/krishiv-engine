// SPDX-License-Identifier: Apache-2.0
//! What SQL Server says of a database, a table and its capture instances. It only reads.
//!
//! Change data capture is switched on by the database's owner, for the database and for each table. Where something
//! is missing, the error has the statement to run; nothing here runs it.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tiberius::Row;

use super::columns::{Column, Kind};
use super::ddl::dropped;
use super::position::{CommitLsn, Fork};
use super::query::{
    Param, QueryError, Session, all, bytes, flag, given, lsn, number, quoted, text,
};

/// The changes that the server keeps are deleted after this time, when nobody has said otherwise.
pub const DEFAULT_RETENTION: Duration = Duration::from_secs(3 * 24 * 60 * 60);
/// The log of a database is read every few seconds. When its last commit is older, reading may have stopped.
const IDLE: Duration = Duration::from_secs(15 * 60);

/// A table of the server's database.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TableName {
    /// The schema, `dbo` for most tables.
    pub schema: String,
    /// The table.
    pub name: String,
}

impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.schema, self.name)
    }
}

impl TableName {
    /// The name as a statement has it.
    pub(super) fn quoted(&self) -> String {
        format!("{}.{}", quoted(&self.schema), quoted(&self.name))
    }

    /// The statement that starts a capture instance.
    fn enable(&self, instance: Option<&str>) -> String {
        let literal = |text: &str| text.replace('\'', "''");
        let instance = instance.map_or_else(String::new, |instance| {
            format!(", @capture_instance = N'{}'", literal(instance))
        });
        format!(
            "EXEC sys.sp_cdc_enable_table @source_schema = N'{}', @source_name = N'{}', @role_name = NULL{instance}",
            literal(&self.schema),
            literal(&self.name),
        )
    }
}

/// The server cannot be read, or not as it is set up.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ServerError {
    /// A query failed.
    #[error(transparent)]
    Query(#[from] QueryError),
    /// Change data capture is off.
    #[error("change data capture is off in the database: run `EXEC sys.sp_cdc_enable_db` in it")]
    CaptureOff,
    /// Nothing captures the table.
    #[error(
        "no capture instance of the table {table} is there, or the user may not read it: run `{statement}`, or \
         grant SELECT on the table and membership of the capture instance's role"
    )]
    NoInstance {
        /// The table.
        table: TableName,
        /// What starts one.
        statement: String,
    },
    /// The order of changes inside a transaction is not known.
    #[error(
        "the change table of the capture instance `{0}` has no column `__$command_id`, without which the order of \
         changes in a transaction is not known: install the server's last cumulative update"
    )]
    NoCommand(String),
    /// A column of the table has the name of a column that the source adds.
    #[error("the column `{column}` of the table {table} has a name that the source uses itself")]
    ReservedName {
        /// The table.
        table: TableName,
        /// The column.
        column: String,
    },
    /// The first copy cannot be made.
    #[error(
        "the first copy reads the table in a snapshot, which the database does not allow: run `ALTER DATABASE \
         CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON`"
    )]
    NoSnapshot,
    /// The first copy cannot be made.
    #[error(
        "the first copy of the table {0} needs a unique index of the capture instance: without a key, changes \
         that come while it is copied would be loaded twice. Start from now instead"
    )]
    NoKey(TableName),
    /// A column has a type that is not read.
    #[error("the column `{column}` of the table {table} has the type {kind}, which is not read")]
    Type {
        /// The table.
        table: TableName,
        /// The column.
        column: String,
        /// Its type.
        kind: String,
    },
    /// A column is gone, but not since when.
    #[error(
        "the column `{column}` of the table {table} was dropped, and `cdc.ddl_history` does not say yet when"
    )]
    Pending {
        /// The table.
        table: TableName,
        /// The column.
        column: String,
    },
}

/// Something that goes well now and may not later.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ServerWarning {
    /// A restore of the database would not be seen.
    #[error(
        "the server does not tell which copy of the database this is, so a restored database is seen only when it \
         is behind: grant VIEW SERVER STATE"
    )]
    NoFork,
    /// Rows may leave the table unseen.
    #[error(
        "rows that `ALTER TABLE … SWITCH PARTITION` moves in or out of the table {0} are not captured"
    )]
    PartitionSwitch(TableName),
    /// Columns are not captured.
    #[error(
        "the table {table} has new columns that are not captured ({columns}): run `{statement}`; the stream goes \
         on with the new capture instance by itself"
    )]
    NotCaptured {
        /// The table.
        table: TableName,
        /// The columns.
        columns: String,
        /// What captures them.
        statement: String,
    },
    /// Changes will be deleted before they are read.
    #[error(
        "the table {table} was read up to {} s ago, and the server deletes changes after {} s",
        age.as_secs(),
        kept.as_secs()
    )]
    Retention {
        /// The table.
        table: TableName,
        /// How old the position is.
        age: Duration,
        /// How long changes are kept.
        kept: Duration,
    },
    /// The server may have stopped capturing.
    #[error(
        "the last captured commit is {} s old: if the database is written to, the capture job does not run",
        .0.as_secs()
    )]
    Idle(Duration),
}

/// A capture instance: a change table and what fills it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Instance {
    /// Its name.
    pub name: String,
    /// The table in the schema `cdc` that has the changes.
    pub change_table: String,
    /// It has the changes after this commit.
    pub start: CommitLsn,
    /// It still has the changes from this commit on. `None`: the user may not read it.
    pub lowest: Option<CommitLsn>,
    partition_switch: bool,
}

/// A column of a change table, with what the table has under it today.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Captured {
    /// `None` when the type is not read.
    pub(super) column: Option<Column>,
    pub(super) name: String,
    kind: String,
    /// The name the table has for it now; `None` when it was dropped.
    pub(super) today: Option<String>,
}

impl Captured {
    /// The column, or the error that names its type.
    pub(super) fn readable(&self, table: &TableName) -> Result<&Column, ServerError> {
        self.column.as_ref().ok_or_else(|| ServerError::Type {
            table: table.clone(),
            column: self.name.clone(),
            kind: self.kind.clone(),
        })
    }
}

/// Whether the database is captured and may be read in a snapshot, as `(captured, snapshot)`.
async fn database(session: &mut dyn Session) -> Result<(bool, bool), QueryError> {
    let sql = "SELECT CAST(is_cdc_enabled AS int), CAST(snapshot_isolation_state AS int) FROM sys.databases \
               WHERE database_id = DB_ID()";
    let rows = all(session, sql, &[]).await?;
    let row = given(rows.first())?;
    Ok((flag(row, 0)?, flag(row, 1)?))
}

/// The first copy needs a snapshot.
pub(super) async fn check_snapshot(session: &mut dyn Session) -> Result<(), ServerError> {
    match database(session).await? {
        (_, true) => Ok(()),
        (_, false) => Err(ServerError::NoSnapshot),
    }
}

/// The last commit that the change tables have; zero when there was none yet.
pub(super) async fn last_commit(session: &mut dyn Session) -> Result<CommitLsn, ServerError> {
    if !database(session).await?.0 {
        return Err(ServerError::CaptureOff);
    }
    let rows = all(session, "SELECT sys.fn_cdc_get_max_lsn()", &[]).await?;
    Ok(lsn(given(rows.first())?, 0)?.unwrap_or(CommitLsn::ZERO))
}

/// Which copy of the database this is: a restore makes another. Unknown when the server does not say.
pub(super) async fn fork(session: &mut dyn Session) -> Result<Fork, QueryError> {
    let sql = "SELECT CAST(recovery_fork_guid AS binary(16)) FROM sys.database_recovery_status \
               WHERE database_id = DB_ID()";
    let rows = match all(session, sql, &[]).await {
        Err(QueryError::Server(_)) => return Ok(Fork::UNKNOWN),
        rows => rows?,
    };
    let fork = match rows.first() {
        Some(row) => bytes(row, 0)?.and_then(|bytes| bytes.try_into().ok()),
        None => None,
    };
    Ok(fork.map_or(Fork::UNKNOWN, Fork))
}

/// The table's capture instances, the oldest first. There is at least one.
pub(super) async fn instances(
    session: &mut dyn Session,
    table: &TableName,
) -> Result<Vec<Instance>, ServerError> {
    let sql = "SELECT ct.capture_instance, OBJECT_NAME(ct.object_id), ct.start_lsn, \
               sys.fn_cdc_get_min_lsn(ct.capture_instance), CAST(ct.partition_switch AS int), \
               CASE WHEN EXISTS (SELECT 1 FROM sys.columns c WHERE c.object_id = ct.object_id \
               AND c.name = N'__$command_id') THEN 1 ELSE 0 END \
               FROM cdc.change_tables ct WHERE ct.source_object_id = OBJECT_ID(@P1) ORDER BY ct.start_lsn";
    let rows = all(session, sql, &[Param::Text(table.quoted())]).await?;
    let instances = rows
        .iter()
        .map(|row| {
            let name = given(text(row, 0)?)?.to_owned();
            if !flag(row, 5)? {
                return Err(ServerError::NoCommand(name));
            }
            Ok(Instance {
                name,
                change_table: given(text(row, 1)?)?.to_owned(),
                start: given(lsn(row, 2)?)?,
                lowest: lsn(row, 3)?,
                partition_switch: flag(row, 4)?,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if instances.is_empty() {
        return Err(ServerError::NoInstance {
            table: table.clone(),
            statement: table.enable(None),
        });
    }
    Ok(instances)
}

/// The columns of an instance, with the types that its change table has today. Computed columns are always NULL
/// there, so they are left out.
pub(super) async fn captured(
    session: &mut dyn Session,
    instance: &str,
) -> Result<Vec<Captured>, ServerError> {
    let sql = "SELECT cc.column_name, cc.column_ordinal, COALESCE(t.name, TYPE_NAME(c.user_type_id)), \
               CAST(c.precision AS int), CAST(c.scale AS int), \
               CASE WHEN c.max_length = -1 OR t.name IN (N'text', N'ntext', N'image') THEN 1 ELSE 0 END, \
               s.name, CASE WHEN k.column_id IS NULL THEN 0 ELSE 1 END \
               FROM cdc.change_tables ct \
               JOIN cdc.captured_columns cc ON cc.object_id = ct.object_id \
               JOIN sys.columns c ON c.object_id = ct.object_id AND c.name = cc.column_name \
               LEFT JOIN sys.types t ON t.user_type_id = c.system_type_id \
               LEFT JOIN sys.columns s ON s.object_id = ct.source_object_id AND s.column_id = cc.column_id \
               LEFT JOIN cdc.index_columns k ON k.object_id = ct.object_id AND k.column_id = cc.column_id \
               WHERE ct.capture_instance = @P1 AND COALESCE(cc.is_computed, 0) = 0 ORDER BY cc.column_ordinal";
    let rows = all(session, sql, &[Param::Text(instance.to_owned())]).await?;
    rows.iter()
        .map(|row| captured_column(row).map_err(ServerError::from))
        .collect()
}

fn captured_column(row: &Row) -> Result<Captured, QueryError> {
    const NUMBER: QueryError = QueryError::Answer("a column has no place or no size");
    let small = |at| u8::try_from(given(number(row, at)?)?).map_err(|_| NUMBER);
    let name = given(text(row, 0)?)?.to_owned();
    let kind = given(text(row, 2)?)?.to_owned();
    let ordinal = u32::try_from(given(number(row, 1)?)?).map_err(|_| NUMBER)?;
    let column = Kind::of(&kind, small(3)?, small(4)?)
        .filter(|kind| kind.data_type().is_some())
        .map(|kind| {
            Ok::<_, QueryError>(Column {
                name: name.clone(),
                ordinal,
                kind,
                key: flag(row, 7)?,
                large: flag(row, 5)?,
            })
        })
        .transpose()?;
    Ok(Captured {
        column,
        name,
        kind,
        today: text(row, 6)?.map(str::to_owned),
    })
}

/// The columns that the table's owner dropped, each with the commit from which on it is gone, the oldest first.
pub(super) async fn drops(
    session: &mut dyn Session,
    table: &TableName,
) -> Result<Vec<(String, CommitLsn)>, ServerError> {
    let sql = "SELECT ddl_command, ddl_lsn FROM cdc.ddl_history WHERE source_object_id = OBJECT_ID(@P1) \
               ORDER BY ddl_lsn";
    let rows = all(session, sql, &[Param::Text(table.quoted())]).await?;
    let mut drops = Vec::new();
    for row in &rows {
        let (Some(command), Some(at)) = (text(row, 0)?, lsn(row, 1)?) else {
            continue;
        };
        for column in dropped(command) {
            // The history has a row for each instance.
            if !drops.contains(&(column.clone(), at)) {
                drops.push((column, at));
            }
        }
    }
    Ok(drops)
}

/// What may go wrong later. `position` is what the stream has read, if it has started.
///
/// # Errors
/// [`ServerError`] when the server cannot be asked.
pub async fn warnings(
    session: &mut dyn Session,
    table: &TableName,
    position: Option<CommitLsn>,
) -> Result<Vec<ServerWarning>, ServerError> {
    let mut warnings = Vec::new();
    let instances = instances(session, table).await?;
    let Some(newest) = instances.last() else {
        return Ok(warnings);
    };
    if fork(session).await? == Fork::UNKNOWN {
        warnings.push(ServerWarning::NoFork);
    }
    if newest.partition_switch {
        warnings.push(ServerWarning::PartitionSwitch(table.clone()));
    }
    let columns = not_captured(session, table, &newest.name).await?;
    if !columns.is_empty() {
        // Two instances of a table must have different names.
        // A dropped instance leaves a gap in the numbers: take one that no instance has.
        let taken = |name: &str| instances.iter().any(|i| i.name.eq_ignore_ascii_case(name));
        let name = (instances.len() + 1..)
            .map(|n| format!("{}_{}_v{n}", table.schema, table.name))
            .find(|name| !taken(name))
            .unwrap_or_default();
        warnings.push(ServerWarning::NotCaptured {
            table: table.clone(),
            columns: columns.join(", "),
            statement: table.enable(Some(&name)),
        });
    }
    let last = last_commit(session).await?;
    if let Some(age) = age(session, last).await?
        && age > IDLE
    {
        warnings.push(ServerWarning::Idle(age));
    }
    if let Some(position) = position
        && position < last
        && let Some(age) = age(session, position).await?
    {
        let kept = retention(session).await?;
        if age >= kept / 2 {
            warnings.push(ServerWarning::Retention {
                table: table.clone(),
                age,
                kept,
            });
        }
    }
    Ok(warnings)
}

async fn not_captured(
    session: &mut dyn Session,
    table: &TableName,
    instance: &str,
) -> Result<Vec<String>, ServerError> {
    let sql = "SELECT s.name FROM sys.columns s WHERE s.object_id = OBJECT_ID(@P1) AND s.is_computed = 0 \
               AND s.column_id > (SELECT MAX(cc.column_id) FROM cdc.captured_columns cc \
               JOIN cdc.change_tables ct ON ct.object_id = cc.object_id WHERE ct.capture_instance = @P2) \
               ORDER BY s.column_id";
    let params = [
        Param::Text(table.quoted()),
        Param::Text(instance.to_owned()),
    ];
    let rows = all(session, sql, &params).await?;
    rows.iter()
        .map(|row| Ok(given(text(row, 0)?)?.to_owned()))
        .collect()
}

/// How long ago the last commit up to `at` was, by the server's clock.
async fn age(session: &mut dyn Session, at: CommitLsn) -> Result<Option<Duration>, QueryError> {
    let sql = "SELECT TOP (1) DATEDIFF_BIG(second, tran_end_time, GETDATE()) FROM cdc.lsn_time_mapping \
               WHERE start_lsn <= @P1 ORDER BY start_lsn DESC";
    let rows = all(session, sql, &[Param::Lsn(at)]).await?;
    let seconds = match rows.first() {
        Some(row) => number(row, 0)?,
        None => None,
    };
    Ok(seconds.map(|s| Duration::from_secs(u64::try_from(s).unwrap_or(0))))
}

/// How long the server keeps changes. The default when the user may not read the setting.
async fn retention(session: &mut dyn Session) -> Result<Duration, QueryError> {
    // The first is a server's or a managed instance's, the second Azure SQL Database's.
    for sql in [
        "SELECT CAST(retention AS bigint) FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N'cleanup'",
        "SELECT CAST(retention AS bigint) FROM cdc.cdc_jobs WHERE job_type = N'cleanup'",
    ] {
        let rows = match all(session, sql, &[]).await {
            Err(QueryError::Server(_)) => continue,
            rows => rows?,
        };
        if let Some(row) = rows.first()
            && let Some(minutes) = number(row, 0)?
        {
            let minutes = u64::try_from(minutes).unwrap_or(0);
            return Ok(Duration::from_secs(minutes.saturating_mul(60)));
        }
    }
    Ok(DEFAULT_RETENTION)
}

#[cfg(test)]
#[path = "checks_tests.rs"]
mod tests;
