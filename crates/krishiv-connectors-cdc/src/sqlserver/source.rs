// SPDX-License-Identifier: Apache-2.0
//! One table of a SQL Server as a stream source: its change table is asked for the commits after a position.
//!
//! The server keeps the changes itself, so there is no reader that runs on and nothing is stored here. A unit is
//! the range `(from, to]` of commits and can be read again for as long as the server keeps them.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivSqlserverCdcFailed,
    KrishivSqlserverCdcGap, KrishivSqlserverCdcSchemaChanged, KrishivSqlserverCdcTableStopped,
};
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use super::checks::{self, Captured, Instance, ServerError, TableName};
use super::columns::Column;
use super::feed::{Feed, Sender};
use super::position::{CommitLsn, Fork, Position};
use super::query::{self, Connect, Param, QueryError, Session};
use super::rows::{self, Batches, Changes, RowError};
use crate::spool::rows::{ColumnMapping, Fit, MappingError, Place, fit, is_reserved};

type Result<T, E = KrishivError> = std::result::Result<T, E>;

const SPLIT: &str = "0";
const UNIT_VERSION: u16 = 1;
/// How many of the last fields of a source's schema are not the table's.
const ADDED: usize = 3;
/// The rows that are counted for a limit that names only bytes.
const COUNTED_ROWS: i64 = 1_000_000;

/// Why a table's changes cannot be read.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SourceError {
    /// The server has deleted changes that were not read.
    #[error("table `{table}` was read up to {position}, but its changes start at {start}")]
    Gap {
        /// The table.
        table: TableName,
        /// The last commit that was read.
        position: CommitLsn,
        /// The first commit the server still has.
        start: CommitLsn,
    },
    /// The table has columns that the query does not read yet.
    #[error("table `{table}` has new columns after {position}: {columns}")]
    NewColumns {
        /// The table.
        table: TableName,
        /// The last commit with the old columns.
        position: CommitLsn,
        /// The new columns and their types.
        columns: String,
        /// What the query's next start reads.
        schema: SchemaRef,
    },
    /// Columns that the query reads are gone.
    #[error(
        "table `{table}` has no column {columns} after {position}: dropped or renamed (new columns: {new})"
    )]
    Gone {
        /// The table.
        table: TableName,
        /// The last commit with the columns.
        position: CommitLsn,
        /// The columns that are gone.
        columns: String,
        /// The columns that are new.
        new: String,
    },
    /// A mapped column is there again.
    #[error(
        "table `{table}` has column `{column}` and also `{target}`, which it is mapped to, after {position}"
    )]
    Both {
        /// The table.
        table: TableName,
        /// The last commit that was read.
        position: CommitLsn,
        /// The query's column.
        column: String,
        /// The column it is mapped to.
        target: String,
    },
    /// The column mapping is not one for this table.
    #[error("the column mapping of table `{table}`: {reason}")]
    Mapping {
        /// The table.
        table: TableName,
        /// The mapping as it was given.
        value: String,
        /// What is wrong with it.
        #[source]
        reason: MappingError,
    },
    /// A column has another type.
    #[error("column `{column}` of table `{table}` is {found} after {position}, not {expected}")]
    OtherType {
        /// The table.
        table: TableName,
        /// The last commit that was read.
        position: CommitLsn,
        /// The column.
        column: String,
        /// The type the query reads.
        expected: String,
        /// The type the table has.
        found: String,
    },
    /// The table's changes do not go on from the position.
    #[error("table `{table}` stopped after {position}: {reason}")]
    Stopped {
        /// The table.
        table: TableName,
        /// The last commit that was read.
        position: CommitLsn,
        /// Why.
        reason: String,
    },
    /// A check of the server failed, or a query did.
    #[error(transparent)]
    Server(#[from] ServerError),
    /// The rows cannot be read.
    #[error(transparent)]
    Rows(RowError),
    /// The task that reads the rows went away.
    #[error("the reader of the rows ended before the last row")]
    Ended,
    /// The engine asked for something the source never gave.
    #[error("the source was used wrongly: {0}")]
    Invalid(&'static str),
}

impl From<QueryError> for SourceError {
    fn from(error: QueryError) -> Self {
        Self::Server(ServerError::Query(error))
    }
}

impl SourceError {
    /// Whether the connection may be the reason, so that another one is worth a try.
    fn is_query(&self) -> bool {
        matches!(
            self,
            Self::Server(ServerError::Query(_)) | Self::Rows(RowError::Query(_))
        )
    }
}

/// An error with its causes. A cause that is already in the text is not said twice.
fn reason(error: &dyn Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        let more = error.to_string();
        if !text.contains(&more) {
            text = format!("{text}: {more}");
        }
        cause = error.source();
    }
    text
}

impl From<SourceError> for KrishivError {
    fn from(error: SourceError) -> Self {
        let changed = |table: TableName, position: CommitLsn, columns: String| {
            KrishivSqlserverCdcSchemaChanged {
                table: table.to_string(),
                position: position.to_string(),
                columns,
            }
            .into()
        };
        match error {
            SourceError::Gap {
                table,
                position,
                start,
            } => KrishivSqlserverCdcGap {
                table: table.to_string(),
                position: position.to_string(),
                start: start.to_string(),
            }
            .into(),
            SourceError::NewColumns {
                table,
                position,
                columns,
                ..
            } => changed(table, position, columns),
            SourceError::Gone {
                table,
                position,
                columns,
                new,
            } => {
                let columns = format!("{columns} dropped or renamed (new columns: {new})");
                changed(table, position, columns)
            }
            SourceError::Both {
                table,
                position,
                column,
                target,
            } => {
                let columns = format!("{column} is there again and is mapped to {target}");
                changed(table, position, columns)
            }
            SourceError::OtherType {
                table,
                position,
                column,
                expected,
                found,
            } => {
                let columns = format!("{column} {found} (the query reads {expected})");
                changed(table, position, columns)
            }
            SourceError::Stopped {
                table,
                position,
                reason,
            } => KrishivSqlserverCdcTableStopped {
                table: table.to_string(),
                position: position.to_string(),
                reason,
            }
            .into(),
            SourceError::Mapping {
                table,
                value,
                reason,
            } => KrishivInvalidFormatOptionValue {
                value: format!("'{value}'"),
                option: "\"columnMapping\"".to_owned(),
                format: "\"sqlserver-cdc\"".to_owned(),
                reason: format!("table `{table}`: {reason}"),
            }
            .into(),
            SourceError::Invalid(message) => InternalError {
                message: message.to_owned(),
            }
            .into(),
            other => KrishivSqlserverCdcFailed {
                reason: reason(&other),
            }
            .into(),
        }
    }
}

/// The columns that a new query of `table` reads: those of its newest capture instance that the table still has.
///
/// # Errors
/// The table has no capture instance, or a column of a type that cannot be read.
pub async fn table_schema(
    connect: &dyn Connect,
    table: &TableName,
) -> Result<SchemaRef, SourceError> {
    let mut session = connect.connect().await?;
    let (_, columns) = newest(session.as_mut(), table).await?;
    let fields: Vec<FieldRef> = columns.iter().filter_map(Column::field).collect();
    Ok(rows::schema(&fields))
}

/// The newest capture instance and its columns that the table still has.
pub(super) async fn newest(
    session: &mut dyn Session,
    table: &TableName,
) -> Result<(Instance, Vec<Column>), SourceError> {
    let mut instances = checks::instances(session, table).await?;
    let Some(instance) = instances.pop() else {
        return Err(QueryError::Answer("the table has no capture instance").into());
    };
    let captured = checks::captured(session, &instance.name).await?;
    let mut columns = Vec::with_capacity(captured.len());
    for column in captured
        .iter()
        .filter(|c| c.today.as_ref() == Some(&c.name))
    {
        columns.push(column.readable(table)?.clone());
    }
    unreserved(table, &columns)?;
    Ok((instance, columns))
}

/// Refuses a column that would be taken for one of those that the source adds.
fn unreserved(table: &TableName, columns: &[Column]) -> Result<(), ServerError> {
    match columns.iter().find(|c| is_reserved(&c.name)) {
        Some(column) => Err(ServerError::ReservedName {
            table: table.clone(),
            column: column.name.clone(),
        }),
        None => Ok(()),
    }
}

/// A range of commits of one capture instance, and which of its columns make the query's.
#[derive(Debug, Serialize, Deserialize)]
struct Unit {
    from: CommitLsn,
    to: CommitLsn,
    fork: [u8; 16],
    table: TableName,
    instance: String,
    change_table: String,
    columns: Vec<Column>,
    values: Vec<Option<usize>>,
}

/// What the server has for the query after a position.
struct Look {
    /// The last commit that can be read now, from this instance with these columns.
    to: CommitLsn,
    fork: Fork,
    instance: Instance,
    columns: Vec<Column>,
    /// For each of the query's own columns, its place in `columns`; `None` is NULL.
    values: Vec<Option<usize>>,
}

/// The changes of one table.
pub struct SqlServerSource {
    id: SourceId,
    connect: Arc<dyn Connect>,
    table: TableName,
    schema: SchemaRef,
    mapping: ColumnMapping,
    start: Option<SourceOffset>,
    /// The connection of the last question. It is out of its place while it is used, so that one whose question
    /// was given up is not used again.
    session: Mutex<Option<Box<dyn Session>>>,
}

impl fmt::Debug for SqlServerSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlServerSource")
            .field("id", &self.id)
            .field("table", &self.table)
            .finish_non_exhaustive()
    }
}

impl SqlServerSource {
    /// The changes of `table` with the columns of `schema`, which is [`table_schema`]'s answer when the query was
    /// new. `start` is the position of the target's last commit or of the first copy; without it the stream begins
    /// with the changes from now on.
    #[must_use]
    pub fn new(
        id: SourceId,
        connect: Arc<dyn Connect>,
        table: TableName,
        schema: SchemaRef,
        start: Option<SourceOffset>,
    ) -> Self {
        Self {
            id,
            connect,
            table,
            schema,
            mapping: ColumnMapping::default(),
            start,
            session: Mutex::new(None),
        }
    }

    /// Says where the values of dropped or renamed columns are now.
    ///
    /// # Errors
    /// The mapping names a column that the query does not have, or one column twice.
    pub fn with_columns(
        mut self,
        columns: BTreeMap<String, Option<String>>,
    ) -> Result<Self, SourceError> {
        let value = serde_json::to_string(&columns).unwrap_or_default();
        self.mapping =
            ColumnMapping::new(columns, &self.schema).map_err(|reason| SourceError::Mapping {
                table: self.table.clone(),
                value,
                reason,
            })?;
        Ok(self)
    }

    /// The columns that a query started again at `offset` reads: its own, and those that are new there.
    ///
    /// # Errors
    /// The server cannot be asked. What stops the table is told when it is read, not here.
    pub async fn next_schema(&self, offset: &SourceOffset) -> Result<SchemaRef> {
        match self.look(decode(offset)?, None).await {
            Err(SourceError::NewColumns { schema, .. }) => Ok(schema),
            Err(error) if error.is_query() => Err(error.into()),
            _ => Ok(self.schema()),
        }
    }

    /// Looks what comes after `from`: with the connection that is open, and once more with a new one when a query
    /// failed.
    async fn look(&self, from: Position, limit: Option<&ReadLimit>) -> Result<Look, SourceError> {
        let mut kept = self.session.lock().await;
        if let Some(mut session) = kept.take() {
            let look = self.look_with(session.as_mut(), from, limit).await;
            if !matches!(&look, Err(error) if error.is_query()) {
                *kept = Some(session);
                return look;
            }
        }
        let mut session = self.connect.connect().await?;
        let look = self.look_with(session.as_mut(), from, limit).await;
        if !matches!(&look, Err(error) if error.is_query()) {
            *kept = Some(session);
        }
        look
    }

    async fn look_with(
        &self,
        session: &mut dyn Session,
        from: Position,
        limit: Option<&ReadLimit>,
    ) -> Result<Look, SourceError> {
        // Asked first: whatever is found out later is then true for every commit up to it.
        let last = checks::last_commit(session).await?;
        let fork = checks::fork(session).await?;
        if from.fork.differs(fork) {
            let reason =
                "the database was restored, or another server took over: its log is another one";
            return Err(stopped(&self.table, from.lsn, reason));
        }
        let fork = if fork == Fork::UNKNOWN {
            from.fork
        } else {
            fork
        };
        let instances = checks::instances(session, &self.table).await?;
        let mut to = last;
        if from.lsn > last {
            // Right after change capture was turned on, the log's last commit is before the instance's start.
            if !instances.iter().any(|i| i.start.prev() == from.lsn) {
                let reason = format!("the server's last commit is {last}, which is before it");
                return Err(stopped(&self.table, from.lsn, reason));
            }
            to = from.lsn;
        }
        let instance = pick(&instances, from.lsn)
            .ok_or(QueryError::Answer("the table has no capture instance"))?;
        kept(&self.table, instance, from.lsn)?;
        let after = instance.start.max(from.lsn);
        if let Some(newer) = instances.iter().find(|i| i.start > after) {
            // Up to its start, the older instance has every change; after it, the newer one.
            to = to.min(newer.start);
        }
        let captured = checks::captured(session, &instance.name).await?;
        let drops = if captured.iter().any(|c| c.today.is_none()) {
            checks::drops(session, &self.table).await?
        } else {
            Vec::new()
        };
        let (present, end) = self.present(&captured, &drops, instance.start, from.lsn)?;
        to = end.map_or(to, |end| to.min(end));
        let (columns, values) = self.select(&present, from.lsn)?;
        let instance = instance.clone();
        if let Some(limit) = limit
            && to > from.lsn
        {
            to = limited(
                session,
                &instance.change_table,
                &columns,
                from.lsn,
                to,
                limit,
            )
            .await?;
        }
        Ok(Look {
            to,
            fork,
            instance,
            columns,
            values,
        })
    }

    /// The captured columns that the table has right after `from`, and the last commit before one of them goes.
    fn present(
        &self,
        captured: &[Captured],
        drops: &[(String, CommitLsn)],
        start: CommitLsn,
        from: CommitLsn,
    ) -> Result<(Vec<Column>, Option<CommitLsn>), SourceError> {
        let mut present = Vec::with_capacity(captured.len());
        let mut end: Option<CommitLsn> = None;
        for column in captured {
            if column.today.is_none() {
                // The statement may spell the name in another case, which only tells columns apart in some
                // collations.
                let lower = column.name.to_lowercase();
                let alone = captured
                    .iter()
                    .filter(|c| c.name.to_lowercase() == lower)
                    .count()
                    == 1;
                let drop = drops.iter().find(|(name, at)| {
                    *at > start && (*name == column.name || alone && name.to_lowercase() == lower)
                });
                match drop {
                    Some((_, at)) if *at > from.next() => {
                        end = Some(end.map_or(at.prev(), |end| end.min(at.prev())));
                    }
                    // The capture job has not come to the statement yet.
                    None if self.wants(&column.name) => {
                        return Err(ServerError::Pending {
                            table: self.table.clone(),
                            column: column.name.clone(),
                        }
                        .into());
                    }
                    _ => continue,
                }
            } else if column.today.as_ref() != Some(&column.name) {
                continue;
            }
            present.push(column.readable(&self.table)?.clone());
        }
        unreserved(&self.table, &present)?;
        Ok((present, end))
    }

    /// Whether the query reads a column called `name`, by itself or through the mapping.
    fn wants(&self, name: &str) -> bool {
        let file: [FieldRef; 1] = [Arc::new(Field::new(name, DataType::Null, true))];
        let mut own = own(&self.schema).iter();
        own.any(|field| matches!(self.mapping.place(field.name(), &file), Place::At(_)))
    }

    /// Those of `present` that the query needs (its own columns and the key), and where each of its columns is.
    fn select(
        &self,
        present: &[Column],
        position: CommitLsn,
    ) -> Result<(Vec<Column>, Vec<Option<usize>>), SourceError> {
        let table = || self.table.clone();
        let fields: Vec<FieldRef> = present.iter().filter_map(Column::field).collect();
        match fit(&rows::schema(&fields), &self.schema, &self.mapping) {
            Fit::Fits => {}
            Fit::NewColumns(schema) => {
                let new = |field: &&FieldRef| self.schema.field_with_name(field.name()).is_err();
                return Err(SourceError::NewColumns {
                    table: table(),
                    position,
                    columns: list(schema.fields().iter().filter(new)),
                    schema,
                });
            }
            Fit::Gone { columns, new } => {
                return Err(SourceError::Gone {
                    table: table(),
                    position,
                    columns: columns.join(", "),
                    new: list(new.iter()),
                });
            }
            Fit::Both { column, target } => {
                return Err(SourceError::Both {
                    table: table(),
                    position,
                    column,
                    target,
                });
            }
            Fit::OtherType {
                column,
                file,
                query,
            } => {
                return Err(SourceError::OtherType {
                    table: table(),
                    position,
                    column,
                    expected: query,
                    found: file,
                });
            }
        }
        let places: Vec<Option<usize>> = own(&self.schema)
            .iter()
            .map(|field| match self.mapping.place(field.name(), &fields) {
                Place::At(at) => Some(at),
                _ => None,
            })
            .collect();
        let mut columns = Vec::new();
        let mut moved = vec![None; present.len()];
        for (at, column) in present.iter().enumerate() {
            if column.key || places.contains(&Some(at)) {
                moved[at] = Some(columns.len());
                columns.push(column.clone());
            }
        }
        let values = places
            .into_iter()
            .map(|place| place.and_then(|at| moved.get(at).copied().flatten()))
            .collect();
        Ok((columns, values))
    }

    async fn first(&self) -> Result<Position, SourceError> {
        let mut session = self.connect.connect().await?;
        let lsn = checks::last_commit(session.as_mut()).await?;
        let instances = checks::instances(session.as_mut(), &self.table).await?;
        let start = instances.first().map_or(lsn, |i| i.start.prev());
        let fork = checks::fork(session.as_mut()).await?;
        *self.session.lock().await = Some(session);
        Ok(Position {
            lsn: lsn.max(start),
            fork,
        })
    }

    async fn latest(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
        limit: &ReadLimit,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let mut ends = BTreeMap::new();
        for (split, offset) in start {
            check_split(split)?;
            let from = decode(offset)?;
            let look = self.look(from, Some(limit)).await?;
            let to = Position {
                lsn: look.to.max(from.lsn),
                fork: look.fork,
            };
            ends.insert(split.clone(), to.encode());
        }
        Ok(ends)
    }

    async fn units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> Result<Vec<ReadUnit>> {
        check_split(&split)?;
        let to = to.ok_or(SourceError::Invalid("it has no unbounded read"))?;
        let (from, to) = (decode(&from)?, decode(&to)?);
        if to.lsn <= from.lsn {
            return Ok(Vec::new());
        }
        let look = self.look(from, None).await?;
        if to.lsn > look.to {
            // The range was planned by an earlier start; since then a column went, or an instance was made whose
            // start is inside it.
            let reason = format!(
                "its columns changed after {}, inside a range that was planned to {}",
                look.to, to.lsn
            );
            return Err(stopped(&self.table, from.lsn, reason).into());
        }
        let unit = Unit {
            from: from.lsn,
            to: to.lsn,
            fork: to.fork.0,
            table: self.table.clone(),
            instance: look.instance.name,
            change_table: look.instance.change_table,
            columns: look.columns,
            values: look.values,
        };
        let descriptor = serde_json::to_vec(&unit)
            .map_err(|_| SourceError::Invalid("a unit could not be written"))?;
        Ok(vec![ReadUnit {
            split,
            index: 0,
            version: UNIT_VERSION,
            descriptor: descriptor.into(),
        }])
    }
}

impl StreamSource for SqlServerSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        ready(Ok(vec![SplitId::new(SPLIT)])).boxed()
    }

    fn initial_offset(
        &self,
        split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        async move {
            check_split(&split)?;
            match &self.start {
                Some(start) => Ok(start.clone()),
                None => Ok(self.first().await?.encode()),
            }
        }
        .boxed()
    }

    /// `MaxRows` and `MaxBytes` end a range after a whole transaction; the first one is read whatever its size.
    /// `MaxFiles` says nothing here.
    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        self.latest(start, limit).boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        self.units(split, from, to).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        ready(open_unit(Arc::clone(&self.connect), self.schema(), &unit)).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(SourceError::Invalid("it does not run in the continuous profile").into())
    }

    /// Nothing to do: the server deletes changes by their age alone.
    fn committed<'a>(
        &'a self,
        _offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}

/// Reads one unit of a [`SqlServerSource`], on any machine that can connect.
///
/// # Errors
/// The unit is not one of this version. A failed query is told by the reader.
pub fn open_unit(
    connect: Arc<dyn Connect>,
    schema: SchemaRef,
    unit: &ReadUnit,
) -> Result<Box<dyn SplitReader>> {
    let unit: Unit = (unit.version == UNIT_VERSION)
        .then(|| serde_json::from_slice(&unit.descriptor).ok())
        .flatten()
        .ok_or(SourceError::Invalid("this is not one of its read units"))?;
    let fork = Fork(unit.fork);
    let position = |lsn| Position { lsn, fork }.encode();
    Ok(Box::new(UnitReader {
        position: position(unit.from),
        to: position(unit.to),
        feed: Feed::start(|rows| read(connect, schema, unit, rows)),
    }))
}

async fn read(
    connect: Arc<dyn Connect>,
    schema: SchemaRef,
    unit: Unit,
    to: Sender,
) -> Result<(), SourceError> {
    let failed = SourceError::Rows;
    let batches = Batches::new(schema, &unit.columns, unit.values.clone()).map_err(failed)?;
    let mut changes = Changes::new(unit.columns.clone(), batches);
    let sql = rows::changes_sql(&unit.change_table, &unit.columns);
    let params = [Param::Lsn(unit.from), Param::Lsn(unit.to)];
    let mut session = connect.connect().await?;
    // The unit's positions belong to one history of the database, and this is a new connection.
    same_fork(session.as_mut(), &unit).await?;
    {
        let mut answer = session.query(&sql, &params).await?;
        while let Some(row) = query::next(&mut answer).await? {
            if !to.send(changes.push(&row).map_err(failed)?).await {
                return Ok(());
            }
        }
    }
    // Rows that the server deleted while it answered are missing without an error, so the end counts only after this.
    let instances = checks::instances(session.as_mut(), &unit.table).await?;
    let Some(instance) = instances.iter().find(|i| i.name == unit.instance) else {
        let reason = "its capture instance was dropped while it was read";
        return Err(stopped(&unit.table, unit.from, reason));
    };
    kept(&unit.table, instance, unit.from)?;
    same_fork(session.as_mut(), &unit).await?;
    to.send(changes.end().map_err(failed)?).await;
    Ok(())
}

async fn same_fork(session: &mut dyn Session, unit: &Unit) -> Result<(), SourceError> {
    if Fork(unit.fork).differs(checks::fork(session).await?) {
        let reason =
            "the database was restored, or another server took over: its log is another one";
        return Err(stopped(&unit.table, unit.from, reason));
    }
    Ok(())
}

struct UnitReader {
    feed: Feed,
    position: SourceOffset,
    to: SourceOffset,
}

impl fmt::Debug for UnitReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnitReader")
            .field("to", &self.to)
            .finish_non_exhaustive()
    }
}

impl SplitReader for UnitReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        async {
            Ok(match self.feed.next().await? {
                Some(rows) => SplitEvent::Data(Batch::new(rows)),
                None => {
                    self.position = self.to.clone();
                    SplitEvent::End
                }
            })
        }
        .boxed()
    }

    fn position(&self) -> SourceOffset {
        self.position.clone()
    }
}

/// The instance that has the changes after `from`: the newest that had started by then, else the oldest.
fn pick(instances: &[Instance], from: CommitLsn) -> Option<&Instance> {
    let started = instances.iter().rev().find(|i| i.start <= from);
    started.or_else(|| instances.first())
}

/// Checks that the server still has every change after `from`.
fn kept(table: &TableName, instance: &Instance, from: CommitLsn) -> Result<(), SourceError> {
    match instance.lowest {
        None => Err(stopped(
            table,
            from,
            format!(
                "capture instance `{}` is gone, or this login may not read it",
                instance.name
            ),
        )),
        Some(lowest) if lowest > from.next() => Err(SourceError::Gap {
            table: table.clone(),
            position: from,
            start: lowest,
        }),
        Some(_) => Ok(()),
    }
}

/// The rows and bytes that `limit` allows, when it says something about them.
fn bounds(limit: &ReadLimit) -> (Option<i64>, Option<i64>) {
    if limit.reads_all() {
        return (None, None);
    }
    let most = |n: u64| Some(i64::try_from(n).unwrap_or(i64::MAX - 1).min(i64::MAX - 1));
    let less = |a: Option<i64>, b: Option<i64>| match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    match limit {
        ReadLimit::MaxRows(rows) => (most(*rows), None),
        ReadLimit::MaxBytes(bytes) => (Some(COUNTED_ROWS), most(*bytes)),
        ReadLimit::Composite(limits) => limits.iter().map(bounds).fold((None, None), |all, one| {
            (less(all.0, one.0), less(all.1, one.1))
        }),
        // The change sources have no limit option of their own, and a change table has no files to count.
        ReadLimit::SourceDefault | ReadLimit::All | ReadLimit::MaxFiles(_) => (None, None),
    }
}

/// The statement that finds the end of a limited range. Its answer: the first commit, the last whose transactions
/// up to it are within the limits, and the rows and bytes that it counted.
fn limit_sql(change_table: &str, columns: &[Column]) -> String {
    use fmt::Write as _;
    let mut bytes = String::from("CAST(0 AS bigint)");
    for column in columns {
        let name = query::quoted(&column.name);
        // Writing to a string does not fail.
        let _ = write!(bytes, " + ISNULL(CAST(DATALENGTH(t.{name}) AS bigint), 0)");
    }
    let table = query::quoted(change_table);
    format!(
        "WITH r AS (SELECT TOP (@P3 + 1) t.[__$start_lsn] l, {bytes} b FROM [cdc].{table} t \
         WHERE t.[__$start_lsn] > @P1 AND t.[__$start_lsn] <= @P2 AND t.[__$operation] <> 3 \
         ORDER BY t.[__$start_lsn]), \
         g AS (SELECT l, COUNT_BIG(*) n, SUM(b) b FROM r GROUP BY l), \
         s AS (SELECT l, SUM(n) OVER (ORDER BY l ROWS UNBOUNDED PRECEDING) n, \
         SUM(b) OVER (ORDER BY l ROWS UNBOUNDED PRECEDING) b FROM g) \
         SELECT MIN(l), MAX(CASE WHEN n <= @P3 AND b <= @P4 THEN l END), \
         CAST(MAX(n) AS bigint), CAST(MAX(b) AS bigint) FROM s"
    )
}

/// The last commit up to `to` that `limit` allows.
async fn limited(
    session: &mut dyn Session,
    change_table: &str,
    columns: &[Column],
    from: CommitLsn,
    to: CommitLsn,
    limit: &ReadLimit,
) -> Result<CommitLsn, SourceError> {
    let (rows, bytes) = match bounds(limit) {
        (None, None) => return Ok(to),
        (rows, bytes) => (rows.unwrap_or(COUNTED_ROWS), bytes.unwrap_or(i64::MAX)),
    };
    let sql = limit_sql(change_table, columns);
    let params = [
        Param::Lsn(from),
        Param::Lsn(to),
        Param::Int(rows),
        Param::Int(bytes),
    ];
    let answer = query::all(session, &sql, &params).await?;
    let row = query::given(answer.first())?;
    let Some(first) = query::lsn(row, 0)? else {
        return Ok(to);
    };
    let counted = (query::number(row, 2)?, query::number(row, 3)?);
    if counted.0.is_some_and(|n| n <= rows) && counted.1.is_some_and(|n| n <= bytes) {
        return Ok(to);
    }
    Ok(query::lsn(row, 1)?.unwrap_or(first))
}

/// The query's fields without the three that the source adds.
fn own(schema: &SchemaRef) -> &[FieldRef] {
    let fields = schema.fields();
    fields
        .get(..fields.len().saturating_sub(ADDED))
        .unwrap_or_default()
}

fn list<'a>(fields: impl Iterator<Item = &'a FieldRef>) -> String {
    let fields: Vec<String> = fields
        .map(|field| format!("{} {}", field.name(), field.data_type()))
        .collect();
    fields.join(", ")
}

fn stopped(table: &TableName, position: CommitLsn, reason: impl Into<String>) -> SourceError {
    SourceError::Stopped {
        table: table.clone(),
        position,
        reason: reason.into(),
    }
}

fn check_split(split: &SplitId) -> Result<(), SourceError> {
    if *split == SplitId::new(SPLIT) {
        Ok(())
    } else {
        Err(SourceError::Invalid("it has one split, `0`"))
    }
}

fn decode(offset: &SourceOffset) -> Result<Position, SourceError> {
    Position::decode(offset).map_err(|_| SourceError::Invalid("this is not one of its offsets"))
}

#[cfg(test)]
#[path = "source_tests.rs"]
mod tests;
