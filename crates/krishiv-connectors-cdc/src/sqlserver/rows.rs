// SPDX-License-Identifier: Apache-2.0
//! Rows of a change table, and of a copy, as Arrow rows with `_change_type`, `_sequence` and `_unchanged`.
//!
//! `_sequence` has the commit's LSN and a `change_lsn` that orders the changes inside the commit, both as bytes: the
//! server's LSNs do not fit a number. The bytes compare as the server orders them. A copied row has the position of
//! the copy and an empty `change_lsn`, so it comes before every change after the copy.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryViewBuilder, ListBuilder, StringViewBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType as ArrowType, Field, FieldRef, Fields, Schema, SchemaRef};
use krishiv_types::arrow::TIMESTAMP_ARROW_TIME_ZONE;
use krishiv_types::{ArrayType, DataType};
use tiberius::Row;

use super::columns::{Cell, Column, ColumnBuilder, Kind, read, select_list};
use super::position::CommitLsn;
use super::query::{QueryError, bytes, given, lsn, number, quoted};
use crate::spool::rows::{CHANGE_LSN, CHANGE_TYPE, COMMIT_LSN, COMMIT_TS, SEQUENCE, UNCHANGED};

/// The rows of one batch.
const BATCH_ROWS: usize = 8192;
/// The size of a batch's values after which it is given on.
const BATCH_BYTES: usize = 8 << 20;
/// The columns before the table's own in the answer to [`changes_sql`].
const LEADING: usize = 6;

/// A row cannot be given on.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RowError {
    /// The server's answer was not read.
    #[error(transparent)]
    Query(#[from] QueryError),
    /// The change table does not have the form that the server's documentation gives.
    #[error("the change table cannot be read: {0}")]
    Damaged(&'static str),
    /// A row got another key, and the server left out a large value.
    #[error(
        "an update changed the key of a row, or the table has no key, and SQL Server does not give the value of \
         the column `{0}` that the update left as it was"
    )]
    Untouched(String),
    /// A value does not fit its column.
    #[error("a value of the column `{0}` does not fit its type")]
    Value(String),
    /// A batch could not be made.
    #[error("a batch of rows could not be made")]
    Arrow,
}

/// The schema of a table whose own columns are `own`.
#[must_use]
pub fn schema(own: &[FieldRef]) -> SchemaRef {
    let sequence = Fields::from(vec![
        DataType::Binary.to_arrow_field(COMMIT_LSN, false),
        DataType::Binary.to_arrow_field(CHANGE_LSN, false),
        DataType::Timestamp.to_arrow_field(COMMIT_TS, false),
    ]);
    let unchanged = DataType::Array(Arc::new(ArrayType::new(DataType::String, false)));
    let added = [
        DataType::String.to_arrow_field(CHANGE_TYPE, false),
        Field::new(SEQUENCE, ArrowType::Struct(sequence), false),
        unchanged.to_arrow_field(UNCHANGED, false),
    ];
    let fields = own.iter().cloned().chain(added.into_iter().map(Arc::new));
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

/// The statement that reads the changes of `change_table` after the commit `@P1`, up to and including `@P2`.
pub(super) fn changes_sql(change_table: &str, columns: &[Column]) -> String {
    format!(
        "SELECT t.[__$start_lsn], t.[__$command_id], t.[__$seqval], t.[__$operation], t.[__$update_mask], \
         {}{} FROM [cdc].{} t \
         LEFT JOIN [cdc].[lsn_time_mapping] m ON m.start_lsn = t.[__$start_lsn] \
         WHERE t.[__$start_lsn] > @P1 AND t.[__$start_lsn] <= @P2 \
         ORDER BY t.[__$start_lsn], t.[__$command_id], t.[__$seqval], t.[__$operation]",
        utc("m.tran_end_time"),
        select_list("t", columns),
        quoted(change_table),
    )
}

/// The expression for a time that the server wrote with its own clock, in UTC. It uses the offset the server has now:
/// times from before a change to or from summer time are an hour off, so they never order anything.
pub(super) fn utc(time: &str) -> String {
    format!(
        "CONVERT(datetime2(3), SWITCHOFFSET(TODATETIMEOFFSET({time}, DATEPART(tz, SYSDATETIMEOFFSET())), '+00:00'))"
    )
}

/// Collects rows into batches.
pub(super) struct Batches {
    schema: SchemaRef,
    /// Where each of the query's columns is among the columns read; `None` is NULL.
    from: Vec<Option<usize>>,
    own: Vec<ColumnBuilder>,
    change_type: StringViewBuilder,
    commit: BinaryViewBuilder,
    change: BinaryViewBuilder,
    time: TimestampMicrosecondBuilder,
    unchanged: ListBuilder<StringViewBuilder>,
    rows: usize,
    bytes: usize,
}

/// The place of a row in the order of all rows.
#[derive(Clone, Copy)]
pub(super) struct Place<'a> {
    pub(super) commit: CommitLsn,
    pub(super) change: &'a [u8],
    /// Microseconds since 1970.
    pub(super) time: i64,
}

impl Batches {
    /// For the query's `schema`, whose own columns have the values at `from` among `columns`. A column without values
    /// is NULL in every row.
    pub(super) fn new(
        schema: SchemaRef,
        columns: &[Column],
        from: Vec<Option<usize>>,
    ) -> Result<Self, RowError> {
        const TABLE: RowError = RowError::Damaged("its columns are not the query's");
        if schema.fields().len() != from.len() + 3 {
            return Err(TABLE);
        }
        let own = from
            .iter()
            .zip(schema.fields())
            .map(|(at, field)| {
                let kind = match at {
                    Some(at) => columns.get(*at).ok_or(TABLE)?.kind,
                    None => kind_of(field).ok_or(TABLE)?,
                };
                ColumnBuilder::new(kind).ok_or(TABLE)
            })
            .collect::<Result<_, _>>()?;
        let element = Arc::new(DataType::String.to_arrow_field("element", false));
        Ok(Self {
            schema,
            from,
            own,
            change_type: StringViewBuilder::new().with_deduplicate_strings(),
            commit: BinaryViewBuilder::new(),
            change: BinaryViewBuilder::new(),
            time: TimestampMicrosecondBuilder::new().with_timezone(TIMESTAMP_ARROW_TIME_ZONE),
            unchanged: ListBuilder::new(StringViewBuilder::new()).with_field(element),
            rows: 0,
            bytes: 0,
        })
    }

    /// Adds a row. `unsent` tells of a column whether the server left its value out.
    pub(super) fn add(
        &mut self,
        change_type: &'static str,
        cells: &[Cell],
        place: Place<'_>,
        unsent: impl Fn(usize) -> bool,
    ) -> Result<(), RowError> {
        for ((at, builder), field) in self
            .from
            .iter()
            .zip(&mut self.own)
            .zip(self.schema.fields())
        {
            let cell = at.map_or(Some(&Cell::Null), |at| cells.get(at));
            if !cell.is_some_and(|cell| builder.append(cell)) {
                return Err(RowError::Value(field.name().clone()));
            }
            if at.is_some_and(&unsent) {
                self.unchanged.values().append_value(field.name());
            }
        }
        self.unchanged.append(true);
        self.change_type.append_value(change_type);
        self.commit.append_value(place.commit.0);
        self.change.append_value(place.change);
        self.time.append_value(place.time);
        self.rows += 1;
        self.bytes = self
            .bytes
            .saturating_add(cells.iter().map(Cell::size).sum::<usize>());
        Ok(())
    }

    /// Whether the batch is large enough to give on.
    pub(super) fn full(&self) -> bool {
        self.rows >= BATCH_ROWS || self.bytes >= BATCH_BYTES
    }

    /// The rows since the last batch, if there are any.
    pub(super) fn take(&mut self) -> Result<Option<RecordBatch>, RowError> {
        if self.rows == 0 {
            return Ok(None);
        }
        self.rows = 0;
        self.bytes = 0;
        let sequence_type = self
            .schema
            .field_with_name(SEQUENCE)
            .map_err(|_| RowError::Arrow)?
            .data_type();
        let ArrowType::Struct(fields) = sequence_type else {
            return Err(RowError::Arrow);
        };
        let sequence: Vec<ArrayRef> = vec![
            Arc::new(self.commit.finish()),
            Arc::new(self.change.finish()),
            Arc::new(self.time.finish()),
        ];
        let sequence =
            StructArray::try_new(fields.clone(), sequence, None).map_err(|_| RowError::Arrow)?;
        let mut columns: Vec<ArrayRef> = self.own.iter_mut().map(ColumnBuilder::finish).collect();
        columns.push(Arc::new(self.change_type.finish()));
        columns.push(Arc::new(sequence));
        columns.push(Arc::new(self.unchanged.finish()));
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
            .map(Some)
            .map_err(|_| RowError::Arrow)
    }
}

/// A kind with the type of a query's column that has no values.
fn kind_of(field: &Field) -> Option<Kind> {
    if let ArrowType::Decimal128(precision, scale) = field.data_type() {
        return Some(Kind::Decimal {
            precision: *precision,
            scale: u8::try_from(*scale).ok()?,
            money: false,
        });
    }
    [
        Kind::Short,
        Kind::Int,
        Kind::Long,
        Kind::Bool,
        Kind::Float,
        Kind::Double,
        Kind::Date,
        Kind::DateTime(None),
        Kind::Instant,
        Kind::Text,
        Kind::Bytes,
    ]
    .into_iter()
    .find(|kind| {
        kind.data_type()
            .is_some_and(|own| own.to_arrow() == *field.data_type())
    })
}

/// One row of a change table.
struct Change {
    commit: CommitLsn,
    /// Command, sequence value and operation, each with its highest byte first.
    order: [u8; ORDER],
    operation: u8,
    mask: Vec<u8>,
    time: i64,
    cells: Vec<Cell>,
}

const ORDER: usize = 15;

/// Makes rows of the changes, in the order of [`changes_sql`].
pub(super) struct Changes {
    columns: Vec<Column>,
    batches: Batches,
    /// An update's row as it was, until the row as it is comes.
    before: Option<Change>,
}

impl Changes {
    pub(super) fn new(columns: Vec<Column>, batches: Batches) -> Self {
        Self {
            columns,
            batches,
            before: None,
        }
    }

    /// Adds a row of the answer. Gives a batch when there is enough for one.
    pub(super) fn push(&mut self, row: &Row) -> Result<Option<RecordBatch>, RowError> {
        let change = self.read(row)?;
        match (change.operation, self.before.take()) {
            (1, None) => {
                let unsent = |at: usize| {
                    self.columns.get(at).is_some_and(|c| c.large)
                        && change.cells.get(at) == Some(&Cell::Null)
                };
                self.batches
                    .add("delete", &change.cells, change.place(), unsent)?;
            }
            (2, None) => {
                self.batches
                    .add("insert", &change.cells, change.place(), |_| false)?;
            }
            (3, None) => {
                self.before = Some(change);
                return Ok(None);
            }
            (4, Some(before)) if before.is_same_update(&change) => self.update(&before, &change)?,
            _ => return Err(RowError::Damaged("an update has not both of its rows")),
        }
        if self.batches.full() {
            self.batches.take()
        } else {
            Ok(None)
        }
    }

    /// The last batch, after the last row.
    pub(super) fn end(&mut self) -> Result<Option<RecordBatch>, RowError> {
        if self.before.is_some() {
            return Err(RowError::Damaged("an update has not both of its rows"));
        }
        self.batches.take()
    }

    fn update(&mut self, before: &Change, after: &Change) -> Result<(), RowError> {
        let columns = &self.columns;
        let unsent = |at: usize| {
            columns.get(at).is_some_and(|column| {
                column.large
                    && after.cells.get(at) == Some(&Cell::Null)
                    && !after.touched(column.ordinal)
            })
        };
        let mut keys = columns
            .iter()
            .enumerate()
            .filter(|(_, column)| column.key)
            .peekable();
        let same_row = keys.peek().is_some()
            && keys.all(|(at, _)| before.cells.get(at) == after.cells.get(at));
        if same_row {
            return self
                .batches
                .add("update_postimage", &after.cells, after.place(), unsent);
        }
        // The row under its new key would lack the value.
        if let Some(at) = self.batches.from.iter().flatten().find(|at| unsent(**at)) {
            let name = columns.get(*at).map(|column| column.name.clone());
            return Err(RowError::Untouched(name.unwrap_or_default()));
        }
        let unsent = |at: usize| {
            columns.get(at).is_some_and(|c| c.large) && before.cells.get(at) == Some(&Cell::Null)
        };
        self.batches
            .add("delete", &before.cells, before.place(), unsent)?;
        self.batches
            .add("insert", &after.cells, after.place(), |_| false)
    }

    fn read(&self, row: &Row) -> Result<Change, RowError> {
        const COMMAND: RowError = RowError::Damaged("a change has no order");
        let commit = given(lsn(row, 0)?)?;
        let command = given(number(row, 1)?)?;
        let command = u32::try_from(command).map_err(|_| COMMAND)?;
        let sequence = given(bytes(row, 2)?)?;
        let operation = given(number(row, 3)?)?;
        let operation = u8::try_from(operation).map_err(|_| COMMAND)?;
        let order = [&command.to_be_bytes()[..], sequence, &[operation]].concat();
        let time = match read(row, 5, Kind::DateTime(None))? {
            Cell::Micros(time) => time,
            _ => return Err(RowError::Damaged("the time of a commit is gone")),
        };
        let cells = self
            .columns
            .iter()
            .enumerate()
            .map(|(at, column)| read(row, LEADING + at, column.kind))
            .collect::<Result<_, _>>()?;
        Ok(Change {
            commit,
            order: order.try_into().map_err(|_| COMMAND)?,
            operation,
            mask: bytes(row, 4)?.unwrap_or_default().to_vec(),
            time,
            cells,
        })
    }
}

impl Change {
    fn place(&self) -> Place<'_> {
        Place {
            commit: self.commit,
            change: &self.order,
            time: self.time,
        }
    }

    /// Whether `after` is the second row of the update that `self` is the first of.
    fn is_same_update(&self, after: &Self) -> bool {
        let last = ORDER - 1;
        self.commit == after.commit && self.order.get(..last) == after.order.get(..last)
    }

    /// Whether the update names the column: the mask's last byte has the first eight columns, lowest bit first.
    fn touched(&self, ordinal: u32) -> bool {
        let Some(bit) = ordinal.checked_sub(1) else {
            return true;
        };
        let byte = usize::try_from(bit / 8)
            .ok()
            .and_then(|byte| self.mask.iter().rev().nth(byte));
        byte.is_none_or(|byte| byte & (1 << (bit % 8)) != 0)
    }
}

#[cfg(test)]
#[path = "rows_tests.rs"]
mod tests;
