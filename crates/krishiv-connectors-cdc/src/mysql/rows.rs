// SPDX-License-Identifier: Apache-2.0
//! Changes as rows: the table's columns, then what the change was and where it stands in the log.
//!
//! | Column | Type | Holds |
//! |---|---|---|
//! | `_change_type` | string | `insert`, `delete`, `update_preimage` or `update_postimage`, Delta's names |
//! | `_sequence` | struct of `commit_lsn` bigint, `change_lsn` bigint, `commit_ts` timestamp | the order of the changes; compare the fields in this order |
//! | `_unchanged` | array of string | always empty: the server logs every column |
//!
//! `commit_lsn` is the end of the transaction as a [position](super::position), `change_lsn` the number of the
//! change in it, and `commit_ts` the time the server gave the change, in seconds.
//!
//! An update that changes the key gives a `delete` and an `insert`, and so does every update of a table without a
//! key: a target that is merged by key has no row to change then.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryViewBuilder, BooleanBuilder, Date32Builder, Decimal64Builder, Decimal128Builder,
    Float32Builder, Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder,
    ListBuilder, StringViewBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType as ArrowType, FieldRef, SchemaRef};
use krishiv_types::DataType;
use krishiv_types::arrow::TIMESTAMP_ARROW_TIME_ZONE;

use super::bytes::Cursor;
use super::columns::{BadColumns, BadValue, Column, Kind, Value, columns};
use super::event::{Action, Rows, TableMap};
use crate::spool::Lsn;
pub use crate::spool::rows::{
    CHANGE_TYPE, ColumnMapping, Fit, MappingError, RowError, SEQUENCE, SpoolRows, SpoolSchema,
    UNCHANGED, complete, fit,
};
use crate::spool::rows::{is_reserved, schemas};

/// One version of a table's columns, and the two row shapes made of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    table: String,
    columns: Vec<Column>,
    rows: SchemaRef,
    spooled: SchemaRef,
}

impl TableSchema {
    /// Maps the columns that the log gives for a table. Every column is nullable.
    ///
    /// # Errors
    /// The log lacks the names, or a column has a type or a character set without a mapping, or a name the source
    /// uses.
    pub(super) fn new(map: &TableMap) -> Result<Self, RowError> {
        let table = format!(
            "{}.{}",
            String::from_utf8_lossy(&map.database),
            String::from_utf8_lossy(&map.table)
        );
        let columns = match columns(map) {
            Ok(columns) => columns,
            Err(BadColumns::Damaged) => return Err(RowError::Damaged { table }),
            Err(BadColumns::NoNames) => return Err(RowError::NoNames { table }),
            Err(BadColumns::Unsupported { column, type_id }) => {
                return Err(RowError::UnsupportedType {
                    table,
                    column,
                    type_id: type_id.into(),
                });
            }
            Err(BadColumns::Charset { column, collation }) => {
                return Err(RowError::Charset {
                    table,
                    column,
                    collation,
                });
            }
        };
        if let Some(column) = columns.iter().find(|c| is_reserved(&c.name)) {
            return Err(RowError::ReservedName {
                table,
                column: column.name.clone(),
            });
        }
        let own: Vec<FieldRef> = columns
            .iter()
            .map(|c| Arc::new(c.kind.data_type().to_arrow_field(&c.name, true)))
            .collect();
        let (rows, spooled) = schemas(&own);
        Ok(Self {
            table,
            columns,
            rows,
            spooled,
        })
    }

    /// The schema of the source's rows.
    #[must_use]
    pub fn rows(&self) -> &SchemaRef {
        &self.rows
    }

    /// Whether the table has a primary key.
    #[must_use]
    pub fn has_key(&self) -> bool {
        self.columns.iter().any(|c| c.key)
    }

    /// The changes of an event with rows of this table.
    ///
    /// # Errors
    /// The event does not have all columns.
    pub(super) fn changes(&self, rows: &Rows) -> Result<Changes<'_>, RowError> {
        let full = |bitmap: &[u8]| {
            (0..self.columns.len()).all(|i| {
                bitmap
                    .get(i / 8)
                    .is_some_and(|bits| bits >> (i % 8) & 1 == 1)
            })
        };
        if rows.width != self.columns.len() {
            return Err(RowError::Width {
                table: self.table.clone(),
                expected: self.columns.len(),
                found: rows.width,
            });
        }
        if !full(&rows.before) || (rows.action == Action::Update && !full(&rows.after)) {
            return Err(RowError::Partial {
                table: self.table.clone(),
            });
        }
        Ok(Changes {
            schema: self,
            action: rows.action,
            data: Cursor::new(rows.data.clone()),
        })
    }

    fn row(&self, data: &mut Cursor) -> Result<Vec<Value>, RowError> {
        let damaged = |_| RowError::Damaged {
            table: self.table.clone(),
        };
        let nulls = data.take(self.columns.len().div_ceil(8)).map_err(damaged)?;
        let mut row = Vec::with_capacity(self.columns.len());
        for (i, column) in self.columns.iter().enumerate() {
            if nulls
                .get(i / 8)
                .is_some_and(|bits| bits >> (i % 8) & 1 == 1)
            {
                row.push(Value::Null);
                continue;
            }
            row.push(column.kind.read(data).map_err(|e| match e {
                BadValue::Short => RowError::Damaged {
                    table: self.table.clone(),
                },
                BadValue::Invalid => self.invalid(column),
            })?);
        }
        Ok(row)
    }

    fn invalid(&self, column: &Column) -> RowError {
        RowError::Value {
            table: self.table.clone(),
            column: column.name.clone(),
            expected: column.kind.name(),
        }
    }

    /// Whether the two rows are the same row of the table to a target that is merged by key.
    fn same_key(&self, before: &[Value], after: &[Value]) -> bool {
        self.has_key()
            && self
                .columns
                .iter()
                .zip(before.iter().zip(after))
                .all(|(column, (before, after))| !column.key || before == after)
    }
}

impl SpoolSchema for TableSchema {
    fn rows(&self) -> &SchemaRef {
        &self.rows
    }

    fn spooled(&self) -> &SchemaRef {
        &self.spooled
    }
}

/// One change to a row of a table.
#[derive(Debug, Clone, PartialEq)]
pub struct Change(What);

#[derive(Debug, Clone, PartialEq)]
enum What {
    Insert(Vec<Value>),
    Update(Vec<Value>, Vec<Value>),
    Delete(Vec<Value>),
}

/// The changes of one event, read one at a time.
#[derive(Debug)]
pub struct Changes<'a> {
    schema: &'a TableSchema,
    action: Action,
    data: Cursor,
}

impl Iterator for Changes<'_> {
    type Item = Result<Change, RowError>;

    /// After an error the rest of the event has no meaning.
    fn next(&mut self) -> Option<Self::Item> {
        if self.data.is_empty() {
            return None;
        }
        let mut row = || self.schema.row(&mut self.data);
        Some(match self.action {
            Action::Insert => row().map(What::Insert),
            Action::Delete => row().map(What::Delete),
            Action::Update => row().and_then(|before| Ok(What::Update(before, row()?))),
        })
        .map(|change| change.map(Change))
    }
}

/// Collects the changes of one table into spooled rows.
#[derive(Debug)]
pub struct ChangeRows {
    schema: Arc<TableSchema>,
    columns: Vec<ColumnBuilder>,
    change_type: StringViewBuilder,
    change_lsn: Vec<i64>,
    commit_ts: Vec<i64>,
    unchanged: ListBuilder<StringViewBuilder>,
    bytes: usize,
    broken: bool,
}

impl ChangeRows {
    fn row(
        &mut self,
        change_type: &str,
        values: &[Value],
        (change_lsn, commit_ts): (i64, i64),
    ) -> Result<(), RowError> {
        if values.len() != self.columns.len() {
            return Err(RowError::Width {
                table: self.schema.table.clone(),
                expected: self.columns.len(),
                found: values.len(),
            });
        }
        // A view, a position, a time and a list offset.
        let mut bytes = 40;
        for ((column, builder), value) in self
            .schema
            .columns
            .iter()
            .zip(&mut self.columns)
            .zip(values)
        {
            bytes += 16
                + match value {
                    Value::Text(text) => text.len(),
                    Value::Binary(binary) => binary.len(),
                    _ => 0,
                };
            if !builder.append(value) {
                return Err(self.schema.invalid(column));
            }
        }
        self.unchanged.append(true);
        self.change_type.append_value(change_type);
        self.change_lsn.push(change_lsn);
        self.commit_ts.push(commit_ts);
        self.bytes += bytes;
        Ok(())
    }

    fn incomplete(&self) -> RowError {
        RowError::Broken {
            table: self.schema.table.clone(),
        }
    }
}

impl SpoolRows for ChangeRows {
    type Schema = TableSchema;
    type Change<'a> = &'a Change;

    fn new(schema: &Arc<TableSchema>) -> Self {
        let columns = schema
            .columns
            .iter()
            .map(|c| ColumnBuilder::new(&c.kind))
            .collect();
        let item = Arc::new(DataType::String.to_arrow_field("element", false));
        Self {
            schema: Arc::clone(schema),
            columns,
            change_type: StringViewBuilder::new().with_deduplicate_strings(),
            change_lsn: Vec::new(),
            commit_ts: Vec::new(),
            unchanged: ListBuilder::new(StringViewBuilder::new()).with_field(item),
            bytes: 0,
            broken: false,
        }
    }

    /// Adds one change: `lsn` is its number in the transaction, the time is in microseconds since 1970.
    fn push(&mut self, change: &Change, lsn: Lsn, commit_time: i64) -> Result<(), RowError> {
        if self.broken {
            return Err(self.incomplete());
        }
        let number = i64::try_from(lsn.0).map_err(|_| RowError::Sequence {
            table: self.schema.table.clone(),
        })?;
        let at = (number, commit_time);
        self.broken = true;
        match &change.0 {
            What::Insert(new) => self.row("insert", new, at)?,
            What::Delete(old) => self.row("delete", old, at)?,
            What::Update(old, new) => {
                let (before, after) = if self.schema.same_key(old, new) {
                    ("update_preimage", "update_postimage")
                } else {
                    ("delete", "insert")
                };
                self.row(before, old, at)?;
                self.row(after, new, at)?;
            }
        }
        self.broken = false;
        Ok(())
    }

    fn len(&self) -> usize {
        self.change_lsn.len()
    }

    fn bytes(&self) -> usize {
        self.bytes
    }

    fn finish(&mut self) -> Result<RecordBatch, RowError> {
        if self.broken {
            return Err(self.incomplete());
        }
        self.bytes = 0;
        let mut columns: Vec<ArrayRef> =
            self.columns.iter_mut().map(ColumnBuilder::finish).collect();
        let commit_ts = TimestampMicrosecondArray::from(std::mem::take(&mut self.commit_ts))
            .with_timezone(TIMESTAMP_ARROW_TIME_ZONE);
        columns.extend([
            Arc::new(self.change_type.finish()) as ArrayRef,
            Arc::new(Int64Array::from(std::mem::take(&mut self.change_lsn))),
            Arc::new(commit_ts),
            Arc::new(self.unchanged.finish()),
        ]);
        Ok(RecordBatch::try_new(
            Arc::clone(&self.schema.spooled),
            columns,
        )?)
    }
}

/// Makes the enum of builders: every one of them can add a NULL and be finished.
macro_rules! builders {
    ($($name:ident($builder:ty)),* $(,)?) => {
        #[derive(Debug)]
        enum ColumnBuilder {
            $($name($builder)),*
        }

        impl ColumnBuilder {
            fn null(&mut self) {
                match self {
                    $(Self::$name(b) => b.append_null()),*
                }
            }

            fn finish(&mut self) -> ArrayRef {
                match self {
                    $(Self::$name(b) => Arc::new(b.finish())),*
                }
            }
        }
    };
}

builders! {
    Boolean(BooleanBuilder),
    Byte(Int8Builder),
    Short(Int16Builder),
    Integer(Int32Builder),
    Long(Int64Builder),
    Float(Float32Builder),
    Double(Float64Builder),
    Decimal(Decimal128Builder),
            NarrowDecimal(Decimal64Builder),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder),
    Text(StringViewBuilder),
    Binary(BinaryViewBuilder),
}

impl ColumnBuilder {
    fn new(kind: &Kind) -> Self {
        match kind {
            Kind::Integer { .. } | Kind::Year => match kind.data_type() {
                DataType::Byte => Self::Byte(Int8Builder::new()),
                DataType::Short => Self::Short(Int16Builder::new()),
                DataType::Integer => Self::Integer(Int32Builder::new()),
                _ => Self::Long(Int64Builder::new()),
            },
            Kind::UnsignedLong(_) | Kind::Decimal { .. } => match kind.data_type().to_arrow() {
                // Krishiv's decimals of at most 18 digits are Arrow's Decimal64.
                narrow @ ArrowType::Decimal64(..) => {
                    Self::NarrowDecimal(Decimal64Builder::new().with_data_type(narrow))
                }
                wide => Self::Decimal(Decimal128Builder::new().with_data_type(wide)),
            },
            Kind::Float => Self::Float(Float32Builder::new()),
            Kind::Double => Self::Double(Float64Builder::new()),
            Kind::Boolean => Self::Boolean(BooleanBuilder::new()),
            Kind::Date => Self::Date(Date32Builder::new()),
            Kind::DateTime { .. } => Self::Timestamp(TimestampMicrosecondBuilder::new()),
            Kind::Timestamp { .. } => Self::Timestamp(
                TimestampMicrosecondBuilder::new().with_timezone(TIMESTAMP_ARROW_TIME_ZONE),
            ),
            Kind::Bits(_) | Kind::Binary { .. } => Self::Binary(BinaryViewBuilder::new()),
            Kind::Text { .. } | Kind::Enum { .. } | Kind::Set { .. } | Kind::Json { .. } => {
                Self::Text(StringViewBuilder::new())
            }
        }
    }

    /// Adds a value; false when it is not one of the column's type.
    fn append(&mut self, value: &Value) -> bool {
        match (self, value) {
            (builder, Value::Null) => builder.null(),
            (Self::Boolean(b), Value::Boolean(v)) => b.append_value(*v),
            (Self::Byte(b), Value::Number(v)) => {
                return (*v).try_into().map(|v| b.append_value(v)).is_ok();
            }
            (Self::Short(b), Value::Number(v)) => {
                return (*v).try_into().map(|v| b.append_value(v)).is_ok();
            }
            (Self::Integer(b), Value::Number(v)) => {
                return (*v).try_into().map(|v| b.append_value(v)).is_ok();
            }
            (Self::Long(b), Value::Number(v)) => {
                return (*v).try_into().map(|v| b.append_value(v)).is_ok();
            }
            (Self::Date(b), Value::Number(v)) => {
                return (*v).try_into().map(|v| b.append_value(v)).is_ok();
            }
            (Self::Timestamp(b), Value::Number(v)) => {
                return (*v).try_into().map(|v| b.append_value(v)).is_ok();
            }
            (Self::Decimal(b), Value::Number(v)) => b.append_value(*v),
            (Self::NarrowDecimal(b), Value::Number(v)) => {
                return (*v).try_into().map(|v| b.append_value(v)).is_ok();
            }
            (Self::Float(b), Value::Float(v)) => b.append_value(*v),
            (Self::Double(b), Value::Double(v)) => b.append_value(*v),
            (Self::Text(b), Value::Text(v)) => return b.try_append_value(v).is_ok(),
            (Self::Binary(b), Value::Binary(v)) => return b.try_append_value(v).is_ok(),
            _ => return false,
        }
        true
    }
}

#[cfg(test)]
#[path = "rows_tests.rs"]
mod tests;
