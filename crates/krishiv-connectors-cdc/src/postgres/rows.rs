// SPDX-License-Identifier: Apache-2.0
//! Changes as rows: the table's columns, then what the change was and where it stands in the log.
//!
//! | Column | Type | Holds |
//! |---|---|---|
//! | `_change_type` | string | `insert`, `delete`, `update_preimage` or `update_postimage`, Delta's names |
//! | `_sequence` | struct of `commit_lsn` bigint, `change_lsn` bigint, `commit_ts` timestamp | the order of the changes; compare the fields in this order |
//! | `_unchanged` | array of string | the columns whose value the server did not send |
//!
//! None of the three is ever NULL. A column named in `_unchanged` reads NULL in the row, and that NULL says
//! nothing about the value: a large value the statement did not touch, or a non-key column of an old row when
//! only the key is logged.
//!
//! An update gives an `update_preimage` row only when the server sent an old row: with `REPLICA IDENTITY FULL`,
//! or when the key changed. The two rows have the same `_sequence`, and the preimage comes first. The rows of
//! one `COPY` can share a `_sequence` too, because Postgres logs them together.
//!
//! `commit_lsn` is the end of the transaction, which is known only when its commit arrives. Rows are therefore
//! spooled without it, and [`complete`] adds it when they are read.

use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder,
    ListBuilder, StringViewBuilder,
};
use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, StructArray, TimestampMicrosecondArray, new_null_array,
};
use arrow_schema::{ArrowError, DataType as ArrowType, FieldRef, Fields, Schema, SchemaRef};
use krishiv_types::{ArrayType, DataType};

use super::Lsn;
use super::pgoutput::{OldRow, Relation, Value};

/// The column with the kind of change.
pub const CHANGE_TYPE: &str = "_change_type";
/// The column with the order of the changes.
pub const SEQUENCE: &str = "_sequence";
/// The column that lists what the server did not send.
pub const UNCHANGED: &str = "_unchanged";

const COMMIT_LSN: &str = "commit_lsn";
const CHANGE_LSN: &str = "change_lsn";
const COMMIT_TS: &str = "commit_ts";
/// The columns of a spooled row after the table's own.
const SPOOLED: [&str; 4] = [CHANGE_TYPE, "_change_lsn", "_commit_ts", UNCHANGED];
/// How many columns the source's rows have after the table's own.
const ADDED: usize = 3;
/// Microseconds from 1970 to 2000, where Postgres starts to count.
const EPOCH_2000: i64 = 946_684_800_000_000;

/// Why a table's changes cannot be rows. It stops that table only.
///
/// No message holds a value: it is the customer's data.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum RowError {
    /// The column's type has no mapping yet.
    #[error("column `{column}` of `{table}` has a type that is not supported (type id {type_id})")]
    UnsupportedType {
        /// The table.
        table: String,
        /// The column.
        column: String,
        /// The type's id in `pg_type`.
        type_id: u32,
    },
    /// The table has a column with the name of one the source adds, in any case.
    #[error("column `{column}` of `{table}` has a name the source uses itself")]
    ReservedName {
        /// The table.
        table: String,
        /// The column.
        column: String,
    },
    /// The row does not have the table's columns.
    #[error("a row of `{table}` has {found} values for {expected} columns")]
    Width {
        /// The table.
        table: String,
        /// Columns of the table.
        expected: usize,
        /// Values in the row.
        found: usize,
    },
    /// The value is not the text form of the column's type.
    #[error("a value of column `{column}` of `{table}` is not a valid {expected}")]
    Value {
        /// The table.
        table: String,
        /// The column.
        column: String,
        /// The column's type.
        expected: &'static str,
    },
    /// A position or a commit time does not fit its column.
    #[error("a change of `{table}` has a position or commit time that is out of range")]
    Sequence {
        /// The table.
        table: String,
    },
    /// An earlier row failed half-way, so the rows in hand cannot be used.
    #[error("the rows of `{table}` are incomplete after an earlier error")]
    Broken {
        /// The table.
        table: String,
    },
    /// The arrays do not form a batch.
    #[error(transparent)]
    Arrow(#[from] ArrowError),
}

/// The Postgres types with a mapping. The others come with the shared type table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Text,
}

impl Kind {
    /// By the ids of `pg_type`, which are fixed for built-in types.
    fn of(type_id: u32) -> Option<Self> {
        Some(match type_id {
            16 => Self::Bool,
            20 => Self::Int8,
            21 => Self::Int2,
            23 => Self::Int4,
            700 => Self::Float4,
            701 => Self::Float8,
            // text, bpchar, varchar.
            25 | 1042 | 1043 => Self::Text,
            _ => return None,
        })
    }

    fn data_type(self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::Int2 => DataType::Short,
            Self::Int4 => DataType::Integer,
            Self::Int8 => DataType::Long,
            Self::Float4 => DataType::Float,
            Self::Float8 => DataType::Double,
            Self::Text => DataType::String,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Bool => "boolean",
            Self::Int2 => "smallint",
            Self::Int4 => "integer",
            Self::Int8 => "bigint",
            Self::Float4 => "real",
            Self::Float8 => "double precision",
            Self::Text => "UTF-8 text",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TableColumn {
    name: String,
    key: bool,
    kind: Kind,
}

/// One version of a table's columns, and the two row shapes made of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    table: String,
    columns: Vec<TableColumn>,
    rows: SchemaRef,
    spooled: SchemaRef,
}

impl TableSchema {
    /// Maps the columns of a relation. Every column is nullable, keys too: any of them can be one the server
    /// did not send.
    ///
    /// # Errors
    /// A column has a type without a mapping, or a name the source uses.
    pub fn new(relation: &Relation) -> Result<Self, RowError> {
        let table = if relation.schema.is_empty() {
            relation.name.clone()
        } else {
            format!("{}.{}", relation.schema, relation.name)
        };
        let mut columns = Vec::with_capacity(relation.columns.len());
        for c in &relation.columns {
            let taken = [SEQUENCE]
                .iter()
                .chain(&SPOOLED)
                .any(|name| c.name.eq_ignore_ascii_case(name));
            if taken {
                return Err(RowError::ReservedName {
                    table,
                    column: c.name.clone(),
                });
            }
            let Some(kind) = Kind::of(c.type_id) else {
                return Err(RowError::UnsupportedType {
                    table,
                    column: c.name.clone(),
                    type_id: c.type_id,
                });
            };
            columns.push(TableColumn {
                name: c.name.clone(),
                key: c.key,
                kind,
            });
        }

        let own: Vec<FieldRef> = columns
            .iter()
            .map(|c| Arc::new(c.kind.data_type().to_arrow_field(&c.name, true)))
            .collect();
        let field =
            |t: DataType, name: &str| -> FieldRef { Arc::new(t.to_arrow_field(name, false)) };
        let names = DataType::Array(Arc::new(ArrayType::new(DataType::String, false)));
        let [change_type, change_lsn, commit_ts, unchanged] = SPOOLED;
        let with = |added: Vec<FieldRef>| -> SchemaRef {
            Arc::new(Schema::new(
                own.iter().cloned().chain(added).collect::<Fields>(),
            ))
        };
        let spooled = with(vec![
            field(DataType::String, change_type),
            field(DataType::Long, change_lsn),
            field(DataType::Timestamp, commit_ts),
            field(names.clone(), unchanged),
        ]);
        let sequence = Fields::from(vec![
            field(DataType::Long, COMMIT_LSN),
            field(DataType::Long, CHANGE_LSN),
            field(DataType::Timestamp, COMMIT_TS),
        ]);
        let rows = with(vec![
            field(DataType::String, CHANGE_TYPE),
            Arc::new(arrow_schema::Field::new(
                SEQUENCE,
                ArrowType::Struct(sequence),
                false,
            )),
            field(names, UNCHANGED),
        ]);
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

    /// The schema of the rows in a segment file: the sequence is in two columns, and lacks `commit_lsn`.
    #[must_use]
    pub fn spooled(&self) -> &SchemaRef {
        &self.spooled
    }

    /// [`complete`] for this table.
    ///
    /// # Errors
    /// As [`complete`].
    pub fn complete(
        &self,
        spooled: &RecordBatch,
        ends: impl IntoIterator<Item = (usize, Lsn)>,
    ) -> Result<RecordBatch, RowError> {
        complete(&self.rows, spooled, ends)
    }

    /// Whether the server sends a key with an update or delete. With the whole row as identity each column is one.
    pub(crate) fn has_key(&self) -> bool {
        self.columns.iter().any(|c| c.key)
    }

    /// A column of `old` that can have become a new one here. The server does not say whether a column was renamed
    /// or dropped and another added. A rename keeps the place between the other columns and an added column comes
    /// last, so only a new column in the place of one that is gone can be a rename.
    pub(crate) fn renamed(&self, old: &Self) -> Option<(&str, String)> {
        // The columns that `other` does not have, with the number of shared columns before each.
        fn only<'a>(own: &'a TableSchema, other: &TableSchema) -> Vec<(usize, &'a str)> {
            let mut shared = 0;
            let mut only = Vec::new();
            for column in &own.columns {
                if other.columns.iter().any(|c| c.name == column.name) {
                    shared += 1;
                } else {
                    only.push((shared, column.name.as_str()));
                }
            }
            only
        }
        let gone = only(old, self);
        only(self, old).into_iter().find_map(|(place, new)| {
            let (_, was) = gone.iter().find(|(p, _)| *p == place)?;
            Some((new, (*was).to_owned()))
        })
    }

    fn position(&self, lsn: Lsn) -> Result<i64, RowError> {
        i64::try_from(lsn.0).map_err(|_| RowError::Sequence {
            table: self.table.clone(),
        })
    }
}

/// How the columns of a table fit those a query reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fit {
    /// The query reads each of them. It may read more: those are NULL.
    Fits,
    /// The table has columns the query does not read. This is the query's schema with them added.
    NewColumns(SchemaRef),
    /// A column has another type than the query reads.
    OtherType {
        /// The column.
        column: String,
        /// Its type in the table.
        file: String,
        /// Its type in the query.
        query: String,
    },
}

/// Compares the rows of one version of a table with those of a query; both are schemas like [`TableSchema::rows`].
#[must_use]
pub fn fit(rows: &SchemaRef, query: &SchemaRef) -> Fit {
    if rows == query {
        return Fit::Fits;
    }
    let own = |schema: &SchemaRef| schema.fields().len().saturating_sub(ADDED);
    let (of_query, added) = query.fields().split_at(own(query));
    let mut new = Vec::new();
    for field in &rows.fields()[..own(rows)] {
        match of_query.iter().find(|f| f.name() == field.name()) {
            Some(read) if read == field => {}
            Some(read) => {
                return Fit::OtherType {
                    column: field.name().clone(),
                    file: field.data_type().to_string(),
                    query: read.data_type().to_string(),
                };
            }
            None => new.push(Arc::clone(field)),
        }
    }
    if new.is_empty() {
        return Fit::Fits;
    }
    let fields = of_query.iter().cloned().chain(new);
    let fields: Fields = fields.chain(added.iter().cloned()).collect();
    Fit::NewColumns(Arc::new(Schema::new(fields)))
}

/// Turns spooled rows into the rows of a query, whose schema is `rows` (like [`TableSchema::rows`]). A column that
/// the file does not have is NULL. `ends` says for each run of rows, in order, how many there are and where their
/// transaction ends.
///
/// # Errors
/// The runs do not cover the rows, a position is out of range, or the schemas do not [`fit`].
pub fn complete(
    rows: &SchemaRef,
    spooled: &RecordBatch,
    ends: impl IntoIterator<Item = (usize, Lsn)>,
) -> Result<RecordBatch, RowError> {
    let mut commit_lsn = Vec::with_capacity(spooled.num_rows());
    for (run, end) in ends {
        // Checked before it is used as a size.
        if run > spooled.num_rows() - commit_lsn.len() {
            return Err(mismatch("more rows in the transactions than in the batch"));
        }
        let end = i64::try_from(end.0)
            .map_err(|_| mismatch("the end of a transaction is out of range"))?;
        commit_lsn.resize(commit_lsn.len() + run, end);
    }
    let own = rows.fields().len().saturating_sub(ADDED);
    let query = &rows.fields()[..own];
    let fields = spooled.schema_ref().fields();
    let Some(in_file) = fields.len().checked_sub(SPOOLED.len()) else {
        return Err(mismatch("a segment file lacks a column"));
    };
    let (table, added) = spooled.columns().split_at(in_file);
    let [change_type, change_lsn, commit_ts, unchanged] = added else {
        return Err(mismatch("a segment file lacks a column"));
    };
    let Some(ArrowType::Struct(sequence)) = rows.fields().get(own + 1).map(|f| f.data_type())
    else {
        return Err(mismatch("the sequence is not a struct"));
    };
    let sequence = StructArray::try_new(
        sequence.clone(),
        vec![
            Arc::new(Int64Array::from(commit_lsn)),
            Arc::clone(change_lsn),
            Arc::clone(commit_ts),
        ],
        None,
    )?;
    let in_file = &fields[..in_file];
    let mut columns = if in_file == query {
        table.to_vec()
    } else {
        let mut found = 0;
        let columns = query
            .iter()
            .map(|field| {
                let at = in_file.iter().position(|f| f == field);
                at.and_then(|at| table.get(at)).map_or_else(
                    || new_null_array(field.data_type(), spooled.num_rows()),
                    |column| {
                        found += 1;
                        Arc::clone(column)
                    },
                )
            })
            .collect();
        if found != in_file.len() {
            return Err(mismatch(
                "a segment file has a column that the query does not read",
            ));
        }
        columns
    };
    columns.extend([
        Arc::clone(change_type),
        Arc::new(sequence) as ArrayRef,
        Arc::clone(unchanged),
    ]);
    Ok(RecordBatch::try_new(Arc::clone(rows), columns)?)
}

fn mismatch(what: &str) -> RowError {
    ArrowError::InvalidArgumentError(what.to_owned()).into()
}

/// One change to a row of the table.
#[derive(Debug, Clone, Copy)]
pub enum Change<'a> {
    /// A new row.
    Insert(&'a [Value]),
    /// A changed row: what is known of it before, and after.
    Update(Option<&'a OldRow>, &'a [Value]),
    /// A removed row.
    Delete(&'a OldRow),
}

/// Collects the changes of one table into spooled rows.
#[derive(Debug)]
pub struct ChangeRows {
    schema: TableSchema,
    columns: Vec<ColumnBuilder>,
    change_type: StringViewBuilder,
    change_lsn: Vec<i64>,
    commit_ts: Vec<i64>,
    unchanged: ListBuilder<StringViewBuilder>,
    bytes: usize,
    broken: bool,
}

impl ChangeRows {
    /// No rows yet.
    #[must_use]
    pub fn new(schema: TableSchema) -> Self {
        let columns = schema.columns.iter().map(|c| c.kind.into()).collect();
        let item = Arc::new(DataType::String.to_arrow_field("element", false));
        Self {
            schema,
            columns,
            change_type: StringViewBuilder::new().with_deduplicate_strings(),
            change_lsn: Vec::new(),
            commit_ts: Vec::new(),
            unchanged: ListBuilder::new(StringViewBuilder::new().with_deduplicate_strings())
                .with_field(item),
            bytes: 0,
            broken: false,
        }
    }

    /// The table's columns.
    #[must_use]
    pub fn schema(&self) -> &TableSchema {
        &self.schema
    }

    /// Rows in hand.
    #[must_use]
    pub fn len(&self) -> usize {
        self.change_lsn.len()
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.change_lsn.is_empty()
    }

    /// About how much memory the rows take, for the limit of a batch.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Adds one change, which starts at `lsn` in a transaction with this commit time (microseconds since 2000,
    /// as Postgres sends it).
    ///
    /// # Errors
    /// A value does not fit its column. The rows in hand can then no longer be used, and [`Self::finish`] says so.
    pub fn push(&mut self, change: Change<'_>, lsn: Lsn, commit_time: i64) -> Result<(), RowError> {
        if self.broken {
            return Err(self.incomplete());
        }
        self.broken = true;
        let at = (
            self.schema.position(lsn)?,
            commit_time
                .checked_add(EPOCH_2000)
                .ok_or_else(|| RowError::Sequence {
                    table: self.schema.table.clone(),
                })?,
        );
        match change {
            Change::Insert(new) => self.row("insert", new, Sent::All, at)?,
            Change::Delete(old) => self.old_row("delete", old, at)?,
            Change::Update(old, new) => {
                if let Some(old) = old {
                    self.old_row("update_preimage", old, at)?;
                }
                let sent = match old {
                    Some(OldRow::Full(old)) => Sent::Before(old),
                    _ => Sent::All,
                };
                self.row("update_postimage", new, sent, at)?;
            }
        }
        self.broken = false;
        Ok(())
    }

    fn old_row(&mut self, kind: &str, old: &OldRow, at: (i64, i64)) -> Result<(), RowError> {
        match old {
            OldRow::Key(values) => self.row(kind, values, Sent::KeyOnly, at),
            OldRow::Full(values) => self.row(kind, values, Sent::All, at),
        }
    }

    fn row(
        &mut self,
        change_type: &str,
        values: &[Value],
        sent: Sent<'_>,
        (change_lsn, commit_ts): (i64, i64),
    ) -> Result<(), RowError> {
        let table = &self.schema.table;
        if values.len() != self.columns.len() {
            return Err(RowError::Width {
                table: table.clone(),
                expected: self.columns.len(),
                found: values.len(),
            });
        }
        // A view, a position, a time and a list offset.
        let mut bytes = 40;
        let columns = self.schema.columns.iter().zip(&mut self.columns);
        for (i, ((column, builder), value)) in columns.zip(values).enumerate() {
            let value = match (value, sent) {
                (_, Sent::KeyOnly) if !column.key => &Value::Unchanged,
                // The old row has the value the new one leaves out.
                (Value::Unchanged, Sent::Before(old)) => old.get(i).unwrap_or(value),
                _ => value,
            };
            let text = match value {
                Value::Null => None,
                Value::Unchanged => {
                    self.unchanged.values().append_value(&column.name);
                    bytes += 16;
                    None
                }
                Value::Text(text) => Some(std::str::from_utf8(text).ok()),
                // Not asked for, so not known how to read.
                Value::Binary(_) => Some(None),
            };
            bytes += 16 + text.flatten().map_or(0, str::len);
            let fits = match text {
                None => {
                    builder.null();
                    true
                }
                Some(text) => text.is_some_and(|text| builder.text(text)),
            };
            if !fits {
                return Err(RowError::Value {
                    table: table.clone(),
                    column: column.name.clone(),
                    expected: column.kind.name(),
                });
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

    /// Takes the rows in hand, in the [`TableSchema::spooled`] shape.
    ///
    /// # Errors
    /// An earlier change failed half-way.
    pub fn finish(&mut self) -> Result<RecordBatch, RowError> {
        if self.broken {
            return Err(self.incomplete());
        }
        self.bytes = 0;
        let mut columns: Vec<ArrayRef> =
            self.columns.iter_mut().map(ColumnBuilder::finish).collect();
        let commit_ts = TimestampMicrosecondArray::from(std::mem::take(&mut self.commit_ts))
            .with_timezone(krishiv_types::arrow::TIMESTAMP_ARROW_TIME_ZONE);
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

/// Which of a row's values the server sent.
#[derive(Clone, Copy)]
enum Sent<'a> {
    /// All that are not marked.
    All,
    /// The key; the other columns read NULL whatever they held.
    KeyOnly,
    /// All that are not marked, and those are in this old row.
    Before(&'a [Value]),
}

#[derive(Debug)]
enum ColumnBuilder {
    Bool(BooleanBuilder),
    Int2(Int16Builder),
    Int4(Int32Builder),
    Int8(Int64Builder),
    Float4(Float32Builder),
    Float8(Float64Builder),
    Text(StringViewBuilder),
}

impl From<Kind> for ColumnBuilder {
    fn from(kind: Kind) -> Self {
        match kind {
            Kind::Bool => Self::Bool(BooleanBuilder::new()),
            Kind::Int2 => Self::Int2(Int16Builder::new()),
            Kind::Int4 => Self::Int4(Int32Builder::new()),
            Kind::Int8 => Self::Int8(Int64Builder::new()),
            Kind::Float4 => Self::Float4(Float32Builder::new()),
            Kind::Float8 => Self::Float8(Float64Builder::new()),
            Kind::Text => Self::Text(StringViewBuilder::new()),
        }
    }
}

impl ColumnBuilder {
    fn null(&mut self) {
        match self {
            Self::Bool(b) => b.append_null(),
            Self::Int2(b) => b.append_null(),
            Self::Int4(b) => b.append_null(),
            Self::Int8(b) => b.append_null(),
            Self::Float4(b) => b.append_null(),
            Self::Float8(b) => b.append_null(),
            Self::Text(b) => b.append_null(),
        }
    }

    /// Adds a value in Postgres's text form; false when it is not one of the column's type.
    ///
    /// Rust reads every form Postgres writes for these types, with `NaN` and `Infinity`.
    fn text(&mut self, text: &str) -> bool {
        match self {
            Self::Bool(b) => match text {
                "t" => b.append_value(true),
                "f" => b.append_value(false),
                _ => return false,
            },
            Self::Int2(b) => return text.parse().map(|v| b.append_value(v)).is_ok(),
            Self::Int4(b) => return text.parse().map(|v| b.append_value(v)).is_ok(),
            Self::Int8(b) => return text.parse().map(|v| b.append_value(v)).is_ok(),
            Self::Float4(b) => return text.parse().map(|v| b.append_value(v)).is_ok(),
            Self::Float8(b) => return text.parse().map(|v| b.append_value(v)).is_ok(),
            Self::Text(b) => return b.try_append_value(text).is_ok(),
        }
        true
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Int2(b) => Arc::new(b.finish()),
            Self::Int4(b) => Arc::new(b.finish()),
            Self::Int8(b) => Arc::new(b.finish()),
            Self::Float4(b) => Arc::new(b.finish()),
            Self::Float8(b) => Arc::new(b.finish()),
            Self::Text(b) => Arc::new(b.finish()),
        }
    }
}

#[cfg(test)]
#[path = "rows_tests.rs"]
mod tests;
