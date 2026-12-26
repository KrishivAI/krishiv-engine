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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder,
    ListBuilder, StringViewBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, RecordBatch, StringViewArray, StructArray,
    TimestampMicrosecondArray, new_null_array,
};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};

use super::Lsn;
use super::pgoutput::{OldRow, Relation, Value};

/// The time zone in the Arrow type of a Spark TIMESTAMP.
const TIME_ZONE: &str = "UTC";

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
            Self::Int2 => DataType::Int16,
            Self::Int4 => DataType::Int32,
            Self::Int8 => DataType::Int64,
            Self::Float4 => DataType::Float32,
            Self::Float8 => DataType::Float64,
            Self::Text => DataType::Utf8View,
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

/// An element of [`UNCHANGED`], as Spark names it.
fn name_element() -> FieldRef {
    Arc::new(Field::new("element", DataType::Utf8View, false))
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
            .map(|c| Arc::new(Field::new(&c.name, c.kind.data_type(), true)))
            .collect();
        let field = |t: DataType, name: &str| -> FieldRef { Arc::new(Field::new(name, t, false)) };
        let time = DataType::Timestamp(TimeUnit::Microsecond, Some(TIME_ZONE.into()));
        let names = DataType::List(name_element());
        let [change_type, change_lsn, commit_ts, unchanged] = SPOOLED;
        let with = |added: Vec<FieldRef>| -> SchemaRef {
            Arc::new(Schema::new(
                own.iter().cloned().chain(added).collect::<Fields>(),
            ))
        };
        let spooled = with(vec![
            field(DataType::Utf8View, change_type),
            field(DataType::Int64, change_lsn),
            field(time.clone(), commit_ts),
            field(names.clone(), unchanged),
        ]);
        let sequence = Fields::from(vec![
            field(DataType::Int64, COMMIT_LSN),
            field(DataType::Int64, CHANGE_LSN),
            field(time, COMMIT_TS),
        ]);
        let rows = with(vec![
            field(DataType::Utf8View, CHANGE_TYPE),
            field(DataType::Struct(sequence), SEQUENCE),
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

    /// [`complete`] for rows with this table's columns.
    ///
    /// # Errors
    /// As [`complete`].
    pub fn complete(
        &self,
        spooled: &RecordBatch,
        ends: impl IntoIterator<Item = (usize, Lsn)>,
    ) -> Result<RecordBatch, RowError> {
        complete(&self.rows, &ColumnMapping::default(), spooled, ends)
    }

    /// Whether the server sends a key with an update or delete. With the whole row as identity each column is one.
    pub(crate) fn has_key(&self) -> bool {
        self.columns.iter().any(|c| c.key)
    }

    fn position(&self, lsn: Lsn) -> Result<i64, RowError> {
        i64::try_from(lsn.0).map_err(|_| RowError::Sequence {
            table: self.table.clone(),
        })
    }
}

/// Why a [`ColumnMapping`] is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MappingError {
    /// It says what became of a column that the query does not read.
    #[error("the query does not read a column `{column}`")]
    Unknown {
        /// The column.
        column: String,
    },
    /// The query reads the new column already.
    #[error("column `{column}` cannot be read from `{target}`, which the query reads itself")]
    Read {
        /// The column.
        column: String,
        /// Where its values would come from.
        target: String,
    },
    /// Two columns would have the values of one.
    #[error("two columns cannot both be read from `{target}`")]
    Twice {
        /// The column with the values.
        target: String,
    },
}

/// What the user says became of the columns that a table does not have any more. The server does not say whether a
/// column was dropped or renamed. A key is a column the query reads; its value is the column of the table that now
/// holds it, or `None` when it was dropped and is to be NULL.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ColumnMapping(BTreeMap<String, Option<String>>);

/// Where a file has a column of the query.
enum Place {
    At(usize),
    /// Dropped, and the user knows.
    Null,
    Gone,
    /// Under its own name, and the file has the column it is mapped to as well.
    Both(String),
}

impl ColumnMapping {
    /// Checks `columns` against the rows a query reads, a schema like [`TableSchema::rows`].
    ///
    /// # Errors
    /// A key is not a column of the query, a target is one, or two keys have one target.
    pub fn new(
        columns: BTreeMap<String, Option<String>>,
        query: &SchemaRef,
    ) -> Result<Self, MappingError> {
        let read = |name: &str| own(query).iter().any(|f| f.name() == name);
        let mut targets = BTreeSet::new();
        for (column, target) in &columns {
            if !read(column) {
                return Err(MappingError::Unknown {
                    column: column.clone(),
                });
            }
            let Some(target) = target else { continue };
            if read(target) {
                return Err(MappingError::Read {
                    column: column.clone(),
                    target: target.clone(),
                });
            }
            if !targets.insert(target) {
                return Err(MappingError::Twice {
                    target: target.clone(),
                });
            }
        }
        Ok(Self(columns))
    }

    /// Whether it says nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn place(&self, column: &str, file: &[FieldRef]) -> Place {
        let at = |name: &str| file.iter().position(|f| f.name() == name);
        let mapped = self.0.get(column);
        let target = mapped.and_then(Option::as_deref);
        match (at(column), target.and_then(at)) {
            (Some(_), Some(_)) => Place::Both(target.unwrap_or_default().to_owned()),
            (Some(at), None) | (None, Some(at)) => Place::At(at),
            (None, None) if mapped.is_some_and(Option::is_none) => Place::Null,
            (None, None) => Place::Gone,
        }
    }
}

/// The table's own columns of a schema like [`TableSchema::rows`].
fn own(rows: &SchemaRef) -> &[FieldRef] {
    let own = rows.fields().len().saturating_sub(ADDED);
    rows.fields().get(..own).unwrap_or_default()
}

/// Whether two columns are the same but for their names.
fn same_type(a: &FieldRef, b: &FieldRef) -> bool {
    a.data_type() == b.data_type()
        && a.is_nullable() == b.is_nullable()
        && a.metadata() == b.metadata()
}

/// How the columns of a table fit those a query reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fit {
    /// The query reads each of them, and the table has each that the query reads or the user said it was dropped.
    Fits,
    /// The table has columns the query does not read. This is the query's schema with them added.
    NewColumns(SchemaRef),
    /// The table lacks columns the query reads, and the user did not say what became of them.
    Gone {
        /// The columns.
        columns: Vec<String>,
        /// The columns the query does not read. One of them can be a column that was renamed.
        new: Vec<FieldRef>,
    },
    /// The table has a column again that the user mapped to another one, which it has too.
    Both {
        /// The column.
        column: String,
        /// The one it is mapped to.
        target: String,
    },
    /// A column has another type than the query reads.
    OtherType {
        /// The column, as the query names it.
        column: String,
        /// Its type in the table.
        file: String,
        /// Its type in the query.
        query: String,
    },
}

/// Compares the rows of one version of a table with those of a query; both are schemas like [`TableSchema::rows`].
#[must_use]
pub fn fit(rows: &SchemaRef, query: &SchemaRef, mapping: &ColumnMapping) -> Fit {
    if rows == query {
        return Fit::Fits;
    }
    let (in_file, of_query) = (own(rows), own(query));
    let mut read = BTreeSet::new();
    let mut columns = Vec::new();
    for field in of_query {
        match mapping.place(field.name(), in_file) {
            Place::At(at) => {
                read.insert(at);
                if let Some(found) = in_file.get(at).filter(|f| !same_type(f, field)) {
                    return Fit::OtherType {
                        column: field.name().clone(),
                        file: found.data_type().to_string(),
                        query: field.data_type().to_string(),
                    };
                }
            }
            Place::Null => {}
            Place::Gone => columns.push(field.name().clone()),
            Place::Both(target) => {
                return Fit::Both {
                    column: field.name().clone(),
                    target,
                };
            }
        }
    }
    let new = in_file.iter().enumerate();
    let new = new.filter(|(at, _)| !read.contains(at));
    let new: Vec<FieldRef> = new.map(|(_, field)| Arc::clone(field)).collect();
    if !columns.is_empty() {
        return Fit::Gone { columns, new };
    }
    if new.is_empty() {
        return Fit::Fits;
    }
    let added = query.fields().iter().skip(of_query.len());
    let fields: Fields = of_query.iter().chain(&new).chain(added).cloned().collect();
    Fit::NewColumns(Arc::new(Schema::new(fields)))
}

/// Turns spooled rows into the rows of a query, whose schema is `rows` (like [`TableSchema::rows`]). A column that
/// `mapping` says was dropped is NULL, and a renamed one has the query's name, in `_unchanged` too. `ends` says for each run of rows, in order, how many there are and where their
/// transaction ends.
///
/// # Errors
/// The runs do not cover the rows, a position is out of range, or the schemas do not [`fit`].
pub fn complete(
    rows: &SchemaRef,
    mapping: &ColumnMapping,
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
    let query = own(rows);
    let fields = spooled.schema_ref().fields();
    let Some(in_file) = fields.len().checked_sub(SPOOLED.len()) else {
        return Err(mismatch("a segment file lacks a column"));
    };
    let (table, added) = spooled.columns().split_at(in_file);
    let [change_type, change_lsn, commit_ts, unchanged] = added else {
        return Err(mismatch("a segment file lacks a column"));
    };
    let Some(DataType::Struct(sequence)) =
        rows.fields().get(query.len() + 1).map(|f| f.data_type())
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
    let mut renamed = Vec::new();
    let mut columns = if in_file == query {
        table.to_vec()
    } else {
        let mut found = 0;
        let mut columns = Vec::with_capacity(rows.fields().len());
        for field in query {
            let at = match mapping.place(field.name(), in_file) {
                Place::Null => {
                    columns.push(new_null_array(field.data_type(), spooled.num_rows()));
                    continue;
                }
                Place::At(at) => at,
                Place::Gone | Place::Both(_) => return Err(misfit()),
            };
            let (Some(own), Some(column)) = (in_file.get(at), table.get(at)) else {
                return Err(misfit());
            };
            if !same_type(own, field) {
                return Err(misfit());
            }
            if own.name() != field.name() {
                renamed.push((own.name().as_str(), field.name().as_str()));
            }
            found += 1;
            columns.push(Arc::clone(column));
        }
        if found != in_file.len() {
            return Err(misfit());
        }
        columns
    };
    let unchanged = if renamed.is_empty() {
        Arc::clone(unchanged)
    } else {
        rename(unchanged, &renamed)?
    };
    columns.extend([
        Arc::clone(change_type),
        Arc::new(sequence) as ArrayRef,
        unchanged,
    ]);
    Ok(RecordBatch::try_new(Arc::clone(rows), columns)?)
}

/// Replaces the first name of each pair in `renamed` with the second, in lists of names.
fn rename(lists: &ArrayRef, renamed: &[(&str, &str)]) -> Result<ArrayRef, RowError> {
    let names = lists.as_list_opt::<i32>();
    let names = names.and_then(|l| Some((l, l.values().as_string_view_opt()?)));
    let (Some((list, names)), DataType::List(item)) = (names, lists.data_type()) else {
        return Err(mismatch("`_unchanged` is not a list of names"));
    };
    let now = |name| {
        let pair = renamed.iter().find(|(old, _)| *old == name);
        pair.map_or(name, |(_, new)| *new)
    };
    let names: StringViewArray = names.iter().map(|name| name.map(now)).collect();
    Ok(Arc::new(ListArray::try_new(
        Arc::clone(item),
        list.offsets().clone(),
        Arc::new(names),
        list.nulls().cloned(),
    )?))
}

fn misfit() -> RowError {
    mismatch("a segment file has other columns than the query reads")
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
        Self {
            schema,
            columns,
            change_type: StringViewBuilder::new().with_deduplicate_strings(),
            change_lsn: Vec::new(),
            commit_ts: Vec::new(),
            unchanged: ListBuilder::new(StringViewBuilder::new().with_deduplicate_strings())
                .with_field(name_element()),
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
            .with_timezone(TIME_ZONE);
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
