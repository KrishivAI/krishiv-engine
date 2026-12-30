// SPDX-License-Identifier: Apache-2.0
//! The part of a change's row that every log has in common: the columns the source adds, the two schemas of a
//! table, and how a file's rows become the rows a query reads.
//!
//! What the added columns hold is written in the module of each source.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, RecordBatch, StringViewArray, StructArray,
    new_null_array,
};
#[cfg(any(feature = "mysql-cdc", feature = "postgres-cdc"))]
use arrow_schema::Field;
#[cfg(any(feature = "mysql-cdc", feature = "postgres-cdc"))]
use arrow_schema::TimeUnit;
use arrow_schema::{ArrowError, DataType, FieldRef, Fields, Schema, SchemaRef};
use serde::{Deserialize, Serialize};

use super::Lsn;

/// The time zone in the Arrow type of a Spark TIMESTAMP.
#[cfg(any(feature = "mysql-cdc", feature = "postgres-cdc"))]
pub(crate) const TIME_ZONE: &str = "UTC";

/// The column with the kind of change.
pub const CHANGE_TYPE: &str = "_change_type";
/// The column with the order of the changes.
pub const SEQUENCE: &str = "_sequence";
/// The column that lists what the server did not send.
pub const UNCHANGED: &str = "_unchanged";

pub(crate) const COMMIT_LSN: &str = "commit_lsn";
pub(crate) const CHANGE_LSN: &str = "change_lsn";
pub(crate) const COMMIT_TS: &str = "commit_ts";
/// The columns of a spooled row after the table's own.
pub(crate) const SPOOLED: [&str; 4] = [CHANGE_TYPE, "_change_lsn", "_commit_ts", UNCHANGED];
/// How many columns the source's rows have after the table's own.
const ADDED: usize = 3;

/// An element of [`UNCHANGED`], as Spark names it.
#[cfg(any(feature = "mysql-cdc", feature = "postgres-cdc"))]
pub(crate) fn name_element() -> FieldRef {
    Arc::new(Field::new("element", DataType::Utf8View, false))
}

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
        /// The server's number for the type: its id in `pg_type`, or its code in MySQL's log.
        type_id: u32,
    },
    /// The log describes the table without the names of its columns.
    #[error(
        "the log has no column names for `{table}`: the server's binlog_row_metadata must be FULL"
    )]
    NoNames {
        /// The table.
        table: String,
    },
    /// The column's text is in a character set that is not read.
    #[error(
        "column `{column}` of `{table}` has a collation that is not supported (number {collation})"
    )]
    Charset {
        /// The table.
        table: String,
        /// The column.
        column: String,
        /// The server's number for the collation.
        collation: u32,
    },
    /// The log's description of the table, or a row of it, cannot be read.
    #[error("the log's record of `{table}` cannot be read")]
    Damaged {
        /// The table.
        table: String,
    },
    /// A row in the log does not have all columns.
    #[error(
        "the log lacks columns of a changed row of `{table}`: the server's binlog_row_image must be FULL"
    )]
    Partial {
        /// The table.
        table: String,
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

/// The columns of a table at one point of the log.
pub trait SpoolSchema: Debug + PartialEq + Send + Sync + 'static {
    /// The schema of the source's rows.
    fn rows(&self) -> &SchemaRef;

    /// The schema of the rows in a segment file: the sequence is in two columns, and lacks `commit_lsn`.
    fn spooled(&self) -> &SchemaRef;
}

/// The rows of one table that are not in its file yet.
pub trait SpoolRows: Debug + Send {
    /// The table's columns.
    type Schema: SpoolSchema;
    /// One change to a row of the table.
    type Change<'a>: Send;

    /// No rows.
    fn new(schema: &Arc<Self::Schema>) -> Self;

    /// Adds a change at `lsn`, the change's place in its transaction, which committed at `commit_time`.
    ///
    /// # Errors
    /// The change does not fit the table, or a value cannot be read. The rows cannot be used any more.
    fn push(
        &mut self,
        change: Self::Change<'_>,
        lsn: Lsn,
        commit_time: i64,
    ) -> Result<(), RowError>;

    /// How many rows there are.
    fn len(&self) -> usize;

    /// Whether there are none.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// About how many bytes the rows take.
    fn bytes(&self) -> usize;

    /// Takes the rows as a batch with the schema [`SpoolSchema::spooled`].
    ///
    /// # Errors
    /// The columns do not make a batch.
    fn finish(&mut self) -> Result<RecordBatch, RowError>;
}

/// Whether the source uses this column name itself, in any case.
pub(crate) fn is_reserved(name: &str) -> bool {
    [SEQUENCE]
        .iter()
        .chain(&SPOOLED)
        .any(|taken| name.eq_ignore_ascii_case(taken))
}

/// The schemas of a table with these columns: of the source's rows, and of the rows in a segment file.
#[cfg(any(feature = "mysql-cdc", feature = "postgres-cdc"))]
pub(crate) fn schemas(own: &[FieldRef]) -> (SchemaRef, SchemaRef) {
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
    (rows, spooled)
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
pub(crate) enum Place {
    At(usize),
    /// Dropped, and the user knows.
    Null,
    Gone,
    /// Under its own name, and the file has the column it is mapped to as well.
    Both(String),
}

impl ColumnMapping {
    /// Checks `columns` against the rows a query reads, a schema like [`SpoolSchema::rows`].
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

    pub(crate) fn place(&self, column: &str, file: &[FieldRef]) -> Place {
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

/// The table's own columns of a schema like [`SpoolSchema::rows`].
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

/// Compares the rows of one version of a table with those of a query; both are schemas like [`SpoolSchema::rows`].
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

/// Turns spooled rows into the rows of a query, whose schema is `rows` (like [`SpoolSchema::rows`]). A column that
/// `mapping` says was dropped is NULL, and a renamed one has the query's name, in `_unchanged` too. `ends` says for each
/// run of rows, in order, how many there are and where their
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
