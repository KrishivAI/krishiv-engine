// SPDX-License-Identifier: Apache-2.0
//! The statements that apply staged rows to the target (design 0.4-stream-pg-sink §4.3).
//!
//! PostgreSQL refuses an upsert that names one key twice (SQLSTATE 21000), so of the rows of one
//! statement only the last per key is sent. That needs the server's idea of "the same key":
//! [`KeyForm`] says how two values that differ in bytes are equal for the unique index. A type whose
//! equality is not known here cannot be a key, which the checks at the start refuse.

use arrow_array::{Array, ArrayRef, BooleanArray};
use std::borrow::Cow;
use tokio_postgres::types::Type;

use super::group::Transactions;
use crate::clock::Clock;
use crate::dialect::{ColumnType, DateText, Dialect, PostgreSql};
use crate::write::encode::{EncodeError, Parameter, parameter};
use crate::write::session::ServerError;
use crate::write::transaction::MAX_INSERT_BYTES;

/// When two values of a key column are one key to PostgreSQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyForm {
    /// When they are sent as the same bytes.
    Exact,
    /// `real` and `double precision`: the two zeros are equal, and so is every NaN.
    Float,
    /// `character(n)`: spaces at the end do not count.
    Padded,
    /// `character varying(n)`: the server cuts off spaces past `n` characters.
    Limited(usize),
    /// `uuid` sent as text: case, hyphens and braces do not count.
    Uuid,
}

/// A column the sink writes.
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    /// The name in the target.
    pub name: String,
    /// The type of the staged values.
    pub column_type: ColumnType,
    /// The type the parameter is declared with.
    pub declared: Type,
    /// The type of the target's column in SQL text, as `format_type` gives it.
    pub sql_type: String,
}

/// The statements of one sink.
#[derive(Debug, Clone)]
pub struct Statements {
    table: String,
    columns: Vec<Column>,
    key: Vec<(usize, KeyForm)>,
    batch_size: usize,
    names: Vec<String>,
    conflict: String,
}

/// What a batch did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    /// Rows inserted or updated.
    pub written: u64,
    /// Rows deleted.
    pub deleted: u64,
    /// Statements sent.
    pub statements: u64,
}

/// Why a batch was not applied.
#[derive(Debug, thiserror::Error)]
pub enum StatementError {
    /// The server refused the statement.
    #[error(transparent)]
    Server(#[from] ServerError),
    /// A value has no form on the wire.
    #[error(transparent)]
    Encode(#[from] EncodeError),
}

/// One row of a statement.
struct Row<'a> {
    values: Vec<Parameter<'a>>,
    identity: Vec<u8>,
    delete: bool,
}

impl Statements {
    /// `table` is the target in quotes; `key` holds positions in `columns`, and is empty for a sink
    /// that only inserts.
    pub fn new(
        table: String,
        columns: Vec<Column>,
        key: Vec<(usize, KeyForm)>,
        batch_size: usize,
    ) -> Self {
        let names: Vec<String> = columns.iter().map(|column| column.name.clone()).collect();
        let conflict = conflict_text(&names, &key);
        Self {
            table,
            columns,
            key,
            batch_size,
            names,
            conflict,
        }
    }

    /// Applies `rows` rows in their order. `arrays` holds the values of the columns; a row that
    /// `deletes` marks true is deleted by its key. NULL there is not a delete.
    ///
    /// # Errors
    /// [`StatementError`]; the transaction is then of no use.
    pub async fn apply(
        &self,
        session: &mut dyn Transactions,
        arrays: &[ArrayRef],
        deletes: Option<&BooleanArray>,
        rows: usize,
        clock: &Clock<'_>,
    ) -> Result<Counts, StatementError> {
        let most = PostgreSql
            .rows_per_insert(self.batch_size, self.columns.len())
            .max(1);
        let mut counts = Counts::default();
        let mut next = 0;
        while next < rows {
            let mut window: Vec<Row<'_>> = Vec::new();
            let mut bytes = 0;
            while next < rows && window.len() < most {
                let row = self.row(arrays, deletes, next, clock)?;
                let size: usize = row.values.iter().map(Parameter::size).sum();
                if !window.is_empty() && bytes + size > MAX_INSERT_BYTES {
                    break;
                }
                bytes += size;
                window.push(row);
                next += 1;
            }
            self.send(session, window, &mut counts).await?;
        }
        Ok(counts)
    }

    fn row<'a>(
        &self,
        arrays: &'a [ArrayRef],
        deletes: Option<&BooleanArray>,
        row: usize,
        clock: &Clock<'_>,
    ) -> Result<Row<'a>, EncodeError> {
        let mut values = Vec::with_capacity(self.columns.len());
        for (position, column) in self.columns.iter().enumerate() {
            let array = arrays
                .get(position)
                .ok_or(EncodeError::Mismatch { position })?;
            values.push(parameter(
                array.as_ref(),
                Some(&column.column_type),
                row,
                position,
                clock,
                DateText::WithOffset,
            )?);
        }
        let mut identity = Vec::new();
        for (position, form) in &self.key {
            push_identity(&mut identity, &values[*position], *form);
        }
        Ok(Row {
            values,
            identity,
            delete: deletes.is_some_and(|deletes| deletes.is_valid(row) && deletes.value(row)),
        })
    }

    async fn send(
        &self,
        session: &mut dyn Transactions,
        mut window: Vec<Row<'_>>,
        counts: &mut Counts,
    ) -> Result<(), StatementError> {
        if !self.key.is_empty() {
            window = last_per_key(window);
        }
        let (deletes, writes): (Vec<Row<'_>>, Vec<Row<'_>>) =
            window.into_iter().partition(|row| row.delete);
        self.delete(session, deletes, counts).await?;
        if writes.is_empty() {
            return Ok(());
        }
        // The clause names the row to be written `excluded`, which the target may be called too.
        let target = if self.conflict.is_empty() {
            Cow::Borrowed(self.table.as_str())
        } else {
            Cow::Owned(format!("{} AS krishiv_target", self.table))
        };
        let mut text = PostgreSql.insert_text(&target, &self.names, writes.len());
        text.push_str(&self.conflict);
        let types: Vec<Type> = (0..writes.len())
            .flat_map(|_| self.columns.iter().map(|column| column.declared.clone()))
            .collect();
        let values: Vec<Parameter<'_>> = writes.into_iter().flat_map(|row| row.values).collect();
        counts.written += session.apply(&text, &types, &values).await?;
        counts.statements += 1;
        Ok(())
    }

    /// One statement for the keys without a NULL, and one for each other key, because `IN` is never
    /// true for a NULL.
    async fn delete(
        &self,
        session: &mut dyn Transactions,
        rows: Vec<Row<'_>>,
        counts: &mut Counts,
    ) -> Result<(), StatementError> {
        let mut whole = Vec::new();
        let mut whole_rows = 0;
        for row in rows {
            let mut row: Vec<Option<Parameter<'_>>> = row.values.into_iter().map(Some).collect();
            let key: Vec<Parameter<'_>> = self
                .key
                .iter()
                .map(|(position, _)| row[*position].take().unwrap_or(Parameter::Null))
                .collect();
            if !key.contains(&Parameter::Null) {
                whole.extend(key);
                whole_rows += 1;
                continue;
            }
            let nulls: Vec<bool> = key.iter().map(|value| *value == Parameter::Null).collect();
            let text = self.delete_null_text(&nulls);
            let types: Vec<Type> = self
                .key_columns()
                .zip(&nulls)
                .filter(|(_, null)| !**null)
                .map(|(column, _)| column.declared.clone())
                .collect();
            let values: Vec<Parameter<'_>> = key
                .into_iter()
                .filter(|value| *value != Parameter::Null)
                .collect();
            counts.deleted += session.apply(&text, &types, &values).await?;
            counts.statements += 1;
        }
        if whole_rows > 0 {
            let types: Vec<Type> = (0..whole_rows)
                .flat_map(|_| self.key_columns().map(|column| column.declared.clone()))
                .collect();
            counts.deleted += session
                .apply(&self.delete_text(whole_rows), &types, &whole)
                .await?;
            counts.statements += 1;
        }
        Ok(())
    }

    fn key_columns(&self) -> impl Iterator<Item = &Column> {
        self.key
            .iter()
            .map(|(position, _)| &self.columns[*position])
    }

    fn delete_text(&self, rows: usize) -> String {
        let names: Vec<String> = self
            .key_columns()
            .map(|column| PostgreSql.quote(&column.name))
            .collect();
        let mut number = 0;
        let values: Vec<String> = (0..rows)
            .map(|_| {
                let row: Vec<String> = self
                    .key_columns()
                    .map(|column| {
                        number += 1;
                        format!("${number}::{}", column.sql_type)
                    })
                    .collect();
                format!("({})", row.join(","))
            })
            .collect();
        format!(
            "DELETE FROM {} WHERE ({}) IN (VALUES {})",
            self.table,
            names.join(","),
            values.join(",")
        )
    }

    fn delete_null_text(&self, nulls: &[bool]) -> String {
        let mut number = 0;
        let tests: Vec<String> = self
            .key_columns()
            .zip(nulls)
            .map(|(column, null)| {
                let name = PostgreSql.quote(&column.name);
                if *null {
                    format!("{name} IS NULL")
                } else {
                    number += 1;
                    format!("{name} = ${number}::{}", column.sql_type)
                }
            })
            .collect();
        format!("DELETE FROM {} WHERE {}", self.table, tests.join(" AND "))
    }
}

/// What an insert does with a key the table has.
fn conflict_text(names: &[String], key: &[(usize, KeyForm)]) -> String {
    if key.is_empty() {
        return String::new();
    }
    let keys: Vec<String> = key
        .iter()
        .map(|(position, _)| PostgreSql.quote(&names[*position]))
        .collect();
    let others: Vec<String> = names
        .iter()
        .enumerate()
        .filter(|(position, _)| key.iter().all(|(key, _)| key != position))
        .map(|(_, name)| {
            let name = PostgreSql.quote(name);
            format!("{name} = EXCLUDED.{name}")
        })
        .collect();
    let action = if others.is_empty() {
        "NOTHING".to_owned()
    } else {
        format!("UPDATE SET {}", others.join(", "))
    };
    format!(" ON CONFLICT ({}) DO {action}", keys.join(","))
}

/// The last row of every key, sorted by key: two writers then lock the rows in one order.
fn last_per_key(mut rows: Vec<Row<'_>>) -> Vec<Row<'_>> {
    // The sort keeps the order of equal keys, so the last of a run is the newest row.
    rows.sort_by(|a, b| a.identity.cmp(&b.identity));
    let mut kept: Vec<Row<'_>> = Vec::with_capacity(rows.len());
    for row in rows {
        match kept.last_mut() {
            Some(last) if last.identity == row.identity => *last = row,
            _ => kept.push(row),
        }
    }
    kept
}

/// Adds bytes that are equal exactly when the server takes the values for one key. Each value has
/// its length in front, so that `("a", "bc")` is not `("ab", "c")`.
fn push_identity(out: &mut Vec<u8>, value: &Parameter<'_>, form: KeyForm) {
    let mut push = |bytes: &[u8]| {
        out.push(1);
        out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
        out.extend_from_slice(bytes);
    };
    match value {
        Parameter::Null => out.push(0),
        Parameter::Boolean(value) => push(&[u8::from(*value)]),
        Parameter::Int(value) => push(&value.to_be_bytes()),
        Parameter::Long(value) => push(&value.to_be_bytes()),
        Parameter::Float(value) => push(&one_float(f64::from(*value)).to_be_bytes()),
        Parameter::Double(value) => push(&one_float(*value).to_be_bytes()),
        Parameter::Bytes(bytes) => push(bytes),
        Parameter::Str(text) => push_text(&mut push, text, form),
        Parameter::Text(text) => push_text(&mut push, text, form),
    }
}

fn push_text(push: &mut impl FnMut(&[u8]), text: &str, form: KeyForm) {
    match form {
        KeyForm::Exact | KeyForm::Float => push(text.as_bytes()),
        KeyForm::Padded => push(text.trim_end_matches(' ').as_bytes()),
        KeyForm::Limited(most) => {
            let end = text
                .char_indices()
                .nth(most)
                .map_or(text.len(), |(index, _)| index);
            push(&text.as_bytes()[..end]);
        }
        KeyForm::Uuid => {
            let digits: Vec<u8> = text
                .bytes()
                .filter(u8::is_ascii_hexdigit)
                .map(|digit| digit.to_ascii_lowercase())
                .collect();
            push(&digits);
        }
    }
}

/// One of the values that are equal to PostgreSQL.
fn one_float(value: f64) -> f64 {
    if value.is_nan() {
        f64::NAN
    } else if value == 0.0 {
        0.0
    } else {
        value
    }
}

#[cfg(test)]
#[path = "statement_tests.rs"]
mod tests;
