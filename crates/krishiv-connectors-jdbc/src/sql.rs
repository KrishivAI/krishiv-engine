// SPDX-License-Identifier: Apache-2.0
//! The SQL text of a read (design 3, 3.1).
//!
//! A [`Statement`] holds text the caller wrote. It may be sent only through the extended protocol,
//! which takes one statement, and [`Statement::inner`] is parsed alone and must return rows before
//! [`Statement::copy`] is sent. A line break goes before every closing text of ours, so that a
//! trailing `--` cannot swallow it.

use std::fmt::Write as _;

use crate::options::{Options, Source};

/// How one column is asked of the server, by its name as the server holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Select<'a> {
    /// The column itself, for a type with a binary decoder.
    Column(&'a str),
    /// The text of the type's output function, for a type without one.
    ServerText(&'a str),
    /// An array of the elements' text, for an array without an element decoder.
    ArrayText(&'a str),
}

/// The Postgres dialect's `quoteIdentifier`.
pub(crate) fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// What follows `FROM`: the `dbtable` text as written, or the `query` as a subquery.
fn from_item(source: &Source) -> String {
    match source {
        Source::Table(table) => table.clone(),
        Source::Query(query) => format!("(\n{query}\n) SPARK_GEN_SUBQ_0"),
    }
}

/// One `SELECT` of a read, with `prepareQuery` in front of it.
#[derive(Clone, PartialEq, Eq)]
pub struct Statement {
    inner: String,
    /// The source's columns unconverted and the names `inner` asks for, when it asks for the text
    /// of one of them.
    source: Option<(String, Vec<String>)>,
}

impl Statement {
    /// The statement whose answer gives the columns and their types.
    #[must_use]
    pub fn schema(options: &Options) -> Self {
        Self {
            inner: format!(
                "{}SELECT * FROM {}\nWHERE 1=0",
                options.prepare_query,
                from_item(&options.source)
            ),
            source: None,
        }
    }

    /// The statement that reads `columns` of the rows every one of `filters` keeps. No column, as
    /// for a count, selects `1` for each row.
    #[must_use]
    pub fn rows(options: &Options, columns: &[Select<'_>], filters: &[&str]) -> Self {
        let converted = columns
            .iter()
            .any(|column| !matches!(column, Select::Column(_)));
        let source = converted.then(|| {
            let names = columns
                .iter()
                .map(|column| match *column {
                    Select::Column(name) | Select::ServerText(name) | Select::ArrayText(name) => {
                        name.to_owned()
                    }
                })
                .collect();
            (Self::schema(options).inner, names)
        });
        let columns: Vec<String> = columns
            .iter()
            .map(|column| match *column {
                Select::Column(name) => quote(name),
                Select::ServerText(name) => {
                    let name = quote(name);
                    // `IS NOT NULL` is false for a composite value with a NULL field.
                    format!(
                        "CASE WHEN {name} IS DISTINCT FROM NULL THEN pg_catalog.format('%s', {name}) END"
                    )
                }
                Select::ArrayText(name) => format!("{}::text::text[]", quote(name)),
            })
            .collect();
        let columns = if columns.is_empty() {
            "1".to_owned()
        } else {
            columns.join(",")
        };
        let mut inner = format!(
            "{}SELECT {}{columns} FROM {}",
            options.prepare_query,
            options.hint,
            from_item(&options.source)
        );
        for (index, filter) in filters.iter().enumerate() {
            let keyword = if index == 0 { "WHERE" } else { "AND" };
            // Writing to a `String` does not fail.
            let _ = write!(inner, "\n{keyword} (\n{filter}\n)");
        }
        Self { inner, source }
    }

    /// The text whose columns are all of the source's own, to parse before [`Statement::inner`],
    /// and the names of those `inner` asks for, in order: a column asked for as text is text there,
    /// whatever its type has become. The text names no column, because the server reads the name of
    /// a column that is gone as the whole row when the table is called the same. `None` when no
    /// column is asked for as text.
    #[must_use]
    pub fn source(&self) -> Option<(&str, &[String])> {
        let (text, names) = self.source.as_ref()?;
        Some((text, names))
    }

    /// The text to parse on its own.
    #[must_use]
    pub fn inner(&self) -> &str {
        &self.inner
    }

    /// The `COPY` that sends the rows in binary.
    #[must_use]
    pub fn copy(&self) -> String {
        format!("COPY (\n{}\n) TO STDOUT (FORMAT binary)", self.inner)
    }
}

/// The text may hold literals of the caller's data, so `Debug` leaves it out.
impl std::fmt::Debug for Statement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Statement").finish_non_exhaustive()
    }
}

#[cfg(test)]
#[path = "sql_tests.rs"]
mod tests;
