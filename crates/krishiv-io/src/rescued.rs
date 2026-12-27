// SPDX-License-Identifier: Apache-2.0
//! The rescued data column: what a record holds that the table schema has no
//! place for, as one JSON object per row.
//!
//! A Krishiv extension for file streams, off by default. A field that is not
//! in the schema (one whose name differs only in case is not, where names
//! match exactly) and a value that does not convert to its column's type go
//! to the column instead of being dropped, and such a value no longer makes
//! its record malformed: `DROPMALFORMED` keeps the row and `FAILFAST` reads
//! it. The object is keyed by field, keeps the nesting of structs, and ends
//! with the path of the record's file. A row that lost nothing has null.
//!
//! The values are the raw input: a reader of the column sees what was in the
//! file, whatever the types of the other columns.

use std::sync::Arc;

use crate::json::push_json_string;

/// The member of a rescued object that holds the path of the record's file.
pub const FILE_PATH_FIELD: &str = "_file_path";

/// The rescued data column of a read
/// ([`crate::FormatOptions::with_rescued_data`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RescuedData {
    column: String,
    file_path: bool,
    /// The file being read, once a scan has opened it.
    path: Option<Arc<str>>,
}

impl RescuedData {
    /// Rescued data in `column`, with the path of each record's file. The
    /// column must be a nullable string of the table schema.
    #[must_use]
    pub fn new(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            file_path: true,
            path: None,
        }
    }

    /// Whether each object holds the path of its record's file.
    #[must_use]
    pub fn with_file_path(mut self, on: bool) -> Self {
        self.file_path = on;
        self
    }

    /// The column's name.
    #[must_use]
    pub fn column(&self) -> &str {
        &self.column
    }

    /// These settings for the records of the file at `path`.
    pub(crate) fn for_file(mut self, path: &str) -> Self {
        self.path = self.file_path.then(|| Arc::from(path));
        self
    }

    /// The path that each object holds, if any.
    pub(crate) fn path(&self) -> Option<&str> {
        self.path.as_deref()
    }
}

/// A JSON object of rescued members, in the order they were met.
#[derive(Debug, Default)]
pub(crate) struct RescuedObject {
    members: Vec<(String, String)>,
}

impl RescuedObject {
    /// Drops the member of this name: a later value of it went into its column.
    pub(crate) fn remove(&mut self, name: &str) {
        self.members.retain(|(n, _)| n != name);
    }

    /// Adds the member `name` with the JSON text `value`. Of a repeated name
    /// the last value stays.
    pub(crate) fn add(&mut self, name: &str, value: String) {
        match self.members.iter_mut().find(|(n, _)| n == name) {
            Some((_, v)) => *v = value,
            None => self.members.push((name.to_owned(), value)),
        }
    }

    /// The object's text, or `None` when it has no members.
    pub(crate) fn finish(self) -> Option<String> {
        (!self.members.is_empty()).then(|| self.write())
    }

    /// As [`Self::finish`] for a whole record: `path`, when given, is the last
    /// member and replaces a rescued field of that name.
    pub(crate) fn finish_record(mut self, path: Option<&str>) -> Option<String> {
        if self.members.is_empty() {
            return None;
        }
        if let Some(path) = path {
            self.members.retain(|(n, _)| n != FILE_PATH_FIELD);
            let mut text = String::with_capacity(path.len() + 2);
            push_json_string(path, &mut text);
            self.members.push((FILE_PATH_FIELD.to_owned(), text));
        }
        Some(self.write())
    }

    fn write(&self) -> String {
        let len = self.members.iter().map(|(n, v)| n.len() + v.len() + 4);
        let mut out = String::with_capacity(len.sum::<usize>() + 2);
        out.push('{');
        for (i, (name, value)) in self.members.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            push_json_string(name, &mut out);
            out.push(':');
            out.push_str(value);
        }
        out.push('}');
        out
    }
}
