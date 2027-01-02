// SPDX-License-Identifier: Apache-2.0
//! [`VectorColumns`]: which array columns of a file table every file stores as vectors of one
//! length, found while the footers are read (design P3-T075 §4).

use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Schema, SchemaRef};
use krishiv_io::FileMetadata;
use krishiv_types::arrow::is_vector_carrier;

/// What the files read so far store a column as.
#[derive(Debug, Clone, PartialEq)]
enum Stored {
    /// No file read yet.
    Unread,
    /// Every file stores vectors of this one type.
    Vectors(ArrowType),
    /// A file stores something else, or lacks the column.
    Other,
}

/// The `array<float>` and `array<double>` columns of a table, and what its files store them as.
#[derive(Debug, Clone)]
pub(super) struct VectorColumns {
    case_sensitive: bool,
    /// Each such column's place in the table.
    columns: Vec<(usize, Stored)>,
}

impl VectorColumns {
    /// The array columns of `table`, before any file.
    pub(super) fn new(table: &Schema, case_sensitive: bool) -> Self {
        let columns = table
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| element(f.data_type()).is_some())
            .map(|(i, _)| (i, Stored::Unread))
            .collect();
        Self {
            case_sensitive,
            columns,
        }
    }

    /// Adds a file of the table `table`.
    pub(super) fn file(&mut self, table: &Schema, meta: &dyn FileMetadata) {
        if self.columns.iter().all(|(_, s)| *s == Stored::Other) {
            return;
        }
        let file = meta.schema();
        let case_sensitive = self.case_sensitive;
        for (i, stored) in &mut self.columns {
            let column = table.field(*i);
            let found = stored_as(&file, column.name(), case_sensitive);
            let vectors =
                found.filter(|t| is_vector_carrier(t) && element(t) == element(column.data_type()));
            *stored = match (&*stored, vectors) {
                (Stored::Unread, Some(t)) => Stored::Vectors(t.clone()),
                (Stored::Vectors(known), Some(t)) if known == t => continue,
                _ => Stored::Other,
            };
        }
    }

    /// `table` with the vector types of the columns every file stores as such; `None` when there
    /// is no such column.
    pub(super) fn apply(&self, table: &SchemaRef) -> Option<SchemaRef> {
        let mut fields = table.fields().to_vec();
        let mut changed = false;
        for (i, stored) in &self.columns {
            if let (Stored::Vectors(t), Some(field)) = (stored, fields.get_mut(*i)) {
                *field = Arc::new(field.as_ref().clone().with_data_type(t.clone()));
                changed = true;
            }
        }
        changed.then(|| Arc::new(Schema::new_with_metadata(fields, table.metadata().clone())))
    }
}

/// The type `file` stores the column `name` as: the one column the scan finds by that name.
fn stored_as<'a>(file: &'a Schema, name: &str, case_sensitive: bool) -> Option<&'a ArrowType> {
    let want = name.to_lowercase();
    let mut found = file.fields().iter().filter(|f| {
        if case_sensitive {
            f.name() == name
        } else {
            f.name().to_lowercase() == want
        }
    });
    let first = found.next()?;
    found.next().is_none().then(|| first.data_type())
}

/// The element type of a list or vector of floating-point numbers.
fn element(list: &ArrowType) -> Option<&ArrowType> {
    match list {
        ArrowType::List(f) | ArrowType::FixedSizeList(f, _) => {
            Some(f.data_type()).filter(|t| matches!(t, ArrowType::Float32 | ArrowType::Float64))
        }
        _ => None,
    }
}
