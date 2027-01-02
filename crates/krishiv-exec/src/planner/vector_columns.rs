// SPDX-License-Identifier: Apache-2.0
//! [`VectorColumns`]: which array columns of a file table every file stores as vectors of one
//! length, found while the footers are read (design P3-T075 §4).

use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Schema, SchemaRef};
use krishiv_io::FileMetadata;
use krishiv_types::arrow::is_vector_carrier;

/// What one file stores a column as.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Stored {
    /// The file has no row, so it says nothing.
    Nothing,
    /// Vectors of this length, of the table's element type.
    Vectors(i32),
    /// Something else, or the file lacks the column.
    Other,
}

/// The `array<float>` and `array<double>` columns of a table, and what its files store them as.
#[derive(Debug, Clone)]
pub(super) struct VectorColumns {
    case_sensitive: bool,
    /// Each such column's place in the table, and what each file stores it as, in file order.
    columns: Vec<(usize, Vec<Stored>)>,
}

impl VectorColumns {
    /// The array columns of `table`, before any file.
    pub(super) fn new(table: &Schema, case_sensitive: bool) -> Self {
        let columns = table
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| element(f.data_type()).is_some())
            .map(|(i, _)| (i, Vec::new()))
            .collect();
        Self {
            case_sensitive,
            columns,
        }
    }

    /// Adds the next file of the table `table`.
    pub(super) fn file(&mut self, table: &Schema, meta: &dyn FileMetadata) {
        if self.columns.is_empty() {
            return;
        }
        let file = meta.schema();
        let empty = meta.statistics().rows.exact() == Some(&0);
        for (i, files) in &mut self.columns {
            let column = table.field(*i);
            let found = stored_as(&file, column.name(), self.case_sensitive)
                .filter(|t| is_vector_carrier(t) && element(t) == element(column.data_type()));
            files.push(match found {
                _ if empty => Stored::Nothing,
                Some(ArrowType::FixedSizeList(_, n)) => Stored::Vectors(*n),
                _ => Stored::Other,
            });
        }
    }

    /// `table` with a vector type for each column that the files `counts` accepts (by their place)
    /// all store as vectors of one length; `None` when there is no such column. The vectors'
    /// elements are the table's: files name them differently (`item`, `element`).
    pub(super) fn apply(
        &self,
        table: &SchemaRef,
        counts: impl Fn(usize) -> bool,
    ) -> Option<SchemaRef> {
        let mut fields = table.fields().to_vec();
        let mut changed = false;
        for (i, files) in &self.columns {
            let mut stored = files
                .iter()
                .enumerate()
                .filter(|(at, s)| **s != Stored::Nothing && counts(*at))
                .map(|(_, s)| *s);
            let Some(Stored::Vectors(n)) = stored.next() else {
                continue;
            };
            if let Some(field) = fields.get_mut(*i)
                && let ArrowType::List(child) = field.data_type()
                && stored.all(|s| s == Stored::Vectors(n))
            {
                let vectors = ArrowType::FixedSizeList(Arc::clone(child), n);
                *field = Arc::new(field.as_ref().clone().with_data_type(vectors));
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
