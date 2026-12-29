// SPDX-License-Identifier: Apache-2.0
//! `VACUUM … USING INVENTORY`: the candidates from a table or query of the user's instead of a
//! listing (delta-spark `VacuumCommand.getFilesFromInventory`).
//!
//! The rows are the user's, so a path is taken only when it names something below the table root:
//! other spellings of a path (`a//b`, `a/../b`) are brought to the listing's, so that a live file is
//! recognised however the inventory writes it, and one that leaves the root is never a candidate
//! (delta-spark deletes the file it names).

use std::fmt;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, SchemaRef};
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::{
    DeltaInvalidInventorySchema, InternalError, KrishivError, RowValueIsNull,
};
use object_store::path::Path;

use super::run::entry_bytes;
use super::{HiddenNames, ListedEntry, Sorter};

/// The rows of an inventory, in batches of its schema.
pub type InventoryRows = BoxStream<'static, Result<RecordBatch, KrishivError>>;

type Open = dyn Fn() -> BoxFuture<'static, Result<InventoryRows, KrishivError>> + Send + Sync;

/// The required columns with their Arrow type and their name in a Spark schema tree. The order
/// counts.
const COLUMNS: [(&str, DataType, &str); 4] = [
    ("path", DataType::Utf8, "string"),
    ("length", DataType::Int64, "long"),
    ("isDir", DataType::Boolean, "boolean"),
    ("modificationTime", DataType::Int64, "long"),
];

/// An inventory: `path` (absolute, not URL-encoded), `length`, `isDir` and `modificationTime`
/// (milliseconds since the epoch) of what lies below the table root.
#[derive(Clone)]
pub struct Inventory {
    schema: SchemaRef,
    open: Arc<Open>,
}

impl fmt::Debug for Inventory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Inventory")
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl Inventory {
    /// The inventory whose rows `open` starts reading, in batches of `schema`. Nothing is read
    /// before the run's own checks have passed.
    pub fn new<F>(schema: SchemaRef, open: F) -> Self
    where
        F: Fn() -> BoxFuture<'static, Result<InventoryRows, KrishivError>> + Send + Sync + 'static,
    {
        Self {
            schema,
            open: Arc::new(open),
        }
    }

    /// Checks the schema: the four columns by exact name, in order, each once, of their type and
    /// nullable. Other columns may stand anywhere.
    ///
    /// # Errors
    /// `DELTA_INVALID_INVENTORY_SCHEMA`.
    pub fn check(&self) -> Result<(), KrishivError> {
        let mut given = self
            .schema
            .fields()
            .iter()
            .filter(|f| COLUMNS.iter().any(|(name, ..)| name == f.name()));
        let matches = COLUMNS
            .iter()
            .all(|(name, ty, _)| given.next().is_some_and(|f| is_column(f, name, ty)));
        if matches && given.next().is_none() {
            return Ok(());
        }
        let mut expected_schema = "root\n".to_owned();
        for (name, _, ty) in &COLUMNS {
            expected_schema.push_str(" |-- ");
            expected_schema.push_str(name);
            expected_schema.push_str(": ");
            expected_schema.push_str(ty);
            expected_schema.push_str(" (nullable = true)\n");
        }
        Err(DeltaInvalidInventorySchema { expected_schema }.into())
    }

    /// The candidates: the rows whose path starts with `base` (the root as
    /// [`crate::table::hadoop_path`] writes it) and a `/`, relative to it. A hidden name is looked
    /// for at the start of the relative path only, as delta-spark does, so `a/_b/f` is one.
    ///
    /// # Errors
    /// [`Self::check`]'s; `ROW_VALUE_IS_NULL` for a candidate without a length, a kind or a time;
    /// what reading the rows raises; the memory error when `sorter`'s pool cannot hold them.
    pub async fn entries(
        &self,
        base: &str,
        hidden: &HiddenNames,
        sorter: Option<&Sorter>,
    ) -> Result<Vec<ListedEntry>, KrishivError> {
        self.check()?;
        let mut at = [0; COLUMNS.len()];
        for (slot, (name, ..)) in at.iter_mut().zip(&COLUMNS) {
            *slot = self.schema.index_of(name).map_err(|e| broken(&e))?;
        }
        let prefix = format!("{base}/");
        let read = self.read_rows(at, prefix, hidden, sorter);
        let Some(sorter) = sorter else {
            return read.await;
        };
        // Neither opening the rows nor waiting for a batch outlives the statement.
        tokio::select! {
            biased;
            () = sorter.query().cancelled() => Err(sorter.query().cancellation()),
            out = read => out,
        }
    }

    async fn read_rows(
        &self,
        at: [usize; COLUMNS.len()],
        prefix: String,
        hidden: &HiddenNames,
        sorter: Option<&Sorter>,
    ) -> Result<Vec<ListedEntry>, KrishivError> {
        let mut held = sorter.map(|s| s.budget("VacuumInventory"));
        let mut out = Vec::new();
        let mut rows = (self.open)().await?;
        while let Some(batch) = rows.next().await {
            let batch = batch?.project(&at).map_err(|e| broken(&e))?;
            let from = out.len();
            read(&batch, &prefix, hidden, &mut out)?;
            if let Some(held) = &mut held {
                held.try_grow(out[from..].iter().map(entry_bytes).sum())
                    .map_err(KrishivError::from)?;
            }
        }
        Ok(out)
    }
}

fn is_column(field: &Field, name: &str, ty: &DataType) -> bool {
    let same = match field.data_type() {
        DataType::LargeUtf8 | DataType::Utf8View => *ty == DataType::Utf8,
        given => given == ty,
    };
    same && field.name() == name && field.is_nullable()
}

/// Appends the candidates of `batch`, the four columns in order.
fn read(
    batch: &RecordBatch,
    prefix: &str,
    hidden: &HiddenNames,
    out: &mut Vec<ListedEntry>,
) -> Result<(), KrishivError> {
    let paths = arrow_cast::cast(batch.column(0), &DataType::Utf8View).map_err(|e| broken(&e))?;
    let paths = paths.as_string_view();
    let lengths = longs(batch.column(1))?;
    let kinds = batch
        .column(2)
        .as_boolean_opt()
        .ok_or_else(|| broken(&"isDir is not a boolean"))?;
    let times = longs(batch.column(3))?;
    let present = |column: &dyn Array, index: usize, row: usize| -> Result<(), KrishivError> {
        if column.is_null(row) {
            return Err(RowValueIsNull {
                index: index.to_string(),
            }
            .into());
        }
        Ok(())
    };
    for (row, path) in paths.iter().enumerate() {
        let Some(relative) = path.and_then(|p| p.strip_prefix(prefix)) else {
            continue;
        };
        if hidden.is_hidden(relative) {
            continue;
        }
        present(lengths, 1, row)?;
        present(kinds, 2, row)?;
        present(times, 3, row)?;
        let Some(path) = below_root(relative) else {
            tracing::warn!(
                path = relative,
                "VACUUM skips an inventory path that names nothing below the table root"
            );
            continue;
        };
        // Another spelling of a hidden name (`//_delta_log/…`), or a file in UniForm Iceberg's
        // `metadata`, which delta-spark hides only as the directory's own row.
        if (path.parts().next()).is_some_and(|first| hidden.is_hidden(first.as_ref())) {
            continue;
        }
        out.push(ListedEntry {
            path,
            is_dir: kinds.value(row),
            modified_ms: times.value(row),
            size: u64::try_from(lengths.value(row)).unwrap_or(0),
        });
    }
    Ok(())
}

fn longs(column: &ArrayRef) -> Result<&arrow_array::Int64Array, KrishivError> {
    column
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| broken(&"a number of the inventory is not a long"))
}

/// `relative` as the listing writes it: without empty and `.` names, each `..` resolved. `None` for
/// the root itself, a path that leaves the root, or a name no object path holds.
fn below_root(relative: &str) -> Option<Path> {
    let mut names = Vec::new();
    for name in relative.split('/') {
        match name {
            "" | "." => {}
            ".." => {
                names.pop()?;
            }
            name => names.push(name),
        }
    }
    if names.is_empty() {
        return None;
    }
    Path::parse(names.join("/")).ok()
}

fn broken(error: &dyn fmt::Display) -> KrishivError {
    InternalError {
        message: format!("VACUUM cannot read the inventory: {error}"),
    }
    .into()
}
