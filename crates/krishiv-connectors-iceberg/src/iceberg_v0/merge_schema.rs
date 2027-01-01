// SPDX-License-Identifier: Apache-2.0
//! `mergeSchema` on an append: rows matched to the table's columns by name, with the columns the
//! table lacks added to it **in the append's own commit** (FEB-5 item 2).
//!
//! Iceberg's Spark writer (`SparkWriteBuilder.java`, `unionByNameWith`) updates the schema in a
//! commit of its own before the job runs, so a failed write leaves the wider table behind. Here
//! the new schema is staged: the data files and manifests are written under metadata that has it
//! in memory only, and the commit carries `AddSchema` and `SetCurrentSchema` beside the snapshot.
//! A write that fails leaves the table as it was.
//!
//! Rules:
//! - A column of the rows is the table's column of the same name; without one, the only column
//!   that differs in case alone (a write never adds `ID` beside `id`). Two candidates are refused.
//! - A new column goes after the table's columns, optional at every level, with a fresh field id.
//! - The table's own columns keep their id, type, `required` and doc. A column of the table that
//!   the rows lack is NULL in them; a required one is refused.
//! - A column whose type differs from the table's is refused: this adds columns, it never widens.
//! - A schema or column id that changed under the write is a commit conflict (`validate.rs`): the
//!   files carry field ids that another writer may have given to another column.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use arrow_schema::{Field, SchemaRef};
use iceberg::spec::{Schema, TableMetadata};
use krishiv_common::error::{
    IncompatibleDataForTableAmbiguousColumnName, IncompatibleDataForTableCannotFindData,
    KrishivError, KrishivUnsupportedFeature,
};
use krishiv_exec::planner::WriteRequest;

use super::append::NewManifests;
use super::mv_sink::with_current_schema;
use super::sink::{WriteTarget, internal, same_shape};
use super::types::{arrow_schema, mv_schema};
use super::validate::Validation;

/// Whether `request` asks for its new columns to be added (`mergeSchema`, or Iceberg's older
/// `merge-schema`; option names and the value in any case, as Spark reads them).
pub(super) fn requested(request: &WriteRequest) -> bool {
    request.options.iter().any(|(k, v)| {
        (k.eq_ignore_ascii_case("mergeSchema") || k.eq_ignore_ascii_case("merge-schema"))
            && v.eq_ignore_ascii_case("true")
    })
}

/// An append whose rows are not the table's columns in order: how they become them, and the
/// schema the commit adds.
#[derive(Debug)]
pub(super) struct Merged {
    /// The table as the provider pinned it: what the commit is built on. The sink's own target
    /// holds the metadata with the wider schema, which exists in memory only.
    pub(super) original: TableMetadata,
    /// The wider schema, `None` when the rows bring no new column.
    added: Option<Added>,
    /// Per column of the written schema, the rows' column (`None`: NULL).
    columns: Vec<Option<usize>>,
}

/// The schema a write adds.
#[derive(Debug)]
struct Added {
    schema: Schema,
    /// The table's `last-column-id` that the new ids follow.
    fresh_after: i32,
}

/// `target` and the plan of a `mergeSchema` append of `input` into it; `None` when `input` already
/// is the table's columns, by their exact names, in order.
///
/// # Errors
/// An ambiguous column name, a required column the rows lack, a column of another type, a new
/// column of a type Iceberg does not have (module docs).
pub(super) fn merge(
    target: &WriteTarget,
    input: &SchemaRef,
    table_name: &str,
) -> Result<Option<(WriteTarget, Merged)>, KrishivError> {
    let base = &target.base;
    let table = arrow_schema(base.current_schema())?;
    let Matched { mut columns, new } = match_columns(input, &table, table_name)?;
    // A name in another case takes the plan too: the sink's input check is case-sensitive.
    let as_is = columns
        .iter()
        .enumerate()
        .all(|(i, c)| *c == Some(i) && input.field(i).name() == table.field(i).name());
    if new.is_empty() && as_is {
        return Ok(None);
    }
    let added = if new.is_empty() {
        None
    } else {
        let fields: Vec<_> = new.iter().map(|i| input.field(*i).clone()).collect();
        columns.extend(new.into_iter().map(Some));
        Some(Added {
            schema: widen(
                base.current_schema(),
                &arrow_schema::Schema::new(fields),
                base.last_column_id(),
            )?,
            fresh_after: base.last_column_id(),
        })
    };
    let writing = match &added {
        Some(a) => with_current_schema(base, a.schema.clone())?,
        None => base.clone(),
    };
    let widened = WriteTarget {
        committer: Arc::clone(&target.committer),
        branch: target.branch.clone(),
        staged: target.staged.clone(),
        base: writing,
        registered: target.registered.clone(),
        file_io: target.file_io.clone(),
        max_metadata_bytes: target.max_metadata_bytes,
        max_open_files: target.max_open_files,
        statistics: target.statistics,
        max_intervening: target.max_intervening,
    };
    Ok(Some((
        widened,
        Merged {
            original: base.clone(),
            added,
            columns,
        },
    )))
}

/// [`match_columns`]' answer.
struct Matched {
    /// Per table column, the rows' column.
    columns: Vec<Option<usize>>,
    /// The rows' columns the table lacks, in the rows' order.
    new: Vec<usize>,
}

fn match_columns(
    input: &SchemaRef,
    table: &SchemaRef,
    table_name: &str,
) -> Result<Matched, KrishivError> {
    let ambiguous = |name: &str| -> KrishivError {
        IncompatibleDataForTableAmbiguousColumnName {
            table_name: table_name.to_owned(),
            col_name: quoted(name),
        }
        .into()
    };
    let mut columns: Vec<Option<usize>> = vec![None; table.fields().len()];
    let mut new: Vec<usize> = Vec::new();
    for (i, field) in input.fields().iter().enumerate() {
        let name = field.name();
        let Some(at) = position(table, name).map_err(|()| ambiguous(name))? else {
            if new.iter().any(|n| same_name(input.field(*n).name(), name)) {
                return Err(ambiguous(name));
            }
            new.push(i);
            continue;
        };
        let column = table.field(at);
        if columns[at].replace(i).is_some() {
            return Err(ambiguous(column.name()));
        }
        if !same_shape(field.data_type(), column.data_type()) {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "a mergeSchema append into the Iceberg table {table_name} whose column {} is {} \
                     where the table has {}: it adds columns and never changes one's type",
                    quoted(column.name()),
                    field.data_type(),
                    column.data_type(),
                ),
            }
            .into());
        }
    }
    for (column, from) in table.fields().iter().zip(&columns) {
        if from.is_none() && !column.is_nullable() {
            return Err(IncompatibleDataForTableCannotFindData {
                table_name: table_name.to_owned(),
                col_name: quoted(column.name()),
            }
            .into());
        }
    }
    Ok(Matched { columns, new })
}

/// The table's column called `name`: the exact name, else the only one that differs in case.
fn position(table: &SchemaRef, name: &str) -> Result<Option<usize>, ()> {
    if let Some(i) = table.fields().iter().position(|f| f.name() == name) {
        return Ok(Some(i));
    }
    let mut like = (0..table.fields().len()).filter(|i| same_name(table.field(*i).name(), name));
    match (like.next(), like.next()) {
        (Some(_), Some(_)) => Err(()),
        (one, _) => Ok(one),
    }
}

/// Names equal up to case, as Spark's case-insensitive resolver compares them.
fn same_name(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b) || a.to_lowercase() == b.to_lowercase()
}

fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// `head`'s fields unchanged, then `new` with ids after `last_column_id`.
fn widen(
    head: &Schema,
    new: &arrow_schema::Schema,
    last_column_id: i32,
) -> Result<Schema, KrishivError> {
    let new = mv_schema(new, head, last_column_id)?;
    Schema::builder()
        .with_fields(
            head.as_struct()
                .fields()
                .iter()
                .chain(new.as_struct().fields())
                .cloned(),
        )
        .with_identifier_field_ids(head.identifier_field_ids())
        .build()
        .map_err(|e| internal(format!("the table's schema with the write's columns: {e}")))
}

impl Merged {
    /// `batch` as the written schema's columns, in order; `table` is that schema.
    pub(super) fn arrange(
        &self,
        batch: &RecordBatch,
        table: &SchemaRef,
    ) -> Result<RecordBatch, KrishivError> {
        let rows = batch.num_rows();
        let input = batch.schema();
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for (column, from) in table.fields().iter().zip(&self.columns) {
            if let Some(i) = from {
                fields.push(input.field(*i).clone().with_name(column.name()));
                arrays.push(Arc::clone(batch.column(*i)));
            } else {
                fields.push(Field::new(column.name(), column.data_type().clone(), true));
                arrays.push(new_null_array(column.data_type(), rows));
            }
        }
        RecordBatch::try_new_with_options(
            Arc::new(arrow_schema::Schema::new(fields)),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| internal(format!("the rows of a mergeSchema append: {e}")))
    }

    /// Stages the schema in the append's commit; the checks a rebase of it makes.
    pub(super) fn stage(&self, new: &mut NewManifests, max_intervening: usize) -> Validation {
        let mut validation = Validation::none();
        validation.max_intervening = max_intervening;
        if let Some(a) = &self.added {
            new.schema = Some(a.schema.clone());
            new.schema_last_column_id = Some(a.fresh_after);
            validation.staged_schema_id = Some(self.original.current_schema_id());
        }
        validation
    }
}
