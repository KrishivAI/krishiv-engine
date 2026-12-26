// SPDX-License-Identifier: Apache-2.0
//! The exact checks of an overwrite predicate over partition values: [`ExactCheck`] on the files
//! a write removes, and [`check_filter`] on the rows it writes (`replaceWhere`).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, MapArray, RecordBatch, StructArray};
use arrow_schema::SchemaRef;
use delta_kernel::expressions::{PredicateRef, Scalar};
use delta_kernel::schema::{DataType, StructType};
use delta_kernel::{EvaluationHandler as _, SnapshotRef};
use krishiv_common::error::{
    DeltaReplaceWhereMismatch, KrishivError, UnsupportedFeatureTableOperation,
};

use super::sink::internal;
use crate::engine::{DeltaEngine, KrishivEngineData};
use crate::error::from_kernel;
use crate::table::partition_scalar;

/// An overwrite predicate evaluated exactly over scan rows' partition values.
pub(crate) struct ExactCheck {
    /// Per partition column: its physical name (the `partitionValues` key) and type.
    columns: Vec<(String, DataType)>,
    schema: Arc<StructType>,
    predicate: PredicateRef,
    handler: Arc<crate::engine::eval::KrishivEvaluationHandler>,
    name: String,
}

impl ExactCheck {
    pub(crate) fn new(
        e: &DeltaEngine,
        snapshot: &SnapshotRef,
        partitions: &[String],
        predicate: &PredicateRef,
        name: &str,
    ) -> Result<Self, KrishivError> {
        let schema = snapshot.schema();
        let mapping = snapshot.table_configuration().column_mapping_mode();
        let mut columns = Vec::with_capacity(partitions.len());
        let mut fields = Vec::with_capacity(partitions.len());
        for p in partitions {
            let f = schema.field(p).ok_or_else(|| {
                internal(&format!("the partition column {p} is not in the schema"))
            })?;
            columns.push((f.physical_name(mapping).to_owned(), f.data_type().clone()));
            fields.push(f.clone());
        }
        Ok(Self {
            columns,
            schema: Arc::new(StructType::new_unchecked(fields)),
            predicate: Arc::clone(predicate),
            handler: e.evaluation(),
            name: name.to_owned(),
        })
    }

    fn refuse(&self, why: &str) -> KrishivError {
        UnsupportedFeatureTableOperation {
            table_name: self.name.clone(),
            operation: format!(
                "a statement whose partition values cannot be checked exactly ({why})"
            ),
        }
        .into()
    }

    /// Keeps selected only the rows of `batch` whose partition values make the predicate TRUE.
    ///
    /// # Errors
    /// The refusal (`UNSUPPORTED_FEATURE.TABLE_OPERATION`) when a value does not parse, the
    /// predicate does not evaluate, or a partitioned table's scan row carries no partition
    /// values (never read as all-NULL: that would remove the NULL partition's files for every
    /// file, review 2, N4).
    pub(crate) fn narrow(
        &self,
        batch: &RecordBatch,
        selection: &mut [bool],
    ) -> Result<(), KrishivError> {
        let values = batch
            .column_by_name("fileConstantValues")
            .and_then(|c| c.as_any().downcast_ref::<StructArray>())
            .and_then(|s| s.column_by_name("partitionValues"))
            .and_then(|c| c.as_any().downcast_ref::<MapArray>());
        let mut rows = Vec::new();
        let mut at = Vec::new();
        for (i, selected) in selection.iter().enumerate() {
            if !*selected {
                continue;
            }
            let map: HashMap<String, Option<String>> = match values {
                Some(m) if m.is_valid(i) => crate::commit::map_row(m, i)?,
                _ if self.columns.is_empty() => HashMap::new(),
                _ => return Err(self.refuse("a file without its partition values")),
            };
            let row = self
                .columns
                .iter()
                .map(|(physical, t)| {
                    partition_scalar(map.get(physical).and_then(Option::as_ref), t)
                })
                .collect::<Result<Vec<Scalar>, _>>()
                .map_err(|err| self.refuse(&format!("a partition value: {err}")))?;
            rows.push(row);
            at.push(i);
        }
        if rows.is_empty() {
            return Ok(());
        }
        let data = self
            .handler
            .create_many(Arc::clone(&self.schema), rows)
            .map_err(|err| self.refuse(&err.to_string()))?;
        let evaluator = self
            .handler
            .new_predicate_evaluator(Arc::clone(&self.schema), Arc::clone(&self.predicate))
            .map_err(|err| self.refuse(&err.to_string()))?;
        let out = evaluator
            .evaluate(data.as_ref())
            .map_err(|err| self.refuse(&err.to_string()))?;
        let out = KrishivEngineData::from_engine_data(out)
            .map_err(|err| self.refuse(&err.to_string()))?
            .into_batch();
        let hits = out
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .ok_or_else(|| self.refuse("the predicate is not a boolean"))?;
        if hits.len() != at.len() {
            return Err(self.refuse("the predicate returned another row count"));
        }
        for (k, i) in at.into_iter().enumerate() {
            selection[i] = hits.is_valid(k) && hits.value(k);
        }
        Ok(())
    }
}

/// delta-spark's `replaceWhere` constraint (`CheckDeltaInvariant.scala:51-53`: NULL or false
/// fails): every written row's partition values satisfy the filter.
pub(super) fn check_filter(
    e: &DeltaEngine,
    schema: &StructType,
    partitions: &[String],
    batches: &[RecordBatch],
    pred: &PredicateRef,
    text: &str,
    name: &str,
) -> Result<(), KrishivError> {
    let kernel = |err: &delta_kernel::KernelError| from_kernel(err, name);
    let fields = partitions
        .iter()
        .map(|p| {
            schema
                .field(p)
                .cloned()
                .ok_or_else(|| internal(&format!("the partition column {p} is not in the schema")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let part_schema = Arc::new(StructType::new_unchecked(fields));
    let arrow: SchemaRef =
        Arc::new(crate::engine::schema::to_arrow_schema(&part_schema).map_err(|err| kernel(&err))?);
    let evaluator = e
        .evaluation()
        .new_predicate_evaluator(Arc::clone(&part_schema), Arc::clone(pred))
        .map_err(|err| kernel(&err))?;
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let columns = partitions
            .iter()
            .zip(arrow.fields())
            .map(|(p, f)| {
                let c = batch
                    .column_by_name(p)
                    .ok_or_else(|| internal(&format!("the partition column {p} is not written")))?;
                crate::engine::relabel::relabel(c, f.data_type())
                    .or_else(|_| {
                        // Not the default safe cast: a value that does not fit fails, never
                        // turns into NULL (the session casts first; this catches a gap).
                        arrow_cast::cast_with_options(
                            c,
                            f.data_type(),
                            &arrow_cast::CastOptions {
                                safe: false,
                                ..arrow_cast::CastOptions::default()
                            },
                        )
                    })
                    .map_err(|err| internal(&format!("the partition column {p}: {err}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let part = RecordBatch::try_new(Arc::clone(&arrow), columns)
            .map_err(|err| internal(&format!("a write's partition values: {err}")))?;
        let out = evaluator
            .evaluate(&KrishivEngineData::new(part.clone()))
            .map_err(|err| kernel(&err))?;
        let out = KrishivEngineData::from_engine_data(out)
            .map_err(|err| kernel(&err))?
            .into_batch();
        let result = out.column(0).as_boolean();
        if let Some(row) = (0..result.len()).find(|i| result.is_null(*i) || !result.value(*i)) {
            let values = partitions
                .iter()
                .enumerate()
                .map(|(i, p)| {
                    let v = arrow_cast::display::array_value_to_string(part.column(i), row)
                        .unwrap_or_default();
                    format!(" - {p} : {v}")
                })
                .collect::<Vec<_>>()
                .join("\n");
            return Err(DeltaReplaceWhereMismatch {
                replace_where: text.to_owned(),
                message: format!(
                    "[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint EXPRESSION({text}) \
                     ({text}) violated by row with values:\n{values}"
                ),
            }
            .into());
        }
    }
    Ok(())
}
