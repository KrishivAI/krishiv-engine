// SPDX-License-Identifier: Apache-2.0
//! The change data feed as a Z-set delta, for the IVM consumer (P4-T026).
//!
//! A feed row's `_change_type` becomes its weight: `insert` and `update_postimage` add the row
//! (+1), `delete` and `update_preimage` retract it (-1). The weighted batch holds the table's
//! columns only; the three change columns are dropped, so summing a range's batches over
//! `table@start-1` gives `table@end`. This is an internal view: the SQL and DataFrame reads
//! ([`super::read`]) return Spark's rows and columns unchanged.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Schema};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::batch::{Batch, Weights};

use super::read::{CHANGE_COLUMNS, ChangeBatches};

/// The weight of a `_change_type` value; `None` for a value the Delta protocol does not define.
#[must_use]
pub fn weight_of(change_type: &str) -> Option<i64> {
    match change_type {
        "insert" | "update_postimage" => Some(1),
        "delete" | "update_preimage" => Some(-1),
        _ => None,
    }
}

/// `batch`, a feed batch (the table's columns, then [`CHANGE_COLUMNS`]), as a weighted batch of
/// the table's columns.
///
/// # Errors
/// `INTERNAL_ERROR` when the batch does not end with the change columns, or a `_change_type` is
/// null or not one of the protocol's four values.
pub fn weighted(batch: &RecordBatch) -> Result<Batch, KrishivError> {
    let schema = batch.schema();
    let width = schema.fields().len();
    let tail_matches = width >= CHANGE_COLUMNS.len()
        && schema.fields()[width - CHANGE_COLUMNS.len()..]
            .iter()
            .zip(CHANGE_COLUMNS)
            .all(|(field, name)| field.name() == name);
    if !tail_matches {
        return Err(internal(format!(
            "a change feed batch must end with {CHANGE_COLUMNS:?}, found {:?}",
            schema.fields().iter().map(|f| f.name()).collect::<Vec<_>>()
        )));
    }
    let data_width = width - CHANGE_COLUMNS.len();
    let weights = weights_of(batch.column(data_width).as_ref())?;
    let fields: Vec<_> = schema.fields()[..data_width].to_vec();
    let data = RecordBatch::try_new_with_options(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        batch.columns()[..data_width].to_vec(),
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| internal(format!("change feed batch: {e}")))?;
    Batch::with_weights(data, Weights::Column(weights))
}

fn weights_of(column: &dyn Array) -> Result<Int64Array, KrishivError> {
    let values: Vec<Option<&str>> = match column.data_type() {
        DataType::Utf8View => column.as_string_view().iter().collect(),
        DataType::Utf8 => column.as_string::<i32>().iter().collect(),
        DataType::LargeUtf8 => column.as_string::<i64>().iter().collect(),
        other => {
            return Err(internal(format!(
                "_change_type has type {other}, not a string"
            )));
        }
    };
    values
        .into_iter()
        .map(|value| {
            let value = value.ok_or_else(|| internal("_change_type is null".to_owned()))?;
            weight_of(value).ok_or_else(|| internal(format!("unknown _change_type '{value}'")))
        })
        .collect::<Result<Vec<i64>, _>>()
        .map(Int64Array::from)
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

impl ChangeBatches {
    /// The next batch as a Z-set delta ([`weighted`]), `None` at the end.
    ///
    /// # Errors
    /// [`Self::next`]'s errors and [`weighted`]'s.
    pub async fn next_weighted(&mut self) -> Result<Option<Batch>, KrishivError> {
        self.next().await?.as_ref().map(weighted).transpose()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, StringViewArray,
        TimestampMicrosecondArray,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use krishiv_types::batch::Weights;

    use super::{weight_of, weighted};

    fn feed(change_types: ArrayRef) -> RecordBatch {
        let n = change_types.len();
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("_change_type", change_types.data_type().clone(), true),
            Field::new("_commit_version", DataType::Int64, true),
            Field::new(
                "_commit_timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]);
        let ids: Vec<i32> = (0..i32::try_from(n).unwrap_or(0)).collect();
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(ids)),
                change_types,
                Arc::new(Int64Array::from(vec![1_i64; n])),
                Arc::new(TimestampMicrosecondArray::from(vec![0_i64; n]).with_timezone("UTC")),
            ],
        )
        .unwrap_or_else(|e| panic!("{e}"))
    }

    #[test]
    fn the_four_change_types_have_their_signs() {
        assert_eq!(weight_of("insert"), Some(1));
        assert_eq!(weight_of("update_postimage"), Some(1));
        assert_eq!(weight_of("delete"), Some(-1));
        assert_eq!(weight_of("update_preimage"), Some(-1));
        assert_eq!(weight_of("INSERT"), None);
        assert_eq!(weight_of(""), None);
    }

    #[test]
    fn a_feed_batch_keeps_the_table_columns_and_weighs_its_rows() {
        let types: ArrayRef = Arc::new(StringViewArray::from(vec![
            "insert",
            "update_preimage",
            "update_postimage",
            "delete",
        ]));
        let batch = weighted(&feed(types)).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(batch.schema().fields().len(), 1);
        assert_eq!(batch.schema().field(0).name(), "id");
        assert_eq!(batch.num_rows(), 4);
        assert_eq!(
            batch.weights(),
            &Weights::Column(Int64Array::from(vec![1, -1, 1, -1]))
        );
    }

    #[test]
    fn utf8_change_types_are_read_too() {
        let types: ArrayRef = Arc::new(StringArray::from(vec!["delete"]));
        let batch = weighted(&feed(types)).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            batch.weights(),
            &Weights::Column(Int64Array::from(vec![-1]))
        );
    }

    #[test]
    fn an_empty_batch_is_an_empty_delta() {
        let types: ArrayRef = Arc::new(StringViewArray::from(Vec::<&str>::new()));
        let batch = weighted(&feed(types)).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(batch.num_rows(), 0);
    }

    #[test]
    fn unknown_or_null_change_types_are_refused() {
        let unknown: ArrayRef = Arc::new(StringViewArray::from(vec!["upsert"]));
        let err = weighted(&feed(unknown)).err().map(|e| e.to_string());
        assert!(err.is_some_and(|m| m.contains("unknown _change_type 'upsert'")));
        let null: ArrayRef = Arc::new(StringViewArray::from(vec![None::<&str>]));
        let err = weighted(&feed(null)).err().map(|e| e.to_string());
        assert!(err.is_some_and(|m| m.contains("_change_type is null")));
    }

    #[test]
    fn a_batch_without_the_change_columns_is_refused() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, true)]);
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int32Array::from(vec![1]))])
                .unwrap_or_else(|e| panic!("{e}"));
        let err = weighted(&batch).err().map(|e| e.to_string());
        assert!(err.is_some_and(|m| m.contains("must end with")));
    }
}
