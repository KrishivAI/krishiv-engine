// SPDX-License-Identifier: Apache-2.0
//! The stateful operators of a streaming query as a table: Spark's `state-metadata` source over our own checkpoint.
//!
//! One row per operator and state store of the newest batch that can be read, in the order of their ids. The store
//! names are Spark's, whatever states our operator keeps. `minBatchId` and `maxBatchId` are the oldest and the newest
//! commit marker, as in Spark; with checkpoints less often than batches, not every batch between them can be read.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::SchemaRef;
use krishiv_common::error::KrishivError;
use krishiv_types::batch::Batch;
use krishiv_types::{DataType, StructField};

use super::{
    arrow_schema, check_own_checkpoint, check_readable, committed, newest_batch, unsupported,
};
use crate::checkpoint_file::WriterId;
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;
use crate::plan_check::{OperatorDescriptor, OperatorKind};

type Result<T> = std::result::Result<T, KrishivError>;

/// The metadata column of the source, which `*` leaves out.
pub const PREFIX_KEY_COLUMN: &str = "_numColsPrefixKey";

/// The stores of a stream-stream join, in Spark's order.
const JOIN_STORES: [&str; 4] = [
    "left-keyToNumValues",
    "left-keyWithIndexToValue",
    "right-keyToNumValues",
    "right-keyWithIndexToValue",
];

/// The columns of the source, without [`PREFIX_KEY_COLUMN`].
#[must_use]
pub fn metadata_columns() -> Vec<StructField> {
    [
        ("operatorId", DataType::Long),
        ("operatorName", DataType::String),
        ("stateStoreName", DataType::String),
        ("numPartitions", DataType::Integer),
        ("minBatchId", DataType::Long),
        ("maxBatchId", DataType::Long),
        ("operatorProperties", DataType::String),
    ]
    .map(|(name, data_type)| StructField::new(name, data_type, true))
    .to_vec()
}

/// The Arrow schema of [`read_metadata`]: [`metadata_columns`], then [`PREFIX_KEY_COLUMN`].
#[must_use]
pub fn metadata_schema() -> SchemaRef {
    let mut columns = metadata_columns();
    columns.push(StructField::new(PREFIX_KEY_COLUMN, DataType::Integer, true));
    arrow_schema(&columns)
}

/// The stateful operators of the checkpoint at `root`. No rows for a folder without a batch that can be read, and for
/// a query without state.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a checkpoint of Apache Spark and an operator whose metadata this source does not
/// have yet; an error for a checkpoint that does not read or that a newer build wrote.
pub async fn read_metadata(root: CheckpointRoot) -> Result<Batch> {
    let log = CheckpointLog::new(root.clone(), WriterId::random());
    check_own_checkpoint(&root, &log).await?;
    let manifest = newest_batch(&root, &log).await?;
    let (min, max) = match committed(&log).await? {
        Some(c) => (batch_id(c.oldest), batch_id(c.newest)),
        None => (-1, -1),
    };
    let mut rows = Vec::new();
    let mut partitions = 0;
    if let Some(manifest) = &manifest {
        check_readable(manifest)?;
        // At most the number of key groups. As in Spark, also for an operator without a key, whose state is in one.
        partitions = i32::try_from(manifest.key_group_ranges).unwrap_or(i32::MAX);
        let mut operators: Vec<_> = manifest.operators.values().collect();
        operators.sort_by_key(|op| op.ordinal);
        for operator in operators {
            for store in stores(operator.descriptor.kind)? {
                rows.push((operator, *store));
            }
        }
    }
    let count = rows.len();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|(op, ..)| i64::from(op.ordinal)),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(op, ..)| op.descriptor.kind.spark_name()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(_, store)| store),
        )),
        Arc::new(Int32Array::from(vec![partitions; count])),
        Arc::new(Int64Array::from(vec![min; count])),
        Arc::new(Int64Array::from(vec![max; count])),
        // Only an operator with state variables has properties.
        Arc::new(StringArray::new_null(count)),
        // Only a session window has a prefix key.
        Arc::new(Int32Array::from(vec![0; count])),
    ];
    let batch = RecordBatch::try_new(metadata_schema(), columns)
        .map_err(|e| crate::ivm_state::arrow_error(&e))?;
    Ok(Batch::new(batch))
}

fn batch_id(epoch: u64) -> i64 {
    i64::try_from(epoch).unwrap_or(i64::MAX)
}

/// The names of the state stores that Spark gives the operator.
fn stores(kind: OperatorKind) -> Result<&'static [&'static str]> {
    match kind {
        OperatorKind::StateStoreSave
        | OperatorKind::Dedupe
        | OperatorKind::DedupeWithinWatermark
        | OperatorKind::FlatMapGroupsWithState
        | OperatorKind::GlobalLimit => Ok(&[OperatorDescriptor::DEFAULT_STATE]),
        OperatorKind::SymmetricHashJoin => Ok(&JOIN_STORES),
        // Their metadata has more than the checkpoint says in a form this source knows.
        OperatorKind::SessionWindowStateStoreSave | OperatorKind::TransformWithState => {
            Err(unsupported(format!(
                "the metadata of the operator `{}` in the state-metadata source",
                kind.spark_name()
            )))
        }
    }
}
