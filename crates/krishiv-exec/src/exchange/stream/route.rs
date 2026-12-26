// SPDX-License-Identifier: Apache-2.0
//! Routing of a stream hash exchange (0.4 S0 §1.3): a row goes to the task
//! that owns its key group, `partition_of(H_kg(key), n)`
//! ([`StreamExchangePlan::scheme`]), so one key group has one writer. With no
//! key columns (a global aggregate's input) every row goes to the owner of
//! [`EMPTY_KEY_GROUP`], the task `partition_of(FOLD_INIT, n)`, never task 0:
//! the global key's state lives in that group, and from 8 tasks on its
//! owner is not task 0.

use arrow_array::{Array, Int64Array, UInt32Array};
use arrow_select::take::{take, take_record_batch};
use krishiv_kernels::hash::routing::{FOLD_INIT, partition_of};
use krishiv_types::batch::{Batch, Weights};

use super::compact_batch;
use crate::error::{Result, internal};
use crate::physical::HashScheme;

#[cfg(doc)]
use crate::physical::StreamExchangePlan;
#[cfg(doc)]
use krishiv_kernels::hash::routing::EMPTY_KEY_GROUP;

/// The task of `n` each row of `batch` goes to, keyed by the columns at
/// `keys` (in hash order) under `scheme`, written to `out` (cleared first).
///
/// # Errors
/// `INTERNAL_ERROR` for a key index outside the batch;
/// `KRISHIV_UNSUPPORTED_FEATURE` for a key type the routing hash does not
/// cover.
pub fn stream_targets(
    batch: &Batch,
    keys: &[usize],
    scheme: HashScheme,
    n: u32,
    out: &mut Vec<u32>,
) -> Result<()> {
    if keys.is_empty() {
        out.clear();
        out.resize(batch.num_rows(), partition_of(FOLD_INIT, n));
        return Ok(());
    }
    let data = batch.data();
    let columns = keys
        .iter()
        .map(|&k| {
            (k < data.num_columns())
                .then(|| data.column(k).as_ref())
                .ok_or_else(|| {
                    internal(format!(
                        "stream routing: key column {k} of a batch of {} columns",
                        data.num_columns()
                    ))
                })
        })
        .collect::<Result<Vec<&dyn Array>>>()?;
    scheme.partitions(&columns, n, out)
}

/// `batch` split by [`stream_targets`]: one batch per task that gets rows,
/// in task order, each keeping its rows' order and weights; a part's view
/// columns are compacted ([`compact_batch`]).
///
/// # Errors
/// See [`stream_targets`].
pub fn route(
    batch: &Batch,
    keys: &[usize],
    scheme: HashScheme,
    n: u32,
) -> Result<Vec<(u32, Batch)>> {
    let mut targets = Vec::new();
    stream_targets(batch, keys, scheme, n, &mut targets)?;
    let Some(&first) = targets.first() else {
        return Ok(Vec::new());
    };
    if targets.iter().all(|&t| t == first) {
        return Ok(vec![(first, compact_batch(batch)?)]);
    }
    // One pass: a stable counting sort of the row indexes by task, one
    // `take` into that order, then a slice per task (rows keep their order).
    let mut counts: std::collections::BTreeMap<u32, usize> = std::collections::BTreeMap::new();
    for &t in &targets {
        *counts.entry(t).or_default() += 1;
    }
    let mut next: std::collections::BTreeMap<u32, usize> = std::collections::BTreeMap::new();
    let mut at = 0;
    for (&t, &c) in &counts {
        next.insert(t, at);
        at += c;
    }
    let mut order = vec![0u32; targets.len()];
    for (row, &t) in targets.iter().enumerate() {
        let slot = next.entry(t).or_default();
        order[*slot] = u32::try_from(row)
            .map_err(|_| internal(format!("stream routing: row {row} past u32")))?;
        *slot += 1;
    }
    let grouped = take_rows(batch, &UInt32Array::from(order))?;
    let mut offset = 0;
    counts
        .into_iter()
        .map(|(t, c)| {
            let part = grouped.slice(offset, c)?;
            offset += c;
            // A view column's part keeps every buffer of the batch: each
            // task's part would hold, and be charged credit for, all of them.
            Ok((t, compact_batch(&part)?))
        })
        .collect()
}

/// `batch`'s rows at `indices`, weights and split kept.
fn take_rows(batch: &Batch, indices: &UInt32Array) -> Result<Batch> {
    let data = take_record_batch(batch.data(), indices)
        .map_err(|e| internal(format!("stream routing: {e}")))?;
    let weights = match batch.weights() {
        Weights::Const(w) => Weights::Const(*w),
        Weights::Column(w) => {
            let taken =
                take(w, indices, None).map_err(|e| internal(format!("stream routing: {e}")))?;
            Weights::Column(
                taken
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .cloned()
                    .ok_or_else(|| internal("stream routing: weights are not Int64".into()))?,
            )
        }
    };
    Ok(Batch::with_weights(data, weights)?.with_split(batch.split()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use krishiv_kernels::hash::routing::{EMPTY_KEY_GROUP, key_group_range};

    use super::*;

    fn batch(rows: i64) -> Batch {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let col = Int64Array::from_iter_values(0..rows);
        Batch::new(RecordBatch::try_new(schema, vec![Arc::new(col)]).unwrap())
    }

    #[test]
    fn no_key_rows_go_to_the_owner_of_the_empty_key_group() {
        for n in [1, 3, 8, 64] {
            let routed = route(&batch(10), &[], HashScheme::KeyGroupV1, n).unwrap();
            assert_eq!(routed.len(), 1);
            let (task, rows) = &routed[0];
            assert!(
                key_group_range(*task, n).contains(&EMPTY_KEY_GROUP),
                "n={n}"
            );
            assert_eq!(rows.num_rows(), 10);
        }
        // From 8 tasks on the owner is not task 0.
        assert_ne!(
            route(&batch(1), &[], HashScheme::KeyGroupV1, 8).unwrap()[0].0,
            0
        );
    }

    #[test]
    fn keyed_rows_split_by_key_group_and_keep_their_order() {
        let b = batch(1000);
        let routed = route(&b, &[0], HashScheme::KeyGroupV1, 8).unwrap();
        let mut seen = 0;
        for (task, rows) in &routed {
            let mut targets = Vec::new();
            stream_targets(rows, &[0], HashScheme::KeyGroupV1, 8, &mut targets).unwrap();
            assert!(targets.iter().all(|t| t == task));
            let keys = rows
                .data()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert!(keys.values().windows(2).all(|w| w[0] < w[1]));
            seen += rows.num_rows();
        }
        assert_eq!(seen, 1000);
        assert!(routed.windows(2).all(|w| w[0].0 < w[1].0));
    }

    #[test]
    fn a_routed_view_column_holds_only_its_own_rows_values() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        let keys = Int64Array::from_iter_values(0..8192);
        let text = StringViewArray::from_iter_values((0..8192).map(|i| format!("{i:0>1000}")));
        let b =
            Batch::new(RecordBatch::try_new(schema, vec![Arc::new(keys), Arc::new(text)]).unwrap());
        let whole = b.data().get_array_memory_size();
        let routed = route(&b, &[0], HashScheme::KeyGroupV1, 64).unwrap();
        assert!(routed.len() > 32);
        let sum: usize = routed
            .iter()
            .map(|(_, part)| part.data().get_array_memory_size())
            .sum();
        // Each part held every buffer of the batch (64 copies of 8 MB).
        assert!(sum < whole * 2, "{sum} of {whole}");
        let rows: usize = routed.iter().map(|(_, p)| p.num_rows()).sum();
        assert_eq!(rows, 8192);
    }

    #[test]
    fn a_single_destination_view_slice_is_compacted() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Utf8View,
            false,
        )]));
        let text = StringViewArray::from_iter_values((0..8192).map(|i| format!("{i:0>1000}")));
        let b = Batch::new(RecordBatch::try_new(schema, vec![Arc::new(text)]).unwrap());
        let whole = b.data().get_array_memory_size();
        // No keys: every row goes to one task.
        let part = b.slice(0, 8).unwrap();
        let routed = route(&part, &[], HashScheme::KeyGroupV1, 4).unwrap();
        assert_eq!(routed.len(), 1);
        let held = routed[0].1.data().get_array_memory_size();
        assert!(held < whole / 100, "{held} of {whole}");
    }

    #[test]
    fn grouped_parts_keep_their_rows_weights_in_order() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let keys = Int64Array::from_iter_values(0..1000);
        let w = Int64Array::from_iter_values((0..1000).map(|i| if i % 3 == 0 { -1 } else { i }));
        let b = Batch::with_weights(
            RecordBatch::try_new(schema, vec![Arc::new(keys)]).unwrap(),
            Weights::Column(w),
        )
        .unwrap();
        let routed = route(&b, &[0], HashScheme::KeyGroupV1, 8).unwrap();
        assert!(routed.len() > 1);
        let mut seen = 0;
        for (_, part) in &routed {
            let k = part
                .data()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let Weights::Column(w) = part.weights() else {
                panic!("weights lost");
            };
            for i in 0..part.num_rows() {
                let v = k.value(i);
                assert_eq!(w.value(i), if v % 3 == 0 { -1 } else { v });
                assert!(i == 0 || k.value(i - 1) < v, "order kept");
            }
            seen += part.num_rows();
        }
        assert_eq!(seen, 1000);
    }

    #[test]
    fn a_key_outside_the_batch_is_an_internal_error() {
        assert!(route(&batch(3), &[1], HashScheme::KeyGroupV1, 4).is_err());
        assert!(
            route(&batch(0), &[0], HashScheme::KeyGroupV1, 4)
                .unwrap()
                .is_empty()
        );
    }
}
