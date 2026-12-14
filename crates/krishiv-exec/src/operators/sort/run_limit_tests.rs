// SPDX-License-Identifier: Apache-2.0
//! [`RunLimit`] against a direct ranking of the merged rows, over key types
//! with fixed and variable widths.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float64Array,
    Int8Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_types::batch::Batch;

use super::super::keys::{KeyEncoder, SortKey};
use super::super::merge::{Slice, SortedBatch, sort_slices};
use super::*;

const ROWS: usize = 3_000;

/// A partition's rows so far, its last rank and the last row's ordering.
type Group = (u64, u64, Option<Vec<u8>>);

fn schema_of(columns: &[ArrayRef]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .enumerate()
            .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ))
}

/// Small numbers, the same in every run and independent between columns
/// (SplitMix64).
fn draw(i: usize, column: usize, below: usize) -> usize {
    let x = (i as u64 * 8 + column as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    usize::try_from((x ^ (x >> 31)) % below as u64).unwrap()
}

/// The rows `sort_slices` keeps, checked against ranking every merged row by
/// its own partition's and ordering's encoding. Returns rows in and out.
fn check(columns: Vec<ArrayRef>, plan: &GroupLimitPlan, split: usize) -> (usize, usize) {
    let schema = schema_of(&columns);
    let data = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let mut keys = plan.partition_keys();
    keys.extend(plan.order_by.iter().copied());
    let encoder = KeyEncoder::new(&schema, &keys).unwrap();
    let memory: Vec<Slice> = (0..data.num_rows())
        .step_by(split)
        .map(|at| {
            let part = data.slice(at, split.min(data.num_rows() - at));
            let sorted = SortedBatch::new(Batch::new(part), &encoder, None).unwrap();
            let all = 0..sorted.order.len();
            (Arc::new(sorted), all)
        })
        .collect();
    let limit = RunLimit::new(&schema, plan).unwrap();
    let all = sort_slices(&memory, None).unwrap();
    let got = sort_slices(&memory, Some(&limit)).unwrap();

    let owned = |keys: &[SortKey]| {
        KeyEncoder::new(&schema, keys)
            .unwrap()
            .encode(&data)
            .unwrap()
    };
    let (partitions, orderings) = (owned(&plan.partition_keys()), owned(&plan.order_by));
    let mut groups: HashMap<Vec<u8>, Group> = HashMap::new();
    let want: Vec<(u32, u32)> = all
        .iter()
        .copied()
        .filter(|&(s, r)| {
            let at = s as usize * split + r as usize;
            let group = groups
                .entry(partitions.row(at).data().to_vec())
                .or_default();
            let order = orderings.row(at).data().to_vec();
            group.0 += 1;
            let new_peer = group.2.as_ref() != Some(&order);
            match plan.function {
                RankLike::RowNumber => group.1 = group.0,
                RankLike::Rank if new_peer => group.1 = group.0,
                RankLike::DenseRank if new_peer => group.1 += 1,
                _ => {}
            }
            group.2 = Some(order);
            group.1 <= plan.limit
        })
        .collect();
    assert_eq!(got, want, "{plan:?}");
    (all.len(), got.len())
}

fn plans(partition_by: &[usize], order_by: &[SortKey]) -> Vec<GroupLimitPlan> {
    let mut out = Vec::new();
    for function in [RankLike::RowNumber, RankLike::Rank, RankLike::DenseRank] {
        for limit in [1, 3] {
            out.push(GroupLimitPlan {
                partition_by: partition_by.to_vec(),
                order_by: order_by.to_vec(),
                function,
                limit,
            });
        }
    }
    out
}

fn ints(column: usize, below: usize) -> ArrayRef {
    Arc::new(Int64Array::from_iter((0..ROWS).map(|i| {
        let v = draw(i, column, below);
        (v != 0).then(|| i64::try_from(v).unwrap() - 2)
    })))
}

/// Strings of which some are the start of others, at the encoding's block
/// edges too, with zero bytes, empty ones and NULLs.
fn strings(column: usize) -> ArrayRef {
    let lengths = [0, 1, 7, 8, 9, 31, 32, 33, 64, 65];
    Arc::new(StringArray::from_iter((0..ROWS).map(|i| {
        let v = draw(i, column, 3 * lengths.len() + 1);
        let len = *lengths.get(v / 3)?;
        Some(["a", "\0", "b"][v % 3].repeat(len))
    })))
}

fn floats(column: usize) -> ArrayRef {
    let values = [f64::NAN, -f64::NAN, 0.0, -0.0, 1.5, f64::INFINITY];
    Arc::new(Float64Array::from_iter(
        (0..ROWS).map(|i| values.get(draw(i, column, values.len() + 1)).copied()),
    ))
}

#[test]
fn keeps_what_a_direct_ranking_keeps() {
    let desc = SortKey::desc;
    let cases: Vec<(Vec<ArrayRef>, Vec<usize>, Vec<SortKey>)> = vec![
        // The partition ends inside, at and past the 16-byte prefix.
        (vec![ints(0, 40), ints(1, 9)], vec![0], vec![desc(1)]),
        (
            vec![ints(0, 5), ints(1, 9), ints(2, 5)],
            vec![0, 1],
            vec![desc(2)],
        ),
        (
            vec![ints(0, 3), ints(1, 4), ints(2, 5), ints(3, 4)],
            vec![0, 1, 2],
            vec![SortKey::asc(3), desc(0)],
        ),
        // One partition; no ordering.
        (vec![ints(0, 40)], vec![], vec![desc(0)]),
        (vec![ints(0, 40)], vec![0], vec![]),
        // Every NaN is one value, and so are the two zeros.
        (vec![floats(0), floats(1)], vec![0], vec![desc(1)]),
        // Strings on either side of the partition's end.
        (vec![strings(0), ints(1, 9)], vec![0], vec![desc(1)]),
        (
            vec![strings(0), strings(1), ints(2, 9)],
            vec![0, 1],
            vec![desc(2)],
        ),
        (vec![ints(0, 40), strings(1)], vec![0], vec![desc(1)]),
    ];
    for (columns, partition_by, order_by) in cases {
        for plan in plans(&partition_by, &order_by) {
            for split in [7, 1_000, ROWS] {
                let (rows, kept) = check(columns.clone(), &plan, split);
                // Without an ordering every row is a peer, ranked 1.
                let all = order_by.is_empty() && plan.function != RankLike::RowNumber;
                assert_eq!(kept == rows, all, "{plan:?}: {kept} of {rows}");
            }
        }
    }
}

#[test]
fn no_limit_between_two_strings() {
    let columns = [strings(0), strings(1)];
    let plan = &plans(&[0], &[SortKey::asc(1)])[0];
    assert!(RunLimit::new(&schema_of(&columns), plan).is_none());
}

/// The widths [`fixed_key_bytes`] states are the ones the encoder writes.
#[test]
fn fixed_widths_are_the_encoders() {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), None])),
        Arc::new(Int8Array::from(vec![Some(1), None])),
        Arc::new(Int64Array::from(vec![Some(1), None])),
        Arc::new(Float64Array::from(vec![Some(1.0), None])),
        Arc::new(Date32Array::from(vec![Some(1), None])),
        Arc::new(TimestampMicrosecondArray::from(vec![Some(1), None])),
        Arc::new(Decimal128Array::from(vec![Some(1), None])),
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some([1_u8, 2, 3]), None].into_iter(),
                3,
            )
            .unwrap(),
        ),
    ];
    for column in columns {
        let schema = schema_of(std::slice::from_ref(&column));
        let data = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&column)]).unwrap();
        for key in [SortKey::asc(0), SortKey::desc(0)] {
            let rows = KeyEncoder::new(&schema, &[key])
                .unwrap()
                .encode(&data)
                .unwrap();
            for i in 0..2 {
                assert_eq!(
                    Some(rows.row(i).data().len()),
                    fixed_key_bytes(column.data_type()),
                    "{}",
                    column.data_type()
                );
            }
        }
    }
    assert_eq!(fixed_key_bytes(&DataType::Utf8), None);
}

#[test]
fn stops_once_runs_lose_too_little() {
    let schema = schema_of(&[ints(0, 4), ints(1, 4)]);
    let limit = || RunLimit::new(&schema, &plans(&[0], &[SortKey::asc(1)])[0]).unwrap();
    let probe = usize::try_from(PROBE_ROWS).unwrap();
    let little = limit();
    little.count(probe - 1, 0);
    assert!(!little.off(), "too few rows to tell");
    little.count(1, 0);
    assert!(little.off());
    let enough = limit();
    enough.count(probe, probe / 10);
    assert!(!enough.off());
}
