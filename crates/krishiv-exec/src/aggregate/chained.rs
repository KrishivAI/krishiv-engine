// SPDX-License-Identifier: Apache-2.0
//! The values an aggregate keeps per group (`collect_list`, `collect_set`),
//! as whole batches with a chain of rows per group.
//!
//! An array per group and batch is what this replaces: with many groups
//! nearly every row became an array of its own, hundreds of bytes on the heap
//! for a value charged as 8, so 8 million collected `bigint`s took 1.5 GB
//! under a limit of 256 MB. Here a batch's values stay one array; each row
//! holds the place of its group's next row, and a group is its first and last
//! row with a count. An append costs [`LINK`] bytes a row, all charged.
//!
//! **Snapshots.** A running window frame keeps a group's state after each
//! row. The rows of a chain never change, so a snapshot is a copy of the
//! first and last row and the count, whatever the group holds. The chain goes
//! on behind it; only its owner may append (the second append to one last row
//! is refused, never a broken chain).

use arrow_array::{Array, ArrayRef, UInt32Array};
use arrow_schema::DataType;
use arrow_select::take::take;

use super::chunks::concat_chunks;
use super::collect::kept_bytes;
use crate::error::{Result, internal};

/// What a batch costs besides its values and links: the array, its buffer
/// and child handles.
const BATCH_BYTES: usize = 512;

/// Below this many rows a run, gathering copies rows, not runs.
const SHORT_RUN: usize = 8;

/// The place of one row: its batch and its position there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Row {
    batch: u32,
    row: u32,
}

/// The bytes of one row's link.
pub(super) const LINK: usize = size_of::<Row>();

/// No row.
const NONE: Row = Row {
    batch: u32::MAX,
    row: u32::MAX,
};

/// One group's rows: `len` of them from `head` along the links.
#[derive(Debug, Clone, Copy)]
struct Chain {
    head: Row,
    tail: Row,
    len: u32,
}

impl Default for Chain {
    fn default() -> Self {
        Self {
            head: NONE,
            tail: NONE,
            len: 0,
        }
    }
}

/// One appended batch with the link of each of its rows.
#[derive(Debug)]
struct Stored {
    values: ArrayRef,
    next: Vec<Row>,
}

/// The kept values of every group (see the module docs).
#[derive(Debug, Default)]
pub(super) struct ChainedRows {
    batches: Vec<Stored>,
    groups: Vec<Chain>,
    /// The bytes of the batches: values, links and handles.
    heap: usize,
}

impl ChainedRows {
    /// The per-group vector as (length, capacity, element size).
    pub(super) fn vecs(&self) -> Vec<(usize, usize, usize)> {
        vec![(
            self.groups.len(),
            self.groups.capacity(),
            size_of::<Chain>(),
        )]
    }

    /// Bytes held.
    pub(super) fn size(&self) -> usize {
        self.heap
            + self.groups.capacity() * size_of::<Chain>()
            + self.batches.capacity() * size_of::<Stored>()
    }

    /// [`size`](Self::size) after `groups` more groups and a batch of `rows`
    /// rows whose values hold `bytes` bytes.
    pub(super) fn projected(&self, groups: usize, rows: usize, bytes: usize) -> usize {
        let batch = if rows == 0 {
            0
        } else {
            bytes
                .saturating_add(rows.saturating_mul(LINK))
                .saturating_add(BATCH_BYTES)
        };
        (crate::hash::grown(&self.groups, groups) * size_of::<Chain>())
            .saturating_add(crate::hash::grown(&self.batches, 1) * size_of::<Stored>())
            .saturating_add(self.heap)
            .saturating_add(batch)
    }

    /// Sets the number of groups; new ones are empty.
    pub(super) fn resize(&mut self, n: usize) {
        self.groups.resize_with(n, Chain::default);
    }

    /// Reserves room for `new` more groups.
    pub(super) fn reserve(&mut self, new: usize) {
        self.groups.reserve(new);
    }

    /// Keeps `values` as a batch, whose rows belong to no group until they
    /// are [linked](Self::link); returns its number.
    pub(super) fn push(&mut self, values: ArrayRef) -> Result<u32> {
        let id = u32::try_from(self.batches.len())
            .ok()
            .filter(|&id| id != NONE.batch)
            .ok_or_else(|| internal("an aggregate state past 2^32 batches".to_owned()))?;
        let next = vec![NONE; values.len()];
        self.heap = self
            .heap
            .saturating_add(kept_bytes(&values))
            .saturating_add(next.capacity() * LINK)
            .saturating_add(BATCH_BYTES);
        self.batches.push(Stored { values, next });
        Ok(id)
    }

    /// Appends row `row` of batch `batch` to group `g`.
    pub(super) fn link(&mut self, g: u32, batch: u32, row: u32) -> Result<()> {
        let at = Row { batch, row };
        let chain = self
            .groups
            .get_mut(g as usize)
            .ok_or_else(|| internal(format!("aggregate group {g} out of range")))?;
        if chain.len == 0 {
            chain.head = at;
        } else {
            let next = self
                .batches
                .get_mut(chain.tail.batch as usize)
                .and_then(|b| b.next.get_mut(chain.tail.row as usize))
                .filter(|next| **next == NONE)
                .ok_or_else(|| internal("an append to a snapshot of a group".to_owned()))?;
            *next = at;
        }
        chain.tail = at;
        chain.len = chain.len.checked_add(1).ok_or_else(too_many)?;
        Ok(())
    }

    /// Makes group `to` hold what group `from` holds now.
    pub(super) fn snapshot(&mut self, from: u32, to: u32) -> Result<()> {
        let chain = self.groups.get(from as usize).copied();
        match (chain, self.groups.get_mut(to as usize)) {
            (Some(chain), Some(to)) => *to = chain,
            _ => return Err(internal(format!("aggregate group {to} out of range"))),
        }
        Ok(())
    }

    /// The values of groups `ids` one after the other, each group's in the
    /// order they were appended, with the list offsets that cut them into
    /// groups. `t` is the values' type.
    pub(super) fn gather(&self, ids: &[u32], t: &DataType) -> Result<(Vec<i32>, ArrayRef)> {
        let mut offsets = Vec::with_capacity(ids.len() + 1);
        offsets.push(0_i32);
        let mut total = 0_i32;
        for &g in ids {
            let len = self.chain(g)?.len;
            total = i32::try_from(len)
                .ok()
                .and_then(|len| total.checked_add(len))
                .ok_or_else(too_many)?;
            offsets.push(total);
        }
        // The rows as runs (batch, first row, rows) of neighbours.
        let mut runs: Vec<(Row, u32)> = Vec::new();
        for &g in ids {
            let chain = self.chain(g)?;
            let mut at = chain.head;
            for _ in 0..chain.len {
                match runs.last_mut() {
                    Some((first, len)) if first.batch == at.batch && first.row + *len == at.row => {
                        *len += 1;
                    }
                    _ => runs.push((at, 1)),
                }
                at = self
                    .stored(at.batch)?
                    .next
                    .get(at.row as usize)
                    .copied()
                    .ok_or_else(broken)?;
            }
        }
        let rows = usize::try_from(total).unwrap_or(0);
        let child = if rows / SHORT_RUN >= runs.len() {
            let slices = runs
                .iter()
                .map(|(at, len)| {
                    let values = &self.stored(at.batch)?.values;
                    Ok(values.slice(at.row as usize, *len as usize))
                })
                .collect::<Result<Vec<_>>>()?;
            concat_chunks(&slices, t)?
        } else {
            self.scattered(&runs, rows, t)?
        };
        Ok((offsets, child))
    }

    /// The rows of `runs` in order, `rows` in all: taken batch by batch, so
    /// there is one array per batch read and none per run, then put in order.
    fn scattered(&self, runs: &[(Row, u32)], rows: usize, t: &DataType) -> Result<ArrayRef> {
        // The rows wanted of each batch, then where each batch's start.
        let mut starts = vec![0_u32; self.batches.len()];
        for (at, len) in runs {
            *starts.get_mut(at.batch as usize).ok_or_else(broken)? += len;
        }
        let mut end = 0_u32;
        for s in &mut starts {
            end += std::mem::replace(s, end);
        }
        let mut wanted = vec![0_u32; rows];
        let mut order = Vec::with_capacity(rows);
        let mut filled = starts.clone();
        for (at, len) in runs {
            let to = filled.get_mut(at.batch as usize).ok_or_else(broken)?;
            for k in 0..*len {
                *wanted.get_mut(*to as usize).ok_or_else(broken)? = at.row + k;
                order.push(*to);
                *to += 1;
            }
        }
        let mut parts = Vec::new();
        for ((stored, &s), &e) in self.batches.iter().zip(&starts).zip(&filled) {
            if s < e {
                let idx = wanted.get(s as usize..e as usize).ok_or_else(broken)?;
                parts.push(take_rows(&stored.values, idx)?);
            }
        }
        take_rows(&concat_chunks(&parts, t)?, &order)
    }

    fn chain(&self, g: u32) -> Result<&Chain> {
        self.groups
            .get(g as usize)
            .ok_or_else(|| internal(format!("aggregate group {g} out of range")))
    }

    fn stored(&self, batch: u32) -> Result<&Stored> {
        self.batches.get(batch as usize).ok_or_else(broken)
    }
}

/// The rows `idx` of `col`, in order.
pub(super) fn take_rows(col: &ArrayRef, idx: &[u32]) -> Result<ArrayRef> {
    let idx = UInt32Array::from(idx.to_vec());
    take(col.as_ref(), &idx, None).map_err(|e| internal(e.to_string()))
}

/// `values` cut to its rows `keep`, which are in ascending order.
pub(super) fn narrowed(values: ArrayRef, keep: &[u32]) -> Result<ArrayRef> {
    if keep.len() == values.len() {
        return Ok(values);
    }
    // A view column's `take` holds every buffer of the batch: `concat_chunks`
    // copies the values out when the rest is most of it.
    let t = values.data_type().clone();
    concat_chunks(&[take_rows(&values, keep)?], &t)
}

fn too_many() -> krishiv_common::error::KrishivError {
    internal("a collect group past 2^31 values".to_owned())
}

fn broken() -> krishiv_common::error::KrishivError {
    internal("a broken chain of aggregate rows".to_owned())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{Int64Array, StringViewArray};

    use super::*;

    /// `batches` of (group, value) rows in a store of `groups` groups.
    fn store(groups: usize, batches: &[Vec<(u32, i64)>]) -> ChainedRows {
        let mut s = ChainedRows::default();
        s.resize(groups);
        for b in batches {
            let values = Arc::new(Int64Array::from_iter_values(b.iter().map(|r| r.1)));
            let id = s.push(values).unwrap();
            for (row, (g, _)) in (0_u32..).zip(b) {
                s.link(*g, id, row).unwrap();
            }
        }
        s
    }

    fn lists(s: &ChainedRows, ids: &[u32]) -> Vec<Vec<i64>> {
        let (offsets, child) = s.gather(ids, &DataType::Int64).unwrap();
        let child = child.as_primitive::<Int64Type>().values().to_vec();
        offsets
            .windows(2)
            .map(|w| {
                let at = |i: usize| usize::try_from(w[i]).unwrap();
                child[at(0)..at(1)].to_vec()
            })
            .collect()
    }

    /// Scattered and neighbouring rows, over many batches, against a list
    /// per group; groups asked for in any order, twice and empty.
    #[test]
    fn groups_gather_in_the_order_they_were_appended() {
        for (groups, run) in [(1_u32, 1_i64), (7, 1), (300, 1), (5, 100)] {
            let batches: Vec<Vec<(u32, i64)>> = (0..20)
                .map(|b| {
                    (0..257)
                        .map(|i| {
                            let v = b * 257 + i;
                            (
                                u32::try_from((v / run * 31) % i64::from(groups)).unwrap(),
                                v,
                            )
                        })
                        .collect()
                })
                .collect();
            let s = store(groups as usize + 1, &batches);
            let mut want = vec![Vec::new(); groups as usize + 1];
            for &(g, v) in batches.iter().flatten() {
                want[g as usize].push(v);
            }
            let mut ids: Vec<u32> = (0..=groups).rev().collect();
            ids.push(0);
            let want: Vec<_> = ids.iter().map(|&g| want[g as usize].clone()).collect();
            assert_eq!(lists(&s, &ids), want, "{groups} groups, runs of {run}");
        }
    }

    /// A snapshot keeps what the group held; the group goes on alone.
    #[test]
    fn a_snapshot_is_the_state_at_its_time() {
        let mut s = store(3, &[vec![(0, 1), (0, 2)]]);
        s.snapshot(0, 1).unwrap();
        let id = s.push(Arc::new(Int64Array::from(vec![3, 4]))).unwrap();
        s.link(0, id, 0).unwrap();
        assert_eq!(lists(&s, &[0, 1, 2]), [vec![1, 2, 3], vec![1, 2], vec![]]);
        // The chain after the snapshot's last row is the group's.
        assert!(s.link(1, id, 1).is_err());
        assert_eq!(lists(&s, &[0, 1]), [vec![1, 2, 3], vec![1, 2]]);
        assert!(s.snapshot(0, 9).is_err());
        assert!(s.snapshot(9, 0).is_err());
        assert!(s.link(9, id, 1).is_err());
        assert!(s.gather(&[9], &DataType::Int64).is_err());
    }

    /// What is held stays within what was projected, and rows of many groups
    /// cost their values and links, not an array each.
    #[test]
    fn the_charge_is_projected_and_small() {
        let mut s = ChainedRows::default();
        let (groups, rows) = (4096_usize, 4096_usize);
        for b in 0..16_usize {
            let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..4096));
            let new = if b == 0 { groups } else { 0 };
            let projected = s.projected(new, rows, kept_bytes(&values));
            s.reserve(new);
            s.resize(groups);
            let id = s.push(values).unwrap();
            for g in 0..4096 {
                s.link(g, id, g).unwrap();
            }
            assert!(s.size() <= projected, "{} of {projected}", s.size());
        }
        let per_row = s.size() / (16 * rows);
        assert!(per_row <= 24, "{per_row} bytes a row");
        assert_eq!(s.vecs(), [(groups, groups, size_of::<Chain>())]);
    }

    /// The few rows kept of a batch of views do not hold its buffers.
    #[test]
    fn narrowed_views_are_compacted() {
        let a: ArrayRef = Arc::new(StringViewArray::from_iter_values(
            (0..1000).map(|i| format!("a value of more than twelve bytes {i}")),
        ));
        let all: Vec<u32> = (0..1000).collect();
        assert!(Arc::ptr_eq(&narrowed(Arc::clone(&a), &all).unwrap(), &a));
        let few = narrowed(a, &[1, 500]).unwrap();
        assert!(few.get_buffer_memory_size() < 1024);
        assert_eq!(
            few.as_string_view().value(1),
            "a value of more than twelve bytes 500"
        );
    }
}
