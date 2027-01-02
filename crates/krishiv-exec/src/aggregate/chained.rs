// SPDX-License-Identifier: Apache-2.0
//! The values an aggregate keeps per group (`collect_list`, `collect_set`,
//! `listagg`, `mode`), as whole batches with a chain of rows per group.
//!
//! An array per group and batch is what this replaces: with many groups
//! nearly every row became an array of its own, hundreds of bytes on the heap
//! for a value charged as 8, so 8 million collected `bigint`s took 1.5 GB
//! under a limit of 256 MB. Here a batch's values stay one array; a group is
//! a chain of runs, each some neighbouring rows of one batch and the place of
//! the group's next run. An append costs at most [`LINK`] bytes a row (one run
//! a batch when the batch is of one group), all charged.
//!
//! **Snapshots.** A running window frame keeps a group's state after each
//! row. Rows only ever join a chain at its end, so a snapshot is a copy of the
//! chain's ends and its row count, whatever the group holds. The chain goes on
//! behind it; only its owner may append (an append to a chain that went on is
//! refused, never a broken chain).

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

/// The place of one run: its batch and its number there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct At {
    batch: u32,
    run: u32,
}

/// No run.
const NONE: At = At {
    batch: u32::MAX,
    run: u32::MAX,
};

/// Neighbouring rows of one batch that belong to one group.
#[derive(Debug, Clone, Copy)]
struct Run {
    row: u32,
    len: u32,
    /// The group's next run.
    next: At,
}

/// The most bytes one row's place in its chain takes: a run of its own.
const LINK: usize = size_of::<Run>();

/// One group's rows: the first `len` along the runs from `head`.
#[derive(Debug, Clone, Copy)]
struct Chain {
    head: At,
    tail: At,
    /// The rows of the run `tail` that are this chain's.
    tail_len: u32,
    len: u32,
}

impl Default for Chain {
    fn default() -> Self {
        Self {
            head: NONE,
            tail: NONE,
            tail_len: 0,
            len: 0,
        }
    }
}

/// One appended batch with the runs its rows form.
#[derive(Debug)]
struct Stored {
    values: ArrayRef,
    runs: Vec<Run>,
}

impl Stored {
    /// Adds the run of the `rows` rows from `row`; returns its number and the bytes the list
    /// grew by. It never grows past a run a row.
    fn start(&mut self, row: u32, rows: u32) -> Result<(u32, usize)> {
        let (len, before) = (self.runs.len(), self.runs.capacity());
        if len == before {
            let room = self.values.len().saturating_sub(len);
            self.runs.reserve_exact(before.max(4).min(room));
        }
        self.runs.push(Run {
            row,
            len: rows,
            next: NONE,
        });
        let grown = (self.runs.capacity() - before) * LINK;
        Ok((u32::try_from(len).map_err(|_| too_many())?, grown))
    }
}

/// The kept values of every group (see the module docs).
#[derive(Debug, Default)]
pub(super) struct ChainedRows {
    batches: Vec<Stored>,
    groups: Vec<Chain>,
    /// The bytes of the batches: values, links and handles.
    heap: usize,
    /// The most values a group holds.
    longest: u32,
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

    /// The most values a group holds.
    pub(super) fn longest(&self) -> usize {
        self.longest as usize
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
        // Without a row there is no batch.
        let batches = usize::from(rows > 0);
        let batch = bytes
            .saturating_add(rows.saturating_mul(LINK))
            .saturating_add(BATCH_BYTES)
            .saturating_mul(batches);
        (crate::hash::grown(&self.groups, groups) * size_of::<Chain>())
            .saturating_add(crate::hash::grown(&self.batches, batches) * size_of::<Stored>())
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
        self.heap = self
            .heap
            .saturating_add(kept_bytes(&values))
            .saturating_add(BATCH_BYTES);
        self.batches.push(Stored {
            values,
            runs: Vec::new(),
        });
        Ok(id)
    }

    /// Appends row `row` of batch `batch` to group `g`.
    pub(super) fn link(&mut self, g: u32, batch: u32, row: u32) -> Result<()> {
        self.link_run(g, batch, row, 1)
    }

    /// Appends the rows of batch `batch`, whose groups are `groups`, in order:
    /// neighbours of one group at once.
    pub(super) fn link_all(&mut self, batch: u32, groups: impl Iterator<Item = u32>) -> Result<()> {
        let mut groups = groups.peekable();
        let mut row = 0_u32;
        while let Some(g) = groups.next() {
            let mut rows = 1_u32;
            while groups.next_if_eq(&g).is_some() {
                rows += 1;
            }
            self.link_run(g, batch, row, rows)?;
            row += rows;
        }
        Ok(())
    }

    /// Appends the `rows` rows (one at least) from `row` of batch `batch` to
    /// group `g`.
    fn link_run(&mut self, g: u32, batch: u32, row: u32, rows: u32) -> Result<()> {
        let chain = self
            .groups
            .get_mut(g as usize)
            .ok_or_else(|| internal(format!("aggregate group {g} out of range")))?;
        let len = chain.len.checked_add(rows).ok_or_else(too_many)?;
        self.longest = self.longest.max(len);
        if chain.len > 0 {
            let tail = run_mut(&mut self.batches, chain.tail)?;
            if tail.len != chain.tail_len || tail.next != NONE {
                return Err(internal("an append to a snapshot of a group".to_owned()));
            }
            if chain.tail.batch == batch && tail.row + tail.len == row {
                tail.len += rows;
                chain.tail_len += rows;
                chain.len = len;
                return Ok(());
            }
        }
        let stored = self.batches.get_mut(batch as usize).ok_or_else(broken)?;
        let (run, grown) = stored.start(row, rows)?;
        self.heap = self.heap.saturating_add(grown);
        let at = At { batch, run };
        if chain.len == 0 {
            chain.head = at;
        } else {
            run_mut(&mut self.batches, chain.tail)?.next = at;
        }
        chain.tail = at;
        chain.tail_len = rows;
        chain.len = len;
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
        // The rows as (batch, first row, rows).
        let mut runs: Vec<(u32, u32, u32)> = Vec::new();
        for &g in ids {
            self.each_run(g, |at, first, len| match runs.last_mut() {
                Some((batch, row, n)) if *batch == at && *row + *n == first => *n += len,
                _ => runs.push((at, first, len)),
            })?;
        }
        let rows = usize::try_from(total).unwrap_or(0);
        let child = if rows / SHORT_RUN >= runs.len() {
            let slices = runs
                .iter()
                .map(|&(batch, row, len)| {
                    let values = &self.stored(batch)?.values;
                    Ok(values.slice(row as usize, len as usize))
                })
                .collect::<Result<Vec<_>>>()?;
            concat_chunks(&slices, t)?
        } else {
            self.scattered(&runs, rows, t)?
        };
        Ok((offsets, child))
    }

    /// How many values group `g` holds.
    pub(super) fn values_of(&self, g: u32) -> Result<usize> {
        Ok(self.chain(g)?.len as usize)
    }

    /// Calls `f` with every run of group `g` in order: its batch, its first
    /// row there and its rows.
    pub(super) fn each_run(&self, g: u32, mut f: impl FnMut(u32, u32, u32)) -> Result<()> {
        let chain = self.chain(g)?;
        let (mut at, mut left) = (chain.head, chain.len);
        while left > 0 {
            let run = self
                .stored(at.batch)?
                .runs
                .get(at.run as usize)
                .ok_or_else(broken)?;
            // A snapshot ends inside a run that went on.
            let len = run.len.min(left);
            left -= len;
            f(at.batch, run.row, len);
            at = run.next;
        }
        Ok(())
    }

    /// The values of batch `batch`.
    pub(super) fn values(&self, batch: u32) -> Result<&ArrayRef> {
        Ok(&self.stored(batch)?.values)
    }

    /// The values at `rows`, as (batch, row), in order; NULL for none. `t` is
    /// the values' type.
    pub(super) fn at(&self, rows: &[Option<(u32, u32)>], t: &DataType) -> Result<ArrayRef> {
        let runs: Vec<_> = rows.iter().flatten().map(|&(b, r)| (b, r, 1)).collect();
        let found = self.scattered(&runs, runs.len(), t)?;
        if runs.len() == rows.len() {
            return Ok(found);
        }
        let mut next = 0_u32..;
        let idx = rows.iter().map(|r| r.and_then(|_| next.next()));
        take(found.as_ref(), &UInt32Array::from_iter(idx), None)
            .map_err(|e| internal(e.to_string()))
    }

    /// The rows of `runs` in order, `rows` in all: taken batch by batch, so
    /// there is one array per batch read and none per run, then put in order.
    fn scattered(&self, runs: &[(u32, u32, u32)], rows: usize, t: &DataType) -> Result<ArrayRef> {
        // The rows wanted of each batch, then where each batch's start.
        let mut starts = vec![0_u32; self.batches.len()];
        for &(batch, _, len) in runs {
            *starts.get_mut(batch as usize).ok_or_else(broken)? += len;
        }
        let mut end = 0_u32;
        for s in &mut starts {
            end += std::mem::replace(s, end);
        }
        let mut wanted = vec![0_u32; rows];
        let mut order = Vec::with_capacity(rows);
        let mut filled = starts.clone();
        for &(batch, row, len) in runs {
            let to = filled.get_mut(batch as usize).ok_or_else(broken)?;
            for k in 0..len {
                *wanted.get_mut(*to as usize).ok_or_else(broken)? = row + k;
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
        let joined = concat_chunks(&parts, t)?;
        // At most two copies of the rows are alive at a time.
        drop(parts);
        take_rows(&joined, &order)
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

/// The run at `at`.
fn run_mut(batches: &mut [Stored], at: At) -> Result<&mut Run> {
    batches
        .get_mut(at.batch as usize)
        .and_then(|b| b.runs.get_mut(at.run as usize))
        .ok_or_else(broken)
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
    internal("an aggregate group past 2^31 values".to_owned())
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
            // Both ways to link give the same chains.
            if id % 2 == 0 {
                s.link_all(id, b.iter().map(|r| r.0)).unwrap();
            } else {
                for (row, (g, _)) in (0_u32..).zip(b) {
                    s.link(*g, id, row).unwrap();
                }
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
        // A run the group went on with is the snapshot's only so far.
        s.link(0, id, 1).unwrap();
        s.snapshot(0, 2).unwrap();
        let id = s.push(Arc::new(Int64Array::from(vec![5, 6]))).unwrap();
        s.link(0, id, 0).unwrap();
        s.snapshot(0, 1).unwrap();
        s.link(0, id, 1).unwrap();
        assert_eq!(lists(&s, &[1, 2]), [vec![1, 2, 3, 4, 5], vec![1, 2, 3, 4]]);
        // What comes after a snapshot is the group's.
        assert!(s.link(1, id, 1).is_err());
        assert!(s.link(2, id, 1).is_err());
        assert_eq!(lists(&s, &[0]), [vec![1, 2, 3, 4, 5, 6]]);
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
        assert!(per_row <= 32, "{per_row} bytes a row");
        assert_eq!(s.vecs(), [(groups, groups, size_of::<Chain>())]);
    }

    /// A batch of one group costs a run, not a link a row.
    #[test]
    fn a_batch_of_one_group_is_one_run() {
        let rows: Vec<(u32, i64)> = (0..4096).map(|v| (0, v)).collect();
        let s = store(1, &[rows]);
        assert_eq!(s.batches[0].runs.len(), 1);
        assert!(s.size() < 4096 * 9 + 1024, "{}", s.size());
        assert_eq!(lists(&s, &[0]), [(0..4096).collect::<Vec<i64>>()]);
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
