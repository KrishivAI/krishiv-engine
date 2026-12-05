// SPDX-License-Identifier: Apache-2.0
//! The owned one-row arrays of the nested `min`/`max`, `first`/`last` and `max_by`/`min_by` accumulators, and
//! their heap count. A running window's snapshot shares its group's array (one `Arc`), so a shared array is
//! counted once: by the group slot that took it, or, once that slot takes another row while snapshots still
//! hold the old one, by a retired entry that lasts as long as the array does.

use std::sync::{Arc, Weak};

use arrow_array::{Array, ArrayRef};

/// Arrays a slot let go of while other slots still held them, each with the bytes still counted for it.
pub(super) type Retired = Vec<(Weak<dyn Array>, usize)>;

/// One accumulator's slots: each group's array (`None`: no row, or a NULL one), the bytes the slot counts for
/// it (0 for a snapshot sharing another slot's array), the heap total and the retired arrays.
pub(super) struct Rows<'a> {
    pub(super) values: &'a mut [Option<ArrayRef>],
    pub(super) bytes: &'a mut [usize],
    pub(super) heap: &'a mut usize,
    pub(super) retired: &'a mut Retired,
}

impl Rows<'_> {
    /// Empties slot `g`. Its bytes stay counted, as retired, while another slot holds the array.
    pub(super) fn release(&mut self, g: usize) {
        let held = self.values[g].take();
        let size = std::mem::take(&mut self.bytes[g]);
        if size == 0 {
            return;
        }
        match held {
            Some(a) if Arc::strong_count(&a) > 1 => self.retired.push((Arc::downgrade(&a), size)),
            _ => *self.heap = self.heap.saturating_sub(size),
        }
    }

    /// Makes `value`, of `size` bytes, slot `g`'s own.
    pub(super) fn put(&mut self, g: usize, value: Option<ArrayRef>, size: usize) {
        self.release(g);
        *self.heap = self.heap.saturating_add(size);
        self.bytes[g] = size;
        self.values[g] = value;
    }

    /// A snapshot: slot `to` shares slot `from`'s array, which stays counted once.
    pub(super) fn share(&mut self, from: usize, to: usize) {
        if from == to {
            return;
        }
        self.release(to);
        self.values[to] = self.values[from].clone();
    }

    /// Empties the slots from `n` on (the caller then shortens the vectors).
    pub(super) fn truncate(&mut self, n: usize) {
        for g in n..self.values.len() {
            self.release(g);
        }
    }

    /// Stops counting the retired arrays that no slot holds any more.
    pub(super) fn sweep(&mut self) {
        let heap = &mut *self.heap;
        self.retired.retain(|(array, size)| {
            let live = array.strong_count() > 0;
            if !live {
                *heap = heap.saturating_sub(*size);
            }
            live
        });
    }
}

/// Sizes the slots to `n`; dropped slots' arrays stop being counted once no other slot holds them.
pub(super) fn resize(
    values: &mut Vec<Option<ArrayRef>>,
    bytes: &mut Vec<usize>,
    heap: &mut usize,
    retired: &mut Retired,
    n: usize,
) {
    if n < values.len() {
        let mut rows = Rows {
            values,
            bytes,
            heap,
            retired,
        };
        rows.truncate(n);
        rows.sweep();
    }
    values.resize(n, None);
    bytes.resize(n, 0);
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;

    fn one(v: i64) -> ArrayRef {
        Arc::new(Int64Array::from(vec![v]))
    }

    #[test]
    fn a_shared_array_is_counted_once_and_until_its_last_holder_goes() {
        let (mut values, mut bytes, mut heap, mut retired) =
            (vec![None; 4], vec![0; 4], 0, Vec::new());
        let mut r = Rows {
            values: &mut values,
            bytes: &mut bytes,
            heap: &mut heap,
            retired: &mut retired,
        };
        r.put(0, Some(one(1)), 100);
        r.share(0, 1);
        r.share(0, 2);
        assert_eq!(*r.heap, 100, "two snapshots of one array");
        // The group takes another row; the snapshots keep the old one alive.
        r.put(0, Some(one(2)), 40);
        r.sweep();
        assert_eq!(*r.heap, 140);
        r.share(0, 3);
        r.release(1);
        r.sweep();
        assert_eq!(*r.heap, 140, "slot 2 still holds the first array");
        r.truncate(2);
        r.sweep();
        assert_eq!(*r.heap, 40, "only the group's array is left");
        r.release(0);
        r.sweep();
        assert_eq!(*r.heap, 0);
        assert!(r.retired.is_empty());
    }

    #[test]
    fn a_snapshot_onto_itself_or_over_a_null_keeps_the_count() {
        let (mut values, mut bytes, mut heap, mut retired) =
            (vec![None; 2], vec![0; 2], 0, Vec::new());
        let mut r = Rows {
            values: &mut values,
            bytes: &mut bytes,
            heap: &mut heap,
            retired: &mut retired,
        };
        r.put(0, Some(one(1)), 64);
        r.share(0, 0);
        assert_eq!(*r.heap, 64);
        r.put(0, None, 0);
        r.share(0, 1);
        r.sweep();
        assert_eq!(*r.heap, 0);
        assert_eq!(r.values[1], None);
    }
}
