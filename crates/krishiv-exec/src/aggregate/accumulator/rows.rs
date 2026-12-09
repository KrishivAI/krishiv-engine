// SPDX-License-Identifier: Apache-2.0
//! The owned one-row arrays of the nested `min`/`max`, `first`/`last` and `max_by`/`min_by` accumulators, and
//! their heap count. A running window's snapshot shares its group's array (one `Arc`), so a shared array is
//! counted once: by the group slot that took it, or, once that slot takes another row while snapshots still
//! hold the old one, by a retired entry that lasts as long as the array does.

use std::sync::{Arc, Weak};

use arrow_array::{Array, ArrayRef};

/// Arrays a slot let go of while other slots still held them, each with the bytes still counted for it.
///
/// A running window keeps every snapshot until its final evaluation, so the list can grow by one entry per row.
/// `Rows::sweep` after each slice therefore scans it only once it has doubled since the last scan (amortized
/// O(1) per entry); `Rows::sweep_all` (on a resize) always scans. Until a scan, entries whose array died stay
/// counted, so the heap count errs high, never low.
#[derive(Debug, Clone, Default)]
pub(super) struct Retired {
    list: Vec<(Weak<dyn Array>, usize)>,
    /// The list's length after the last scan.
    mark: usize,
    /// Scans done (for tests of the amortization).
    scans: usize,
}

/// The list's length below which `Rows::sweep` does not scan.
const SWEEP_MIN: usize = 64;

impl Retired {
    /// The list's own allocation as (length, capacity, element size); the arrays' bytes are in the heap count.
    pub(super) fn vec(&self) -> (usize, usize, usize) {
        (
            self.list.len(),
            self.list.capacity(),
            size_of::<(Weak<dyn Array>, usize)>(),
        )
    }

    /// The entries still listed.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.list.len()
    }

    /// Scans done so far.
    #[cfg(test)]
    pub(super) fn scans(&self) -> usize {
        self.scans
    }
}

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
            Some(a) if Arc::strong_count(&a) > 1 => {
                self.retired.list.push((Arc::downgrade(&a), size));
            }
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

    /// Stops counting the retired arrays that no slot holds any more, once the list has doubled since its
    /// last scan (and holds at least `SWEEP_MIN` entries); called after every slice of a fold.
    pub(super) fn sweep(&mut self) {
        if self.retired.list.len() >= SWEEP_MIN.max(self.retired.mark.saturating_mul(2)) {
            self.sweep_all();
        }
    }

    /// Stops counting the retired arrays that no slot holds any more.
    pub(super) fn sweep_all(&mut self) {
        let heap = &mut *self.heap;
        self.retired.list.retain(|(array, size)| {
            let live = array.strong_count() > 0;
            if !live {
                *heap = heap.saturating_sub(*size);
            }
            live
        });
        let list = &mut self.retired.list;
        // A dropped window's snapshots free most entries at once: give the allocation back with them.
        if list.len() < list.capacity() / 4 {
            list.shrink_to(list.len().saturating_mul(2));
        }
        self.retired.mark = list.len();
        self.retired.scans += 1;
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
        rows.sweep_all();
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
            (vec![None; 4], vec![0; 4], 0, Retired::default());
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
        r.sweep_all();
        assert_eq!(*r.heap, 140);
        r.share(0, 3);
        r.release(1);
        r.sweep_all();
        assert_eq!(*r.heap, 140, "slot 2 still holds the first array");
        r.truncate(2);
        r.sweep_all();
        assert_eq!(*r.heap, 40, "only the group's array is left");
        r.release(0);
        r.sweep_all();
        assert_eq!(*r.heap, 0);
        assert_eq!(r.retired.len(), 0);
    }

    #[test]
    fn a_snapshot_onto_itself_or_over_a_null_keeps_the_count() {
        let (mut values, mut bytes, mut heap, mut retired) =
            (vec![None; 2], vec![0; 2], 0, Retired::default());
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
        r.sweep_all();
        assert_eq!(*r.heap, 0);
        assert_eq!(r.values[1], None);
    }

    /// A running `last`: every row replaces the group's row while the previous row's snapshot still holds it, so
    /// each row retires one entry. The sweep after each slice must not scan the whole list every time.
    #[test]
    fn the_sweep_after_each_slice_is_amortized() {
        const ROWS: usize = 100_000;
        const SLICE: usize = 100;
        let (mut values, mut bytes, mut heap, mut retired) = (
            vec![None; ROWS + 1],
            vec![0; ROWS + 1],
            0,
            Retired::default(),
        );
        let mut r = Rows {
            values: &mut values,
            bytes: &mut bytes,
            heap: &mut heap,
            retired: &mut retired,
        };
        for row in 0..ROWS {
            // Group slot 0 takes the row; slot `row + 1` is that row's snapshot.
            r.put(0, Some(one(i64::try_from(row).unwrap_or_default())), 8);
            r.share(0, row + 1);
            if (row + 1) % SLICE == 0 {
                r.sweep();
            }
        }
        let slices = ROWS / SLICE;
        assert!(
            r.retired.scans() < 20,
            "{} scans over {slices} slices: the sweep is not amortized",
            r.retired.scans()
        );
        assert_eq!(*r.heap, 8 * ROWS, "every row is still held by its snapshot");
        assert_eq!(r.retired.len(), ROWS - 1);
        let (_, capacity, entry) = r.retired.vec();
        assert!(capacity * entry >= (ROWS - 1) * size_of::<(Weak<dyn Array>, usize)>());
        // Dropping the snapshots frees their rows at the next full sweep.
        r.truncate(1);
        r.sweep_all();
        assert_eq!(*r.heap, 8);
        assert_eq!(r.retired.len(), 0);
        assert_eq!(
            r.retired.vec().1,
            0,
            "the emptied list gives its allocation back"
        );
    }

    #[test]
    fn a_short_list_is_not_scanned_and_a_long_one_is() {
        let (mut values, mut bytes, mut heap, mut retired) =
            (vec![None; 2], vec![0; 2], 0, Retired::default());
        let mut r = Rows {
            values: &mut values,
            bytes: &mut bytes,
            heap: &mut heap,
            retired: &mut retired,
        };
        r.put(0, Some(one(1)), 16);
        r.share(0, 1);
        r.put(0, Some(one(2)), 16);
        r.release(1);
        r.sweep();
        assert_eq!(r.retired.scans(), 0, "below SWEEP_MIN");
        assert_eq!(*r.heap, 32, "a dead entry stays counted until a scan");
        r.sweep_all();
        assert_eq!(*r.heap, 16);
    }
}
