// SPDX-License-Identifier: Apache-2.0
//! The slots of Spark's `OpenHashMap`, which decide the arbitrary tie-break
//! of `mode`: the pick is the first greatest count in slot order.
//!
//! Checked against modes of Spark 4.2.0 and 4.3.0 (see the tests): a slot is
//! `murmur3_32_fixed` (Guava, seed 0) of the key's `hashCode`, the probe steps
//! by 1, 2, 3, ..., and a table over 70% full doubles after the insertion that
//! filled it, its keys moving in slot order.

/// The slots a table starts with.
const SLOTS: usize = 64;

/// The most bytes a table takes for each key while it doubles: the old slots
/// and the new, at 70% of the old ones full. The first table is beside it
/// ([`FIRST_BYTES`]).
pub(super) const KEY_BYTES: usize = 5 * size_of::<Slot>();

/// The bytes of a first table.
pub(super) const FIRST_BYTES: usize = SLOTS * size_of::<Slot>();

/// A key's number and its `hashCode`.
type Slot = Option<(u32, i32)>;

/// Guava's `murmur3_32_fixed` hash of one `int` (seed 0): what Spark's
/// `OpenHashSet` hashes every key's `hashCode` with.
fn murmur_fixed(h: i32) -> u32 {
    const C1: u32 = 0xcc9e2d51;
    const C2: u32 = 0x1b873593;
    let mut k = h.cast_unsigned();
    k = k.wrapping_mul(C1);
    k = k.rotate_left(15);
    k = k.wrapping_mul(C2);
    let mut h1 = k;
    h1 = h1.rotate_left(13);
    h1 = h1.wrapping_mul(5).wrapping_add(0xe6546b64);
    // `fmix(h1, 4)`.
    h1 ^= 4;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85ebca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2ae35);
    h1 ^ (h1 >> 16)
}

/// The keys of one group in Spark's slots.
#[derive(Debug)]
pub(super) struct SparkTable {
    slots: Vec<Slot>,
    keys: usize,
}

impl SparkTable {
    pub(super) fn new() -> Self {
        Self {
            slots: vec![None; SLOTS],
            keys: 0,
        }
    }

    /// An empty table again, of the first size, in the memory it has.
    pub(super) fn clear(&mut self) {
        self.slots.clear();
        self.slots.resize(SLOTS, None);
        self.keys = 0;
    }

    /// Bytes held.
    pub(super) fn size(&self) -> usize {
        self.slots.capacity() * size_of::<Slot>()
    }

    /// The slot on the probe of `hash` that holds `key` or is free.
    fn probe(slots: &[Slot], key: u32, hash: i32) -> usize {
        // A power of two, never full: steps of 1, 2, 3, ... reach every slot.
        let mask = slots.len().wrapping_sub(1);
        let mut at = murmur_fixed(hash) as usize & mask;
        let mut step = 1;
        while let Some(Some((k, _))) = slots.get(at)
            && *k != key
        {
            at = (at + step) & mask;
            step += 1;
        }
        at
    }

    /// The slot of `key`, which was inserted.
    pub(super) fn find(&self, key: u32, hash: i32) -> usize {
        Self::probe(&self.slots, key, hash)
    }

    /// Inserts the new `key`: its slot, or `None` when the table grew and
    /// every key has another one.
    pub(super) fn insert(&mut self, key: u32, hash: i32) -> Option<usize> {
        let at = Self::put(&mut self.slots, key, hash);
        self.keys += 1;
        // Spark's threshold: `(0.7 * capacity).toInt`.
        if self.keys <= self.slots.len() * 7 / 10 {
            return Some(at);
        }
        let mut wider = vec![None; self.slots.len() * 2];
        for &(key, hash) in self.slots.iter().flatten() {
            Self::put(&mut wider, key, hash);
        }
        self.slots = wider;
        None
    }

    fn put(slots: &mut [Slot], key: u32, hash: i32) -> usize {
        let at = Self::probe(slots, key, hash);
        if let Some(slot) = slots.get_mut(at) {
            *slot = Some((key, hash));
        }
        at
    }

    /// The keys with their hashes, in slot order.
    pub(super) fn keys(&self) -> impl Iterator<Item = (u32, i32)> + '_ {
        self.slots.iter().flatten().copied()
    }

    /// The first slot, with its key, whose key `is` the one looked for.
    pub(super) fn first(&self, is: impl Fn(u32) -> bool) -> Option<(usize, u32)> {
        let keys = self.slots.iter().enumerate();
        keys.filter_map(|(at, s)| s.map(|(key, _)| (at, key)))
            .find(|&(_, key)| is(key))
    }
}
