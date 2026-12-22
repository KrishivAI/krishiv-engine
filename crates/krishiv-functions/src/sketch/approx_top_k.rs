// SPDX-License-Identifier: Apache-2.0
//! The frequent-items sketch behind Spark's `approx_top_k` family (IE-2b): a port of
//! datasketches-java 6.2.0 `frequencies.ItemsSketch` and its `ReversePurgeItemHashMap`, which Spark
//! 4.2 ships. The Rust `datasketches` crate hashes items with Murmur3 over Rust `Hash`; Spark's slot
//! order, and so its serialized bytes and the order of tied counts, follow Java's `hashCode()`. This
//! module therefore places items exactly as the Java map does, with [`JavaItem::java_hash_code`]
//! standing in for the boxed item's `hashCode()`.

/// Load factor of the Java map (`ReversePurgeItemHashMap.LOAD_FACTOR`).
const LOAD_FACTOR: f64 = 0.75;
/// Smallest map, as a power of two (`frequencies.Util.LG_MIN_MAP_SIZE`).
const LG_MIN_MAP_SIZE: u32 = 3;
/// Most counts a purge samples (`frequencies.Util.SAMPLE_SIZE`).
const SAMPLE_SIZE: usize = 1024;

pub use super::top_k_serde::{ItemSerDe, SparkDecimal};

/// An item as Spark boxes it into the Java sketch: its `hashCode()` and `equals`.
pub trait JavaItem: Clone + PartialEq {
    /// The boxed Java value's `hashCode()`.
    fn java_hash_code(&self) -> i32;
    /// Bytes the item holds outside the sketch's map (a string's text); 0 for a value held inline.
    fn heap_bytes(&self) -> usize {
        0
    }
}

impl JavaItem for bool {
    fn java_hash_code(&self) -> i32 {
        if *self { 1231 } else { 1237 }
    }
}

impl JavaItem for i8 {
    fn java_hash_code(&self) -> i32 {
        i32::from(*self)
    }
}

impl JavaItem for i16 {
    fn java_hash_code(&self) -> i32 {
        i32::from(*self)
    }
}

impl JavaItem for i32 {
    fn java_hash_code(&self) -> i32 {
        *self
    }
}

impl JavaItem for i64 {
    fn java_hash_code(&self) -> i32 {
        java_long_hash(*self)
    }
}

/// A `java.lang.Float` key: equality and hash over `floatToIntBits` (one NaN, `-0.0 != 0.0`).
#[derive(Debug, Clone, Copy)]
pub struct JavaFloat(pub f32);

impl PartialEq for JavaFloat {
    fn eq(&self, other: &Self) -> bool {
        float_to_int_bits(self.0) == float_to_int_bits(other.0)
    }
}

impl JavaItem for JavaFloat {
    fn java_hash_code(&self) -> i32 {
        float_to_int_bits(self.0)
    }
}

/// A `java.lang.Double` key: equality and hash over `doubleToLongBits` (one NaN, `-0.0 != 0.0`).
#[derive(Debug, Clone, Copy)]
pub struct JavaDouble(pub f64);

impl PartialEq for JavaDouble {
    fn eq(&self, other: &Self) -> bool {
        double_to_long_bits(self.0) == double_to_long_bits(other.0)
    }
}

impl JavaItem for JavaDouble {
    fn java_hash_code(&self) -> i32 {
        java_long_hash(double_to_long_bits(self.0))
    }
}

impl JavaItem for String {
    fn java_hash_code(&self) -> i32 {
        // `String.hashCode`: s[0]*31^(n-1) + ... over UTF-16 code units, wrapping.
        self.encode_utf16().fold(0_i32, |h, unit| {
            h.wrapping_mul(31).wrapping_add(i32::from(unit))
        })
    }
    fn heap_bytes(&self) -> usize {
        self.capacity()
    }
}

/// `Long.hashCode`: the two halves xor-ed.
fn java_long_hash(v: i64) -> i32 {
    #[expect(clippy::cast_possible_truncation, reason = "Java's (int) narrowing")]
    let h = (v ^ (v.cast_unsigned() >> 32).cast_signed()) as i32;
    h
}

/// `Float.floatToIntBits`: NaN collapses to 0x7fc00000.
fn float_to_int_bits(v: f32) -> i32 {
    let bits = if v.is_nan() { 0x7fc0_0000 } else { v.to_bits() };
    i32::from_ne_bytes(bits.to_ne_bytes())
}

/// `Double.doubleToLongBits`: NaN collapses to 0x7ff8000000000000.
fn double_to_long_bits(v: f64) -> i64 {
    let bits = if v.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        v.to_bits()
    };
    i64::from_ne_bytes(bits.to_ne_bytes())
}

/// `frequencies.Util.hash`: the Murmur3 64-bit finalizer.
fn mix64(key: i64) -> i64 {
    let mut k = u64::from_ne_bytes(key.to_ne_bytes());
    k ^= k >> 33;
    k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
    k ^= k >> 33;
    k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    k ^= k >> 33;
    i64::from_ne_bytes(k.to_ne_bytes())
}

/// The first slot Java probes for an item: `(int) hash(key.hashCode()) & mask`.
fn home_slot<T: JavaItem>(key: &T, mask: usize) -> usize {
    #[expect(clippy::cast_possible_truncation, reason = "Java's (int) narrowing")]
    let h = mix64(i64::from(key.java_hash_code())) as i32;
    // The mask is below 2^31, so the masked value is a non-negative slot.
    usize::try_from(h & i32::try_from(mask).unwrap_or(i32::MAX)).unwrap_or(0)
}

/// `ReversePurgeItemHashMap`: linear probing, `states[i]` is the probe drift (0 = empty).
#[derive(Debug, Clone)]
struct ItemMap<T> {
    lg_length: u32,
    load_threshold: usize,
    keys: Vec<Option<T>>,
    values: Vec<i64>,
    states: Vec<u16>,
    num_active: usize,
    /// The [`JavaItem::heap_bytes`] of the keys held.
    heap: usize,
}

impl<T: JavaItem> ItemMap<T> {
    fn new(lg_length: u32) -> Self {
        let len = 1_usize << lg_length;
        Self {
            lg_length,
            load_threshold: load_threshold(len),
            keys: vec![None; len],
            values: vec![0; len],
            states: vec![0; len],
            num_active: 0,
            heap: 0,
        }
    }

    fn len(&self) -> usize {
        self.keys.len()
    }

    fn is_active(&self, i: usize) -> bool {
        self.states[i] > 0
    }

    fn key_eq(&self, i: usize, key: &T) -> bool {
        self.keys[i].as_ref() == Some(key)
    }

    fn get(&self, key: &T) -> i64 {
        let mask = self.len() - 1;
        let mut probe = home_slot(key, mask);
        while self.states[probe] > 0 && !self.key_eq(probe, key) {
            probe = (probe + 1) & mask;
        }
        if self.states[probe] > 0 {
            self.values[probe]
        } else {
            0
        }
    }

    fn adjust_or_put(&mut self, key: &T, amount: i64) {
        let mask = self.len() - 1;
        let mut probe = home_slot(key, mask);
        let mut drift: u16 = 1;
        while self.states[probe] != 0 && !self.key_eq(probe, key) {
            probe = (probe + 1) & mask;
            drift = drift.saturating_add(1);
        }
        if self.states[probe] == 0 {
            let key = key.clone();
            self.heap = self.heap.saturating_add(key.heap_bytes());
            self.keys[probe] = Some(key);
            self.values[probe] = amount;
            self.states[probe] = drift;
            self.num_active += 1;
        } else {
            self.values[probe] = self.values[probe].wrapping_add(amount);
        }
    }

    fn resize(&mut self, lg_length: u32) {
        let old = std::mem::replace(self, Self::new(lg_length));
        for i in 0..old.len() {
            if let (true, Some(k)) = (old.states[i] > 0, old.keys[i].as_ref()) {
                self.adjust_or_put(k, old.values[i]);
            }
        }
    }

    fn hash_delete(&mut self, mut delete_probe: usize) {
        self.states[delete_probe] = 0;
        if let Some(k) = self.keys[delete_probe].take() {
            self.heap = self.heap.saturating_sub(k.heap_bytes());
        }
        let mask = self.len() - 1;
        let mut drift: u16 = 1;
        let mut probe = (delete_probe + 1) & mask;
        while self.states[probe] != 0 {
            if self.states[probe] > drift {
                self.keys[delete_probe] = self.keys[probe].take();
                self.values[delete_probe] = self.values[probe];
                self.states[delete_probe] = self.states[probe] - drift;
                self.states[probe] = 0;
                drift = 0;
                delete_probe = probe;
            }
            probe = (probe + 1) & mask;
            drift = drift.saturating_add(1);
        }
    }

    fn keep_only_positive_counts(&mut self) {
        // Starts at the last empty slot so a cluster that wraps around the end is walked last. A map
        // with no empty slot (never reached: the sketch purges before its load limit) is walked from
        // its end.
        let len = self.len();
        let first_probe = (0..len).rev().find(|&i| self.states[i] == 0).unwrap_or(0);
        for probe in (0..first_probe).rev() {
            if self.states[probe] > 0 && self.values[probe] <= 0 {
                self.hash_delete(probe);
                self.num_active -= 1;
            }
        }
        for probe in (first_probe..len).rev() {
            if self.states[probe] > 0 && self.values[probe] <= 0 {
                self.hash_delete(probe);
                self.num_active -= 1;
            }
        }
    }

    fn purge(&mut self, sample_size: usize) -> i64 {
        let limit = sample_size.min(self.num_active);
        if limit == 0 {
            return 0;
        }
        let mut samples = Vec::with_capacity(limit);
        let mut i = 0;
        while samples.len() < limit {
            if self.is_active(i) {
                samples.push(self.values[i]);
            }
            i += 1;
        }
        let val = quick_select(&mut samples, limit / 2);
        for v in &mut self.values {
            *v = v.wrapping_sub(val);
        }
        self.keep_only_positive_counts();
        val
    }

    /// Active slots in the order Java's `Iterator` visits them (a golden-ratio stride).
    fn iter_order(&self) -> Vec<usize> {
        let len = self.len();
        let stride = iter_stride(len);
        let mask = len - 1;
        let mut out = Vec::with_capacity(self.num_active);
        let mut i = 0_usize.wrapping_sub(stride);
        while out.len() < self.num_active {
            i = i.wrapping_add(stride) & mask;
            if self.states[i] > 0 {
                out.push(i);
            }
        }
        out
    }
}

/// The stride of Java's `Iterator` over a map of `len` slots: `(int) (len * GOLDEN_RATIO_RECIPROCAL) | 1`.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    reason = "Java's (int) (length * GOLDEN_RATIO_RECIPROCAL) | 1"
)]
fn iter_stride(len: usize) -> usize {
    let reciprocal = (5_f64.sqrt() - 1.0) / 2.0;
    ((len as f64 * reciprocal) as usize) | 1
}

/// Where the iterator visits `slot` of a map of `mask + 1` slots: the `p` with `p * stride = slot`. The stride
/// is odd and the length a power of two, so the stride has an inverse modulo the length.
fn iter_position(slot: usize, stride: usize, mask: usize) -> usize {
    // Newton's iteration doubles the correct low bits each step: 1, 2, 4, ..., 64.
    let mut inv = stride;
    for _ in 0..6 {
        inv = inv.wrapping_mul(2_usize.wrapping_sub(stride.wrapping_mul(inv)));
    }
    slot.wrapping_mul(inv) & mask
}

/// `getFrequentItems(NO_FALSE_POSITIVES)` over `(item, count)` in iterator order and the sketch's offset.
fn frequent_rows<'a, T: Clone + 'a>(
    slots: impl Iterator<Item = (&'a T, i64)>,
    offset: i64,
) -> Vec<FrequentItem<T>> {
    let mut rows: Vec<FrequentItem<T>> = slots
        .filter(|(_, lb)| *lb >= offset)
        .map(|(k, lb)| FrequentItem {
            item: k.clone(),
            estimate: if lb > 0 { lb.wrapping_add(offset) } else { 0 },
        })
        .collect();
    rows.sort_by_key(|a| std::cmp::Reverse(a.estimate));
    rows
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    reason = "Java's (int) (mapSize * LOAD_FACTOR)"
)]
fn load_threshold(len: usize) -> usize {
    (len as f64 * LOAD_FACTOR) as usize
}

/// `thetacommon.QuickSelect.select(arr, 0, n - 1, pivot)`: Hoare partitioning, in place.
fn quick_select(arr: &mut [i64], pivot: usize) -> i64 {
    if arr.is_empty() {
        return 0;
    }
    let (mut lo, mut hi) = (0_usize, arr.len() - 1);
    while hi > lo {
        let j = partition(arr, lo, hi);
        if j == pivot {
            return arr[pivot];
        }
        if j > pivot {
            hi = j - 1;
        } else {
            lo = j + 1;
        }
    }
    arr[pivot]
}

fn partition(arr: &mut [i64], lo: usize, hi: usize) -> usize {
    let (mut i, mut j) = (lo, hi + 1);
    let v = arr[lo];
    loop {
        loop {
            i += 1;
            if arr[i] >= v || i == hi {
                break;
            }
        }
        loop {
            j -= 1;
            if v >= arr[j] || j == lo {
                break;
            }
        }
        if i >= j {
            break;
        }
        arr.swap(i, j);
    }
    arr.swap(lo, j);
    j
}

/// One row of `getFrequentItems(NO_FALSE_POSITIVES)`.
#[derive(Debug, Clone, PartialEq)]
pub struct FrequentItem<T> {
    /// The item.
    pub item: T,
    /// `getEstimate`: the count plus the sketch's offset.
    pub estimate: i64,
}

/// Spark's `calMaxMapSize(maxItemsTracked)` as a power of two: the least `lg` with
/// `2^lg >= ceil(max_items / 0.75)` (`max_items` in `1..=1000000`; anything below 1 gives 0).
#[must_use]
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "Spark's math.ceil(log2(...)).toInt over a small positive value"
)]
pub fn lg_max_map_size(max_items: i32) -> u32 {
    if max_items < 1 {
        return 0;
    }
    (f64::from(max_items) / LOAD_FACTOR).ceil().log2().ceil() as u32
}

/// `frequencies.ItemsSketch<T>`.
#[derive(Debug, Clone)]
pub struct ItemsSketch<T> {
    lg_max_map_size: u32,
    cur_map_cap: usize,
    offset: i64,
    stream_weight: i64,
    sample_size: usize,
    map: ItemMap<T>,
}

impl<T: JavaItem> ItemsSketch<T> {
    /// `new ItemsSketch(maxMapSize)` for a power-of-two `max_map_size` (Spark's `calMaxMapSize`).
    #[must_use]
    pub fn new(lg_max_map_size: u32) -> Self {
        Self::with_sizes(lg_max_map_size, LG_MIN_MAP_SIZE)
    }

    fn with_sizes(lg_max_map_size: u32, lg_cur_map_size: u32) -> Self {
        let lg_max = lg_max_map_size.max(LG_MIN_MAP_SIZE);
        let map = ItemMap::new(lg_cur_map_size.max(LG_MIN_MAP_SIZE));
        // As in Java: the sample size uses the requested size, not the clamped one.
        let max_map_cap = load_threshold(1_usize << lg_max_map_size);
        Self {
            lg_max_map_size: lg_max,
            cur_map_cap: map.load_threshold,
            offset: 0,
            stream_weight: 0,
            // At least 1: Java throws on an empty sample (a decoded `lgMaxMapSize` of 0 is refused).
            sample_size: SAMPLE_SIZE.min(max_map_cap).max(1),
            map,
        }
    }

    /// How many distinct items the sketch holds.
    #[must_use]
    pub fn num_active(&self) -> usize {
        self.map.num_active
    }

    /// The bytes the sketch's map allocates: its slots and the text of the items it holds.
    #[must_use]
    pub fn alloc_bytes(&self) -> usize {
        let slot = std::mem::size_of::<Option<T>>()
            + std::mem::size_of::<i64>()
            + std::mem::size_of::<u16>();
        self.map
            .len()
            .saturating_mul(slot)
            .saturating_add(self.map.heap)
    }

    /// Whether the sketch holds no item.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.map.num_active == 0
    }

    /// `update(item, count)` for a positive count.
    pub fn update(&mut self, item: &T, count: i64) {
        if count <= 0 {
            return;
        }
        self.stream_weight = self.stream_weight.wrapping_add(count);
        self.map.adjust_or_put(item, count);
        if self.map.num_active > self.cur_map_cap {
            if self.map.lg_length < self.lg_max_map_size {
                self.map.resize(self.map.lg_length + 1);
                self.cur_map_cap = self.map.load_threshold;
            } else {
                let purged = self.map.purge(self.sample_size);
                self.offset = self.offset.wrapping_add(purged);
            }
        }
    }

    /// `merge(other)`: other's items in its iterator order, then the offsets and weights add.
    pub fn merge(&mut self, other: &Self) {
        if other.is_empty() {
            return;
        }
        let stream_len = self.stream_weight.wrapping_add(other.stream_weight);
        for slot in other.map.iter_order() {
            if let Some(k) = other.map.keys[slot].as_ref() {
                self.update(k, other.map.values[slot]);
            }
        }
        self.offset = self.offset.wrapping_add(other.offset);
        self.stream_weight = stream_len;
    }

    /// `getFrequentItems(ErrorType.NO_FALSE_POSITIVES)`: rows whose lower bound reaches the offset,
    /// by estimate descending, ties in iterator order (Java's stable sort).
    #[must_use]
    pub fn frequent_items(&self) -> Vec<FrequentItem<T>> {
        let slots = self.map.iter_order().into_iter().filter_map(|slot| {
            self.map.keys[slot]
                .as_ref()
                .map(|k| (k, self.map.values[slot]))
        });
        frequent_rows(slots, self.offset)
    }

    /// The estimate of one item (`getEstimate`).
    #[must_use]
    pub fn estimate(&self, item: &T) -> i64 {
        let c = self.map.get(item);
        if c > 0 {
            c.wrapping_add(self.offset)
        } else {
            0
        }
    }
}

/// `frequencies.PreambleUtil` constants: serial version 1, family `FREQUENCY` (10), the empty flag.
const SER_VER: u8 = 1;
const FAMILY_FREQUENCY: u8 = 10;
const EMPTY_FLAG: u8 = 4;
const MAX_PRE_LONGS: u8 = 4;
/// Largest map a serialized sketch may ask for: what Spark's limit of 1,000,000 tracked items needs
/// (`lg_max_map_size(1_000_000)`); a larger header is corrupt input, refused before any allocation.
const LG_MAP_SIZE_LIMIT: u32 = 21;

impl<T: ItemSerDe> ItemsSketch<T> {
    /// `toByteArray(serDe)`: an 8-byte preamble when empty, else four preamble longs, the counts in
    /// slot order (little-endian) and the items in the same order.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let empty = self.is_empty();
        let pre_longs = if empty { 1 } else { MAX_PRE_LONGS };
        let mut out = vec![
            pre_longs,
            SER_VER,
            FAMILY_FREQUENCY,
            u8::try_from(self.lg_max_map_size).unwrap_or(u8::MAX),
            u8::try_from(self.map.lg_length).unwrap_or(u8::MAX),
            if empty { EMPTY_FLAG } else { 0 },
            0,
            0,
        ];
        if empty {
            return out;
        }
        let slots: Vec<usize> = (0..self.map.len())
            .filter(|i| self.map.is_active(*i))
            .collect();
        let active = i64::try_from(slots.len()).unwrap_or(i64::MAX);
        out.extend_from_slice(&active.to_le_bytes());
        out.extend_from_slice(&self.stream_weight.to_le_bytes());
        out.extend_from_slice(&self.offset.to_le_bytes());
        let mut items = Vec::with_capacity(slots.len());
        for &slot in &slots {
            out.extend_from_slice(&self.map.values[slot].to_le_bytes());
            if let Some(k) = self.map.keys[slot].as_ref() {
                items.push(k);
            }
        }
        T::write_items(&items, &mut out);
        out
    }

    /// `ItemsSketch.getInstance(mem, serDe)`: checks the preamble, then re-adds each item with its
    /// count in serialized order and restores the stream weight and offset. `None` for bytes Java
    /// refuses, bytes that run out, and (Krishiv limits on bytes Java would throw on or never writes) a
    /// maximum map size past 2^21 or below 2^1 (a sample of no counts), or a current one past the maximum.
    #[must_use]
    pub fn from_bytes(bytes: &[u8], ctx: T::Context) -> Option<Self> {
        Some(Self::from_parsed(&Parsed::read(bytes, ctx)?))
    }

    /// The sketch `parsed` decodes into: a map of `2^lgCur` slots the items are re-added to.
    fn from_parsed(parsed: &Parsed<T>) -> Self {
        if parsed.empty {
            return Self::with_sizes(parsed.lg_max, LG_MIN_MAP_SIZE);
        }
        let mut sketch = Self::with_sizes(parsed.lg_max, parsed.lg_cur);
        for (item, &count) in parsed.items.iter().zip(&parsed.counts) {
            sketch.update(item, count);
        }
        sketch.stream_weight = parsed.stream_weight;
        sketch.offset = parsed.offset;
        sketch
    }

    /// The bytes [`Self::from_bytes`] allocates for the map before it reads an item (`2^lgCur` slots), read from
    /// the header; `None` for a header it refuses unallocated.
    #[must_use]
    pub fn decoded_map_bytes(bytes: &[u8]) -> Option<usize> {
        let lg_cur = u32::from(*bytes.get(4)?).max(LG_MIN_MAP_SIZE);
        if lg_cur > LG_MAP_SIZE_LIMIT {
            return None;
        }
        Some(Self::slot_bytes() << lg_cur)
    }

    fn slot_bytes() -> usize {
        std::mem::size_of::<Option<T>>() + std::mem::size_of::<i64>() + std::mem::size_of::<u16>()
    }
}

/// A serialized sketch as `getInstance` reads it, before it builds the map.
struct Parsed<T> {
    lg_max: u32,
    lg_cur: u32,
    empty: bool,
    items: Vec<T>,
    counts: Vec<i64>,
    stream_weight: i64,
    offset: i64,
}

impl<T: ItemSerDe> Parsed<T> {
    /// The checks of [`ItemsSketch::from_bytes`]; `None` for bytes it refuses.
    fn read(bytes: &[u8], ctx: T::Context) -> Option<Self> {
        let pre = bytes.get(..8)?;
        let (pre_longs, ser_ver, family) = (pre[0] & 0x3f, pre[1], pre[2]);
        let (lg_max, lg_cur) = (u32::from(pre[3]), u32::from(pre[4]));
        let empty = pre[5] & EMPTY_FLAG != 0;
        if (pre_longs != 1 && pre_longs != MAX_PRE_LONGS)
            || ser_ver != SER_VER
            || family != FAMILY_FREQUENCY
            || empty != (pre_longs == 1)
            || lg_max > LG_MAP_SIZE_LIMIT
            || lg_cur > lg_max.max(LG_MIN_MAP_SIZE)
            || lg_max < 1
        {
            return None;
        }
        let mut parsed = Self {
            lg_max,
            lg_cur,
            empty,
            items: Vec::new(),
            counts: Vec::new(),
            stream_weight: 0,
            offset: 0,
        };
        if empty {
            return Some(parsed);
        }
        let long_at = |i: usize| -> Option<i64> {
            let b = bytes.get(i * 8..i * 8 + 8)?;
            Some(i64::from_le_bytes(b.try_into().ok()?))
        };
        // `extractActiveItems`: the low int of the second long.
        #[expect(clippy::cast_possible_truncation, reason = "Java's (int) narrowing")]
        let active = usize::try_from(long_at(1)? as i32).ok()?;
        (parsed.stream_weight, parsed.offset) = (long_at(2)?, long_at(3)?);
        parsed.counts = (0..active).map(|i| long_at(4 + i)).collect::<Option<_>>()?;
        if parsed.counts.iter().any(|&c| c < 0) {
            return None;
        }
        parsed.items = T::read_items(bytes.get((4 + active) * 8..)?, active, ctx)?;
        Some(parsed)
    }
}

impl<T: JavaItem> Parsed<T> {
    /// `frequent_items` of the decoded sketch without building its `2^lgCur`-slot map (Fable P2): the items
    /// re-added in order land in the slots the map's linear probing gives them, kept sparse, and the iterator
    /// visits a slot at its [`iter_position`]. `None` when the items overflow the map's load threshold (the
    /// decode then resizes or purges; such bytes are at least as long as the map they ask for).
    fn sparse_frequent_items(&self) -> Option<Vec<FrequentItem<T>>> {
        let len = 1_usize << self.lg_cur.max(LG_MIN_MAP_SIZE);
        let (mask, cap) = (len - 1, load_threshold(len));
        let mut by_slot: std::collections::HashMap<usize, usize> = std::collections::HashMap::new();
        let mut entries: Vec<(usize, &T, i64)> = Vec::new();
        for (item, &count) in self.items.iter().zip(&self.counts) {
            if count <= 0 {
                continue;
            }
            let mut probe = home_slot(item, mask);
            loop {
                match by_slot.get(&probe) {
                    Some(&e) if entries[e].1 == item => {
                        entries[e].2 = entries[e].2.wrapping_add(count);
                        break;
                    }
                    Some(_) => probe = (probe + 1) & mask,
                    None => {
                        by_slot.insert(probe, entries.len());
                        entries.push((probe, item, count));
                        break;
                    }
                }
            }
            if entries.len() > cap {
                return None;
            }
        }
        let stride = iter_stride(len);
        entries.sort_by_key(|(slot, _, _)| iter_position(*slot, stride, mask));
        Some(frequent_rows(
            entries.into_iter().map(|(_, k, v)| (k, v)),
            self.offset,
        ))
    }
}

/// Spark's `ApproxTopKAggregateBuffer`: the sketch of the non-NULL items and the NULL count beside it.
#[derive(Debug, Clone)]
pub struct TopKBuffer<T> {
    /// The non-NULL items.
    pub sketch: ItemsSketch<T>,
    /// How many NULL items were seen.
    pub null_count: i64,
}

impl<T: JavaItem> TopKBuffer<T> {
    /// An empty buffer over a sketch of `2^lg_max_map_size` slots.
    #[must_use]
    pub fn new(lg_max_map_size: u32) -> Self {
        Self {
            sketch: ItemsSketch::new(lg_max_map_size),
            null_count: 0,
        }
    }

    /// Counts one item (`None` is a NULL).
    pub fn update(&mut self, item: Option<&T>) {
        match item {
            Some(v) => self.sketch.update(v, 1),
            None => self.null_count = self.null_count.wrapping_add(1),
        }
    }

    /// The bytes the buffer allocates ([`ItemsSketch::alloc_bytes`]).
    #[must_use]
    pub fn alloc_bytes(&self) -> usize {
        self.sketch.alloc_bytes()
    }

    /// `merge`: the other sketch into this one, the NULL counts added.
    pub fn merge(&mut self, other: &Self) {
        self.sketch.merge(&other.sketch);
        self.null_count = self.null_count.wrapping_add(other.null_count);
    }

    /// `eval(k)`: the `k` most frequent items by estimate, descending; the NULL entry goes before the
    /// first item whose estimate it beats (ties keep the item first), else last.
    #[must_use]
    pub fn top_k(&self, k: usize) -> Vec<(Option<T>, i64)> {
        top_k_rows(self.sketch.frequent_items(), self.null_count, k)
    }
}

/// `eval(k)` over a sketch's frequent items and the NULL count.
fn top_k_rows<T>(items: Vec<FrequentItem<T>>, null_count: i64, k: usize) -> Vec<(Option<T>, i64)> {
    {
        let total = items.len() + usize::from(null_count > 0);
        let len = total.min(k);
        let mut out = Vec::with_capacity(len);
        let mut null_added = false;
        let mut it = items.into_iter().peekable();
        while out.len() < len {
            let Some(next) = it.peek() else { break };
            if !null_added && null_count > next.estimate {
                null_added = true;
                out.push((None, null_count));
            } else if let Some(row) = it.next() {
                out.push((Some(row.item), row.estimate));
            }
        }
        if out.len() < len && null_count > 0 && !null_added {
            out.push((None, null_count));
        }
        out
    }
}

impl<T: ItemSerDe> TopKBuffer<T> {
    /// `serialize`: the sketch bytes, then the NULL count as a big-endian long.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = self.sketch.to_bytes();
        out.extend_from_slice(&self.null_count.to_be_bytes());
        out
    }

    /// `eval(k)` of the buffer `bytes` hold ([`Self::from_bytes`] then [`Self::top_k`]) without building the
    /// sketch's map when its items fit it unresized: a header may ask for `2^21` slots over a few items.
    #[must_use]
    pub fn top_k_of_bytes(
        bytes: &[u8],
        ctx: T::Context,
        k: usize,
    ) -> Option<Vec<(Option<T>, i64)>> {
        let split = bytes.len().checked_sub(8)?;
        let (sketch, tail) = bytes.split_at(split);
        let null_count = i64::from_be_bytes(tail.try_into().ok()?);
        let parsed = Parsed::read(sketch, ctx)?;
        let items = match parsed.sparse_frequent_items() {
            Some(items) => items,
            None => ItemsSketch::from_parsed(&parsed).frequent_items(),
        };
        Some(top_k_rows(items, null_count, k))
    }

    /// `ApproxTopKAggregateBuffer.deserialize`; `None` for bytes it refuses.
    #[must_use]
    pub fn from_bytes(bytes: &[u8], ctx: T::Context) -> Option<Self> {
        let split = bytes.len().checked_sub(8)?;
        let (sketch, tail) = bytes.split_at(split);
        Some(Self {
            sketch: ItemsSketch::from_bytes(sketch, ctx)?,
            null_count: i64::from_be_bytes(tail.try_into().ok()?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn java_hash_codes_match_the_jdk() {
        assert_eq!("hello".to_owned().java_hash_code(), 99_162_322);
        assert_eq!(String::new().java_hash_code(), 0);
        assert_eq!(true.java_hash_code(), 1231);
        assert_eq!((-1_i64).java_hash_code(), 0);
        assert_eq!((1_i64 << 32).java_hash_code(), 1);
        assert_eq!(JavaDouble(1.0).java_hash_code(), 1_072_693_248);
        assert_eq!(JavaFloat(1.0).java_hash_code(), 1_065_353_216);
        assert_eq!(JavaFloat(f32::NAN), JavaFloat(-f32::NAN));
        assert_ne!(JavaDouble(0.0), JavaDouble(-0.0));
    }

    #[test]
    fn counts_and_ties_follow_the_java_iterator() {
        let mut s = ItemsSketch::<i32>::new(14);
        for v in [0, 0, 1, 1, 2, 3, 4, 4] {
            s.update(&v, 1);
        }
        let rows: Vec<(i32, i64)> = s
            .frequent_items()
            .into_iter()
            .map(|r| (r.item, r.estimate))
            .collect();
        // Spark 4.2.0's documented example: [0:2, 4:2, 1:2, 2:1, 3:1].
        assert_eq!(rows, vec![(0, 2), (4, 2), (1, 2), (2, 1), (3, 1)]);
    }

    #[test]
    fn quick_select_finds_the_median() {
        let mut a = vec![5, 1, 4, 2, 3];
        assert_eq!(quick_select(&mut a, 2), 3);
        let mut b = vec![7, 7, 7, 7];
        assert_eq!(quick_select(&mut b, 2), 7);
    }

    #[test]
    fn purge_keeps_the_heavy_items() {
        // maxMapSize 8 -> capacity 6: the seventh distinct item forces a purge.
        let mut s = ItemsSketch::<i64>::new(3);
        for _ in 0..10 {
            s.update(&100, 1);
        }
        for v in 0..20 {
            s.update(&v, 1);
        }
        let top = s.frequent_items();
        assert_eq!(top.first().map(|r| r.item), Some(100));
        assert!(s.estimate(&100) >= 10);
    }

    /// The upper-case hex of `approx_top_k_accumulate(c, max_items).sketch` over `values`.
    fn accumulate_hex<T: ItemSerDe>(values: &[Option<T>], max_items: u32) -> String {
        let lg = lg_for(max_items);
        let mut b = TopKBuffer::<T>::new(lg);
        for v in values {
            b.update(v.as_ref());
        }
        b.to_bytes().iter().map(|x| format!("{x:02X}")).collect()
    }

    fn lg_for(max_items: u32) -> u32 {
        lg_max_map_size(i32::try_from(max_items).unwrap_or(i32::MAX))
    }

    fn round_trips<T: ItemSerDe + std::fmt::Debug>(hex: &str, ctx: T::Context) {
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap_or(0))
            .collect();
        let b = TopKBuffer::<T>::from_bytes(&bytes, ctx).map(|b| b.to_bytes());
        assert_eq!(b.as_deref(), Some(bytes.as_slice()));
    }

    /// Spark 4.2.0 sketch bytes from `tests/spark-golden/functions/approx_top_k/fixture.json`.
    #[test]
    fn sketch_bytes_match_spark() {
        let cases: Vec<(String, String)> = vec![
            (
                accumulate_hex(&[Some(true), Some(true), Some(false), None], 10),
                "04010A040300000002000000000000000300000000000000000000000000000002000000000000000100000000000000010000000000000001".into(),
            ),
            (
                accumulate_hex(&[Some(1_i8), Some(1), Some(-128), Some(127)], 10),
                "04010A0403000000030000000000000004000000000000000000000000000000010000000000000002000000000000000100000000000000027F020102800000000000000000".into(),
            ),
            (
                accumulate_hex(&[Some(300_i16), Some(-300), Some(300)], 10),
                "04010A04030000000200000000000000030000000000000000000000000000000100000000000000020000000000000003D4FE032C010000000000000000".into(),
            ),
            (
                accumulate_hex(
                    &[0, 0, 1, 1, 2, 3, 4, 4, i32::MIN, i32::MAX]
                        .map(Some)
                        .into_iter()
                        .chain([None])
                        .collect::<Vec<_>>(),
                    10,
                ),
                "04010A040400000007000000000000000A0000000000000000000000000000000200000000000000010000000000000002000000000000000100000000000000020000000000000001000000000000000100000000000000090000000009FFFFFF7F090400000009020000000901000000090300000009000000800000000000000001".into(),
            ),
            (
                accumulate_hex(&[i64::MIN, i64::MAX, 5, 5, -5].map(Some), 10),
                "04010A04030000000400000000000000050000000000000000000000000000000100000000000000020000000000000001000000000000000100000000000000FFFFFFFFFFFFFF7F0500000000000000FBFFFFFFFFFFFFFF00000000000000800000000000000000".into(),
            ),
            (
                accumulate_hex(&[1.5, 1.5, f32::NAN, f32::NAN, 0.0, -0.0].map(|v| Some(JavaFloat(v))), 10),
                "04010A040300000004000000000000000600000000000000000000000000000001000000000000000200000000000000020000000000000001000000000000000600000000060000C03F060000C07F06000000800000000000000000".into(),
            ),
            (
                accumulate_hex(&[1.5, 1.5, f64::NAN, 0.0, -0.0, f64::INFINITY].map(|v| Some(JavaDouble(v))), 10),
                "04010A04030000000500000000000000060000000000000000000000000000000100000000000000010000000000000001000000000000000200000000000000010000000000000000000000000000000000000000000080000000000000F07F000000000000F83F000000000000F87F0000000000000000".into(),
            ),
            (
                accumulate_hex(&[110, 110, -300].map(|u| Some(SparkDecimal { unscaled: u, precision: 10, scale: 2 })), 10),
                "04010A0403000000020000000000000003000000000000000000000000000000020000000000000001000000000000006E00000000000000D4FEFFFFFFFFFFFF0000000000000000".into(),
            ),
            (
                accumulate_hex(
                    &[12_345_678_901_234_567_890_123_456_789_012_345_678, 1_000_000]
                        .map(|u| Some(SparkDecimal { unscaled: u, precision: 38, scale: 6 })),
                    10,
                ),
                "04010A040300000002000000000000000200000000000000000000000000000001000000000000000100000000000000030000000F4240100000000949B0F6F0023313C4499050DE38F34E0000000000000000".into(),
            ),
            (
                // DATE'2020-01-01' and DATE'1969-12-31' as days.
                accumulate_hex(&[18_262_i32, 18_262, -1].map(Some), 10),
                "04010A04030000000200000000000000030000000000000000000000000000000100000000000000020000000000000009FFFFFFFF09564700000000000000000000".into(),
            ),
            (
                accumulate_hex(
                    &["a", "b", "c", "c", "c", "c", "d", "d", "", "h\u{e9}llo w\u{f6}rld"]
                        .map(|v| Some(v.to_owned()))
                        .into_iter()
                        .chain([None])
                        .collect::<Vec<_>>(),
                    10,
                ),
                "04010A040300000006000000000000000A000000000000000000000000000000040000000000000001000000000000000200000000000000010000000000000001000000000000000100000000000000010000006300000000010000006401000000620D00000068C3A96C6C6F2077C3B6726C6401000000610000000000000001".into(),
            ),
            (
                accumulate_hex(&[None, None, Some(1_i32)], 10),
                "04010A0403000000010000000000000001000000000000000000000000000000010000000000000009010000000000000000000002".into(),
            ),
            (
                accumulate_hex(&(0..100_i64).map(|i| Some(i % 5)).collect::<Vec<_>>(), 3),
                "04010A030300000005000000000000006400000000000000000000000000000014000000000000001400000000000000140000000000000014000000000000001400000000000000000000000000000001000000000000000400000000000000030000000000000002000000000000000000000000000000".into(),
            ),
        ];
        for (i, (ours, spark)) in cases.iter().enumerate() {
            assert_eq!(ours, spark, "case {i}");
        }
        round_trips::<bool>(&cases[0].1, ());
        round_trips::<i32>(&cases[3].1, ());
        // Java re-adds items in slot order, so colliding keys (0.0 and -0.0 here) can take other
        // slots after a round trip; the counts are what must survive.
        let doubles: Vec<u8> = (0..cases[6].1.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&cases[6].1[i..i + 2], 16).unwrap_or(0))
            .collect();
        let back = TopKBuffer::<JavaDouble>::from_bytes(&doubles, ());
        let estimates: Vec<i64> = [1.5, f64::NAN, 0.0, -0.0, f64::INFINITY, 2.0]
            .iter()
            .map(|v| {
                back.as_ref()
                    .map_or(-1, |b| b.sketch.estimate(&JavaDouble(*v)))
            })
            .collect();
        assert_eq!(estimates, vec![2, 1, 1, 1, 1, 0]);
        round_trips::<SparkDecimal>(&cases[8].1, (38, 6));
        let strings: Vec<u8> = (0..cases[10].1.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&cases[10].1[i..i + 2], 16).unwrap_or(0))
            .collect();
        let back = TopKBuffer::<String>::from_bytes(&strings, ());
        assert_eq!(back.as_ref().map(|b| b.null_count), Some(1));
        let estimates: Vec<i64> = ["a", "c", "d", "", "x"]
            .iter()
            .map(|v| {
                back.as_ref()
                    .map_or(-1, |b| b.sketch.estimate(&(*v).to_owned()))
            })
            .collect();
        assert_eq!(estimates, vec![1, 4, 2, 1, 0]);
    }

    /// Fixture case 114: `approx_top_k_accumulate(id % 300, 100)` over `range(0, 30000)` purges.
    /// Spark 4.2.0 merges the partial buffer into a fresh one in the final aggregate, which moves
    /// items and purges again; Spark 4.3.0's bytes are the partial sketch unchanged.
    #[test]
    fn purged_sketch_bytes_match_spark() {
        use sha2::{Digest, Sha256};
        let sha = |b: &TopKBuffer<i64>| -> String {
            Sha256::digest(b.to_bytes())
                .iter()
                .map(|x| format!("{x:02x}"))
                .collect()
        };
        let mut partial = TopKBuffer::<i64>::new(lg_for(100));
        for id in 0..30_000_i64 {
            partial.update(Some(&(id % 300)));
        }
        let mut merged = TopKBuffer::<i64>::new(lg_for(100));
        merged.merge(&partial);
        assert_eq!(
            sha(&merged),
            "7757508a6c12a266da26d5d150f4d00ed11489a86b65dc6e63fb0aea85d98234",
            "Spark 4.2.0"
        );
        assert_eq!(
            sha(&partial),
            "a032a163fedc0cfe0398eedcc44687c46b5ea5f19a612c2237a22f03b29d6c6a",
            "Spark 4.3.0"
        );
    }

    /// Fixture cases 97 and 98: `approx_top_k_combine` of two accumulated string sketches.
    #[test]
    fn combined_sketch_bytes_match_spark() {
        let mut g1 = TopKBuffer::<String>::new(lg_for(10));
        for v in ["a", "a", "b"] {
            g1.update(Some(&v.to_owned()));
        }
        let mut g2 = TopKBuffer::<String>::new(lg_for(10));
        for v in [Some("b"), Some("b"), Some("c"), None] {
            g2.update(v.map(str::to_owned).as_ref());
        }
        let combine = |lg: u32| {
            let mut out = TopKBuffer::<String>::new(lg);
            out.merge(&g1);
            out.merge(&g2);
            out.to_bytes()
                .iter()
                .map(|x| format!("{x:02X}"))
                .collect::<String>()
        };
        // Without a size the combining sketch has Spark's largest map (1,000,000 items, 2^21).
        assert_eq!(
            combine(lg_for(1_000_000)),
            "04010A15030000000300000000000000060000000000000000000000000000000100000000000000030000000000000002000000000000000100000063010000006201000000610000000000000001"
        );
        assert_eq!(
            combine(lg_for(20)),
            "04010A05030000000300000000000000060000000000000000000000000000000100000000000000030000000000000002000000000000000100000063010000006201000000610000000000000001"
        );
    }

    #[test]
    fn empty_and_corrupt_bytes() {
        let empty = TopKBuffer::<i32>::new(4);
        let bytes = empty.to_bytes();
        assert_eq!(&bytes[..8], &[1, 1, 10, 4, 3, 4, 0, 0]);
        let back = TopKBuffer::<i32>::from_bytes(&bytes, ()).map(|b| b.to_bytes());
        assert_eq!(back.as_deref(), Some(bytes.as_slice()));
        // Spark 4.2.0 fails cases 92 and 94 of the fixture; Krishiv refuses them.
        assert!(TopKBuffer::<i32>::from_bytes(&[0], ()).is_none());
        assert!(TopKBuffer::<i32>::from_bytes(&[1, 2], ()).is_none());
        let mut bad = TopKBuffer::<i32>::new(4);
        bad.update(Some(&1));
        let good = bad.to_bytes();
        for (at, value) in [(0, 2), (1, 2), (2, 11), (3, 40), (5, 4)] {
            let mut b = good.clone();
            b[at] = value;
            assert!(TopKBuffer::<i32>::from_bytes(&b, ()).is_none(), "byte {at}");
        }
        assert!(TopKBuffer::<i32>::from_bytes(&good[..good.len() - 9], ()).is_none());
    }

    /// A non-empty sketch's bytes from a raw header (`lgMax`, `lgCur`), with `bigint` items 0..n of count 1.
    fn raw_sketch(lg_max: u8, lg_cur: u8, n: i64) -> Vec<u8> {
        let mut b = vec![4, 1, 10, lg_max, lg_cur, 0, 0, 0];
        b.extend_from_slice(&n.to_le_bytes());
        b.extend_from_slice(&n.to_le_bytes());
        b.extend_from_slice(&0_i64.to_le_bytes());
        for _ in 0..n {
            b.extend_from_slice(&1_i64.to_le_bytes());
        }
        let items: Vec<i64> = (0..n).collect();
        let refs: Vec<&i64> = items.iter().collect();
        i64::write_items(&refs, &mut b);
        b.extend_from_slice(&0_i64.to_be_bytes());
        b
    }

    #[test]
    fn headers_that_would_allocate_or_panic_are_refused() {
        // Fable P1-2: a 40-byte sketch asking for a map of 2^26 slots, and a current map past the maximum.
        assert!(TopKBuffer::<i64>::from_bytes(&raw_sketch(26, 26, 0), ()).is_none());
        assert!(TopKBuffer::<i64>::from_bytes(&raw_sketch(22, 3, 1), ()).is_none());
        assert!(TopKBuffer::<i64>::from_bytes(&raw_sketch(10, 11, 1), ()).is_none());
        // Fable P2: `lgMaxMapSize` 0 samples no count, so a purge removed nothing and the map overflowed.
        assert!(TopKBuffer::<i64>::from_bytes(&raw_sketch(0, 3, 9), ()).is_none());
        // The largest map Spark asks for, and a small `lgMax` under the clamped minimum, still read.
        assert!(TopKBuffer::<i64>::from_bytes(&raw_sketch(21, 21, 1), ()).is_some());
        assert!(TopKBuffer::<i64>::from_bytes(&raw_sketch(1, 3, 9), ()).is_some());
    }

    #[test]
    fn the_map_counts_the_text_of_the_strings_it_holds() {
        let mut b = TopKBuffer::<String>::new(3);
        let slots = b.alloc_bytes();
        let item = |i: usize| format!("{i:040}");
        for _ in 0..100 {
            b.update(Some(&item(0)));
        }
        let one = b.alloc_bytes() - slots;
        assert!(one >= 40, "{one}");
        // Many distinct strings, each once: purges drop them, so the charge stays near the map's capacity.
        for i in 1..10_000 {
            b.update(Some(&item(i)));
        }
        let held: usize = b
            .sketch
            .map
            .keys
            .iter()
            .flatten()
            .map(String::capacity)
            .sum();
        assert_eq!(b.sketch.map.heap, held);
        assert!(b.alloc_bytes() < 8 * 1024, "{}", b.alloc_bytes());
        let mut merged = TopKBuffer::<String>::new(3);
        merged.merge(&b);
        let held: usize = merged
            .sketch
            .map
            .keys
            .iter()
            .flatten()
            .map(String::capacity)
            .sum();
        assert_eq!(merged.sketch.map.heap, held);
    }

    /// The buffer's bytes with the header's map sizes set to `lg_max` and `lg_cur`.
    fn with_lg<T: JavaItem + ItemSerDe>(buf: &TopKBuffer<T>, lg_max: u8, lg_cur: u8) -> Vec<u8> {
        let mut bytes = buf.to_bytes();
        if bytes.len() > 16 {
            bytes[3] = lg_max;
            bytes[4] = lg_cur;
        }
        bytes
    }

    /// Fable P2 (I2 @9b2b3b618): the estimate read without the map gives what the decoded sketch gives, for
    /// a header larger than its items need, a purged sketch, a NULL count, and items that overflow the map.
    #[test]
    fn the_estimate_without_the_map_matches_the_decoded_sketch() {
        fn check<T: JavaItem + ItemSerDe<Context = ()> + std::fmt::Debug>(bytes: &[u8]) {
            let decoded = TopKBuffer::<T>::from_bytes(bytes, ());
            for k in [1, 2, 3, 5, 17, 1000] {
                assert_eq!(
                    TopKBuffer::<T>::top_k_of_bytes(bytes, (), k),
                    decoded.as_ref().map(|b| b.top_k(k)),
                    "k {k}"
                );
            }
        }
        let mut strings = TopKBuffer::<String>::new(10);
        for i in 0..400_u32 {
            let item = format!("v{}", i % 37 + i % 5);
            strings.update(Some(&item));
            if i % 7 == 0 {
                strings.update(None);
            }
        }
        check::<String>(&strings.to_bytes());
        check::<String>(&with_lg(&strings, 21, 21));
        check::<String>(&with_lg(&strings, 16, 12));
        // Fewer slots than items: the decode resizes, the sparse read gives way to it.
        check::<String>(&with_lg(&strings, 10, 3));
        let mut ints = TopKBuffer::<i64>::new(4);
        for i in 0..3000_i64 {
            ints.update(Some(&(i % 50 + i % 3)));
        }
        assert!(ints.sketch.offset > 0, "purged");
        check::<i64>(&ints.to_bytes());
        check::<i64>(&with_lg(&ints, 19, 19));
        check::<i64>(&TopKBuffer::<i64>::new(5).to_bytes());
        assert_eq!(TopKBuffer::<i64>::top_k_of_bytes(&[1, 2, 3], (), 2), None);
        assert_eq!(
            ItemsSketch::<String>::decoded_map_bytes(&with_lg(&strings, 21, 21)),
            Some(34 << 21)
        );
        assert_eq!(
            ItemsSketch::<String>::decoded_map_bytes(&[1, 1, 10, 22, 22]),
            None
        );
    }

    #[test]
    fn top_k_places_the_null_entry() {
        let mut b = TopKBuffer::<i32>::new(4);
        for v in [Some(1), Some(1), None, None, None, Some(2)] {
            b.update(v.as_ref());
        }
        assert_eq!(b.top_k(5), vec![(None, 3), (Some(1), 2), (Some(2), 1)]);
        assert_eq!(b.top_k(1), vec![(None, 3)]);
        let mut tie = TopKBuffer::<i32>::new(4);
        for v in [Some(1), None] {
            tie.update(v.as_ref());
        }
        assert_eq!(tie.top_k(5), vec![(Some(1), 1), (None, 1)]);
        let mut other = TopKBuffer::<i32>::new(4);
        other.update(None);
        tie.merge(&other);
        assert_eq!(tie.null_count, 2);
    }

    /// The `approx_top_k_accumulate(c, 10)` cases of the session goldens whose `VALUES` Spark 4.2.0 (`local[2]`)
    /// splits into two slices (`parallelize`: rows `[0, n/2)` and `[n/2, n)`): each slice is a partial buffer,
    /// serialized, and the final aggregate merges each one read back into a fresh buffer, in slice order. The
    /// order of tied items follows that split, so these bytes are checked here rather than through one Krishiv
    /// scan; checked against the same merges run on Spark 4.2.0's own `ApproxTopKAccumulate`.
    #[test]
    fn two_slice_values_match_spark() {
        fn two_slices<T: JavaItem + ItemSerDe>(
            rows: &[Option<T>],
            ctx: T::Context,
            lg: u32,
        ) -> TopKBuffer<T> {
            let mut out = TopKBuffer::<T>::new(lg);
            let half = rows.len() / 2;
            for slice in [&rows[..half], &rows[half..]] {
                let mut partial = TopKBuffer::<T>::new(lg);
                for v in slice {
                    partial.update(v.as_ref());
                }
                if let Some(read) = TopKBuffer::<T>::from_bytes(&partial.to_bytes(), ctx) {
                    out.merge(&read);
                }
            }
            out
        }
        fn merged<T: JavaItem + ItemSerDe>(rows: &[Option<T>], ctx: T::Context) -> String {
            let out = two_slices(rows, ctx, lg_for(10));
            out.to_bytes().iter().map(|b| format!("{b:02X}")).collect()
        }
        /// `approx_top_k(c)` (the merged buffer) and `approx_top_k_estimate(approx_top_k_accumulate(c))` (the
        /// state read back), both at the default size.
        fn top5<T: JavaItem + ItemSerDe>(
            rows: &[Option<T>],
            ctx: T::Context,
        ) -> [Vec<(Option<T>, i64)>; 2] {
            let out = two_slices(rows, ctx, lg_for(10_000));
            let read = TopKBuffer::<T>::from_bytes(&out.to_bytes(), ctx);
            [out.top_k(5), read.map(|r| r.top_k(5)).unwrap_or_default()]
        }
        let pre = "04010A0403000000";
        let bytes = [1_i8, 1, -128, 127].map(Some);
        assert_eq!(
            merged::<i8>(&bytes, ()),
            format!(
                "{pre}030000000000000004000000000000000000000000000000010000000000000002000000000000000100000000000000027F020102800000000000000000"
            )
        );
        let longs = [i64::MIN, i64::MAX, 5, 5, -5].map(Some);
        assert_eq!(
            merged::<i64>(&longs, ()),
            format!(
                "{pre}0400000000000000050000000000000000000000000000000100000000000000020000000000000001000000000000000100000000000000FFFFFFFFFFFFFF7F0500000000000000FBFFFFFFFFFFFFFF00000000000000800000000000000000"
            )
        );
        let strings: Vec<Option<String>> = [
            "a",
            "b",
            "c",
            "c",
            "c",
            "c",
            "d",
            "d",
            "",
            "h\u{e9}llo w\u{f6}rld",
        ]
        .iter()
        .map(|s| Some((*s).to_owned()))
        .chain([None])
        .collect();
        assert_eq!(
            merged::<String>(&strings, ()),
            format!(
                "{pre}06000000000000000A000000000000000000000000000000040000000000000001000000000000000200000000000000010000000000000001000000000000000100000000000000010000006300000000010000006401000000620D00000068C3A96C6C6F2077C3B6726C6401000000610000000000000001"
            )
        );
        let names = |r: &[(Option<String>, i64)]| -> Vec<(String, i64)> {
            r.iter()
                .map(|(v, c)| (v.clone().unwrap_or_else(|| "NULL".to_owned()), *c))
                .collect()
        };
        let [agg, estimate] = top5(&strings, ());
        let want = |v: &[(&str, i64)]| -> Vec<(String, i64)> {
            v.iter().map(|(s, c)| ((*s).to_owned(), *c)).collect()
        };
        assert_eq!(
            names(&agg),
            want(&[
                ("c", 4),
                ("d", 2),
                ("h\u{e9}llo w\u{f6}rld", 1),
                ("a", 1),
                ("b", 1)
            ])
        );
        assert_eq!(
            names(&estimate),
            want(&[
                ("c", 4),
                ("d", 2),
                ("", 1),
                ("h\u{e9}llo w\u{f6}rld", 1),
                ("b", 1)
            ])
        );
        let doubles = [1.5, 1.5, f64::NAN, 0.0, -0.0, f64::INFINITY].map(|v| Some(JavaDouble(v)));
        let bits = |r: &[(Option<JavaDouble>, i64)]| -> Vec<(u64, i64)> {
            r.iter()
                .map(|(v, c)| (v.as_ref().map_or(0, |d| d.0.to_bits()), *c))
                .collect()
        };
        let [agg, estimate] = top5(&doubles, ());
        let want = |v: &[f64]| -> Vec<(u64, i64)> {
            v.iter()
                .enumerate()
                .map(|(i, d)| (d.to_bits(), if i == 0 { 2 } else { 1 }))
                .collect()
        };
        assert_eq!(bits(&agg), want(&[1.5, 0.0, f64::NAN, -0.0, f64::INFINITY]));
        assert_eq!(
            bits(&estimate),
            want(&[1.5, 0.0, -0.0, f64::NAN, f64::INFINITY])
        );
        assert_eq!(
            merged::<JavaDouble>(&doubles, ()),
            format!(
                "{pre}0500000000000000060000000000000000000000000000000100000000000000010000000000000001000000000000000200000000000000010000000000000000000000000000000000000000000080000000000000F07F000000000000F83F000000000000F87F0000000000000000"
            )
        );
    }
}
