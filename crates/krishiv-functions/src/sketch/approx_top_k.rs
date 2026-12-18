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

/// An item as Spark boxes it into the Java sketch: its `hashCode()` and `equals`.
pub trait JavaItem: Clone + PartialEq {
    /// The boxed Java value's `hashCode()`.
    fn java_hash_code(&self) -> i32;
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
            self.keys[probe] = Some(key.clone());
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
        self.keys[delete_probe] = None;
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
        // Starts at the last empty slot so a cluster that wraps around the end is walked last.
        let len = self.len();
        let mut first_probe = len - 1;
        while self.states[first_probe] > 0 {
            first_probe -= 1;
        }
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
        let reciprocal = (5_f64.sqrt() - 1.0) / 2.0;
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss,
            reason = "Java's (int) (length * GOLDEN_RATIO_RECIPROCAL) | 1"
        )]
        let stride = ((len as f64 * reciprocal) as usize) | 1;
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
            sample_size: SAMPLE_SIZE.min(max_map_cap),
            map,
        }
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
        let mut rows = Vec::new();
        for slot in self.map.iter_order() {
            let lb = self.map.values[slot];
            if lb >= self.offset
                && let Some(k) = self.map.keys[slot].as_ref()
            {
                let estimate = if lb > 0 {
                    lb.wrapping_add(self.offset)
                } else {
                    0
                };
                rows.push(FrequentItem {
                    item: k.clone(),
                    estimate,
                });
            }
        }
        rows.sort_by_key(|a| std::cmp::Reverse(a.estimate));
        rows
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
}
