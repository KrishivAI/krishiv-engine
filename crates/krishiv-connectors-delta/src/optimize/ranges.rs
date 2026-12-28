// SPDX-License-Identifier: Apache-2.0
//! Which file of a bin each row of an `OPTIMIZE .. ZORDER BY` goes to.
//!
//! delta-spark 4.4.1 (`MultiDimClustering`) range-partitions twice: each column's values into range
//! ids, then the rows' curve keys into files. Both take their bounds from a sample
//! ([`Bounds::of_sample`], Spark's `RangePartitioner.determineBounds`). Values are compared as
//! `arrow-row` bytes, which sort as Spark orders them.
//!
//! Krishiv samples a bin once and takes both kinds of bounds from the same rows, where Spark
//! samples for each; a bin that fits the sample and is read in one order is cut exactly as Spark
//! cuts it. That needs a row to draw the same noise in both passes, as Spark's seeded `rand` does:
//! the noise is a function of the row's position in the bin. Passes that see the batches in
//! different orders (parallel readers) spread equal rows over files only approximately.

use std::sync::atomic::{AtomicU64, Ordering};

use super::curve::Curve;

/// Rows Spark aims to sample per range (`spark.sql.execution.rangeExchange.sampleSizePerPartition`).
const SAMPLE_PER_RANGE: usize = 100;
/// The most rows Spark aims to sample.
const MAX_SAMPLE: usize = 1_000_000;
/// Spark samples this many times the aim, for input partitions of unequal size.
const OVERSAMPLE: usize = 3;

/// The upper bounds of all ranges but the last, ascending and distinct.
#[derive(Debug, Default)]
pub(crate) struct Bounds(Vec<Box<[u8]>>);

impl Bounds {
    /// Bounds that cut equally weighted sampled keys into at most `ranges` ranges.
    pub(crate) fn of_sample(mut keys: Vec<Box<[u8]>>, ranges: usize) -> Self {
        let ranges = ranges.min(keys.len());
        if ranges <= 1 {
            return Self::default();
        }
        keys.sort_unstable();
        #[expect(
            clippy::cast_precision_loss,
            reason = "sample sizes are far below 2^52"
        )]
        let step = keys.len() as f64 / ranges as f64;
        let (mut seen, mut target) = (0.0, step);
        let mut bounds: Vec<Box<[u8]>> = Vec::with_capacity(ranges - 1);
        for key in keys {
            if bounds.len() == ranges - 1 {
                break;
            }
            seen += 1.0;
            if seen >= target && bounds.last().is_none_or(|last| *last < key) {
                bounds.push(key);
                target += step;
            }
        }
        Self(bounds)
    }

    /// The range of `key`: the number of bounds below it.
    pub(crate) fn range(&self, key: &[u8]) -> usize {
        self.0.partition_point(|bound| **bound < *key)
    }
}

/// A row's z-order columns: `arrow-row` bytes, `None` for null.
pub(crate) type RowKeys = Box<[Option<Box<[u8]>>]>;

/// A uniform sample of a bin's rows (Algorithm R).
#[derive(Debug)]
pub(crate) struct Sample {
    /// The sampled rows, each with its position in the bin.
    rows: Vec<(u64, RowKeys)>,
    capacity: usize,
    seen: u64,
    random: u64,
    /// Where the noise of the bin's first row starts.
    noise_seed: u64,
}

impl Sample {
    /// A sample large enough for `ranges` ranges per column and `files` files.
    pub(crate) fn new(ranges: usize, files: usize, seed: u64) -> Self {
        let aim = SAMPLE_PER_RANGE.saturating_mul(ranges.max(files));
        Self {
            rows: Vec::new(),
            capacity: aim.min(MAX_SAMPLE) * OVERSAMPLE,
            seen: 0,
            random: seed,
            noise_seed: mix(!seed),
        }
    }

    /// The slot the next row takes, if it is sampled. Called once per row, so that a row's keys
    /// are only built when they are kept.
    pub(crate) fn slot(&mut self) -> Option<usize> {
        let row = self.seen;
        self.seen += 1;
        if let Ok(slot) = usize::try_from(row)
            && slot < self.capacity
        {
            return Some(slot);
        }
        self.random = self.random.wrapping_add(GOLDEN_GAMMA);
        // The high half of a 128-bit product: uniform below `seen`.
        let pick = (u128::from(mix(self.random)) * u128::from(self.seen)) >> 64;
        usize::try_from(pick).ok().filter(|s| *s < self.capacity)
    }

    /// Puts a row in the slot [`Self::slot`] gave and returns the row it replaces.
    pub(crate) fn put(&mut self, slot: usize, row: RowKeys) -> Option<RowKeys> {
        let row = (self.seen.saturating_sub(1), row);
        match self.rows.get_mut(slot) {
            Some(held) => Some(std::mem::replace(held, row).1),
            None => {
                self.rows.push(row);
                None
            }
        }
    }

    /// The router that cuts the bin into `files` files, with `ranges` ranges per column.
    pub(crate) fn router(self, curve: Curve, ranges: usize, files: usize, noise: bool) -> Router {
        let columns = self.rows.first().map_or(0, |(_, row)| row.len());
        let columns = (0..columns)
            .map(|c| {
                let keys = self.rows.iter().filter_map(|(_, row)| row.get(c)?.clone());
                Bounds::of_sample(keys.collect(), ranges)
            })
            .collect();
        let mut router = Router {
            columns,
            curve,
            files: Bounds::default(),
            noise: noise.then(|| AtomicU64::new(self.noise_seed)),
        };
        let mut ids = Vec::new();
        let keys = self
            .rows
            .iter()
            .map(|(at, row)| {
                let mut key = Vec::new();
                let start = self.noise_seed.wrapping_add(GOLDEN_GAMMA.wrapping_mul(*at));
                router.key(
                    row.iter().map(Option::as_deref),
                    &mut Noise(noise.then_some(start)),
                    &mut ids,
                    &mut key,
                );
                key.into_boxed_slice()
            })
            .collect();
        router.files = Bounds::of_sample(keys, files);
        router
    }
}

/// Sends each row of a bin to one of its files.
#[derive(Debug)]
pub(crate) struct Router {
    columns: Vec<Bounds>,
    curve: Curve,
    files: Bounds,
    /// The next noise seed, when keys end in a random byte: it spreads rows of one curve key over
    /// several files (`spark.databricks.io.skipping.mdc.addNoise`).
    noise: Option<AtomicU64>,
}

impl Router {
    /// The bytes the ranges' bounds hold, for the caller's reservation.
    pub(crate) fn held_bytes(&self) -> usize {
        self.columns
            .iter()
            .chain([&self.files])
            .map(|b| size_of_val(b.0.as_slice()) + b.0.iter().map(|k| k.len()).sum::<usize>())
            .sum()
    }

    /// The noise of the next `rows` rows.
    pub(crate) fn noise(&self, rows: usize) -> Noise {
        let step = GOLDEN_GAMMA.wrapping_mul(rows as u64);
        Noise(
            self.noise
                .as_ref()
                .map(|n| n.fetch_add(step, Ordering::Relaxed)),
        )
    }

    /// The file of a row. `ids` and `key` are scratch space.
    pub(crate) fn file<'a>(
        &self,
        row: impl Iterator<Item = Option<&'a [u8]>>,
        noise: &mut Noise,
        ids: &mut Vec<u32>,
        key: &mut Vec<u8>,
    ) -> usize {
        key.clear();
        self.key(row, noise, ids, key);
        self.files.range(key)
    }

    fn key<'a>(
        &self,
        row: impl Iterator<Item = Option<&'a [u8]>>,
        noise: &mut Noise,
        ids: &mut Vec<u32>,
        key: &mut Vec<u8>,
    ) {
        ids.clear();
        ids.extend(self.columns.iter().zip(row).map(|(bounds, value)| {
            // Null shares the id of the first range, as in delta-spark.
            value.map_or(0, |v| u32::try_from(bounds.range(v)).unwrap_or(u32::MAX))
        }));
        self.curve.key(ids, key);
        key.extend(noise.next());
    }
}

/// Random bytes for a run of rows; none when noise is off.
#[derive(Debug)]
pub(crate) struct Noise(Option<u64>);

impl Noise {
    fn next(&mut self) -> Option<u8> {
        let state = self.0.as_mut()?;
        *state = state.wrapping_add(GOLDEN_GAMMA);
        Some(mix(*state).to_be_bytes()[0])
    }
}

/// `SplitMix64`'s step and output function.
const GOLDEN_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(v: u32) -> Box<[u8]> {
        v.to_be_bytes().into()
    }

    fn row(values: &[Option<u32>]) -> RowKeys {
        values.iter().map(|v| v.map(key)).collect()
    }

    fn sample(rows: &[RowKeys], ranges: usize, files: usize) -> Sample {
        let mut sample = Sample::new(ranges, files, 7);
        for row in rows {
            if let Some(slot) = sample.slot() {
                sample.put(slot, row.clone());
            }
        }
        sample
    }

    fn counts(rows: &[RowKeys], files: usize, noise: bool) -> Vec<usize> {
        let router = sample(rows, 1000, files).router(Curve::ZOrder, 1000, files, noise);
        let mut noise = router.noise(rows.len());
        let (mut ids, mut buf) = (Vec::new(), Vec::new());
        let mut counts = vec![0; files];
        for row in rows {
            let file = router.file(
                row.iter().map(Option::as_deref),
                &mut noise,
                &mut ids,
                &mut buf,
            );
            counts[file] += 1;
        }
        counts
    }

    #[test]
    fn bounds_follow_range_partitioner() {
        let bounds = Bounds::of_sample((0..10).map(key).collect(), 3);
        assert_eq!(bounds.0, vec![key(3), key(6)]);
        // A bound belongs to the range it closes.
        assert_eq!(
            [0, 3, 4, 6, 7, 99].map(|v| bounds.range(&key(v))),
            [0, 0, 1, 1, 2, 2]
        );
    }

    #[test]
    fn equal_keys_never_split() {
        let bounds = Bounds::of_sample(vec![key(5); 100], 4);
        assert_eq!(bounds.0, vec![key(5)]);
        assert_eq!(bounds.range(&key(5)), 0);
    }

    #[test]
    fn few_or_no_keys() {
        assert!(Bounds::of_sample(Vec::new(), 4).0.is_empty());
        assert!(Bounds::of_sample(vec![key(1)], 4).0.is_empty());
        assert!(Bounds::of_sample((0..9).map(key).collect(), 1).0.is_empty());
    }

    #[test]
    fn rows_spread_evenly_over_files() {
        // 512 distinct points, as the golden `o26`: 172, 170 and 170 rows.
        let rows: Vec<_> = (0..512).map(|i| row(&[Some(i)])).collect();
        let counts = counts(&rows, 3, false);
        assert_eq!(counts.iter().sum::<usize>(), 512);
        assert!(counts.iter().all(|c| (169..=173).contains(c)), "{counts:?}");
    }

    #[test]
    fn noise_splits_equal_rows() {
        let rows = vec![row(&[Some(1), None]); 4000];
        assert_eq!(counts(&rows, 4, false), vec![4000, 0, 0, 0]);
        let spread = counts(&rows, 4, true);
        assert!(
            spread.iter().all(|c| (800..=1200).contains(c)),
            "{spread:?}"
        );
    }

    #[test]
    fn noise_is_the_same_in_both_passes() {
        // As the golden `zorder_single_column`: 64 rows of 8 values, cut between two of them.
        let rows: Vec<_> = (0..64).map(|i| row(&[Some(i % 8)])).collect();
        for seed in 0..100 {
            let mut sample = Sample::new(1000, 2, seed);
            for row in &rows {
                if let Some(slot) = sample.slot() {
                    sample.put(slot, row.clone());
                }
            }
            let router = sample.router(Curve::ZOrder, 1000, 2, true);
            // Two batches, as a write sees them.
            let (mut ids, mut buf) = (Vec::new(), Vec::new());
            let mut first = 0;
            for batch in rows.chunks(40) {
                let mut noise = router.noise(batch.len());
                for row in batch {
                    let values = row.iter().map(Option::as_deref);
                    first += usize::from(router.file(values, &mut noise, &mut ids, &mut buf) == 0);
                }
            }
            assert_eq!(first, 32, "seed {seed}");
        }
    }

    #[test]
    fn nulls_share_the_first_range() {
        let rows: Vec<_> = (0..100)
            .map(|i| row(&[(i % 2 == 0).then_some(i)]))
            .collect();
        let router = sample(&rows, 1000, 2).router(Curve::ZOrder, 1000, 2, false);
        let mut noise = router.noise(2);
        let mut file = |r: RowKeys| {
            router.file(
                r.iter().map(Option::as_deref),
                &mut noise,
                &mut Vec::new(),
                &mut Vec::new(),
            )
        };
        assert_eq!(
            (
                file(row(&[None])),
                file(row(&[Some(0)])),
                file(row(&[Some(98)]))
            ),
            (0, 0, 1)
        );
    }

    #[test]
    fn sample_is_bounded_and_uniform() {
        let mut sample = Sample::new(2, 1, 11);
        assert_eq!(sample.capacity, 600);
        for i in 0..60_000 {
            if let Some(slot) = sample.slot() {
                sample.put(slot, row(&[Some(i)]));
            }
        }
        assert_eq!(sample.rows.len(), 600);
        let low = sample
            .rows
            .iter()
            .filter(|(_, r)| r[0].as_deref() < Some(&*key(30_000)))
            .count();
        assert!((240..=360).contains(&low), "{low}");
    }
}
