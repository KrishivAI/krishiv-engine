// SPDX-License-Identifier: Apache-2.0
//! k-means over `float` vectors: the lists of an IVF-flat AI index.
//!
//! Nothing here is Spark-observable, so the distances are summed in lanes
//! (fast) and not in the order of [`crate::vector`] (Spark's). The result
//! depends only on the rows, their order and the options: **the number of
//! threads never changes a bit of it.** Every row's nearest centroid is
//! found on its own, and the sum of a list is taken by one thread, over the
//! list's rows in row order.
//!
//! Vectors are flat: `data` holds `n * dim` values, row after row.

use std::num::NonZeroUsize;

/// Rows between two checks of the caller's stop flag.
const STOP_ROWS: usize = 256;
/// k-means++ picks its centroids among the first `SEED_ROWS * k` rows: one
/// pass over them per centroid is the slowest step that uses one thread.
const SEED_ROWS: usize = 16;
/// The lanes of a distance.
const LANES: usize = 16;

/// How [`train`] runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KMeansOptions {
    /// The number of centroids.
    pub k: usize,
    /// The most rounds of assigning and averaging. Training ends earlier
    /// when a round moves no row.
    pub iterations: u32,
    /// The seed of the first centroids.
    pub seed: u64,
    /// Centroids are scaled to length 1, for rows of length 1 ([`normalize`]):
    /// then the nearest centroid is the one of the highest cosine.
    pub spherical: bool,
    /// The threads to use; no effect on the result.
    pub threads: NonZeroUsize,
}

/// Why [`train`] has no centroids.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum KMeansError {
    /// `dim` is 0, or `data` is not a whole number of rows.
    #[error("{values} values are not rows of {dim} dimensions")]
    Shape {
        /// The length of `data`.
        values: usize,
        /// The dimensions asked for.
        dim: usize,
    },
    /// `k` is 0 or larger than the number of rows.
    #[error("cannot make {k} lists of {rows} rows")]
    Lists {
        /// The centroids asked for.
        k: usize,
        /// The rows of `data`.
        rows: usize,
    },
    /// A row holds a NaN or an infinity.
    #[error("row {row} holds a value that is not finite")]
    NotFinite {
        /// The first such row.
        row: usize,
    },
    /// The caller's stop flag was set.
    #[error("stopped")]
    Stopped,
}

/// The memory [`train`] takes next to `data`, its result included.
#[must_use]
pub fn train_bytes(rows: usize, dim: usize, k: usize) -> usize {
    // Centroids (f32) and sums (f64) per list value; list, distance and
    // seeding weight per row; count and farthest row per list.
    let lists = k.saturating_mul(dim).saturating_mul(12);
    lists
        .saturating_add(rows.saturating_mul(12))
        .saturating_add(k.saturating_mul(32))
}

/// The squared L2 distance, summed in lanes.
#[inline]
#[must_use]
pub fn squared_l2(a: &[f32], b: &[f32]) -> f32 {
    let (a_lanes, a_tail) = a.as_chunks::<LANES>();
    let (b_lanes, b_tail) = b.as_chunks::<LANES>();
    let mut acc = [0.0_f32; LANES];
    for (x, y) in a_lanes.iter().zip(b_lanes) {
        for ((s, &p), &q) in acc.iter_mut().zip(x).zip(y) {
            let d = p - q;
            *s += d * d;
        }
    }
    let mut sum = 0.0_f32;
    for s in acc {
        sum += s;
    }
    for (&p, &q) in a_tail.iter().zip(b_tail) {
        let d = p - q;
        sum += d * d;
    }
    sum
}

/// Scales `v` to length 1. `false`, and `v` unchanged, when it has no
/// direction: a zero vector, or one with a NaN or an infinity.
pub fn normalize(v: &mut [f32]) -> bool {
    let norm = v
        .iter()
        .map(|&x| f64::from(x) * f64::from(x))
        .sum::<f64>()
        .sqrt();
    if !norm.is_finite() || norm <= 0.0 {
        return false;
    }
    for x in v {
        *x = narrow(f64::from(*x) / norm);
    }
    true
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "a mean or a ratio of f32 values is in range; the rounding is wanted"
)]
fn narrow(x: f64) -> f32 {
    x as f32
}

/// The nearest centroid of `row` and its squared distance; the first one of
/// equally near ones, and 0 when no distance is a number.
fn nearest(row: &[f32], dim: usize, centroids: &[f32]) -> (u32, f32) {
    let mut best = (0, f32::INFINITY);
    // The distance of `best` in `f64`, kept while it is past `f32`.
    let mut wide = f64::INFINITY;
    for (i, c) in (0_u32..).zip(centroids.chunks_exact(dim)) {
        let d = squared_l2(row, c);
        if d < best.1 {
            best = (i, d);
        } else if d.is_infinite() && best.1.is_infinite() {
            let w = squared_l2_wide(row, c);
            if w < wide {
                (best.0, wide) = (i, w);
            }
        }
    }
    best
}

/// `squared_l2` for distances past `f32`, so that they keep their order.
fn squared_l2_wide(a: &[f32], b: &[f32]) -> f64 {
    a.iter()
        .zip(b)
        .map(|(&x, &y)| (f64::from(x) - f64::from(y)).powi(2))
        .sum()
}

/// Writes the nearest centroid of every row of `data` into `out`; the first
/// one of equally near ones. A row with a NaN goes to centroid 0. Rows do
/// not depend on each other, so a caller with threads splits `data`.
///
/// Nothing is written for `dim == 0`.
pub fn assign(data: &[f32], dim: usize, centroids: &[f32], out: &mut [u32]) {
    if dim == 0 {
        return;
    }
    for (row, o) in data.chunks_exact(dim).zip(out) {
        *o = nearest(row, dim, centroids).0;
    }
}

/// `opts.k` centroids of the rows of `data`, `k * dim` values.
///
/// A list that loses all its rows takes the farthest row of the largest
/// list that still has a row off its centroid; when no list has one (fewer
/// distinct rows than `k`), it keeps its centroid.
///
/// # Errors
/// [`KMeansError`]: the shape of `data`, `k` against the number of rows, a
/// value that is not finite, or `stop` returned true.
pub fn train(
    data: &[f32],
    dim: usize,
    opts: &KMeansOptions,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Vec<f32>, KMeansError> {
    let values = data.len();
    if values.checked_rem(dim) != Some(0) {
        return Err(KMeansError::Shape { values, dim });
    }
    let rows = values.checked_div(dim).unwrap_or(0);
    let k = opts.k;
    if k == 0 || k > rows || u32::try_from(k).is_err() {
        return Err(KMeansError::Lists { k, rows });
    }
    if let Some(row) = data
        .chunks_exact(dim)
        .position(|r| !r.iter().all(|x| x.is_finite()))
    {
        return Err(KMeansError::NotFinite { row });
    }

    let mut centroids = seed(data, dim, opts, stop)?;
    let mut lists = vec![u32::MAX; rows];
    let mut dists = vec![0.0_f32; rows];
    let mut sums = vec![0.0_f64; k.saturating_mul(dim)];
    for _ in 0..opts.iterations {
        let moved = assign_all(data, dim, &centroids, &mut lists, &mut dists, opts, stop)?;
        if !moved {
            break;
        }
        let counts = fill_empty(&mut lists, &mut dists, k, stop)?;
        sum_lists(data, dim, &lists, &mut sums, opts, stop)?;
        average(&mut centroids, &sums, &counts, dim, opts.spherical);
    }
    Ok(centroids)
}

/// The rows (or lists) each thread takes.
fn share(len: usize, threads: NonZeroUsize) -> usize {
    len.div_ceil(threads.get()).max(1)
}

/// Runs `jobs`, all but the first on threads of their own. A thread that
/// cannot start leaves its job to this one. Returns whether any said true.
fn run<J: FnOnce() -> bool + Send>(jobs: Vec<J>) -> bool {
    // A job is taken from its slot by whoever runs it, so one whose thread
    // never started is still there afterwards.
    let slots: Vec<_> = jobs
        .into_iter()
        .map(|j| std::sync::Mutex::new(Some(j)))
        .collect();
    let take = |slot: &std::sync::Mutex<Option<J>>| {
        let job = slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        job.is_some_and(|j| j())
    };
    std::thread::scope(|s| {
        let mut any = false;
        let mut handles = Vec::with_capacity(slots.len());
        for slot in slots.iter().skip(1) {
            let named = std::thread::Builder::new().name("krishiv-kmeans".to_owned());
            if let Ok(h) = named.spawn_scoped(s, || take(slot)) {
                handles.push(h);
            }
        }
        if let Some(first) = slots.first() {
            any |= take(first);
        }
        for h in handles {
            match h.join() {
                Ok(b) => any |= b,
                Err(p) => std::panic::resume_unwind(p),
            }
        }
        for slot in &slots {
            any |= take(slot);
        }
        any
    })
}

/// One round's lists and distances. `Ok(false)` when no row moved.
fn assign_all(
    data: &[f32],
    dim: usize,
    centroids: &[f32],
    lists: &mut [u32],
    dists: &mut [f32],
    opts: &KMeansOptions,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<bool, KMeansError> {
    let share = share(lists.len(), opts.threads);
    let stopped = std::sync::atomic::AtomicBool::new(false);
    let jobs: Vec<_> = data
        .chunks(share.saturating_mul(dim))
        .zip(lists.chunks_mut(share))
        .zip(dists.chunks_mut(share))
        .map(|((data, lists), dists)| {
            let stopped = &stopped;
            move || {
                let mut moved = false;
                for ((data, lists), dists) in data
                    .chunks(STOP_ROWS.saturating_mul(dim))
                    .zip(lists.chunks_mut(STOP_ROWS))
                    .zip(dists.chunks_mut(STOP_ROWS))
                {
                    if stop() {
                        stopped.store(true, std::sync::atomic::Ordering::Relaxed);
                        return moved;
                    }
                    for ((row, l), d) in data.chunks_exact(dim).zip(lists).zip(dists) {
                        let (list, dist) = nearest(row, dim, centroids);
                        moved |= *l != list;
                        (*l, *d) = (list, dist);
                    }
                }
                moved
            }
        })
        .collect();
    let moved = run(jobs);
    if stopped.into_inner() {
        return Err(KMeansError::Stopped);
    }
    Ok(moved)
}

/// A list while empty ones are filled: its rows, and its farthest row with
/// that row's distance.
#[derive(Clone, Copy, Default)]
struct List {
    rows: usize,
    farthest: usize,
    dist: f32,
}

impl List {
    fn see(&mut self, row: usize, dist: f32) {
        if dist > self.dist {
            (self.farthest, self.dist) = (row, dist);
        }
    }
}

/// Gives every empty list a row (see [`train`]). Returns the rows per list.
/// `stop` is asked before each empty list: each one costs a pass over the rows.
fn fill_empty(
    lists: &mut [u32],
    dists: &mut [f32],
    k: usize,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Vec<usize>, KMeansError> {
    let mut state = vec![List::default(); k];
    for (row, (&l, &d)) in lists.iter().zip(dists.iter()).enumerate() {
        if let Some(s) = state.get_mut(l as usize) {
            s.rows = s.rows.saturating_add(1);
            s.see(row, d);
        }
    }
    let empty: Vec<usize> = (0..k).filter(|&i| state[i].rows == 0).collect();
    for e in empty {
        if stop() {
            return Err(KMeansError::Stopped);
        }
        // The first of equally large ones.
        let largest = (0..k)
            .rev()
            .filter(|&i| state[i].rows > 1 && state[i].dist > 0.0)
            .max_by_key(|&i| state[i].rows);
        let (Some(from), Ok(to)) = (largest, u32::try_from(e)) else {
            break;
        };
        let row = state[from].farthest;
        lists[row] = to;
        dists[row] = 0.0;
        state[e].rows = 1;
        let mut left = List {
            rows: state[from].rows.saturating_sub(1),
            ..List::default()
        };
        for (r, (&l, &d)) in lists.iter().zip(dists.iter()).enumerate() {
            if l as usize == from {
                left.see(r, d);
            }
        }
        state[from] = left;
    }
    Ok(state.into_iter().map(|s| s.rows).collect())
}

/// The sum of every list's rows, in row order. A thread takes a range of
/// lists and reads every row's list number, so a sum has one writer.
fn sum_lists(
    data: &[f32],
    dim: usize,
    lists: &[u32],
    sums: &mut [f64],
    opts: &KMeansOptions,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<(), KMeansError> {
    let share = share(opts.k, opts.threads);
    let jobs: Vec<_> = sums
        .chunks_mut(share.saturating_mul(dim))
        .enumerate()
        .map(|(i, sums)| {
            let first = i.saturating_mul(share);
            move || {
                sums.fill(0.0);
                for (data, lists) in data
                    .chunks(STOP_ROWS.saturating_mul(dim))
                    .zip(lists.chunks(STOP_ROWS))
                {
                    if stop() {
                        return true;
                    }
                    for (row, &l) in data.chunks_exact(dim).zip(lists) {
                        let Some(at) = (l as usize).checked_sub(first) else {
                            continue;
                        };
                        if let Some(sum) = sums.chunks_exact_mut(dim).nth(at) {
                            for (s, &x) in sum.iter_mut().zip(row) {
                                *s += f64::from(x);
                            }
                        }
                    }
                }
                false
            }
        })
        .collect();
    if run(jobs) {
        return Err(KMeansError::Stopped);
    }
    Ok(())
}

/// New centroids from the sums. A list without rows keeps its centroid, and
/// so does a spherical one whose rows cancel out.
fn average(centroids: &mut [f32], sums: &[f64], counts: &[usize], dim: usize, spherical: bool) {
    for ((c, sum), &rows) in centroids
        .chunks_exact_mut(dim)
        .zip(sums.chunks_exact(dim))
        .zip(counts)
    {
        #[expect(clippy::cast_precision_loss, reason = "a row count is far below 2^53")]
        let by = if spherical {
            sum.iter().map(|s| s * s).sum::<f64>().sqrt()
        } else {
            rows as f64
        };
        if rows == 0 || by <= 0.0 {
            continue;
        }
        for (c, s) in c.iter_mut().zip(sum) {
            *c = narrow(s / by);
        }
    }
}

/// splitmix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// In `[0, 1)`.
    fn unit(&mut self) -> f64 {
        #[expect(clippy::cast_precision_loss, reason = "53 bits fit")]
        let x = (self.next() >> 11) as f64;
        x / 9_007_199_254_740_992.0
    }
}

/// The first centroids, by k-means++ over the first rows: each next one is a
/// row, picked with a chance that grows with its squared distance to the
/// nearest centroid so far.
fn seed(
    data: &[f32],
    dim: usize,
    opts: &KMeansOptions,
    stop: &(dyn Fn() -> bool + Sync),
) -> Result<Vec<f32>, KMeansError> {
    let part = opts.k.saturating_mul(SEED_ROWS).saturating_mul(dim);
    let data = data.get(..part).unwrap_or(data);
    // `f32::MAX` stands for "no centroid yet": equal chances for the first.
    let mut weights: Vec<f32> = data.chunks_exact(dim).map(|_| f32::MAX).collect();
    let mut centroids = Vec::with_capacity(opts.k.saturating_mul(dim));
    let mut rng = Rng(opts.seed);
    for i in 0..opts.k {
        if stop() {
            return Err(KMeansError::Stopped);
        }
        let total: f64 = weights.iter().map(|&w| f64::from(w)).sum();
        // Every row equals a centroid: any row will do.
        let mut row = i;
        if total > 0.0 {
            let mut left = rng.unit() * total;
            for (r, &w) in weights.iter().enumerate() {
                if w > 0.0 {
                    row = r;
                    left -= f64::from(w);
                    if left < 0.0 {
                        break;
                    }
                }
            }
        }
        let Some(chosen) = data.chunks_exact(dim).nth(row) else {
            break;
        };
        centroids.extend_from_slice(chosen);
        for (row, w) in data.chunks_exact(dim).zip(&mut weights) {
            // A distance past `f32` counts as the largest one.
            *w = w.min(squared_l2(row, chosen).min(f32::MAX));
        }
    }
    Ok(centroids)
}

#[cfg(test)]
mod tests;
