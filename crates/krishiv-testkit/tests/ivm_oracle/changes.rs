// SPDX-License-Identifier: Apache-2.0
//! Seeded weighted change sequences: inserts, deletes, updates as −1/+1, duplicate rows and weights > 1,
//! over the value domains of design §6.1 (NULL, zero, signs, the type's bounds).

use std::collections::BTreeMap;

/// One row: a value per column, `None` for NULL. Integers and unscaled decimals alike are `i128`.
pub(crate) type Row = Vec<Option<i128>>;

/// A multiset of rows: row → weight. Weights are never zero.
pub(crate) type Bag = BTreeMap<Row, i64>;

/// One epoch's changes: (row, weight), positive inserts, negative retracts. Not consolidated: the same row
/// may appear more than once (an update's −1/+1 on a duplicate, for one).
pub(crate) type Epoch = Vec<(Row, i64)>;

/// The seeds of this run: a fixed list in CI, `IVM_ORACLE_SEEDS=random` for eight time-derived seeds, or a
/// comma-separated list to replay a failure.
pub(crate) fn seeds() -> Vec<u64> {
    let seeds: Vec<u64> = match std::env::var("IVM_ORACLE_SEEDS") {
        Ok(v) if v == "random" => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos());
            let mut rng = Rng(u64::try_from(now & u128::from(u64::MAX)).unwrap_or(1));
            (0..8).map(|_| rng.next()).collect()
        }
        Ok(v) => v
            .split(',')
            .map(|s| {
                s.trim()
                    .parse()
                    .unwrap_or_else(|_| panic!("bad seed {s:?} in IVM_ORACLE_SEEDS"))
            })
            .collect(),
        Err(_) => vec![1, 2, 3, 7, 42, 1234, 0xdead_beef, 0x5eed_0047],
    };
    // libtest shows a failed test's captured stderr, so every failure carries the seeds that replay it,
    // even a panic deep in a helper that does not know its seed.
    #[expect(
        clippy::print_stderr,
        reason = "the replay line for a failed oracle run"
    )]
    {
        let list: Vec<String> = seeds.iter().map(u64::to_string).collect();
        eprintln!("IVM_ORACLE_SEEDS={}", list.join(","));
    }
    seeds
}

/// Whether this run uses the fixed seed list. The tests assert that their edge cases were reached only then: a
/// random or replayed list need not reach them (a random nightly run of eight seeds misses the range guard about
/// one night in eight), and a miss there is no engine defect.
pub(crate) fn fixed_seeds() -> bool {
    std::env::var_os("IVM_ORACLE_SEEDS").is_none()
}

/// SplitMix64: small, seedable and the same on every platform.
pub(crate) struct Rng(pub u64);

impl Rng {
    /// The next 64 random bits.
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number in `0..n` (`n > 0`).
    pub(crate) fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % (n as u64)).unwrap_or(0)
    }

    /// True with probability `percent`/100.
    pub(crate) fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    /// One element of `domain`.
    pub(crate) fn pick<T: Clone>(&mut self, domain: &[T]) -> T {
        domain[self.below(domain.len())].clone()
    }
}

/// Generates epochs whose integrated bag never holds a negative weight (a retraction only of a row present).
pub(crate) struct Changes<'a> {
    rng: Rng,
    /// One value domain per column.
    domains: &'a [Vec<Option<i128>>],
    bag: Bag,
}

impl<'a> Changes<'a> {
    /// A generator over `domains` (one per column) seeded with `seed`.
    pub(crate) fn new(seed: u64, domains: &'a [Vec<Option<i128>>]) -> Self {
        Self {
            rng: Rng(seed),
            domains,
            bag: Bag::new(),
        }
    }

    fn row(&mut self) -> Row {
        let domains = self.domains;
        domains.iter().map(|d| self.rng.pick(d)).collect()
    }

    fn present(&mut self, bag: &Bag) -> Option<Row> {
        (!bag.is_empty())
            .then(|| bag.keys().nth(self.rng.below(bag.len())).cloned())
            .flatten()
    }

    /// The next epoch of up to `max_changes` changes. The generator's own bag is `Σ` of the epochs so far.
    pub(crate) fn epoch(&mut self, max_changes: usize) -> Epoch {
        let mut out = Epoch::new();
        let mut bag = self.bag.clone();
        for _ in 0..=self.rng.below(max_changes) {
            let kind = self.rng.below(10);
            let (row, w) = match (kind, self.present(&bag)) {
                // A delete of all or part of a present row.
                (0..=2, Some(r)) => {
                    let have = bag[&r];
                    let take =
                        1 + i64::try_from(self.rng.below(usize::try_from(have).unwrap_or(1)))
                            .unwrap_or(0);
                    (r, -take)
                }
                // An update: −1 of a present row, +1 of a new one (same key column 0 half the time).
                (3..=4, Some(r)) => {
                    let mut new = self.row();
                    if self.rng.chance(50) {
                        new[0] = r[0];
                    }
                    apply(&mut bag, &r, -1);
                    out.push((r, -1));
                    (new, 1)
                }
                // A duplicate of a present row.
                (5, Some(r)) => (r, 1),
                // An insert, weight 1 to 3.
                _ => {
                    let w = 1 + i64::try_from(self.rng.below(3)).unwrap_or(0);
                    (self.row(), w)
                }
            };
            apply(&mut bag, &row, w);
            out.push((row, w));
        }
        self.bag = bag;
        out
    }
}

/// Adds `w` copies of `row` to `bag`, dropping a row whose weight reaches zero.
pub(crate) fn apply(bag: &mut Bag, row: &Row, w: i64) {
    let e = bag.entry(row.clone()).or_insert(0);
    *e += w;
    if *e == 0 {
        bag.remove(row);
    }
}
