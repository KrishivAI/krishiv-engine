// SPDX-License-Identifier: Apache-2.0
//! Support for the state soak (`benches/state_soak.rs`): the seeded Nexmark subset, the latency histogram, the
//! counting and latency object stores, and the reference the rows are compared with. Tested by `tests/soak_support.rs`.

pub(crate) mod reads;
pub(crate) mod reference;
pub(crate) mod store;

use bytes::Bytes;

/// One second in event-time microseconds.
pub(crate) const SEC: i64 = 1_000_000;

/// The splitmix64 finalizer: a deterministic "random" number for a seed and an index.
pub(crate) fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Parts of names, places and descriptions, as the text columns of a row hold them.
const PHRASES: [&str; 32] = [
    "San Francisco, ",
    "Kirkland, ",
    "Portland, ",
    "Los Angeles, ",
    "Phoenix, ",
    "Seattle, ",
    "Cheyenne, ",
    "Boise, ",
    "used, good condition; ",
    "new in box; ",
    "ships within two days; ",
    "no returns; ",
    "local pickup only; ",
    "minor scratches; ",
    "includes charger; ",
    "original packaging; ",
    "first edition ",
    "hand made ",
    "stainless steel ",
    "solid oak ",
    "vintage ",
    "portable ",
    "wireless ",
    "waterproof ",
    "camera ",
    "bookshelf ",
    "road bicycle ",
    "table lamp ",
    "keyboard ",
    "record player ",
    "@example.com ",
    "credit card ending ",
];

/// A row of `len` bytes (at least 8) that names its id, so a row under a wrong key is found. The rest is text with a
/// number after every second phrase: blocks of such rows compress about as well as ordinary rows, where one repeated
/// byte would nearly vanish. The same id and length give the same bytes.
pub(crate) fn row_of(id: u64, len: usize) -> Bytes {
    let mut row = Vec::with_capacity(len + 32);
    row.extend_from_slice(&id.to_be_bytes());
    let mut r = mix(id);
    while row.len() < len {
        for at in [r, r >> 8] {
            row.extend_from_slice(PHRASES[(at % 32) as usize].as_bytes());
        }
        row.extend_from_slice(format!("{:06} ", (r >> 16) % 1_000_000).as_bytes());
        r = mix(r);
    }
    row.truncate(len);
    Bytes::from(row)
}

/// The Nexmark events the soak's queries read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// A new person (200 B row).
    Person { id: u64 },
    /// A new auction (500 B row).
    Auction { id: u64, seller: u64 },
    /// A bid on an auction (100 B row).
    Bid { auction: u64 },
}

/// Event `i` of the stream of `seed`. Nexmark's proportions (1 person : 3 auctions : 46 bids), its hot-auction
/// ratio 2 (half the bids on the hot auction, the rest on the last 100) and hot-seller ratio 4.
pub(crate) fn event(seed: u64, i: u64) -> Event {
    let (block, slot) = (i / 50, i % 50);
    let r = mix(seed ^ i);
    let pick = mix(r);
    match slot {
        0 => Event::Person { id: block },
        1..=3 => {
            let seller = if r.is_multiple_of(4) {
                block - pick % (block + 1).min(1_000)
            } else {
                block / 100 * 100
            };
            Event::Auction {
                id: block * 3 + slot - 1,
                seller,
            }
        }
        _ => {
            let last = block * 3 + 2;
            let auction = if r.is_multiple_of(2) {
                last - pick % (last + 1).min(100)
            } else {
                last / 100 * 100
            };
            Event::Bid { auction }
        }
    }
}

/// The index in the stream of the `k`th event a query reads: q5 reads the 46 bids of each block of 50, q8
/// (`q5` false) its person and 3 auctions. Each query is offered the run's rate of events it reads.
pub(crate) fn index(q5: bool, k: u64) -> u64 {
    if q5 {
        k / 46 * 50 + 4 + k % 46
    } else {
        k / 4 * 50 + k % 4
    }
}

/// A latency histogram with buckets 1% apart from 1 µs up, so a quantile is within 1% of the value.
#[derive(Debug, Clone, Default)]
pub(crate) struct Hist {
    counts: Vec<u64>,
    total: u64,
    max_us: u64,
}

impl Hist {
    /// Adds `n` values of `us` microseconds.
    pub(crate) fn record(&mut self, us: u64, n: u64) {
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss,
            reason = "a bucket index from a small non-negative logarithm"
        )]
        let b = ((us.max(1) as f64).ln() / 1.01_f64.ln()) as usize;
        if self.counts.len() <= b {
            self.counts.resize(b + 1, 0);
        }
        self.counts[b] += n;
        self.total += n;
        self.max_us = self.max_us.max(us);
    }

    /// The `q` quantile in milliseconds (0 when empty).
    pub(crate) fn quantile_ms(&self, q: f64) -> f64 {
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss,
            reason = "a rank within the count"
        )]
        let rank = ((self.total as f64 * q).ceil() as u64).max(1);
        let mut seen = 0;
        for (b, n) in self.counts.iter().enumerate() {
            seen += n;
            if seen >= rank {
                #[expect(
                    clippy::cast_possible_truncation,
                    clippy::cast_possible_wrap,
                    reason = "a few thousand buckets"
                )]
                let upper = 1.01_f64.powi(b as i32 + 1);
                return upper / 1_000.0;
            }
        }
        0.0
    }

    /// The largest value recorded, in milliseconds.
    pub(crate) fn max_ms(&self) -> f64 {
        #[expect(clippy::cast_precision_loss, reason = "microseconds of a run")]
        let us = self.max_us as f64;
        us / 1_000.0
    }

    /// Charges an epoch that finished `late_us` after its scheduled close to its `events` events: in `close`
    /// every event waited `late_us`; in `scheduled` each also waited from its own arrival, spread evenly over
    /// the `epoch_us` before the close. Queued epochs are charged their wait because `late_us` counts from the
    /// schedule, not from when the epoch started.
    pub(crate) fn charge(
        close: &mut Self,
        scheduled: &mut Self,
        late_us: u64,
        events: u64,
        epoch_us: u64,
    ) {
        close.record(late_us, events);
        for k in 0..100 {
            let n = events * (k + 1) / 100 - events * k / 100;
            scheduled.record(late_us + epoch_us * (2 * k + 1) / 200, n);
        }
    }
}
