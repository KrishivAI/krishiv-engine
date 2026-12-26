// SPDX-License-Identifier: Apache-2.0
//! The random generator of order version 1.
//!
//! It is written out here, not taken from a crate, because its output is part
//! of the plan file's promise: a crate may change its algorithm in a minor
//! release.
//!
//! - **Mixing** ([`mix`]): the finalizer of SplitMix64 (Steele, Lea and
//!   Flood, 2014).
//! - **Keying** ([`Rng::keyed`]): the state starts at 0; for every key word
//!   `w`, in order, `state = mix((state ^ w) + GAMMA)`, additions modulo
//!   2^64. The first word is a [`Domain`], so two uses never share a stream.
//! - **Stream** ([`Rng::next_u64`]): SplitMix64: `state += GAMMA`, output
//!   `mix(state)`.
//! - **Bounded draw** ([`Rng::below`]): the high half of `x * n` over 128
//!   bits, drawing again while the low half is below `2^64 mod n` (Lemire,
//!   2019), so every value is equally likely.
//! - **Permutation** ([`Rng::permutation`]): Fisher-Yates from the last place
//!   down: for `i = n-1 .. 1`, swap places `i` and `below(i + 1)`.

/// SplitMix64's increment.
const GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

/// SplitMix64's finalizer.
#[must_use]
pub fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// What a stream is used for: the first key word.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Domain {
    /// The order of the units of an epoch: keyed by (seed, epoch).
    Units,
    /// The order of the rows of a window: keyed by (seed, epoch, lane,
    /// window).
    Rows,
}

impl Domain {
    fn word(self) -> u64 {
        match self {
            Self::Units => 1,
            Self::Rows => 2,
        }
    }
}

/// A keyed random stream.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// The stream of `key` in `domain`.
    #[must_use]
    pub fn keyed(domain: Domain, key: &[u64]) -> Self {
        let absorb = |state: u64, word: u64| mix((state ^ word).wrapping_add(GAMMA));
        Self(key.iter().copied().fold(absorb(0, domain.word()), absorb))
    }

    /// The next 64 bits.
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(GAMMA);
        mix(self.0)
    }

    /// A value in `0..n`, each equally likely; 0 when `n` is 0.
    pub fn below(&mut self, n: u32) -> u32 {
        if n == 0 {
            return 0;
        }
        let n = u64::from(n);
        let reject_below = n.wrapping_neg() % n;
        loop {
            let wide = u128::from(self.next_u64()) * u128::from(n);
            #[expect(
                clippy::cast_possible_truncation,
                reason = "the low half of the product is what Lemire's test reads"
            )]
            let low = wide as u64;
            if low >= reject_below {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "the high half is below n, which is a u32"
                )]
                return (wide >> 64) as u32;
            }
        }
    }

    /// A permutation of `0..n`.
    #[must_use]
    pub fn permutation(mut self, n: u32) -> Vec<u32> {
        let mut out: Vec<u32> = (0..n).collect();
        for i in (1..n).rev() {
            let j = self.below(i + 1);
            out.swap(i as usize, j as usize);
        }
        out
    }
}
