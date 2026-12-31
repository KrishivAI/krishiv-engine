// SPDX-License-Identifier: Apache-2.0
//! For tests: a [`MetaStore`](super::MetaStore) in memory, a wrapper that
//! loses calls and answers, random records, and the checks that every store
//! has to pass ([`check_store`]). Everything random comes from a seed.

mod events;
mod faulty;
mod memory;
mod suite;

pub use events::Events;
pub use faulty::Faulty;
pub use memory::{Defect, MemoryStore, StateReplica};
pub use suite::{Cluster, Driver, MemoryCluster, Violation, check_store};

/// A small random generator (`SplitMix64`), so that a seed gives the same run
/// on every machine.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// The generator of `seed`.
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    /// The next number.
    pub fn number(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `end`, which is not 0.
    pub fn below(&mut self, end: u32) -> u32 {
        u32::try_from(self.number() % u64::from(end.max(1))).unwrap_or(0)
    }

    /// True in `percent` of 100 cases.
    pub fn chance(&mut self, percent: u32) -> bool {
        self.below(100) < percent
    }

    /// 16 random bytes.
    pub fn bytes16(&mut self) -> [u8; 16] {
        let mut bytes = [0; 16];
        let (a, b) = bytes.split_at_mut(8);
        a.copy_from_slice(&self.number().to_be_bytes());
        b.copy_from_slice(&self.number().to_be_bytes());
        bytes
    }
}
