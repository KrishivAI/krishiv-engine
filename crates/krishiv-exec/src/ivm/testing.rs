// SPDX-License-Identifier: Apache-2.0
//! Test helpers shared by the IVM state tests.

/// A small deterministic generator (an LCG), so the oracles need no new dependency.
pub(super) struct Lcg(pub(super) u64);

impl Lcg {
    /// The next value in `0..n`.
    pub(super) fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }

    /// The next index in `0..n`.
    pub(super) fn index(&mut self, n: usize) -> usize {
        let bound = u64::try_from(n).unwrap_or(u64::MAX);
        usize::try_from(self.next(bound)).unwrap_or(0)
    }
}
