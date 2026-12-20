// SPDX-License-Identifier: Apache-2.0
//! The root-pool limit `krishiv_memory` will set, computed here without
//! allocating, so the constructor picks mimalloc's options from the limit
//! the pool will have (`krishiv_memory::explicit_limit` and its default
//! share). This crate is below `krishiv-memory` and cannot call it, so the
//! arithmetic is repeated; the bench runner's `pool_limit_parity` test keeps
//! the two copies equal.

/// `krishiv_memory::MIN_HEADROOM`.
const MIN_HEADROOM: u64 = 384 << 20;

/// `krishiv_memory::ALLOWANCE_BASE`.
const ALLOWANCE_BASE: u64 = 64 << 20;

/// `krishiv_memory::DEFAULT_LIMIT_PERCENT`.
const DEFAULT_LIMIT_PERCENT: u64 = 80;

/// The largest limit `L` with `L + L / 8 + ALLOWANCE_BASE` at most
/// `MIN_HEADROOM` under `effective` (`krishiv_memory`'s `guarded`).
fn guarded(effective: u64) -> u64 {
    effective
        .saturating_sub(MIN_HEADROOM)
        .saturating_sub(ALLOWANCE_BASE)
        / 9
        * 8
}

/// The default `krishiv.memory.limit` under an effective limit of
/// `effective` bytes (`krishiv_memory`'s `share_of`).
pub(crate) fn default_share(effective: u64) -> u64 {
    (effective / 100 * DEFAULT_LIMIT_PERCENT)
        .min(guarded(effective))
        .max(effective / 2)
}

/// The pool limit for a given `krishiv.memory.limit` of `limit` bytes under
/// an effective limit of `effective` bytes (`krishiv_memory`'s
/// `fitted_limit`): the default share above `effective`, else `limit`
/// lowered to the largest that leaves the guard its headroom, never under
/// half of `effective`. Public for the parity test only.
#[doc(hidden)]
#[must_use]
pub fn pool_limit(limit: u64, effective: u64) -> u64 {
    if limit > effective {
        default_share(effective)
    } else {
        limit.min(guarded(effective).max(effective / 2))
    }
}

#[cfg(test)]
mod tests {
    use super::{default_share, pool_limit};

    const GIB: u64 = 1 << 30;

    #[test]
    fn a_limit_at_the_cap_is_lowered_below_the_generous_line() {
        // The review's case (#1346): 4 GiB under a 4 GiB cap keeps 3.17 GiB.
        let l = pool_limit(4 * GIB, 4 * GIB);
        assert!(l < 4 * GIB && l > 3 * GIB, "{l}");
        assert!(!crate::is_generous(l));
        // 4 GiB stands from a cap of 4 GiB * 9 / 8 + 448 MiB.
        let e = 4 * GIB / 8 * 9 + (448 << 20);
        assert_eq!(pool_limit(4 * GIB, e), 4 * GIB);
        assert!(pool_limit(4 * GIB, e - (16 << 20)) < 4 * GIB);
    }

    #[test]
    fn above_the_cap_is_the_default_share() {
        assert_eq!(pool_limit(64 * GIB, 16 * GIB), default_share(16 * GIB));
        assert_eq!(default_share(16 * GIB), 16 * GIB / 100 * 80);
        // A small cap keeps half.
        assert_eq!(default_share(GIB), GIB / 2);
    }
}
