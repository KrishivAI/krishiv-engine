// SPDX-License-Identifier: Apache-2.0
//! How many storage requests this process sent to a catalog's request signer (Iceberg REST remote
//! signing). In every build, so the metric over it is always there.

use std::sync::atomic::{AtomicU64, Ordering};

static CALLS: AtomicU64 = AtomicU64::new(0);

/// Counts one call to a signer; an answer reused from a cache is not a call.
pub fn count() {
    CALLS.fetch_add(1, Ordering::Relaxed);
}

/// The calls counted since the process started.
#[must_use]
pub fn total() -> u64 {
    CALLS.load(Ordering::Relaxed)
}
