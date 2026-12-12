// SPDX-License-Identifier: Apache-2.0
//! [`HeldReads`]: byte ranges a planning read fetched, kept for the scan
//! that runs after it, so the scan does not fetch them again.
//!
//! A planner read (the distinct-value sample of a file column) records each
//! range its [`ScanStream`](crate::ScanStream) fetched
//! ([`ScanStream::recording_into`](crate::ScanStream::recording_into)); a
//! later stream over the same listed file takes any range one recorded range
//! holds ([`ScanStream::serving_from`](crate::ScanStream::serving_from)).
//!
//! **Versions.** Ranges are keyed by the whole [`FileRef`], its listed
//! version included, and the recording reads were conditional on that
//! version: a stream over another version never sees them. A scan that
//! takes every range it needs from here reads the listed version without a
//! conditional request of its own, as a file inside the footer's tail read
//! does ([`crate::FileMetadata::whole_file`]); any range it fetches is still
//! conditional, so versions never mix.
//!
//! **Memory.** Each range is copied out of its read (a coalesced read's
//! buffer is never kept alive by a slice) and reserved with
//! [`Reservation::try_grow`]; past `cap` bytes, or when the pool refuses,
//! the range is not kept. Dropping the store returns everything.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

use bytes::Bytes;
use krishiv_memory::Reservation;

use crate::io::FileRef;

/// Byte ranges of listed files, held for a later read (see the module docs).
#[derive(Debug)]
pub struct HeldReads {
    cap: u64,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    files: HashMap<FileRef, Vec<(Range<u64>, Bytes)>>,
    bytes: u64,
    reservation: Reservation,
}

impl HeldReads {
    /// An empty store holding at most `cap` bytes, charged to `reservation`.
    #[must_use]
    pub fn new(cap: u64, reservation: Reservation) -> Self {
        Self {
            cap,
            state: Mutex::new(State {
                files: HashMap::new(),
                bytes: 0,
                reservation,
            }),
        }
    }

    /// The bytes held.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.lock().bytes
    }

    /// Keeps a copy of `bytes`, the range `range` of `file`, unless a held
    /// range already covers it, it would pass the cap or the pool refuses
    /// it. Whether it is held afterwards.
    pub(crate) fn keep(&self, file: &FileRef, range: Range<u64>, bytes: &Bytes) -> bool {
        let len = range.end.saturating_sub(range.start);
        if len == 0 || len != bytes.len() as u64 {
            return false;
        }
        let mut state = self.lock();
        if covering(state.files.get(file), &range).is_some() {
            return true;
        }
        if state.bytes.saturating_add(len) > self.cap {
            return false;
        }
        let Ok(n) = usize::try_from(len) else {
            return false;
        };
        if state.reservation.try_grow(n).is_err() {
            return false;
        }
        state.bytes += len;
        state
            .files
            .entry(file.clone())
            .or_default()
            .push((range, Bytes::copy_from_slice(bytes)));
        true
    }

    /// The bytes of `range` of `file`, when one held range covers it.
    pub(crate) fn get(&self, file: &FileRef, range: &Range<u64>) -> Option<Bytes> {
        if range.start >= range.end {
            return None;
        }
        let state = self.lock();
        let (held, bytes) = covering(state.files.get(file), range)?;
        let a = usize::try_from(range.start - held.start).ok()?;
        let b = usize::try_from(range.end - held.start).ok()?;
        Some(bytes.slice(a..b))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The held range of `ranges` that covers `r`, with its bytes.
fn covering<'a>(
    ranges: Option<&'a Vec<(Range<u64>, Bytes)>>,
    r: &Range<u64>,
) -> Option<&'a (Range<u64>, Bytes)> {
    ranges?
        .iter()
        .find(|(held, _)| held.start <= r.start && r.end <= held.end)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};

    use super::HeldReads;
    use crate::io::{FileRef, StoreId, VersionToken};

    fn file(version: &str) -> FileRef {
        FileRef {
            store: StoreId::new("file"),
            path: "t/a.parquet".into(),
            size: 100,
            version: VersionToken::ETag(version.into()),
            modified_micros: None,
        }
    }

    fn store(cap: u64, limit: usize) -> (HeldReads, Arc<dyn MemoryPool>) {
        let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            quantum: 1,
            ..MemoryConfig::default()
        });
        let id = pool.register("held", None);
        (
            HeldReads::new(cap, Reservation::new(Arc::clone(&pool), id)),
            pool,
        )
    }

    #[test]
    fn a_covered_range_is_served_as_a_slice() {
        let (held, _pool) = store(1 << 20, 1 << 20);
        let f = file("v1");
        assert!(held.keep(&f, 10..20, &Bytes::from_static(b"0123456789")));
        assert_eq!(held.get(&f, &(12..15)).as_deref(), Some(&b"234"[..]));
        assert_eq!(held.get(&f, &(10..20)).as_deref(), Some(&b"0123456789"[..]));
        assert_eq!(held.get(&f, &(15..21)), None, "not covered");
        assert_eq!(held.get(&f, &(12..12)), None, "empty");
        assert_eq!(held.get(&file("v2"), &(12..15)), None, "another version");
        // A range already covered is not kept twice.
        assert!(held.keep(&f, 11..13, &Bytes::from_static(b"12")));
        assert_eq!(held.bytes(), 10);
    }

    #[test]
    fn the_cap_and_the_pool_bound_what_is_kept() {
        let (held, pool) = store(15, 1 << 20);
        let f = file("v1");
        assert!(held.keep(&f, 0..10, &Bytes::from(vec![0_u8; 10])));
        assert!(
            !held.keep(&f, 20..30, &Bytes::from(vec![0_u8; 10])),
            "past the cap"
        );
        assert!(
            !held.keep(&f, 40..45, &Bytes::from(vec![0_u8; 4])),
            "length differs"
        );
        assert_eq!(pool.reserved(), 10);
        drop(held);
        assert_eq!(pool.reserved(), 0);

        let (held, _pool) = store(1 << 20, 8);
        assert!(
            !held.keep(&f, 0..10, &Bytes::from(vec![0_u8; 10])),
            "pool refuses"
        );
        assert_eq!(held.bytes(), 0);
    }
}
