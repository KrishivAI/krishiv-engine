// SPDX-License-Identifier: Apache-2.0
//! Bytes read and written per storage location (design P3-EN-B §2b): what one query moved
//! between each store and the engine, with the store's cloud and region.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_store::StorePlace;

use super::{IoContext, Lane, StoreId};

/// The most named entries [`LocationBytes::fold`] keeps; further stores share one entry.
pub const MAX_LOCATIONS: usize = 32;

/// The bytes one query moved to or from one storage location.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LocationBytes {
    /// The store as paths print it (scheme and authority, credentials redacted), `file://` for
    /// local files; `None` for the entry holding the stores past [`MAX_LOCATIONS`].
    pub location: Option<String>,
    /// `aws`, `azure`, `gcp`, `local` or `other`. An S3 store with its own endpoint is `other`.
    pub cloud: &'static str,
    /// The region the store was configured with; never guessed.
    pub region: Option<String>,
    /// Bytes read.
    pub bytes_read: u64,
    /// Bytes written.
    pub bytes_written: u64,
}

impl LocationBytes {
    fn same_place(&self, other: &Self) -> bool {
        self.location == other.location && self.cloud == other.cloud && self.region == other.region
    }

    /// Raises `into` to `seen`, place by place: each entry keeps the larger count, and a place
    /// `into` does not have yet is added. Nothing is folded. Past [`MAX_LOCATIONS`] stores a store the sample names that
    /// the end folded into its rest entry is added again, so the rest entry can count it twice: those figures are an
    /// upper bound (known, stores past the limit only).
    pub fn keep_larger(into: &mut Vec<Self>, seen: &[Self]) {
        for s in seen {
            match into.iter_mut().find(|e| e.same_place(s)) {
                Some(e) => {
                    e.bytes_read = e.bytes_read.max(s.bytes_read);
                    e.bytes_written = e.bytes_written.max(s.bytes_written);
                }
                None => into.push(s.clone()),
            }
        }
    }

    /// Raises the folded `end` figures to `seen`, so no count in the last record is below a
    /// sample and a store only the sample saw is not lost.
    pub fn raise_to(end: &mut Vec<Self>, seen: &[Self]) {
        Self::keep_larger(end, seen);
        *end = Self::fold(std::mem::take(end));
    }

    /// What `now` holds beyond `base` (an earlier snapshot of the same counters), without the
    /// entries that moved nothing.
    #[must_use]
    pub fn since(now: Vec<Self>, base: &[Self]) -> Vec<Self> {
        now.into_iter()
            .filter_map(|mut n| {
                if let Some(b) = base.iter().find(|b| b.same_place(&n)) {
                    n.bytes_read = n.bytes_read.saturating_sub(b.bytes_read);
                    n.bytes_written = n.bytes_written.saturating_sub(b.bytes_written);
                }
                (n.bytes_read > 0 || n.bytes_written > 0).then_some(n)
            })
            .collect()
    }

    /// At most [`MAX_LOCATIONS`] named entries, in the order the stores were first used; the
    /// rest add up in one last entry with no location.
    #[must_use]
    pub fn fold(all: Vec<Self>) -> Vec<Self> {
        let (mut rest, mut named): (Vec<_>, Vec<_>) =
            all.into_iter().partition(|e| e.location.is_none());
        rest.extend(named.drain(named.len().min(MAX_LOCATIONS)..));
        let sum = rest.into_iter().reduce(|mut sum, e| {
            sum.bytes_read = sum.bytes_read.saturating_add(e.bytes_read);
            sum.bytes_written = sum.bytes_written.saturating_add(e.bytes_written);
            sum
        });
        named.extend(sum.map(|sum| Self {
            location: None,
            cloud: "other",
            region: None,
            ..sum
        }));
        named
    }
}

/// The location of the store registered under `id`, with no bytes yet.
pub(crate) fn place_of(id: &StoreId, place: &StorePlace) -> LocationBytes {
    // The printed form: no `#` registry suffix, no URL credentials.
    let shown = id.to_string();
    let scheme = shown
        .split_once("://")
        .map_or(&*shown, |(scheme, _)| scheme);
    let scheme = scheme.to_ascii_lowercase();
    let cloud = match scheme.as_str() {
        "s3" | "s3a" if !place.custom_endpoint => "aws",
        "az" | "azure" | "abfs" | "abfss" => "azure",
        "gs" | "gcs" => "gcp",
        "file" => "local",
        _ => "other",
    };
    LocationBytes {
        location: Some(if scheme == "file" {
            "file://".to_owned()
        } else {
            shown.clone()
        }),
        cloud,
        region: place.region.clone(),
        bytes_read: 0,
        bytes_written: 0,
    }
}

/// One query's per-location counts, shared by the clones of its I/O context.
#[derive(Debug, Default)]
pub(crate) struct LocationCounters(Mutex<Vec<LocationBytes>>);

impl LocationCounters {
    /// Adds bytes moved to or from `place`: one short lock per store request.
    pub(crate) fn add(&self, place: &Arc<LocationBytes>, read: u64, written: u64) {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = match all.iter().position(|e| e.same_place(place)) {
            Some(i) => i,
            None => {
                all.push(LocationBytes::clone(place));
                all.len() - 1
            }
        };
        if let Some(e) = all.get_mut(entry) {
            e.bytes_read = e.bytes_read.saturating_add(read);
            e.bytes_written = e.bytes_written.saturating_add(written);
        }
    }

    pub(crate) fn snapshot(&self) -> Vec<LocationBytes> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl IoContext {
    /// The bytes this context moved per storage location, unfolded, in first-use order.
    #[must_use]
    pub fn bytes_by_location(&self) -> Vec<LocationBytes> {
        self.locations.snapshot()
    }

    /// Counts `n` bytes written to the store behind `lane`.
    pub(crate) fn count_written(&self, lane: &Lane, n: u64) {
        self.count(|c| &c.bytes_written, n);
        self.locations.add(&lane.place, 0, n);
    }
}

#[cfg(test)]
#[path = "location_tests.rs"]
mod tests;
