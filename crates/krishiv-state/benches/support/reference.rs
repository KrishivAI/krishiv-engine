// SPDX-License-Identifier: Apache-2.0
//! What a state must hold: a plain ordered map the soak keeps next to the store, and the comparison of every row the
//! store returned with it.

use std::collections::BTreeMap;

use bytes::Bytes;

/// The rows a range scan returned.
#[derive(Debug, Clone)]
pub(crate) struct Scan {
    pub(crate) from: Bytes,
    /// Exclusive.
    pub(crate) to: Bytes,
    pub(crate) rows: Vec<(Bytes, Bytes)>,
}

/// What an instance read in one epoch.
#[derive(Debug, Clone, Default)]
pub(crate) struct Seen {
    pub(crate) gets: Vec<(Bytes, Option<Bytes>)>,
    pub(crate) scans: Vec<Scan>,
}

/// The rows committed so far.
#[derive(Debug, Default)]
pub(crate) struct Reference {
    rows: BTreeMap<Bytes, Bytes>,
    compared: u64,
}

impl Reference {
    /// The value of `key`.
    pub(crate) fn get(&self, key: &[u8]) -> Option<&Bytes> {
        self.rows.get(key)
    }

    /// Writes a row.
    pub(crate) fn put(&mut self, key: Bytes, value: Bytes) {
        self.rows.insert(key, value);
    }

    /// Keeps only the rows whose key `keep` accepts.
    pub(crate) fn retain(&mut self, keep: impl Fn(&[u8]) -> bool) {
        self.rows.retain(|key, _| keep(key));
    }

    /// Lookups and scanned rows compared so far.
    pub(crate) fn compared(&self) -> u64 {
        self.compared
    }

    /// Compares every lookup and every scan with the rows.
    ///
    /// # Errors
    /// The first row that is wrong, missing, or should not be there.
    pub(crate) fn check(&mut self, seen: &Seen) -> Result<(), String> {
        for (key, got) in &seen.gets {
            let want = self.rows.get(key);
            if got.as_ref() != want {
                return Err(format!(
                    "lookup of {key:?} returned {got:?}, expected {want:?}"
                ));
            }
        }
        self.compared += seen.gets.len() as u64;
        for Scan { from, to, rows } in &seen.scans {
            // `BTreeMap::range` panics on a reversed range.
            let mut want = (from < to)
                .then(|| self.rows.range(from.clone()..to.clone()))
                .into_iter()
                .flatten();
            let mut got = rows.iter();
            loop {
                let (got, want) = (got.next().map(|(k, v)| (k, v)), want.next());
                if got != want {
                    return Err(format!(
                        "scan of {from:?}..{to:?} returned {got:?}, expected {want:?}"
                    ));
                }
                if got.is_none() {
                    break;
                }
            }
            self.compared += rows.len() as u64;
        }
        Ok(())
    }
}
