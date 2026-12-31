// SPDX-License-Identifier: Apache-2.0
//! The version fields of `SlateDB`'s files, read without `SlateDB`.
//!
//! `SlateDB` reports a version it does not know and damaged bytes as the same kind of error. A start may fall back
//! to an older checkpoint from damage, but never from files that a newer build wrote. So a file that `SlateDB`
//! refuses is asked here first, before it is called damaged.
//!
//! `SlateDB`'s checksums do not cover these fields. A flipped bit in one is therefore reported as an unknown version,
//! and the start is refused where it could have fallen back: the safe side.

use ::slatedb::manifest::SsTableInfo;
use krishiv_common::error::{CannotLoadStateStoreUnexpectedVersion, KrishivError};

use super::internal;

/// The manifest versions that the `SlateDB` of this build reads. It writes the last one.
const MANIFEST_VERSIONS: [u16; 2] = [1, 2];

/// The versions of a data file that the `SlateDB` of this build reads. It writes the last one.
const FILE_VERSIONS: [u16; 2] = [1, 2];

/// What follows the last part of a data file at the least: the offset of its description and its version.
const FILE_END: u64 = 10;

/// A file has a version that this build does not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Unknown {
    kind: &'static str,
    version: u16,
}

impl Unknown {
    /// The error of a start that needs `file`.
    pub(super) fn error(self, file: &str) -> KrishivError {
        let Self { kind, version } = self;
        KrishivError::from(CannotLoadStateStoreUnexpectedVersion {
            version: version.to_string(),
        })
        .with_cause(internal(format!(
            "SlateDB state {file}: {kind} version {version} is not one that this build reads; a newer build wrote \
             the file, or its version field is damaged"
        )))
    }
}

/// Checks the version of a manifest, its first two bytes. Fewer bytes hold none: that is damage, for `SlateDB` to
/// report.
pub(super) fn check_manifest(bytes: &[u8]) -> Result<(), Unknown> {
    known("manifest", bytes.first_chunk(), &MANIFEST_VERSIONS)
}

/// Checks the version of a data file, its last two bytes. `named` is what the manifest says about the file: one that
/// is shorter than its parts was cut, and its last bytes are not a version.
pub(super) fn check_file(bytes: &[u8], named: Option<&SsTableInfo>) -> Result<(), Unknown> {
    let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if is_cut(len, named) {
        return Ok(());
    }
    check_file_end(bytes)
}

/// Whether a file of `len` bytes is shorter than its parts.
pub(super) fn is_cut(len: u64, named: Option<&SsTableInfo>) -> bool {
    len < named.map_or(FILE_END, least_len)
}

/// Checks the version of a data file that is not cut by `end`, its last bytes.
pub(super) fn check_file_end(end: &[u8]) -> Result<(), Unknown> {
    known("data file", end.last_chunk(), &FILE_VERSIONS)
}

/// The fewest bytes a file with these parts has.
fn least_len(info: &SsTableInfo) -> u64 {
    [
        (info.index_offset, info.index_len),
        (info.filter_offset, info.filter_len),
        (info.stats_offset, info.stats_len),
    ]
    .into_iter()
    .map(|(offset, len)| offset.saturating_add(len))
    .fold(0, u64::max)
    .saturating_add(FILE_END)
}

fn known(kind: &'static str, field: Option<&[u8; 2]>, versions: &[u16]) -> Result<(), Unknown> {
    match field.map(|field| u16::from_be_bytes(*field)) {
        Some(version) if !versions.contains(&version) => Err(Unknown { kind, version }),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests;
