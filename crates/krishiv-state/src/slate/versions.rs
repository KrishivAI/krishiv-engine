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
pub(super) const FILE_END: u64 = 10;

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

/// Checks the version of a data file, its last two bytes. `named` is what the manifest says about the file: of one that
/// was cut, the last bytes are not a version.
pub(super) fn check_file(bytes: &[u8], named: Option<&SsTableInfo>) -> Result<(), Unknown> {
    let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if is_cut(len, named) {
        return Ok(());
    }
    check_file_end(bytes, len, named)
}

/// Whether a file of `len` bytes is shorter than its parts.
pub(super) fn is_cut(len: u64, named: Option<&SsTableInfo>) -> bool {
    len < named.map_or(FILE_END, least_len)
}

/// Checks the version of a data file of `len` bytes by `end`, at least its last [`FILE_END`] bytes.
///
/// The bytes before the version say where the file's description starts, which is where its parts end. Where they say
/// anything else, the file lost its last bytes and these are others: damage, for `SlateDB` to report. So is a version
/// of `SlateDB` that ends its files in another way; the format number of our own state has to rise with it.
pub(super) fn check_file_end(
    end: &[u8],
    len: u64,
    named: Option<&SsTableInfo>,
) -> Result<(), Unknown> {
    let Some((offset, version)) = end
        .split_last_chunk::<2>()
        .and_then(|(rest, version)| Some((rest.last_chunk::<8>()?, version)))
    else {
        return Ok(());
    };
    let offset = u64::from_be_bytes(*offset);
    let is_end = named.map_or(offset.saturating_add(FILE_END) <= len, |info| {
        offset == parts_end(info)
    });
    if !is_end {
        return Ok(());
    }
    known("data file", Some(version), &FILE_VERSIONS)
}

/// The fewest bytes a file with these parts has.
fn least_len(info: &SsTableInfo) -> u64 {
    parts_end(info).saturating_add(FILE_END)
}

/// Where the last of these parts ends.
fn parts_end(info: &SsTableInfo) -> u64 {
    [
        (info.index_offset, info.index_len),
        (info.filter_offset, info.filter_len),
        (info.stats_offset, info.stats_len),
    ]
    .into_iter()
    .map(|(offset, len)| offset.saturating_add(len))
    .fold(0, u64::max)
}

fn known(kind: &'static str, field: Option<&[u8; 2]>, versions: &[u16]) -> Result<(), Unknown> {
    match field.map(|field| u16::from_be_bytes(*field)) {
        Some(version) if !versions.contains(&version) => Err(Unknown { kind, version }),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests;
