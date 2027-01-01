// SPDX-License-Identifier: Apache-2.0
//! The checkpoint level: one number for the formats of all files a run writes under its checkpoint
//! location, beside the state format's own number. Every start writes it into its log entry and
//! its generation record.
//!
//! A start compares both numbers before it writes anything
//! ([`WriterClaim`](crate::recovery::WriterClaim)): without it, a build whose state format is the
//! old one but whose manifest is new would make the checkpoint unreadable for the build a rolling
//! upgrade wants to go back to.
//!
//! A change of any format in `LEVELS` adds a row, which is a new level. A new optional field is
//! such a change: every reader refuses fields it does not know. So is a promise about the files that
//! their formats do not show, as level 3 makes.

use crate::manifest::Manifest;

/// The level this build writes: the number of rows of `LEVELS`.
pub const CHECKPOINT_LEVEL: u16 = 4;

/// The first level whose builds sync the bytes of every file they write on a local disk.
pub(crate) const SYNCED_LEVEL: u16 = 3;

/// The first level with the formats of this build: a build of it reads what this one writes.
pub(crate) const SAME_FORMATS_LEVEL: u16 = 4;

/// The format versions of one level.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Level {
    manifest: u16,
    log_entry: u16,
    generation: u16,
    metadata: u16,
    marker: u16,
    epoch_record: u16,
    cut: u16,
    source_log: u16,
    file_source_log: u16,
    schema_log: u16,
    clean_log: u16,
}

/// Level 1: every build before the level was written.
#[cfg(test)]
const LEVEL_1: Level = Level {
    manifest: 1,
    log_entry: 1,
    generation: 1,
    metadata: 1,
    marker: 1,
    epoch_record: 1,
    cut: 1,
    source_log: 1,
    file_source_log: 1,
    schema_log: 1,
    clean_log: 1,
};

/// The release limit in the manifest; the level in the start entry and the generation record.
#[cfg(test)]
const LEVEL_2: Level = Level {
    manifest: 2,
    log_entry: 2,
    generation: 2,
    ..LEVEL_1
};

/// The same formats; every file on a local disk is synced ([`SYNCED_LEVEL`]).
#[cfg(test)]
const LEVEL_3: Level = LEVEL_2;

/// The checkpoint a run's instances were closed at, in the end record.
#[cfg(test)]
const LEVEL_4: Level = Level {
    generation: 3,
    ..LEVEL_3
};

/// The levels, oldest first. A row never changes once a release wrote it.
#[cfg(test)]
const LEVELS: &[Level] = &[LEVEL_1, LEVEL_2, LEVEL_3, LEVEL_4];

/// The level of a file that does not carry one.
pub(crate) const fn first_level() -> u16 {
    1
}

/// The level of the build that wrote `manifest`, for when its run's generation record is lost: since
/// level 2 every manifest records its release limit. It does not tell the later levels from level 2, so it
/// never says that the files of such a run were synced, and a start with a token needs the permission for
/// the step.
pub(crate) const fn level_of(manifest: &Manifest) -> u16 {
    if manifest.kept_from.is_some() {
        2
    } else {
        first_level()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whoever raises a format version without a new level sees this fail.
    #[test]
    fn the_newest_level_is_what_this_build_writes() {
        let written = Level {
            manifest: crate::manifest::MANIFEST_FORMAT_VERSION,
            log_entry: crate::log_entry::LOG_ENTRY_FORMAT_VERSION,
            generation: crate::generation::GENERATION_FORMAT_VERSION,
            metadata: crate::metadata::METADATA_FORMAT_VERSION,
            marker: crate::marker::MARKER_FORMAT_VERSION,
            epoch_record: crate::record::RECORD_FORMAT_VERSION,
            cut: crate::record::CUT_FORMAT_VERSION,
            source_log: crate::source_log::SOURCE_LOG_FORMAT_VERSION,
            file_source_log: crate::sources::source_log::SOURCE_LOG_FORMAT_VERSION,
            schema_log: crate::sources::schema_log::SCHEMA_LOG_FORMAT_VERSION,
            clean_log: crate::sources::clean_log::CLEAN_LOG_FORMAT_VERSION,
        };
        assert_eq!(LEVELS.last(), Some(&written));
        assert_eq!(LEVELS.len(), usize::from(CHECKPOINT_LEVEL));
        assert_eq!(LEVELS.first(), Some(&LEVEL_1));
        // The first level with these formats, and none after it with others.
        let same = LEVELS.iter().position(|l| *l == written);
        assert_eq!(same, Some(usize::from(SAME_FORMATS_LEVEL) - 1));
        let mut after = LEVELS.iter().skip(usize::from(SAME_FORMATS_LEVEL));
        assert!(after.all(|l| *l == written));
    }
}
