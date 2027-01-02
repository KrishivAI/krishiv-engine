// SPDX-License-Identifier: Apache-2.0
//! Sections of prepared files that wait because their table could not take them.
//!
//! `deferred/<table uuid>/<branch>/e<group>` in the sink's checkpoint folder, created only if
//! absent, holds a table's sections of a group whose commit to that table failed with an error that
//! can pass. The branch, in hexadecimal since its name can hold any character, is in the path
//! because a restarted query may write another one: each branch of a table has its own mark, and
//! rows go to the branch they were prepared for. `skipped/<table uuid>/<branch>/e<group>` names the rows that never went in because the table is
//! gone or no longer fits, when the query may go on without them.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::intent::number;

/// The format that this version writes, and the newest that it reads.
const VERSION: u32 = 1;

/// The longest that any option lets a table wait: orphan cleanup of other engines deletes files
/// that no snapshot names, by default after three days.
pub(crate) const AGE_CAP: Duration = Duration::from_secs(24 * 60 * 60);

/// The longest that a table may refuse access: that rarely passes by itself.
const DENIED_LIMIT: Duration = Duration::from_secs(15 * 60);

/// A record that cannot be used.
#[derive(Debug, thiserror::Error)]
pub(crate) enum DeferError {
    /// Not a record.
    #[error("the record cannot be read: {0}")]
    Json(#[from] serde_json::Error),
    /// Written by a newer version, or without a version.
    #[error("the record has format version {0}, this version reads up to {VERSION}")]
    Version(u32),
}

/// The files that one epoch prepared for a table. `F` is a data file with its metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Files<F> {
    /// The epoch.
    pub(crate) epoch: u64,
    /// The schema that the files were written with.
    pub(crate) schema_id: i32,
    /// The partition spec that the files were written with.
    pub(crate) spec_id: i32,
    /// The rows in the files.
    pub(crate) rows: u64,
    /// The files.
    pub(crate) files: Vec<F>,
}

/// A table's sections of one group that wait for a later commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Deferred<F> {
    /// The table's name, for messages and for loading it again.
    pub(crate) table: String,
    /// The branch that the sink writes.
    pub(crate) branch: String,
    /// When the sections were deferred, in milliseconds since 1970.
    pub(crate) at_ms: u64,
    /// Whether the table refused access.
    pub(crate) denied: bool,
    /// The error that deferred them.
    pub(crate) error: String,
    /// The sections. An epoch can have more than one, for example after a change of schema.
    pub(crate) sections: Vec<Files<F>>,
}

/// Rows that were left out of a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Skipped {
    /// The table's name.
    pub(crate) table: String,
    /// The rows of each epoch.
    pub(crate) rows: BTreeMap<u64, u64>,
    /// Why they could not go in.
    pub(crate) reason: String,
}

impl Skipped {
    /// The record of leaving out `sections`.
    pub(crate) fn new<F>(table: &str, sections: &[Files<F>], reason: &str) -> Self {
        let mut rows = BTreeMap::<u64, u64>::new();
        for section in sections {
            let sum = rows.entry(section.epoch).or_default();
            *sum = sum.saturating_add(section.rows);
        }
        Self {
            table: table.into(),
            rows,
            reason: reason.into(),
        }
    }
}

#[derive(Serialize)]
struct Written<'a, T> {
    version: u32,
    #[serde(flatten)]
    record: &'a T,
}

#[derive(Deserialize)]
struct Version {
    version: u32,
}

/// The bytes of a [`Deferred`] or [`Skipped`] record.
pub(crate) fn serialize<T: Serialize>(record: &T) -> Result<Vec<u8>, DeferError> {
    let version = VERSION;
    Ok(serde_json::to_vec(&Written { version, record })?)
}

/// Reads a [`Deferred`] or [`Skipped`] record.
pub(crate) fn parse<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, DeferError> {
    // The version first: a newer record may have another shape.
    let Version { version } = serde_json::from_slice(bytes)?;
    if version == 0 || version > VERSION {
        return Err(DeferError::Version(version));
    }
    Ok(serde_json::from_slice(bytes)?)
}

/// The key of a table's branch, `<uuid>/<branch in hexadecimal>`: what is deferred together.
pub(crate) fn table_key(uuid: &str, branch: &str) -> String {
    use std::fmt::Write as _;

    let mut key = format!("{uuid}/");
    for byte in branch.bytes() {
        // Writing to a string does not fail.
        let _ = write!(key, "{byte:02x}");
    }
    key
}

/// The table's uuid in a [`table_key`].
pub(crate) fn uuid_of(key: &str) -> &str {
    key.split_once('/').map_or(key, |(uuid, _)| uuid)
}

/// The path of a record below `deferred/` or `skipped/`. `key` is a [`table_key`].
pub(crate) fn path(key: &str, group: u64) -> String {
    format!("{key}/e{group}")
}

/// Reads a path below `deferred/` or `skipped/`: the [`table_key`] and the group. `None` for any
/// other file.
pub(crate) fn parse_path(path: &str) -> Option<(&str, u64)> {
    // From the end: the hexadecimal branch can start with an `e` too.
    let (key, group) = path.rsplit_once("/e")?;
    let (uuid, branch) = key.split_once('/')?;
    let hex = |b: u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
    (!uuid.is_empty() && !branch.is_empty() && branch.bytes().all(hex)).then_some(())?;
    Some((key, number(group)?))
}

/// What one commit to a table takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Batch<F> {
    /// The group number that the snapshot is marked with: all of the table's sections up to it
    /// are in the snapshot or were in the table before.
    pub(crate) mark: u64,
    /// The sections, by epoch.
    pub(crate) sections: Vec<Files<F>>,
    /// The groups whose deferred files may be deleted once the snapshot is in: these and no
    /// others, since another coordinator may have written one after this one listed them.
    pub(crate) taken: Vec<u64>,
}

/// Joins a table's deferred sections, by group, with those of the group that is being committed,
/// if any. `None`: there is nothing to commit.
///
/// After a fall-back to an older checkpoint an epoch can be both deferred and in the group. It is
/// taken once, from the oldest deferred file that has it.
///
/// A retry without a group must not use a newer group's number: that group may hold sections of
/// this table that are not in the snapshot.
pub(crate) fn join<F>(
    deferred: BTreeMap<u64, Deferred<F>>,
    group: Option<(u64, Vec<Files<F>>)>,
) -> Option<Batch<F>> {
    let taken: Vec<u64> = deferred.keys().copied().collect();
    let mark = taken.last().copied().max(group.as_ref().map(|(c, _)| *c))?;
    let sources = deferred
        .into_values()
        .map(|record| record.sections)
        .chain(group.map(|(_, sections)| sections));

    let mut epochs = BTreeMap::<u64, Vec<Files<F>>>::new();
    for source in sources {
        let mut new = BTreeMap::<u64, Vec<Files<F>>>::new();
        for section in source {
            new.entry(section.epoch).or_default().push(section);
        }
        for (epoch, sections) in new {
            epochs.entry(epoch).or_insert(sections);
        }
    }
    let sections: Vec<_> = epochs.into_values().flatten().collect();
    (!sections.is_empty() || !taken.is_empty()).then_some(Batch {
        mark,
        sections,
        taken,
    })
}

/// Since when a table lags, in milliseconds since 1970.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Lag {
    /// Its oldest deferral.
    pub(crate) since_ms: u64,
    /// Since when it only refuses access. `None` when its last error was another one.
    pub(crate) denied_since_ms: Option<u64>,
}

impl Lag {
    /// The lag that a table's deferred files show, by group. `None` when it has none.
    pub(crate) fn of<F>(deferred: &BTreeMap<u64, Deferred<F>>) -> Option<Self> {
        deferred.values().fold(None, |lag, record| {
            Some(Self::failed(lag, record.at_ms, record.denied))
        })
    }

    /// The lag after one more failure.
    pub(crate) fn failed(lag: Option<Self>, at_ms: u64, denied: bool) -> Self {
        let denied_before = lag.and_then(|l| l.denied_since_ms);
        Self {
            since_ms: lag.map_or(at_ms, |l| l.since_ms.min(at_ms)),
            denied_since_ms: denied.then(|| denied_before.unwrap_or(at_ms)),
        }
    }

    /// Whether the table has waited too long, so that the query fails. `max` is the option
    /// `dynamicMaxDeferAge`. The caller asks only after an attempt failed in this process, so a
    /// restarted query tries each table once more. A clock that went back counts as no time.
    pub(crate) fn too_long(self, now_ms: u64, max: Duration) -> bool {
        let max = max.min(AGE_CAP);
        let longer = |since: u64, limit: Duration| {
            Duration::from_millis(now_ms.saturating_sub(since)) > limit
        };
        longer(self.since_ms, max)
            || self
                .denied_since_ms
                .is_some_and(|since| longer(since, max.min(DENIED_LIMIT)))
    }
}

#[cfg(test)]
mod tests;
