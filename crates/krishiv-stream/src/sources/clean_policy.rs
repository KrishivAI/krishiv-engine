// SPDX-License-Identifier: Apache-2.0
//! What `cloudFiles.cleanSource` asks for: its options, the checks at query start, and where a
//! moved file goes.
//!
//! Documented: the retention is 30 days unless set, and more than 7 days for `DELETE`; the
//! destination of a `MOVE` is not inside the source, and in the same bucket or container.
//! Chosen here, as the documentation is silent: a value that breaks a rule is refused at start;
//! a destination that holds the source is refused too, because a moved file could land in the
//! source again; for a path with wildcards "the source" is the deepest directory above them; a
//! moved file keeps its path relative to the source.

use krishiv_types::interval_parse::parse_string;

use super::cloud_files::NOT_SHOWN;

const DAY_MS: i64 = 24 * 3600 * 1000;
/// The default `cloudFiles.cleanSource.retentionDuration`.
pub const DEFAULT_RETENTION_MS: i64 = 30 * DAY_MS;
/// `DELETE` needs a longer retention than this.
const DELETE_RETENTION_ABOVE_MS: i64 = 7 * DAY_MS;
/// The days of a month in a retention: Spark's `IntervalUtils.getDuration`.
const DAYS_PER_MONTH: i64 = 31;

/// `cloudFiles.cleanSource`.
pub const CLEAN_SOURCE: &str = "cloudFiles.cleanSource";
/// `cloudFiles.cleanSource.retentionDuration`.
pub const RETENTION: &str = "cloudFiles.cleanSource.retentionDuration";
/// `cloudFiles.cleanSource.moveDestination`.
pub const MOVE_DESTINATION: &str = "cloudFiles.cleanSource.moveDestination";

/// An option value that breaks a rule.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{option} = '{value}': {reason}")]
pub struct CleanPolicyError {
    /// The option's name.
    pub option: &'static str,
    /// The value given, empty when there was none. A destination is not shown: a URL can carry a
    /// credential.
    pub value: String,
    /// What is wrong, in words for the user.
    pub reason: &'static str,
}

impl CleanPolicyError {
    fn new(option: &'static str, value: &str, reason: &'static str) -> Self {
        Self {
            option,
            value: value.to_owned(),
            reason,
        }
    }
}

/// What happens to a file whose retention has passed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CleanAction {
    /// It is deleted.
    Delete,
    /// It is moved.
    Move(MoveTarget),
}

/// The parsed `cleanSource` options of a source that cleans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CleanPolicy {
    /// What to do.
    pub action: CleanAction,
    /// How long after its batch's commit a file stays, in milliseconds.
    pub retention_ms: i64,
}

impl CleanPolicy {
    /// Parses the three options' values for a source below the directory `source`
    /// ([`PathGlob::base`](super::path_glob::PathGlob::base)); `None` when nothing is cleaned.
    ///
    /// # Errors
    /// The first value that breaks a rule. With `OFF` the other two are not looked at.
    pub fn parse(
        source: &str,
        clean_source: Option<&str>,
        retention: Option<&str>,
        destination: Option<&str>,
    ) -> Result<Option<Self>, CleanPolicyError> {
        let mode = clean_source.unwrap_or("OFF");
        let delete = match mode.trim().to_ascii_uppercase().as_str() {
            "OFF" => return Ok(None),
            "DELETE" => true,
            "MOVE" => false,
            _ => {
                return Err(CleanPolicyError::new(
                    CLEAN_SOURCE,
                    mode,
                    "it must be 'OFF', 'DELETE' or 'MOVE'",
                ));
            }
        };
        let retention_ms = match retention {
            None => DEFAULT_RETENTION_MS,
            Some(text) => interval_ms(text).filter(|ms| *ms >= 0).ok_or_else(|| {
                CleanPolicyError::new(
                    RETENTION,
                    text,
                    "it must be an interval that is not negative, such as '14 days'",
                )
            })?,
        };
        let action = match (delete, destination) {
            (true, None) => {
                if retention_ms <= DELETE_RETENTION_ABOVE_MS {
                    return Err(CleanPolicyError::new(
                        RETENTION,
                        retention.unwrap_or_default(),
                        "it must be more than 7 days when files are deleted",
                    ));
                }
                CleanAction::Delete
            }
            // Deleting cannot be undone, so a pair that contradicts itself is not guessed at.
            (true, Some(_)) => {
                return Err(CleanPolicyError::new(
                    MOVE_DESTINATION,
                    NOT_SHOWN,
                    "it needs 'cloudFiles.cleanSource' = 'MOVE'; 'DELETE' does not keep the files",
                ));
            }
            (false, dir) => CleanAction::Move(MoveTarget::new(source, dir.unwrap_or_default())?),
        };
        Ok(Some(Self {
            action,
            retention_ms,
        }))
    }
}

/// Where `MOVE` puts a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveTarget {
    /// The source's bucket or container.
    location: String,
    /// The source directory in it, without slashes around it.
    source: String,
    /// The destination as the user wrote it, without a trailing slash.
    destination: String,
}

impl MoveTarget {
    fn new(source: &str, destination: &str) -> Result<Self, CleanPolicyError> {
        let refuse = |reason| CleanPolicyError::new(MOVE_DESTINATION, NOT_SHOWN, reason);
        if destination.trim().is_empty() {
            return Err(refuse("'cloudFiles.cleanSource' = 'MOVE' needs it"));
        }
        let (from, from_dir) = split_location(source);
        let (to, to_dir) = split_location(destination);
        if from != to {
            return Err(refuse(
                "it must be in the same bucket or container as the source",
            ));
        }
        let (from_parts, to_parts) = (parts(from_dir), parts(to_dir));
        if to_parts.contains(&"..") || from_parts.contains(&"..") {
            return Err(refuse("neither it nor the source path may hold '..'"));
        }
        if to_parts.starts_with(&from_parts) || from_parts.starts_with(&to_parts) {
            return Err(refuse(
                "it must not be, contain or lie inside the source directory, or moved files are read again",
            ));
        }
        Ok(Self {
            location: from,
            source: from_dir.trim_matches('/').to_owned(),
            destination: destination.trim_end_matches('/').to_owned(),
        })
    }

    /// Where the file at `path` goes: the destination, then its path below the source, unchanged,
    /// so two files never get one target. `path` may leave out the bucket. `None` for a file that
    /// is not below the source, or whose path holds `..`: it stays where it is.
    #[must_use]
    pub fn of(&self, path: &str) -> Option<String> {
        let (location, key) = split_location(path);
        if !location.is_empty() && location != self.location {
            return None;
        }
        let key = key.strip_prefix('/').unwrap_or(key);
        let below = if self.source.is_empty() {
            key
        } else {
            key.strip_prefix(&self.source)?.strip_prefix('/')?
        };
        if below.is_empty() || below.split('/').any(|part| part == "..") {
            return None;
        }
        Some(format!("{}/{below}", self.destination))
    }
}

/// `path`'s scheme and bucket, and the rest. Local paths have an empty location, with or without
/// `file:`; `s3a` and `s3n` are `s3`.
pub(super) fn split_location(path: &str) -> (String, &str) {
    let is_scheme = |s: &str| {
        s.starts_with(|c: char| c.is_ascii_alphabetic())
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    };
    let Some((scheme, rest)) = path
        .split_once(':')
        .filter(|(scheme, rest)| is_scheme(scheme) && rest.starts_with('/'))
    else {
        return (String::new(), path);
    };
    let (authority, key) = match rest.strip_prefix("//") {
        Some(rest) => rest.split_at(rest.find('/').unwrap_or(rest.len())),
        None => ("", rest),
    };
    let scheme = match scheme.to_ascii_lowercase().as_str() {
        "file" if authority.is_empty() || authority == "localhost" => return (String::new(), key),
        "s3a" | "s3n" => "s3".to_owned(),
        other => other.to_owned(),
    };
    (format!("{scheme}://{authority}"), key)
}

fn parts(path: &str) -> Vec<&str> {
    path.split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect()
}

/// An interval string in milliseconds.
fn interval_ms(text: &str) -> Option<i64> {
    let (interval, _) = parse_string(text).ok()?;
    let days = i64::from(interval.months)
        .checked_mul(DAYS_PER_MONTH)?
        .checked_add(i64::from(interval.days))?;
    days.checked_mul(DAY_MS)?
        .checked_add(interval.micros / 1000)
}

#[cfg(test)]
mod tests;
