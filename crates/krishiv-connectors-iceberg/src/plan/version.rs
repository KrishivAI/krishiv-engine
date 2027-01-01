// SPDX-License-Identifier: Apache-2.0
//! Which [`VersionSpec`] a read of a table asks for, out of the three places Spark lets it be
//! written: a selector in the name (`t.branch_b`, `t.tag_x`, `t.snapshot_id_1`,
//! `t.at_timestamp_1000`), an `AS OF` clause (or `versionAsOf`/`timestampAsOf`, which the session
//! turns into the same clause) and Iceberg's own read options.
//!
//! The answers are those of Iceberg 1.12.0's `reads` goldens (`refs-spark-*.json`), which differ by
//! Spark version ([`ReadDialect`]). A combination the goldens do not cover is refused as
//! unsupported, never guessed.

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_plan::{TableVersionSpec, WriteBranchRequest};

use super::snapshot::{MetadataView, VersionSpec, resolve, time_travel_error};

/// Whose rules a read follows: Iceberg's Spark modules changed them at 4.1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadDialect {
    /// Iceberg's modules for Spark 3.5 and 4.0.
    Legacy,
    /// Iceberg's module for Spark 4.1, and the later versions.
    Current,
}

/// A version written as the last part of a table's name (case-sensitive).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selector {
    /// `branch_<name>`.
    Branch(String),
    /// `tag_<name>`.
    Tag(String),
    /// `snapshot_id_<digits>`, the digits as written.
    SnapshotId(String),
    /// `at_timestamp_<digits>`: milliseconds since the epoch, the digits as written.
    AtTimestamp(String),
}

impl Selector {
    /// The selector `segment` is, or `None` for any other name.
    #[must_use]
    pub fn parse(segment: &str) -> Option<Self> {
        let digits = |prefix: &str| {
            segment
                .strip_prefix(prefix)
                .filter(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
                .map(str::to_owned)
        };
        if let Some(name) = segment.strip_prefix("branch_") {
            return Some(Self::Branch(name.to_owned()));
        }
        if let Some(name) = segment.strip_prefix("tag_") {
            return Some(Self::Tag(name.to_owned()));
        }
        digits("snapshot_id_")
            .map(Self::SnapshotId)
            .or_else(|| digits("at_timestamp_").map(Self::AtTimestamp))
    }
}

/// Iceberg's read options that choose a version, their values as written.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RefOptions {
    /// `snapshot-id`.
    pub snapshot_id: Option<String>,
    /// `as-of-timestamp`: milliseconds since the epoch.
    pub as_of_timestamp: Option<String>,
    /// `branch`.
    pub branch: Option<String>,
    /// `tag`.
    pub tag: Option<String>,
}

/// Everything a read says about the version it wants.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadRequest {
    /// The selector in the table's name.
    pub selector: Option<Selector>,
    /// The `AS OF` clause, or the Spark read option that stands for it.
    pub clause: Option<TableVersionSpec>,
    /// Iceberg's own read options.
    pub options: RefOptions,
}

/// The version `request` reads of the table `view` describes; `None` when the name with its
/// selector is no table (Spark's `TABLE_OR_VIEW_NOT_FOUND`).
///
/// # Errors
/// Iceberg's messages for a request that contradicts itself or names a missing branch;
/// `KRISHIV_UNSUPPORTED_FEATURE` for a combination without a golden.
pub(crate) fn choose(
    view: &MetadataView,
    dialect: ReadDialect,
    request: &ReadRequest,
) -> Result<Option<VersionSpec>, KrishivError> {
    match dialect {
        ReadDialect::Current => choose_current(request).map(Some),
        ReadDialect::Legacy => choose_legacy(view, request),
    }
}

fn choose_current(request: &ReadRequest) -> Result<VersionSpec, KrishivError> {
    let options = &request.options;
    let refused = |option: &str, instead: &str| {
        Err(time_travel_error(format!(
            "Time travel option `{option}` is no longer supported, use Spark built-in {instead}"
        )))
    };
    if options.snapshot_id.is_some() {
        return refused("snapshot-id", "`versionAsOf` instead");
    }
    if options.as_of_timestamp.is_some() {
        return Err(time_travel_error(
            "Time travel option `as-of-timestamp` (in millis) is no longer supported, use Spark \
             built-in `timestampAsOf` instead (properly formatted timestamp)"
                .to_owned(),
        ));
    }
    if options.tag.is_some() {
        return refused("tag", "`versionAsOf` instead");
    }
    match (&request.selector, &request.clause, &options.branch) {
        (Some(Selector::Branch(_)), Some(_), _) => {
            Err(time_travel_error("Can't time travel in branch".to_owned()))
        }
        (Some(_), Some(_), _) => Err(time_travel_error(
            "Can't time travel using selector and Spark time travel spec at the same time"
                .to_owned(),
        )),
        (Some(Selector::Branch(named)), None, Some(option)) if named != option => {
            Err(time_travel_error(format!(
                "Explicitly configured branch [{named}] and read option [{option}] are in conflict"
            )))
        }
        (Some(Selector::Branch(branch)), None, _) | (None, None, Some(branch)) => {
            Ok(VersionSpec::Branch(branch.clone()))
        }
        (_, _, Some(_)) => Err(unsupported(
            "the Iceberg read option `branch` with another version of the same table",
        )),
        (Some(Selector::Tag(v) | Selector::SnapshotId(v)), None, None) => {
            Ok(version_string(ReadDialect::Current, v))
        }
        (Some(Selector::AtTimestamp(ms)), None, None) => millis(ms),
        (None, Some(clause), None) => clause_version(ReadDialect::Current, clause),
        (None, None, None) => Ok(VersionSpec::Current),
    }
}

fn choose_legacy(
    view: &MetadataView,
    request: &ReadRequest,
) -> Result<Option<VersionSpec>, KrishivError> {
    let options = &request.options;
    let RefOptions {
        snapshot_id,
        as_of_timestamp,
        branch,
        tag,
    } = options;
    if let Some(selector) = &request.selector {
        if request.clause.is_some() {
            return Err(time_travel_error(
                "Cannot do time-travel based on both table identifier and AS OF".to_owned(),
            ));
        }
        let plain = snapshot_id.is_none() && as_of_timestamp.is_none() && tag.is_none();
        return match (selector, branch) {
            (Selector::Branch(named), Some(option)) if plain && named != option => {
                Err(time_travel_error(format!(
                    "Must not specify different branches in both table identifier and read \
                     option, got [{named}] in identifier and [{option}] in options"
                )))
            }
            (Selector::Branch(named), Some(_)) if plain => {
                Ok(Some(VersionSpec::Branch(named.clone())))
            }
            _ if *options != RefOptions::default() => Err(unsupported(
                "Iceberg read options on a table name that selects a version",
            )),
            // A tag read as a branch keeps the tagged snapshot's schema here.
            (Selector::Branch(name), _) => Ok(Some(if view.refs.contains_key(name) {
                VersionSpec::Ref(name.clone())
            } else {
                VersionSpec::Branch(name.clone())
            })),
            (Selector::Tag(name), _) => Ok(view
                .refs
                .contains_key(name)
                .then(|| VersionSpec::Ref(name.clone()))),
            (Selector::SnapshotId(id), _) => Ok(Some(VersionSpec::Id(number(id)?))),
            (Selector::AtTimestamp(ms), _) => millis(ms).map(Some),
        };
    }
    // The options read the snapshot they name with the table's current schema.
    let current_schema = |snapshot_id: i64| VersionSpec::IdWithSchema {
        snapshot_id,
        schema_id: view.current_schema_id,
    };
    let head = |name: &str| {
        view.refs
            .get(name)
            .map(|r| r.snapshot_id)
            .ok_or_else(|| time_travel_error(format!("Cannot find ref {name}")))
    };
    let already_set = |id: i64| {
        Err(time_travel_error(format!(
            "Cannot override ref, already set snapshot id={id}"
        )))
    };
    if let Some(clause) = &request.clause {
        let clause = clause_version(ReadDialect::Legacy, clause)?;
        return match (&clause, snapshot_id) {
            _ if *options == RefOptions::default() => Ok(Some(clause)),
            (VersionSpec::Id(id), Some(option))
                if as_of_timestamp.is_none()
                    && branch.is_none()
                    && tag.is_none()
                    && number(option)? == *id =>
            {
                Ok(Some(clause))
            }
            _ => Err(unsupported("AS OF with an Iceberg read option")),
        };
    }
    match (snapshot_id, as_of_timestamp, branch, tag) {
        (None, None, None, None) => Ok(Some(VersionSpec::Current)),
        (Some(id), None, None, None) => Ok(Some(current_schema(number(id)?))),
        (Some(id), None, Some(_), None) => already_set(number(id)?),
        (None, Some(ms), None, None) => {
            let at = resolve(view, &millis(ms)?)?;
            Ok(Some(at.snapshot.map_or(VersionSpec::Current, |s| {
                current_schema(s.snapshot_id)
            })))
        }
        // An empty table has no `main` yet.
        (None, None, Some(name), None) if name == "main" => {
            Ok(Some(VersionSpec::Branch(name.clone())))
        }
        (None, None, Some(name), None) | (None, None, None, Some(name)) => {
            Ok(Some(current_schema(head(name)?)))
        }
        (None, None, Some(name), Some(_)) => already_set(head(name)?),
        _ => Err(unsupported(
            "this combination of the Iceberg read options `snapshot-id`, `as-of-timestamp`, \
             `branch` and `tag`",
        )),
    }
}

/// Where a write commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteDestination {
    /// The table itself: no branch is named.
    Table,
    /// The named branch.
    Branch(String),
    /// A snapshot without a reference that carries this id as `wap.id` (`spark.wap.id`).
    Staged(String),
}

/// Where a write commits: `named` is the branch in the table's name, `wap_enabled` the table's
/// `write.wap.enabled`. The rules are `SparkTableUtil.determineWriteBranch`
/// (4.1) and `SparkWriteConf.branch` (3.5, 4.0). The older modules know no write option `branch` outside
/// `DataFrameWriter`'s format path, where it stands for a branch in the name; it does so here on every path,
/// so that no such write lands in `main`.
///
/// # Errors
/// Iceberg's message for places that contradict each other; `KRISHIV_UNSUPPORTED_FEATURE` for a
/// staged write (`spark.wap.id`) that also names a branch, which must not be committed.
pub(crate) fn choose_write_branch(
    dialect: ReadDialect,
    named: Option<&str>,
    request: &WriteBranchRequest,
    wap_enabled: bool,
) -> Result<WriteDestination, KrishivError> {
    let to = |branch: Option<&str>| {
        branch.map_or(WriteDestination::Table, |b| {
            WriteDestination::Branch(b.to_owned())
        })
    };
    let option = request.option.as_deref();
    if let (Some(n), Some(o)) = (named, option)
        && n != o
    {
        return Err(time_travel_error(format!(
            "Explicitly configured branch [{n}] and write option [{o}] are in conflict"
        )));
    }
    let explicit = option.or(named);
    if !wap_enabled {
        return Ok(to(explicit));
    }
    let wap = request.wap_branch.as_deref();
    let wap_applies = explicit.is_none() || dialect == ReadDialect::Legacy;
    if let (true, Some(id), Some(branch)) = (wap_applies, request.wap_id.as_deref(), wap) {
        return Err(time_travel_error(format!(
            "Cannot set both WAP ID and branch, but got ID [{id}] and branch [{branch}]"
        )));
    }
    if let Some(id) = request.wap_id.as_deref() {
        return match explicit {
            None => Ok(WriteDestination::Staged(id.to_owned())),
            Some(_) => Err(unsupported(
                "a staged write (`spark.wap.id`) to a branch of an Iceberg table with \
                 `write.wap.enabled`",
            )),
        };
    }
    match (explicit, wap) {
        (Some(e), Some(w)) if dialect == ReadDialect::Legacy => Err(time_travel_error(format!(
            "Cannot write to both branch and WAP branch, but got branch [{e}] and WAP branch [{w}]"
        ))),
        (explicit, wap) => Ok(to(explicit.or(wap))),
    }
}

fn clause_version(
    dialect: ReadDialect,
    clause: &TableVersionSpec,
) -> Result<VersionSpec, KrishivError> {
    match clause {
        TableVersionSpec::Version(text) => Ok(version_string(dialect, text)),
        TableVersionSpec::TimestampMicros(us) => Ok(VersionSpec::TimestampMicros(*us)),
        _ => Err(unsupported("this kind of time travel on an Iceberg table")),
    }
}

/// `VERSION AS OF`'s text: a number is a snapshot id even when a ref has that name. Spark 4.1's
/// module parses with Guava's `Longs.tryParse`, which refuses a leading `+`; the earlier ones with
/// `Long.parseLong`, which takes it.
fn version_string(dialect: ReadDialect, text: &str) -> VersionSpec {
    let plus = dialect == ReadDialect::Current && text.starts_with('+');
    match text.parse::<i64>() {
        Ok(id) if !plus => VersionSpec::Id(id),
        _ => VersionSpec::Ref(text.to_owned()),
    }
}

fn millis(text: &str) -> Result<VersionSpec, KrishivError> {
    Ok(VersionSpec::TimestampMicros(
        number(text)?.saturating_mul(1000),
    ))
}

/// Java's `Long.parseLong` with its `NumberFormatException` text.
fn number(text: &str) -> Result<i64, KrishivError> {
    text.parse()
        .map_err(|_| time_travel_error(format!("For input string: \"{text}\"")))
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}
