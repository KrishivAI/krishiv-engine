// SPDX-License-Identifier: Apache-2.0
//! Incremental reads (`incremental-between*`): the rows a range of snapshots added, or the
//! difference between two of them. The rules and messages are paimon-spark 2.1.1's.

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::path::Path;

use jiff::civil::DateTime;
use jiff::tz::{Offset, TimeZone};
use krishiv_common::error::{KrishivError, MultipleTimeTravelSpec};
use krishiv_kernels::datetime::{TimeZoneRules as _, ZoneRef, resolve_zone};
use paimon::spec::{CoreOptions, MergeEngine, Predicate, Snapshot};
use paimon::table::{DataSplit, IncrementalPlan, IncrementalScanMode, IncrementalSplit, Table};

use crate::error::{from_paimon, unsupported};
use crate::table::{invalid, plan};

const BETWEEN: &str = "incremental-between";
const TIMES: &str = "incremental-between-timestamp";
const MODE: &str = "incremental-between-scan-mode";
const TAGS_AS_SNAPSHOTS: &str = "incremental-between-tag-to-snapshot";
const AUTO_TAG: &str = "incremental-to-auto-tag";

/// The range as the options name it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Range {
    /// Two tags or two snapshot ids; which of them, the table tells.
    Names(String, String),
    /// Two points in time, in milliseconds since 1970.
    Times(i64, i64),
}

/// The options of an incremental read. The start of a range is exclusive, its end inclusive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Between {
    range: Range,
    mode: IncrementalScanMode,
    tags_as_snapshots: bool,
}

/// The incremental options seen so far.
#[derive(Debug, Default)]
pub(crate) struct BetweenOptions(HashMap<&'static str, String>);

impl BetweenOptions {
    /// Whether `key` (in lower case) is one of these options.
    pub(crate) fn takes(key: &str) -> bool {
        Self::known(key).is_some()
    }

    fn known(key: &str) -> Option<&'static str> {
        [BETWEEN, TIMES, MODE, TAGS_AS_SNAPSHOTS, AUTO_TAG]
            .into_iter()
            .find(|known| *known == key)
    }

    /// Remembers an option. The value stays as written: Paimon trims none of them.
    pub(crate) fn set(&mut self, key: &str, value: &str) {
        if let Some(key) = Self::known(key) {
            self.0.insert(key, value.to_owned());
        }
    }

    /// The range read, or none when no option names one: a scan mode alone changes nothing.
    pub(crate) fn finish(self, selects_a_snapshot: bool) -> Result<Option<Between>, KrishivError> {
        let get = |key: &str| self.0.get(key).map(String::as_str);
        let mode = match get(MODE) {
            None => IncrementalScanMode::Auto,
            Some(text) => match text.to_ascii_lowercase().as_str() {
                "auto" => IncrementalScanMode::Auto,
                "delta" => IncrementalScanMode::Delta,
                "changelog" => IncrementalScanMode::Changelog,
                "diff" => IncrementalScanMode::Diff,
                _ => {
                    let reason = format!("Could not parse value '{text}' for key '{MODE}'.");
                    return Err(invalid(MODE, text, &reason));
                }
            },
        };
        let tags_as_snapshots = match get(TAGS_AS_SNAPSHOTS) {
            None => false,
            Some(text) if text.eq_ignore_ascii_case("true") => true,
            Some(text) if text.eq_ignore_ascii_case("false") => false,
            Some(text) => {
                return Err(invalid(TAGS_AS_SNAPSHOTS, text, "expected true or false"));
            }
        };
        if let Some(text) = get(AUTO_TAG) {
            let reason = "reading the changes up to an automatic tag is not supported";
            return Err(invalid(AUTO_TAG, text, reason));
        }
        let range = match (get(BETWEEN), get(TIMES)) {
            (None, None) => return Ok(None),
            (Some(text), Some(_)) => {
                let reason = format!(
                    "must set only one key in [{BETWEEN},{TIMES},{AUTO_TAG}] when you use \
                     incremental for scan.mode"
                );
                return Err(invalid(BETWEEN, text, &reason));
            }
            (Some(text), None) => {
                let Some((start, end)) = two(text) else {
                    let reason = format!(
                        "The {BETWEEN} must specific start(exclusive) and end snapshot, for \
                         example, '{BETWEEN}'='5,10' means changes between snapshot 5 and \
                         snapshot 10. But is: {text}"
                    );
                    return Err(invalid(BETWEEN, text, &reason));
                };
                Range::Names(start.to_owned(), end.to_owned())
            }
            (None, Some(text)) => {
                let times = two(text).and_then(|(a, b)| Some((millis(a)?, millis(b)?)));
                let Some((start, end)) = times else {
                    let reason = format!(
                        "The {TIMES} must specific start(exclusive) and end timestamp. But is: \
                         {text}"
                    );
                    return Err(invalid(TIMES, text, &reason));
                };
                if end < start {
                    let reason =
                        format!("Ending timestamp {end} should be >= starting timestamp {start}.");
                    return Err(invalid(TIMES, text, &reason));
                }
                Range::Times(start, end)
            }
        };
        if selects_a_snapshot {
            return Err(MultipleTimeTravelSpec {}.into());
        }
        Ok(Some(Between {
            range,
            mode,
            tags_as_snapshots,
        }))
    }
}

/// The two parts of `text`. As Java's `split`, empty parts at the end do not count.
fn two(text: &str) -> Option<(&str, &str)> {
    let (start, end) = text.trim_end_matches(',').split_once(',')?;
    (!end.contains(',')).then_some((start, end))
}

/// A time as milliseconds since 1970, or as a date with an optional time in the system's zone.
pub(crate) fn millis(text: &str) -> Option<i64> {
    if let Ok(millis) = text.parse() {
        return Some(millis);
    }
    // jiff also reads other forms, such as an offset that it then ignores.
    let time = text.get(10..)?;
    let clock = |c: char| c.is_ascii_digit() || c == ':' || c == '.';
    let plain = match time.strip_prefix([' ', 'T']) {
        None => time.is_empty(),
        Some(time) => time.chars().all(clock) && time.contains(':'),
    };
    if !plain || text.as_bytes().get(4) != Some(&b'-') {
        return None;
    }
    let local: DateTime = text.parse().ok()?;
    let zone = host_zone()?;
    let zoned = zone.to_ambiguous_timestamp(local);
    Some(zoned.compatible().ok()?.as_millisecond())
}

/// The host's zone. Where the host names it, its rules are the bundled database's (ADR 0028).
pub(crate) fn host_zone() -> Option<TimeZone> {
    let tz = std::env::var_os("TZ");
    let localtime = Path::new("/etc/localtime");
    if let Some(rules) = unnamed_zone(tz.as_deref(), localtime, Path::new("/etc/timezone")) {
        return TimeZone::tzif("localtime", &rules).ok();
    }
    Some(
        match resolve_zone(&krishiv_session::host::time_zone()).ok()? {
            ZoneRef::Named(region) => TimeZone::clone(&region),
            ZoneRef::Fixed(fixed) => {
                TimeZone::fixed(Offset::from_seconds(fixed.offset_at_utc(0)).ok()?)
            }
        },
    )
}

/// The content of `localtime` when it alone says which zone the host is in: `TZ` is unset, the
/// file is a copy and not a link into the zone database, and no `timezone` file names it.
fn unnamed_zone(tz: Option<&OsStr>, localtime: &Path, timezone: &Path) -> Option<Vec<u8>> {
    let link = std::fs::read_link(localtime).ok();
    let linked = link.is_some_and(|to| to.to_string_lossy().contains("zoneinfo/"));
    // An empty, unreadable or unknown `/etc/timezone` names nothing.
    let named =
        std::fs::read_to_string(timezone).is_ok_and(|zone| resolve_zone(zone.trim()).is_ok());
    if tz.is_some_and(|tz| !tz.is_empty()) || linked || named {
        return None;
    }
    std::fs::read(localtime).ok()
}

/// The range of an incremental read, looked up in the table.
#[derive(Clone, Debug)]
pub(crate) enum Changes {
    /// No row: the range holds no snapshot.
    Nothing,
    /// What the snapshots after `start` up to `end` added, one after the other and not merged.
    Added {
        mode: IncrementalScanMode,
        start: i64,
        end: Box<Snapshot>,
    },
    /// The rows of `after` that `before` does not hold.
    Between {
        before: Box<Snapshot>,
        after: Box<Snapshot>,
    },
}

impl Changes {
    /// The last snapshot read.
    pub(crate) fn end(&self) -> Option<&Snapshot> {
        match self {
            Self::Nothing => None,
            Self::Added { end, .. } => Some(end),
            Self::Between { after, .. } => Some(after),
        }
    }
}

/// What one driver reads at a time.
#[derive(Clone, Debug)]
pub(crate) enum Unit {
    /// The rows of a split.
    Rows(DataSplit),
    /// One split or one pair of a primary-key table's changes, for the library's reader.
    Changes(IncrementalPlan),
}

impl Unit {
    /// The splits it reads.
    pub(crate) fn splits(&self) -> Vec<&DataSplit> {
        match self {
            Self::Rows(split) => vec![split],
            Self::Changes(plan) => {
                let mut splits = Vec::new();
                for split in plan.splits() {
                    match split {
                        IncrementalSplit::Data(split) => splits.push(split),
                        IncrementalSplit::DiffPair { before, after } => {
                            splits.extend(before.iter().chain(after));
                        }
                    }
                }
                splits
            }
        }
    }

    /// The bytes of its data files.
    pub(crate) fn bytes(&self) -> u64 {
        let splits = self.splits().into_iter();
        splits.flat_map(DataSplit::data_files).fold(0, |sum, file| {
            sum.saturating_add(u64::try_from(file.file_size).unwrap_or(0))
        })
    }
}

impl Between {
    fn refused(&self, reason: &str) -> KrishivError {
        match &self.range {
            Range::Names(start, end) => invalid(BETWEEN, &format!("{start},{end}"), reason),
            Range::Times(start, end) => invalid(TIMES, &format!("{start},{end}"), reason),
        }
    }

    /// Looks the range up in `table`, which `name` names in errors.
    pub(crate) async fn resolve(&self, table: &Table, name: &str) -> Result<Changes, KrishivError> {
        let failed = |e: paimon::Error| from_paimon(&e, name);
        let snapshots = table.snapshot_manager();
        let Some(latest) = snapshots.get_latest_snapshot().await.map_err(failed)? else {
            return Ok(Changes::Nothing);
        };
        let earliest = snapshots.earliest_snapshot_id().await.map_err(failed)?;
        let earliest = earliest.unwrap_or(latest.id());
        let (start, end) = match &self.range {
            Range::Times(start, end) => {
                let start = snapshots.earlier_or_equal_time_millis(*start).await;
                let end = snapshots.earlier_or_equal_time_millis(*end).await;
                let Some(end) = end.map_err(failed)? else {
                    return Ok(Changes::Nothing);
                };
                let start = start.map_err(failed)?;
                (start.map_or(earliest - 1, |s| s.id()), end.id())
            }
            Range::Names(start, end) => match self.tags(table, start, end).await.map_err(failed)? {
                Some((before, after)) if self.tags_as_snapshots => (before.id(), after.id()),
                Some((before, after)) if after.id() < before.id() => {
                    return Err(self.refused(&format!(
                        "Tag end {end} with snapshot id {} should be >= tag start {start} with \
                         snapshot id {}",
                        after.id(),
                        before.id()
                    )));
                }
                Some((before, after)) if after.id() == before.id() => return Ok(Changes::Nothing),
                Some((before, after)) => {
                    return Ok(Changes::Between {
                        before: Box::new(before),
                        after: Box::new(after),
                    });
                }
                None => match (start.parse::<i64>(), end.parse::<i64>()) {
                    (Ok(start), Ok(end)) => (start, end),
                    _ => {
                        return Err(self.refused(&format!(
                            "Didn't find two tags for start '{start}' and end '{end}', and they \
                             are not two snapshot Ids. Please set two tags or two snapshot Ids."
                        )));
                    }
                },
            },
        };
        if end < start {
            return Err(self.refused(&format!(
                "Ending snapshotId should >= starting snapshotId {end}. [{start}]"
            )));
        }
        let diff = self.mode == IncrementalScanMode::Diff;
        let first = if diff { earliest } else { earliest - 1 };
        if start < first || end > latest.id() {
            return Err(self.refused(&format!(
                "The specified scan snapshotId range [{start}, {end}] is out of available \
                 snapshotId range [{earliest}, {}].",
                latest.id()
            )));
        }
        if start == end {
            return Ok(Changes::Nothing);
        }
        let after = snapshots.get_snapshot(end).await.map_err(failed)?;
        if diff {
            let before = snapshots.get_snapshot(start).await.map_err(failed)?;
            return Ok(Changes::Between {
                before: Box::new(before),
                after: Box::new(after),
            });
        }
        Ok(Changes::Added {
            mode: self.mode,
            start,
            end: Box::new(after),
        })
    }

    /// The snapshots of the tags `start` and `end`, when both exist.
    async fn tags(
        &self,
        table: &Table,
        start: &str,
        end: &str,
    ) -> paimon::Result<Option<(Snapshot, Snapshot)>> {
        let tags = table.tag_manager();
        let names = tags.list_all_names().await?;
        if !names.iter().any(|n| n == start) || !names.iter().any(|n| n == end) {
            return Ok(None);
        }
        Ok(tags.get(start).await?.zip(tags.get(end).await?))
    }
}

/// The units of `changes` that `filter` does not rule out.
pub(crate) async fn units(
    table: &Table,
    changes: &Changes,
    filter: Option<Predicate>,
    name: &str,
) -> Result<Vec<Unit>, KrishivError> {
    let failed = |e: paimon::Error| from_paimon(&e, name);
    let keyed = !table.schema().primary_keys().is_empty();
    match changes {
        Changes::Nothing => Ok(Vec::new()),
        Changes::Added { mode, start, end } => {
            let mut read = table.new_read_builder();
            if let Some(filter) = filter {
                read.with_filter(filter);
            }
            let scan = read.new_incremental_scan(*mode, *start, end.id());
            let plan = scan.plan().await.map_err(failed)?;
            let unit = |split: &IncrementalSplit| match split {
                IncrementalSplit::Data(split) if !keyed => Ok(Unit::Rows(split.clone())),
                split => IncrementalPlan::try_new(plan.mode(), vec![split.clone()])
                    .map(Unit::Changes)
                    .map_err(failed),
            };
            plan.splits().iter().map(unit).collect()
        }
        Changes::Between { before, after } => {
            let options = CoreOptions::new(table.schema().options());
            if keyed && options.merge_engine().map_err(failed)? != MergeEngine::Deduplicate {
                let what = "the difference between two snapshots with this merge engine";
                return Err(unsupported(name, what));
            }
            if options.data_evolution_enabled() {
                let what = "the difference between two snapshots with data evolution";
                return Err(unsupported(name, what));
            }
            // A key that changed is found by its old row too, which the filter may rule out.
            let filter = filter.filter(|_| !keyed);
            let old = table.copy_with_pinned_snapshot(Some(before));
            let new = table.copy_with_pinned_snapshot(Some(after));
            let old = by_bucket(plan(&old, None).await.map_err(failed)?);
            let new = by_bucket(plan(&new, filter).await.map_err(failed)?);
            let mut units = Vec::new();
            for (place, splits) in new {
                let earlier = old.iter().find(|(p, _)| *p == place).map(|(_, s)| s);
                let earlier = earlier.map(Vec::as_slice).unwrap_or_default();
                let buckets = |s: &[DataSplit]| s.first().map(DataSplit::total_buckets);
                if !earlier.is_empty() && buckets(earlier) != buckets(&splits) {
                    let what = "the difference between two snapshots with other bucket numbers";
                    return Err(unsupported(name, what));
                }
                if keyed {
                    let pair = IncrementalSplit::DiffPair {
                        before: earlier.to_vec(),
                        after: splits,
                    };
                    let plan = IncrementalPlan::try_new(IncrementalScanMode::Diff, vec![pair]);
                    units.push(Unit::Changes(plan.map_err(failed)?));
                } else {
                    let known: HashSet<&str> = earlier
                        .iter()
                        .flat_map(DataSplit::data_files)
                        .map(|file| file.file_name.as_str())
                        .collect();
                    for split in &splits {
                        units.extend(added(split, &known).map_err(failed)?.map(Unit::Rows));
                    }
                }
            }
            Ok(units)
        }
    }
}

/// A partition and a bucket.
type Place = (Vec<u8>, i32);

/// `splits` by partition and bucket, in the order in which these first appear.
fn by_bucket(splits: Vec<DataSplit>) -> Vec<(Place, Vec<DataSplit>)> {
    let mut places: HashMap<Place, usize> = HashMap::new();
    let mut groups: Vec<(Place, Vec<DataSplit>)> = Vec::new();
    for split in splits {
        let place = (split.partition().to_serialized_bytes(), split.bucket());
        let at = *places.entry(place.clone()).or_insert(groups.len());
        match groups.get_mut(at) {
            Some((_, group)) => group.push(split),
            None => groups.push((place, vec![split])),
        }
    }
    groups
}

/// `split` without the files that `known` names, or none when no file is left.
fn added(split: &DataSplit, known: &HashSet<&str>) -> paimon::Result<Option<DataSplit>> {
    let (files, deletions): (Vec<_>, Vec<_>) = split
        .data_files()
        .iter()
        .enumerate()
        .filter(|(_, file)| !known.contains(file.file_name.as_str()))
        .map(|(at, file)| {
            let deletion = split.data_deletion_files().and_then(|d| d.get(at));
            (file.clone(), deletion.cloned().flatten())
        })
        .unzip();
    if files.is_empty() {
        return Ok(None);
    }
    // The builder below would lose both.
    if split.row_ranges().is_some() || split.has_query_auth_rules() {
        let message = "incremental reads of tables with row ranges or access rules".to_owned();
        return Err(paimon::Error::Unsupported { message });
    }
    let mut builder = DataSplit::builder()
        .with_snapshot(split.snapshot_id())
        .with_partition(split.partition().clone())
        .with_bucket(split.bucket())
        .with_bucket_path(split.bucket_path().to_owned())
        .with_total_buckets(split.total_buckets())
        .with_data_files(files)
        .with_raw_convertible(split.raw_convertible());
    if deletions.iter().any(Option::is_some) {
        builder = builder.with_data_deletion_files(deletions);
    }
    builder.build().map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn finish(options: &[(&str, &str)]) -> Result<Option<Between>, KrishivError> {
        let mut seen = BetweenOptions::default();
        for (key, value) in options {
            seen.set(key, value);
        }
        seen.finish(false)
    }

    #[test]
    fn a_copied_zone_file_is_read_when_nothing_names_the_zone() {
        let dir = tempfile::tempdir().unwrap();
        let (copy, named) = (dir.path().join("localtime"), dir.path().join("timezone"));
        std::fs::write(&copy, b"rules").unwrap();
        let read = |tz: Option<&str>| unnamed_zone(tz.map(OsStr::new), &copy, &named);
        assert_eq!(read(None), Some(b"rules".to_vec()));
        assert_eq!(read(Some("")), Some(b"rules".to_vec()));
        assert_eq!(read(Some("UTC")), None);
        for nothing in ["", "\n", "No/Such_Zone\n"] {
            std::fs::write(&named, nothing).unwrap();
            assert_eq!(read(None), Some(b"rules".to_vec()), "{nothing:?}");
        }
        std::fs::write(&named, "Asia/Tokyo\n").unwrap();
        assert_eq!(read(None), None);
    }

    #[test]
    fn a_range_has_two_parts() {
        assert_eq!(two("1,4"), Some(("1", "4")));
        assert_eq!(two("1,4,"), Some(("1", "4")));
        for text in ["a", "1,", ",", "1,2,3"] {
            assert_eq!(two(text), None, "{text}");
        }
    }

    #[test]
    fn times_are_millis_or_dates() {
        assert_eq!(millis("0"), Some(0));
        let day = millis("2020-01-01").unwrap();
        assert_eq!(millis("2020-01-01 00:00:00"), Some(day));
        assert_eq!(millis("2020-01-01T00:00:00.123"), Some(day + 123));
        for text in [
            "x",
            " 5",
            "2020-01-01 00:00:00+02",
            "2020-01-01 10",
            "2020-13-01",
        ] {
            assert_eq!(millis(text), None, "{text}");
        }
    }

    #[test]
    fn a_scan_mode_alone_reads_the_whole_table() {
        assert_eq!(finish(&[(MODE, "delta")]).unwrap(), None);
    }

    #[test]
    fn bad_options_are_refused_with_paimons_words() {
        let cases: [(&[(&str, &str)], &str); 6] = [
            (&[(MODE, "nope")], "Could not parse value 'nope'"),
            (&[(BETWEEN, "a")], "But is: a"),
            (&[(TIMES, "x,y")], "But is: x,y"),
            (
                &[(TIMES, "5,4")],
                "Ending timestamp 4 should be >= starting timestamp 5.",
            ),
            (&[(BETWEEN, "1,2"), (TIMES, "1,2")], "must set only one key"),
            (&[(AUTO_TAG, "t")], "not supported"),
        ];
        for (options, message) in cases {
            let error = finish(options).unwrap_err().to_string();
            assert!(error.contains(message), "{error}");
        }
    }
}
