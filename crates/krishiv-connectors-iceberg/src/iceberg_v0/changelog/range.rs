// SPDX-License-Identifier: Apache-2.0
//! The range of an Iceberg changelog read: the options of Spark's `t.changes`
//! ([`ChangelogOptions`]), the snapshots they name ([`History::resolve`], Java's
//! `SparkChangelogScanBuilder` and `BaseIncrementalScan`) and what those snapshots changed
//! ([`range_changes`], Java's `BaseIncrementalChangelogScan`), read from their own manifests, so
//! that an expired parent is not needed. Goldens: `changelog-view-spark-<version>.json`.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use futures::TryStreamExt;
use iceberg::spec::{Operation, SnapshotRef, TableMetadata};
use krishiv_common::error::{
    KrishivError, KrishivIcebergChangelogDeleteFiles, KrishivIcebergChangelogOption,
};
use krishiv_kernels::text::java_parse_long;

use super::{FileChange, SnapshotChanges, diff, files_at};
use crate::iceberg_v0::scan::{MANIFEST_CONCURRENCY, read_manifest_list};
use crate::iceberg_v0::table::IcebergTable;
use crate::iceberg_v0::validate::read_changes;
use crate::plan::TaskDeletes;
use crate::plan::entry::{EntryStatus, LiveEntry, ManifestContent, ManifestFileEntry};
use crate::plan::snapshot::{format_timestamp_millis, time_travel_error};

const START_ID: &str = "start-snapshot-id";
const END_ID: &str = "end-snapshot-id";
const START_TIME: &str = "start-timestamp";
const END_TIME: &str = "end-timestamp";
/// Krishiv's own: read delete files too, which Spark refuses.
const READ_DELETES: &str = "krishiv.read-delete-files";

fn option_error(message: String) -> KrishivError {
    KrishivIcebergChangelogOption { message }.into()
}

/// The options of a changelog read; the timestamps are milliseconds since the epoch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(in crate::iceberg_v0) struct ChangelogOptions {
    start_id: Option<i64>,
    end_id: Option<i64>,
    start_time: Option<i64>,
    end_time: Option<i64>,
    read_deletes: bool,
}

impl ChangelogOptions {
    /// Reads `options`: names ignore case, the last of two equal names wins, others are ignored.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_CHANGELOG_OPTION` for a value that is not a number (Java's text), both an
    /// id and a timestamp for one end, or a start timestamp not before the end timestamp.
    pub(in crate::iceberg_v0) fn parse<'a>(
        options: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, KrishivError> {
        let given: HashMap<String, &str> = options
            .into_iter()
            .map(|(name, value)| (name.to_ascii_lowercase(), value))
            .collect();
        let number = |name: &str| {
            given
                .get(name)
                .map(|v| {
                    java_parse_long(v)
                        .ok_or_else(|| option_error(format!("For input string: \"{v}\"")))
                })
                .transpose()
        };
        let out = Self {
            start_id: number(START_ID)?,
            end_id: number(END_ID)?,
            start_time: number(START_TIME)?,
            end_time: number(END_TIME)?,
            read_deletes: given
                .get(READ_DELETES)
                .is_some_and(|v| v.eq_ignore_ascii_case("true")),
        };
        for (id, time, id_name, time_name) in [
            (out.start_id, out.start_time, START_ID, START_TIME),
            (out.end_id, out.end_time, END_ID, END_TIME),
        ] {
            if id.is_some() && time.is_some() {
                return Err(option_error(format!(
                    "Cannot set both {id_name} and {time_name} for changelogs"
                )));
            }
        }
        if let (Some(start), Some(end)) = (out.start_time, out.end_time)
            && start >= end
        {
            return Err(option_error(format!(
                "Cannot set {START_TIME} to be greater than {END_TIME} for changelogs"
            )));
        }
        Ok(out)
    }
}

/// The snapshots after `from` (all that are left when `None`) up to and with `to`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Range {
    from: Option<i64>,
    to: i64,
}

#[derive(Debug, Clone, Copy)]
struct Commit {
    id: i64,
    parent: Option<i64>,
    /// Milliseconds since the epoch.
    time: i64,
}

/// What the resolution needs of a table's metadata.
#[derive(Debug, Default)]
struct History {
    current: Option<i64>,
    commits: HashMap<i64, Commit>,
}

impl History {
    fn of(metadata: &TableMetadata) -> Self {
        Self {
            current: metadata.current_snapshot_id(),
            commits: metadata
                .snapshots()
                .map(|s| {
                    let commit = Commit {
                        id: s.snapshot_id(),
                        parent: s.parent_snapshot_id(),
                        time: s.timestamp_ms(),
                    };
                    (commit.id, commit)
                })
                .collect(),
        }
    }

    /// `head` and its ancestors, newest first, up to the first expired one. Bounded by the
    /// snapshot count, so a parent cycle ends.
    fn ancestors(&self, head: Option<i64>) -> impl Iterator<Item = Commit> + '_ {
        let get = |id: Option<i64>| id.and_then(|id| self.commits.get(&id)).copied();
        std::iter::successors(get(head), move |c| get(c.parent)).take(self.commits.len())
    }

    /// The range `options` name, or `None` for a read without rows.
    ///
    /// # Errors
    /// `KRISHIV_TIME_TRAVEL_NOT_FOUND` with Iceberg's texts for an unknown end, a start that is
    /// not the parent of a snapshot up to the end, and a start time before the history left.
    fn resolve(&self, options: &ChangelogOptions) -> Result<Option<Range>, KrishivError> {
        let mut from = options.start_id;
        if let Some(time) = options.start_time {
            let current = self.ancestors(self.current).next();
            if current.is_none_or(|c| time > c.time) {
                return Ok(None);
            }
            from = self.start_at(time)?;
        }
        let mut to = options.end_id;
        if let Some(time) = options.end_time {
            to = self
                .ancestors(self.current)
                .find(|c| c.time <= time)
                .map(|c| c.id);
            // An end before every commit is no end at all once there is a start, as in Java.
            if to == from {
                return Ok(None);
            }
        }
        let to = match to {
            Some(id) if !self.commits.contains_key(&id) => {
                return Err(time_travel_error(format!(
                    "Cannot find the end snapshot: {id}"
                )));
            }
            Some(id) => id,
            None => match self.current {
                Some(id) => id,
                None if from.is_none() => return Ok(None),
                None => {
                    return Err(time_travel_error(
                        "End snapshot is not set and table has no current snapshot".to_owned(),
                    ));
                }
            },
        };
        if let Some(id) = from
            && !self.ancestors(Some(to)).any(|c| c.parent == Some(id))
        {
            return Err(time_travel_error(format!(
                "Starting snapshot (exclusive) {id} is not a parent ancestor of end snapshot {to}"
            )));
        }
        Ok(Some(Range { from, to }))
    }

    /// The exclusive start of a read from `time`, which is not after the current snapshot: the
    /// snapshot committed exactly then, or the parent of the first one after.
    fn start_at(&self, time: i64) -> Result<Option<i64>, KrishivError> {
        let mut oldest: Option<Commit> = None;
        for c in self.ancestors(self.current) {
            if c.time == time {
                return Ok(Some(c.id));
            }
            if c.time < time {
                return Ok(oldest.and_then(|o| o.parent));
            }
            oldest = Some(c);
        }
        match oldest {
            Some(Commit { parent: None, .. }) => Ok(None),
            _ => Err(time_travel_error(format!(
                "Cannot find snapshot older than {}",
                format_timestamp_millis(time)
            ))),
        }
    }
}

/// [`range_changes_up_to`] the current snapshot, for tests.
#[cfg(test)]
pub(in crate::iceberg_v0) async fn range_changes(
    table: &IcebergTable,
    options: &ChangelogOptions,
) -> Result<Vec<SnapshotChanges>, KrishivError> {
    let head = table.table.metadata().current_snapshot_id();
    range_changes_up_to(table, options, head).await
}

/// The changes of the snapshots `options` name, oldest first, without the `replace` ones.
///
/// By default as Spark: a delete manifest in one of the snapshots is refused, and every file
/// comes whole. With `krishiv.read-delete-files` a snapshot that has delete files, or whose
/// parent has, is diffed against its parent as [`super::file_changes`] does.
///
/// The range is resolved as when `head` was the table's current snapshot.
///
/// # Errors
/// The errors of [`History::resolve`]; `KRISHIV_ICEBERG_CHANGELOG_DELETE_FILES`; an expired
/// parent whose deletes are needed; the errors of reading manifests.
pub(super) async fn range_changes_up_to(
    table: &IcebergTable,
    options: &ChangelogOptions,
    head: Option<i64>,
) -> Result<Vec<SnapshotChanges>, KrishivError> {
    let metadata = table.table.metadata();
    let history = History {
        current: head,
        ..History::of(metadata)
    };
    let Some(range) = history.resolve(options)? else {
        return Ok(Vec::new());
    };
    let mut kept: Vec<&SnapshotRef> = history
        .ancestors(Some(range.to))
        .take_while(|c| Some(c.id) != range.from)
        .filter_map(|c| metadata.snapshot_by_id(c.id))
        .filter(|s| s.summary().operation != Operation::Replace)
        .collect();
    kept.reverse();

    // The futures are made up front, so the whole future is `Send` (as `scan.rs`'s plan).
    let reads: Vec<_> = kept.iter().map(|s| manifests(table, s)).collect();
    let lists: Vec<Vec<ManifestFileEntry>> = buffered(reads).try_collect().await?;
    let mut diffed = HashSet::new();
    for (snapshot, list) in kept.iter().zip(&lists) {
        let mut deletes = has_deletes(list);
        if deletes && !options.read_deletes {
            return Err(KrishivIcebergChangelogDeleteFiles {}.into());
        }
        // A snapshot that drops the last delete files has none itself.
        if !deletes
            && options.read_deletes
            && let Some(parent) = snapshot
                .parent_snapshot_id()
                .and_then(|id| metadata.snapshot_by_id(id))
        {
            deletes = has_deletes(&manifests(table, parent).await?);
        }
        if deletes {
            diffed.insert(snapshot.snapshot_id());
        }
    }

    let ids: HashSet<i64> = kept.iter().map(|s| s.snapshot_id()).collect();
    let mut seen = BTreeSet::new();
    let own: Vec<&ManifestFileEntry> = lists
        .iter()
        .flatten()
        .filter(|m| m.content == ManifestContent::Data && ids.contains(&m.added_snapshot_id))
        .filter(|m| seen.insert(m.path.as_str()))
        .collect();
    let (io, max_bytes) = (table.table.file_io(), table.max_metadata_bytes);
    let reads: Vec<_> = own
        .iter()
        .map(|m| read_changes(io, m, false, max_bytes))
        .collect();
    let mut changes: HashMap<i64, Vec<FileChange>> = HashMap::new();
    let mut entries = std::pin::pin!(buffered(reads));
    while let Some(entries) = entries.try_next().await? {
        for entry in entries {
            let LiveEntry::Data(file) = entry else {
                continue;
            };
            let id = file.snapshot_id;
            if !ids.contains(&id) || diffed.contains(&id) {
                continue;
            }
            let (status, file) = (file.status, Arc::new(file));
            let deletes = TaskDeletes::default();
            changes.entry(id).or_default().push(match status {
                EntryStatus::Deleted => FileChange::Removed { file, deletes },
                EntryStatus::Added | EntryStatus::Existing => FileChange::Added { file, deletes },
            });
        }
    }

    let mut out = Vec::with_capacity(kept.len());
    for (ordinal, snapshot) in kept.iter().enumerate() {
        let id = snapshot.snapshot_id();
        let changes = if diffed.contains(&id) {
            let before = match snapshot.parent_snapshot_id() {
                Some(parent) => files_at(table, parent).await?,
                None => super::Files::new(),
            };
            diff(&before, &files_at(table, id).await?)
        } else {
            let mut changes = changes.remove(&id).unwrap_or_default();
            changes.sort_by(|a, b| a.path().cmp(b.path()));
            changes
        };
        out.push(SnapshotChanges {
            snapshot_id: id,
            ordinal,
            changes,
        });
    }
    Ok(out)
}

fn has_deletes(list: &[ManifestFileEntry]) -> bool {
    list.iter().any(|m| m.content == ManifestContent::Deletes)
}

/// `reads` run [`MANIFEST_CONCURRENCY`] at a time, their results in order.
fn buffered<F: Future>(reads: Vec<F>) -> impl futures::Stream<Item = F::Output> {
    use futures::StreamExt;
    futures::stream::iter(reads).buffered(MANIFEST_CONCURRENCY)
}

async fn manifests(
    table: &IcebergTable,
    snapshot: &SnapshotRef,
) -> Result<Vec<ManifestFileEntry>, KrishivError> {
    let metadata = table.table.metadata();
    // The version of a list whose header does not say (as `plan_files`).
    let fallback = if snapshot.sequence_number() == 0 {
        1
    } else {
        metadata.format_version() as u8
    };
    let io = table.table.file_io();
    read_manifest_list(
        io,
        snapshot.manifest_list(),
        fallback,
        table.max_metadata_bytes,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::{ChangelogOptions, Commit, History, Range};

    /// Snapshots `0..n` in a line, committed at 100, 200, ...; `expired` of them are gone.
    fn line(n: i64, expired: i64) -> History {
        let commit = |id| Commit {
            id,
            parent: (id > 0).then(|| id - 1),
            time: (id + 1) * 100,
        };
        History {
            current: (n > 0).then(|| n - 1),
            commits: (expired..n).map(|id| (id, commit(id))).collect(),
        }
    }

    fn resolve(history: &History, options: &[(&str, &str)]) -> Result<Option<Range>, String> {
        ChangelogOptions::parse(options.iter().copied())
            .and_then(|o| history.resolve(&o))
            .map_err(|e| e.to_string())
    }

    #[track_caller]
    fn check(history: &History, options: &[(&str, &str)], want: Option<(Option<i64>, i64)>) {
        let want = want.map(|(from, to)| Range { from, to });
        assert_eq!(resolve(history, options), Ok(want), "{options:?}");
    }

    #[track_caller]
    fn fails(history: &History, options: &[(&str, &str)], text: &str) {
        let e = resolve(history, options).unwrap_err();
        assert!(e.contains(text), "{options:?}: {e}");
    }

    #[test]
    fn ids_and_timestamps_name_a_range_as_in_spark() {
        let h = line(5, 0);
        check(&h, &[], Some((None, 4)));
        check(&h, &[("Start-Snapshot-ID", "0")], Some((Some(0), 4)));
        check(&h, &[("end-snapshot-id", "1")], Some((None, 1)));
        check(&h, &[("start-timestamp", "1")], Some((None, 4)));
        check(&h, &[("start-timestamp", "199")], Some((Some(0), 4)));
        check(&h, &[("start-timestamp", "200")], Some((Some(1), 4)));
        check(&h, &[("start-timestamp", "501")], None);
        check(&h, &[("end-timestamp", "1")], None);
        check(&h, &[("end-timestamp", "200")], Some((None, 1)));
        check(&h, &[("end-timestamp", "299")], Some((None, 1)));
        let both = [("start-timestamp", "100"), ("end-timestamp", "300")];
        check(&h, &both, Some((Some(0), 2)));
        let same = [("start-timestamp", "200"), ("end-timestamp", "201")];
        check(&h, &same, None);
        let no_end = [("start-snapshot-id", "2"), ("end-timestamp", "1")];
        check(&h, &no_end, Some((Some(2), 4)));
        let twice = [("end-snapshot-id", "x"), ("END-SNAPSHOT-ID", "3")];
        check(&h, &twice, Some((None, 3)));
        check(&h, &[("snapshot-id", "x")], Some((None, 4)));
    }

    #[test]
    fn a_range_that_does_not_exist_has_icebergs_text() {
        let h = line(5, 0);
        let not_parent = |a: i64, b: i64| {
            format!(
                "Starting snapshot (exclusive) {a} is not a parent ancestor of end snapshot {b}"
            )
        };
        fails(&h, &[("start-snapshot-id", "42")], &not_parent(42, 4));
        let same = [("start-snapshot-id", "1"), ("end-snapshot-id", "1")];
        fails(&h, &same, &not_parent(1, 1));
        let turned = [("start-snapshot-id", "2"), ("end-snapshot-id", "1")];
        fails(&h, &turned, &not_parent(2, 1));
        // A commit exactly at the start is left out, and here it is the last one.
        fails(&h, &[("start-timestamp", "500")], &not_parent(4, 4));
        let end = "Cannot find the end snapshot: 42";
        fails(&h, &[("end-snapshot-id", "42")], end);
    }

    #[test]
    fn options_that_do_not_go_together_are_refused() {
        let h = line(5, 0);
        for end in ["start", "end"] {
            let (id, time) = (format!("{end}-snapshot-id"), format!("{end}-timestamp"));
            let text = format!("Cannot set both {id} and {time} for changelogs");
            fails(&h, &[(&id, "0"), (&time, "100")], &text);
        }
        let same = [("start-timestamp", "200"), ("end-timestamp", "200")];
        let text = "Cannot set start-timestamp to be greater than end-timestamp for changelogs";
        fails(&h, &same, text);
        let text = "For input string: \"x\"";
        fails(&h, &[("start-snapshot-id", "x")], text);
        let e = ChangelogOptions::parse([("start-snapshot-id", "x")]).unwrap_err();
        let class = krishiv_common::error::ErrorClass::KrishivIcebergChangelogOption;
        assert_eq!(e.error_class(), class);
    }

    #[test]
    fn an_expired_history_starts_at_the_oldest_snapshot_left() {
        let h = line(4, 2);
        check(&h, &[], Some((None, 3)));
        check(&h, &[("start-snapshot-id", "1")], Some((Some(1), 3)));
        let text = "Starting snapshot (exclusive) 0 is not a parent ancestor of end snapshot 3";
        fails(&h, &[("start-snapshot-id", "0")], text);
        let text = "Cannot find snapshot older than 1970-01-01T00:00:00.299+00:00";
        fails(&h, &[("start-timestamp", "299")], text);
        check(&h, &[("start-timestamp", "300")], Some((Some(2), 3)));
    }

    #[test]
    fn a_table_without_snapshots() {
        let h = line(0, 0);
        check(&h, &[], None);
        check(&h, &[("start-timestamp", "1")], None);
        let text = "End snapshot is not set and table has no current snapshot";
        fails(&h, &[("start-snapshot-id", "1")], text);
    }

    /// The history of the table a golden probe read, from the name of its view. The probes'
    /// tables have their snapshots in a line, but for `br`: a branch with one snapshot of its own.
    fn probed(view: &str) -> Option<History> {
        match view {
            "`t_changes`" => Some(line(5, 0)),
            "`mor_changes`" => Some(line(4, 0)),
            "`expired_changes`" => Some(line(4, 2)),
            "`empty_changes`" => Some(line(0, 0)),
            "`br_changes`" => {
                let mut history = line(3, 0);
                history.commits.get_mut(&2)?.parent = Some(0);
                Some(history)
            }
            _ => None,
        }
    }

    /// `text` with the golden's `{sN}` as `N`, and `{tN}`, `{tN-1}` and `{tN+1}` as `line`'s times.
    fn filled(text: &str) -> String {
        let mut text = text.to_owned();
        for id in 0..5_i64 {
            let time = (id + 1) * 100;
            text = text
                .replace(&format!("{{s{id}}}"), &id.to_string())
                .replace(&format!("{{t{id}}}"), &time.to_string())
                .replace(&format!("{{t{id}-1}}"), &(time - 1).to_string())
                .replace(&format!("{{t{id}+1}}"), &(time + 1).to_string());
        }
        text
    }

    /// The options of a probe whose only argument is `options => map('k', 'v', ..)`, or that has none.
    fn map_options(args: &str) -> Option<Vec<(String, String)>> {
        if args.is_empty() {
            return Some(Vec::new());
        }
        let list = args.strip_prefix("options => map(")?.strip_suffix(')')?;
        let quoted = |s: &str| Some(filled(s.strip_prefix('\'')?.strip_suffix('\'')?));
        let parts: Vec<String> = list.split(", ").map(quoted).collect::<Option<_>>()?;
        Some(
            parts
                .as_chunks::<2>()
                .0
                .iter()
                .map(|[key, value]| (key.clone(), value.clone()))
                .collect(),
        )
    }

    /// Every probe of `gen_iceberg_changelog_view_goldens.py` that only sets read options: the
    /// snapshots Spark read with their ordinals, or its error text.
    #[test]
    fn option_probes_match_spark() {
        // Raised from the manifests, after the range is known.
        let from_files = ["mor_all", "mor_after_delete"];
        // Refused with Iceberg on Spark 3.5 and 4.0, ignored on 4.1, which Krishiv follows.
        let ignored = [
            "option_snapshot-id",
            "option_as-of-timestamp",
            "option_branch",
            "option_tag",
        ];
        for version in ["3.5.9", "4.0.0", "4.1.0"] {
            let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
                "../../tests/fixtures/iceberg-1.12.0/changelog-view-spark-{version}.json"
            ));
            let golden: serde_json::Map<String, serde_json::Value> =
                serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            let mut replayed = 0;
            for (name, probe) in &golden {
                let Some(options) = probe["args"].as_str().and_then(map_options) else {
                    continue;
                };
                // Which of two spellings of an option counts is the session's to decide, and its test's to check.
                if name.starts_with("option_twice_")
                    || from_files.contains(&name.as_str())
                    || (version != "4.1.0" && ignored.contains(&name.as_str()))
                {
                    continue;
                }
                let Some(history) = probe["returned"][0][0].as_str().and_then(probed) else {
                    continue;
                };
                let options: Vec<(&str, &str)> = options
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                let got = resolve(&history, &options);
                replayed += 1;
                if let Some(error) = probe.get("read_error") {
                    let text = filled(error["message"].as_str().unwrap());
                    let text = text.split("{time}").next().unwrap();
                    let e = got.unwrap_err();
                    assert!(e.contains(text), "{version} {name}: {e}");
                    continue;
                }
                let mut read: Vec<i64> = got.unwrap().map_or_else(Vec::new, |range| {
                    history
                        .ancestors(Some(range.to))
                        .map(|c| c.id)
                        .take_while(|&id| Some(id) != range.from)
                        .collect()
                });
                read.reverse();
                let read: Vec<(i64, i64)> = (0..).zip(read).collect();
                let mut want: Vec<(i64, i64)> = probe["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| {
                        let row = row.as_array().unwrap();
                        let cell = |back: usize| row[row.len() - back].as_i64().unwrap();
                        (cell(2), cell(1))
                    })
                    .collect();
                want.sort_unstable();
                want.dedup();
                assert_eq!(read, want, "{version} {name}");
            }
            let want = if version == "4.1.0" { 34 } else { 30 };
            assert_eq!(replayed, want, "{version}: probes replayed");
        }
    }
}
