// SPDX-License-Identifier: Apache-2.0
//! Commit validation (P3-T027, PR-36b; design note
//! `P3-T026-T027-iceberg-scan-and-commit.md` §7.3 steps 2 and 3), as
//! apache-iceberg 1.12.0's `MergingSnapshotProducer` validates: run by the
//! commit loop (`commit.rs`) on every rebase, after the own-key search and
//! before the next attempt is built.
//!
//! - **The walk** ([`walk`], step 2): from the refreshed head Sn of the
//!   written branch back along parent ids to S0, the snapshot the write
//!   started from (`SnapshotUtil.ancestorsBetween`, `SnapshotUtil.java:210-223`).
//!   A walk that does not end at S0's child (a rollback, a replaced branch, an
//!   expired S0) is a conflict with Java's text ("Cannot determine history
//!   between starting snapshot ...", `MergingSnapshotProducer.java:992-996`);
//!   S0 = none (an empty table when the write started) walks the whole chain.
//!   More than `krishiv.iceberg.commit.maxIntervening` snapshots (default
//!   1,000) is a conflict too, never a partial validation.
//! - **History** ([`read_history`], Java's `validationHistory`,
//!   `MergingSnapshotProducer.java:957-1000`): for each intervening snapshot
//!   whose `operation` some enabled check looks at, only the manifests it added
//!   (`added_snapshot_id` = that snapshot) of the content the checks need, read
//!   with the spec's inheritance; within them `ADDED` and `DELETED` entries.
//!   `EXISTING` entries (a foreign merged manifest) are not changes (R:S4),
//!   and the data and DV checks keep only entries whose snapshot id is one of
//!   the intervening snapshots of their own operations. The exception is the
//!   added delete files check, which reads delete manifests as Java's
//!   `DeleteFileIndex` does (`.liveEntries()`, `DeleteFileIndex.java:504`,
//!   `:668`): every live entry, `ADDED` or `EXISTING`, whichever snapshot
//!   added the file, filtered by data sequence number only.
//! - **The checks** ([`check`], step 3), each over the conflict filter (`None`
//!   matches everything) through [`Pruner`] in [`PruneOptions::conservative`]:
//!   every unknown is a match (a missing or undecodable bound, an unknown
//!   transform, a spec or column the filter cannot be projected onto, missing
//!   counts). Here pruning is the correctness mechanism: a wrong "cannot
//!   match" is a lost update (R:S11). An equality delete file is judged by
//!   the metrics of its `equality_ids` columns only: it deletes every row
//!   whose key matches, whatever its other columns, so a full-row delete's
//!   metrics on another column say nothing about the rows it deletes
//!   (review finding 2). Position deletes' `row` metrics describe the deleted
//!   rows and are used.
//!
//! | Check | Operations (`MergingSnapshotProducer.java:73-85`) | Java |
//! |---|---|---|
//! | added data files matching the filter (serializable only) | `append`, `overwrite` | `validateAddedDataFiles`, `:363-440` |
//! | added delete files matching the filter, data sequence number above S0's | `overwrite`, `delete` | `validateNoNewDeleteFiles`, `:534-640`; `DeleteFileIndex.java:489-504` |
//! | an added DV for a data file this write writes a DV for | `overwrite`, `delete`, `replace` | `validateAddedDVs`, `:869-955` |
//! | a data file this write removes or references removed | `overwrite`, `replace`, `delete` (`delete` skipped for references when asked) | `validateDataFilesExist`, `:817-860` |
//! | a delete file added that applies to a data file this write replaces | `overwrite`, `delete` | `validateNoNewDeletesForDataFiles`, `:519-559` |
//! | a data file matching the filter (or of the partitions) removed | `overwrite`, `replace`, `delete` | `validateDeletedDataFiles`, `:680-771` |
//!
//! INSERT OVERWRITE (PR-36b part 2b, `overwrite.rs`) sets an explicit start
//! ([`Validation::start`]: `validate-from-snapshot-id`, or the whole history)
//! validated on every attempt, the first included, and for a
//! `ReplacePartitions` a [`PartitionSet`] as the scope instead of the filter
//! (Java's `PartitionSet` overloads: membership by spec id and tuple, and
//! their "matching partitions %s" texts).
//!
//! A check that fires names the intervening snapshot that held the file, the
//! check and Java's message text; the loop turns it into
//! `KRISHIV_ICEBERG_COMMIT_CONFLICT`. The checks run in the table's order and
//! the first that fires is reported, as Java throws at the first failure.
//!
//! Divergences, all toward refusal: the path checks ignore the conflict
//! filter (Java's `validateDataFilesExist` also applies it, `:842`), as a
//! file this write depends on conflicts whatever its rows; the checks run in
//! one fixed order (only which message is reported can differ; unit 2 should
//! follow each operation's Java order, `BaseRowDelta` runs
//! `validateDataFilesExist` first); an equality delete is not pruned by
//! metrics of columns outside `equality_ids` (Java probably prunes it by all
//! of them through `ManifestReader`'s row filter; unverified).
//!
//! Open items (review of unit 1, not changed here):
//! - **Filter binding (finding 3, Java parity):** the conflict filter is
//!   bound by name to Sn's current schema ([`Judge::of`]), as Java binds it
//!   to the refreshed table. A rename between S0 and Sn (say `a` and `b`
//!   swapped) would bind a filter written against S0's names to other field
//!   ids and prune a file that matches: a false "no conflict". A row-level
//!   statement therefore drops its filter under a head whose current schema
//!   is not the one it was planned with ([`Validation::planned_schema_id`]);
//!   Java keeps it. `INSERT OVERWRITE` keeps Java's binding.
//! - **The CoW check set (finding 4), settled in part 2a:** Java's
//!   `BaseOverwriteFiles.validate` with Spark's CoW (no row filter,
//!   `BaseOverwriteFiles.java:136-179`, notes-36b2 §1 and §6) runs
//!   `validateAddedDataFiles` (serializable) and
//!   `validateNoNewDeletesForDataFiles` over the files the write removes
//!   ([`Checks::new_deletes_for_replaced`]); `row_level.rs` asks for exactly
//!   those, and the removed files' existence comes from the filter's
//!   `failMissingDeletePaths` (`filter.rs`).
//! - **New deletes of replaced files ignore the filter** (a divergence): Java
//!   passes its conflict detection filter into
//!   `validateNoNewDeletesForDataFiles` (1.10.0), so a concurrent equality
//!   delete whose metrics exclude the condition is skipped, and the rows it
//!   deletes come back in the replacement, which has a newer sequence number.
//!   Krishiv judges every new delete against the replaced files.
//! - **Message texts (findings 8, 9), unverified:** "Missing required files
//!   to delete: ..." joins with `", "`, where Java's `ManifestFilterManager`
//!   may join with `","` (`Joiner.on(",")`, recalled); the DV description in
//!   the "concurrently added DV" message follows `ContentFileUtil.dvDesc`'s
//!   recalled shape. Neither source was read.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use iceberg::io::FileIO;
use iceberg::spec::{FormatVersion, Operation, SchemaRef, Snapshot, TableMetadata};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::mv_table::{SINK_WRITER, SinkFence, SinkLineage, SinkMark, StoredWriter};
use krishiv_io::PushdownExpr;

use super::filter::{PartitionKey, partition_key};
use super::manifest_read::read_manifest;
use super::scan::{
    parse_manifest, partition_specs, read_manifest_list, schema_fields, snapshot_refs,
};
use crate::plan::entry::{
    ContentFile, ContentKind, DataFileEntry, DeleteFileEntry, DeleteKind, EntryStatus, LiveEntry,
    ManifestContent, ManifestFileEntry, inherit_changes,
};
use crate::plan::metrics::WriterMetrics;
use crate::plan::prune::{PruneOptions, Pruner};
use crate::plan::types::{PartitionSpecs, SchemaField};

/// `krishiv.iceberg.commit.maxIntervening`'s default.
pub(crate) const DEFAULT_MAX_INTERVENING: usize = 1_000;

/// Check names, as the conflict error names them.
pub(crate) const CHECK_HISTORY: &str = "history";
/// An added file another commit added too.
pub(crate) const CHECK_DUPLICATE: &str = "duplicate data files";
/// See [`CHECK_HISTORY`].
pub(crate) const CHECK_ADDED_DATA: &str = "added data files";
/// See [`CHECK_HISTORY`].
pub(crate) const CHECK_ADDED_DELETES: &str = "added delete files";
/// See [`CHECK_HISTORY`].
pub(crate) const CHECK_ADDED_DVS: &str = "added DVs";
/// See [`CHECK_HISTORY`].
pub(crate) const CHECK_REMOVED: &str = "removed data files";
/// See [`CHECK_HISTORY`].
pub(crate) const CHECK_DELETED_DATA: &str = "deleted data files";
/// See [`CHECK_HISTORY`].
pub(crate) const CHECK_NEW_DELETES: &str = "new deletes for replaced data files";

/// `data is only added in "append" and "overwrite" operations`
/// (`VALIDATE_ADDED_FILES_OPERATIONS`).
const ADDED_FILES_OPS: &[Operation] = &[Operation::Append, Operation::Overwrite];
/// `VALIDATE_DATA_FILES_EXIST_OPERATIONS`.
const FILES_EXIST_OPS: &[Operation] =
    &[Operation::Overwrite, Operation::Replace, Operation::Delete];
/// `VALIDATE_DATA_FILES_EXIST_SKIP_DELETE_OPERATIONS`.
const FILES_EXIST_SKIP_DELETE_OPS: &[Operation] = &[Operation::Overwrite, Operation::Replace];
/// `VALIDATE_ADDED_DELETE_FILES_OPERATIONS`.
const ADDED_DELETES_OPS: &[Operation] = &[Operation::Overwrite, Operation::Delete];
/// `VALIDATE_ADDED_DVS_OPERATIONS`.
const ADDED_DVS_OPS: &[Operation] = &[Operation::Overwrite, Operation::Delete, Operation::Replace];

/// The isolation level of a write (`write.{delete,update,merge}.isolation-level`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Isolation {
    /// Every check the operation asks for.
    #[default]
    Serializable,
    /// Concurrently added data files are not a conflict (design note §7.3's
    /// table: no "added data files" check).
    Snapshot,
}

/// Which checks an operation asks for (design note §7.3's statement table).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent checks, as Java's validate calls"
)]
pub(crate) struct Checks {
    /// Data files added matching the filter (serializable only).
    pub(crate) added_data_files: bool,
    /// Delete files added matching the filter.
    pub(crate) added_delete_files: bool,
    /// A DV added for a data file in [`Validation::dvs_for`].
    pub(crate) added_dvs: bool,
    /// A file of [`Validation::removes`] or [`Validation::references`]
    /// removed.
    pub(crate) removed_data_files: bool,
    /// A delete file added that applies to a data file of
    /// [`Validation::replaced`] (Java's `validateNoNewDeletesForDataFiles`).
    pub(crate) new_deletes_for_replaced: bool,
    /// A data file matching the filter (or of [`Validation::partitions`])
    /// removed (Java's `validateDeletedDataFiles`; INSERT OVERWRITE).
    pub(crate) deleted_data_files: bool,
    /// Only the walk itself: the planned snapshot must still be in the
    /// branch's history (a rollback below it is a conflict). Reads no
    /// manifest.
    pub(crate) history: bool,
}

/// Java's `PartitionSet`: the conflict scope of a `ReplacePartitions`
/// (instead of a filter), each partition by spec id and tuple.
#[derive(Debug, Clone, Default)]
pub(crate) struct PartitionSet {
    /// The partitions.
    pub(crate) keys: HashSet<PartitionKey>,
    /// As the messages print it (Java's `PartitionSet.toString`; Krishiv
    /// prints the partition paths, unverified).
    pub(crate) text: String,
}

/// The newest mark of a stream sink that it has seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SeenMark {
    epoch: u64,
    snapshot: i64,
    sequence: i64,
}

/// What a running stream sink has seen of the table's history, for when its snapshots expire:
/// which snapshots were made on top of the sink's newest mark. That never changes.
#[derive(Debug, Clone, Default)]
pub(crate) struct SeenHistory {
    marked: Option<SeenMark>,
    /// Each snapshot that the table had or named as a parent when the sink looked last, and
    /// whether it is the one with the mark or above it (`None`: not known).
    above: HashMap<i64, Option<bool>>,
}

impl SeenHistory {
    /// `self` with what `m` shows.
    pub(crate) fn with(&self, m: &TableMetadata, branch: &str, mark: &SinkMark) -> Self {
        let mark_of = |s: &Snapshot| {
            let (of, epoch) = marked(&s.summary().additional_properties)?;
            (of == *mark).then(|| SeenMark {
                epoch,
                snapshot: s.snapshot_id(),
                sequence: s.sequence_number(),
            })
        };
        let on_branch = ref_history(m, branch)
            .into_iter()
            .find_map(|id| mark_of(m.snapshot_by_id(id)?));
        // A lower epoch is what a rollback left: the lost mark is the one to look for. One that
        // the branch never showed counts too, when a rollback came before the sink looked.
        let mut newest = self.marked;
        if let Some(found) = on_branch
            && newest.is_none_or(|seen| found.epoch >= seen.epoch)
        {
            newest = Some(found);
        }
        for found in m.snapshots().filter_map(|s| mark_of(s)) {
            if newest.is_none_or(|seen| found.epoch > seen.epoch) {
                newest = Some(found);
            }
        }
        let same = newest.map(|n| n.snapshot) == self.marked.map(|n| n.snapshot);
        let before = |id: i64| {
            let known = *self.above.get(&id)?;
            if same {
                return known;
            }
            // The mark is newer than each snapshot that the sink saw without it.
            newest
                .is_some_and(|n| !self.above.contains_key(&n.snapshot))
                .then_some(false)
        };
        let above = newest.map_or_else(
            || {
                let named = m.snapshots().filter_map(|s| s.parent_snapshot_id());
                let ids = m.snapshots().map(|s| s.snapshot_id()).chain(named);
                ids.map(|id| (id, None)).collect()
            },
            |newest| above_mark(m, newest, before),
        );
        Self {
            marked: newest,
            above,
        }
    }

    /// Whether the newest mark, and that of any later epoch, is certainly not below `head`.
    ///
    /// A later one that the sink never saw is not below it either. It was made after the newest
    /// mark that the sink saw, and a snapshot known not to be above that one is older than it, or
    /// was seen, without a later mark, down to an older one or to the start of its history.
    fn lost(&self, head: Option<i64>) -> bool {
        head.is_some_and(|id| self.above.get(&id) == Some(&Some(false)))
    }

    /// How many snapshots are held.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.above.len()
    }
}

/// Whether each snapshot of `m`, and each that one names as its parent, is the one with the mark
/// or above it. `before` is what was known of a snapshot.
fn above_mark(
    m: &TableMetadata,
    newest: SeenMark,
    before: impl Fn(i64) -> Option<bool>,
) -> HashMap<i64, Option<bool>> {
    // What is below the mark is not above it.
    let mut above: HashMap<i64, Option<bool>> = ancestry(m, Some(newest.snapshot))
        .into_iter()
        .map(|id| (id, Some(id == newest.snapshot)))
        .collect();
    let numbers = SequenceNumbers::of(m);
    for s in m.snapshots() {
        // From `s` down to the first snapshot with an answer, which is then the answer for all.
        let (mut path, mut on_path) = (Vec::new(), HashSet::new());
        let mut next = Some(s.snapshot_id());
        let answer = loop {
            let Some(id) = next else {
                break Some(false);
            };
            if let Some(known) = above.get(&id) {
                break known.or_else(|| path.iter().find_map(|id| before(*id)));
            }
            if !on_path.insert(id) {
                break None;
            }
            path.push(id);
            let Some(s) = m.snapshot_by_id(id) else {
                let not_below = || numbers.not_below(newest.sequence, id).then_some(false);
                break path.iter().find_map(|id| before(*id)).or_else(not_below);
            };
            next = s.parent_snapshot_id();
        };
        above.extend(path.into_iter().map(|id| (id, answer)));
    }
    above
}

/// The sequence numbers of a table's snapshots, as a proof of what is not below an expired one.
struct SequenceNumbers {
    taken: HashSet<i64>,
    /// For each parent, the lowest number of a snapshot made on top of it.
    first_child: HashMap<i64, i64>,
}

impl SequenceNumbers {
    fn of(m: &TableMetadata) -> Self {
        let mut first_child = HashMap::new();
        for s in m.snapshots() {
            if let Some(parent) = s.parent_snapshot_id() {
                let first = first_child.entry(parent).or_insert(i64::MAX);
                *first = s.sequence_number().min(*first);
            }
        }
        Self {
            taken: m.snapshots().map(|s| s.sequence_number()).collect(),
            first_child,
        }
    }

    /// Whether a snapshot with the number `own` is certainly not below `expired`, another one. An
    /// expired snapshot is older than each one made on top of it, so the first of them bounds its
    /// number. That number is between that one's and `own` if the snapshot is below it, and no
    /// snapshot of the table has it.
    fn not_below(&self, own: i64, expired: i64) -> bool {
        self.first_child.get(&expired).is_some_and(|end| {
            // Number 0 is of every snapshot of format version 1, also after an upgrade: no proof.
            own > *end || (own > 0 && (own + 1..*end).all(|number| self.taken.contains(&number)))
        })
    }
}

/// A stream sink's mark on a branch, as a group of the sink is decided by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeldMark {
    /// The newest epoch whose mark the branch must hold.
    pub(crate) committed_through: Option<u64>,
    /// The epoch of the newest mark.
    pub(crate) epoch: Option<u64>,
    /// Whether the mark of `committed_through` is certainly lost: the branch was put back to an
    /// older snapshot.
    pub(crate) rolled_back: bool,
}

impl HeldMark {
    /// Reads `mark` on `branch` of `m`, by a sink that has seen `seen`.
    ///
    /// A mark below `committed_through` is a loss when the history is complete down to it, or to
    /// its first snapshot when there is none. A history that ends at an expired snapshot says
    /// nothing by itself: the mark may have been below. It is a loss all the same when a snapshot
    /// with a mark is still in the table off that history and cannot be below the gap: it is
    /// newer by its sequence number than a snapshot made on top of the expired one, on whatever
    /// branch, no expired snapshot fits between it and the first of those, or it was made on top
    /// of a snapshot of that history, the expired one at its end included. Any other may be below
    /// the gap, kept by a tag. Timestamps say nothing: a snapshot may be older than its parent by
    /// the clock. So in format version 1, without sequence numbers, only the parents show a loss.
    ///
    /// A sink that has seen the mark also knows which snapshots were made on top of it, after they
    /// and the mark expired too ([`SeenHistory`]): it is lost when the branch's head was not. An
    /// older mark than that of `committed_through` shows the same.
    pub(crate) fn on(
        m: &TableMetadata,
        branch: &str,
        mark: &SinkMark,
        committed_through: Option<u64>,
        seen: &SeenHistory,
    ) -> Self {
        let history = ref_history(m, branch);
        let line: HashSet<i64> = history.iter().copied().collect();
        let left_line = |id: i64| ancestry(m, Some(id)).iter().any(|id| line.contains(id));
        let epoch_of = |s: &Snapshot| {
            let (of, epoch) = marked(&s.summary().additional_properties)?;
            (of == *mark).then_some(epoch)
        };
        let known: Vec<&Snapshot> = history
            .iter()
            .filter_map(|id| m.snapshot_by_id(*id).map(AsRef::as_ref))
            .collect();
        let epoch = known.iter().find_map(|s| epoch_of(s));
        let numbers = SequenceNumbers::of(m);
        let above_gap = |s: &Snapshot, oldest: &Snapshot| {
            oldest
                .parent_snapshot_id()
                .is_some_and(|gap| numbers.not_below(s.sequence_number(), gap))
        };
        let rolled_back = committed_through.is_some_and(|c| epoch < Some(c))
            && (epoch.is_some()
                || known.len() == history.len()
                || seen.with(m, branch, mark).lost(history.first().copied())
                || known.last().is_none_or(|oldest| {
                    m.snapshots().any(|s| {
                        !line.contains(&s.snapshot_id())
                            && epoch_of(s).is_some()
                            && (above_gap(s, oldest) || left_line(s.snapshot_id()))
                    })
                }));
        Self {
            committed_through,
            epoch,
            rolled_back,
        }
    }
}

/// What one write validates on a rebase.
#[derive(Debug, Clone)]
pub(crate) struct Validation {
    /// The checks asked for.
    pub(crate) checks: Checks,
    /// The isolation level.
    pub(crate) isolation: Isolation,
    /// The conflict filter, in the table schema's names (`None`: every row).
    pub(crate) filter: Option<PushdownExpr>,
    /// The filter as the error message shows it (Java prints its
    /// `Expression`; `true` for none).
    pub(crate) filter_text: String,
    /// The current schema id of the metadata the statement resolved [`Self::filter`]'s names with. Under a head with
    /// another current schema a name may mean another column, so the filter then counts as none: every row
    /// ([`Self::under`]). `None`: the filter always holds.
    pub(crate) planned_schema_id: Option<i32>,
    /// Data files this write adds that no intervening commit may have added too
    /// (`add_files` with `check_duplicate_files`, whose check read S0 only).
    pub(crate) adds: BTreeSet<String>,
    /// Data files this write removes (CoW's rewritten files, `RewriteFiles`).
    pub(crate) removes: BTreeSet<String>,
    /// Data files this write's deletes reference (position deletes, DVs).
    pub(crate) references: BTreeSet<String>,
    /// `validateDataFilesExist(skipDeletes)`: snapshots of operation `delete`
    /// do not count for [`Self::references`] (MoR DELETE).
    pub(crate) references_skip_deletes: bool,
    /// The data files this write writes a DV for.
    pub(crate) dvs_for: BTreeSet<String>,
    /// The data files this write replaces, as planned (CoW's rewritten
    /// files), for [`Checks::new_deletes_for_replaced`].
    pub(crate) replaced: Vec<DataFileEntry>,
    /// [`Checks::new_deletes_for_replaced`] looks at position deletes and
    /// DVs only (Java's `ignoreEqualityDeletes`): the replacing files keep
    /// S0's data sequence number, so a newer equality delete still applies.
    pub(crate) ignore_equality_deletes: bool,
    /// `krishiv.iceberg.commit.maxIntervening`.
    pub(crate) max_intervening: usize,
    /// Where validation starts, overriding the write's base (S0) and run
    /// on **every** attempt, the first included (Java's
    /// `validateFromSnapshot`, set by INSERT OVERWRITE's
    /// `validate-from-snapshot-id`; `Some(None)`: the whole history, Java's
    /// null starting snapshot). `None`: S0, on every rebase.
    pub(crate) start: Option<Option<i64>>,
    /// The conflict scope as partitions (a `ReplacePartitions`); the filter
    /// is then unused.
    pub(crate) partitions: Option<PartitionSet>,
    /// Appended to the message of a check that fires.
    pub(crate) hint: Option<String>,
    /// An MV full-refresh overwrite (design `0.4-M3-lake-mvs.md` §2.5, r7 F1): a rebase onto a
    /// head whose schema has a `required` field (but a map key) is a conflict, so a user's
    /// `SET NOT NULL` that lands during the commit is refused, never reverted by the overwrite's
    /// schema.
    pub(crate) no_required_fields: bool,
    /// An MV append or MERGE (review of #1402, `mv_sink.rs:283`): the current schema id its
    /// rows were staged under; a rebase onto a base with another current schema is a conflict
    /// (the files carry the old field ids), and the sink's next check sees the change.
    pub(crate) staged_schema_id: Option<i32>,
    /// An MV sink's commit (design `0.4-M3-lake-mvs.md` §3.2 step 5): the sink's mark and the
    /// epoch `c` it commits. A snapshot after S0 carrying the mark is the sink's own: below `c`
    /// it is left out of the history, so no data check fires on it (a replay of an earlier
    /// group that landed first); at `c` or above the commit loop's own-key search takes it as
    /// this write already in the table (`commit.rs`).
    pub(crate) own_mark: Option<(SinkMark, u64)>,
    /// An MV MERGE (design §3.2 step 5): the sink's own snapshot below `c` after the start is a
    /// conflict, not skipped, because the MERGE resolved its positions at the old head and an
    /// own group that landed since (an unknown outcome landing late, §4.1) may have deleted
    /// rows of the same files. The commit loop's caller then checks again and resolves on the
    /// new head. An append resolves nothing and leaves it off.
    pub(crate) own_conflicts: bool,
    /// What the write removes was derived from its base snapshot and may be wrong for any other (the dangling deletes
    /// of a rewrite): a rebase onto another head is a conflict, and the caller derives it again.
    pub(crate) pinned_head: bool,
    /// A merge-on-read statement (design `0.4-iceberg-merge-on-read.md` §5): the table is loaded and checked against
    /// S0 before the first attempt too, and any change of the format version since is a conflict, so that no
    /// attempt is built for a version the table no longer has.
    pub(crate) load_first: bool,
    /// The writer of a streaming sink's commit (commit protocol §7.2 "The writer in the mark"):
    /// the sink's newest commit on the branch must be of its lineage
    /// ([`Self::admit_writer`]).
    pub(crate) writer: Option<SinkLineage>,
    /// A picked snapshot (`maintenance/cherrypick.rs`): checked against each rebase's metadata
    /// in place of the checks above.
    pub(crate) cherry_pick: Option<super::maintenance::cherrypick::Pick>,
    /// The writer token and generation of a stream sink's commit, checked against the table
    /// property of its scope on every attempt's base ([`Self::admit_fence`]). `None`: no check.
    pub(crate) fence: Option<SinkFence>,
    /// What a stream sink's commit decided from its mark on the base. A rebase onto a table that
    /// holds another mark, or has lost one since, is a conflict ([`Self::decision_changed`]), and
    /// the caller decides again.
    pub(crate) decided_from: Option<(HeldMark, Arc<SeenHistory>)>,
    /// A restore: the snapshot put back and its schema, which every attempt's base must be able
    /// to take ([`Self::admit_layout`]).
    pub(crate) restoring: Option<(i64, SchemaRef)>,
}

impl Default for Validation {
    fn default() -> Self {
        Self::none()
    }
}

impl Validation {
    /// Nothing to validate (an append): the loop skips the walk.
    pub(crate) fn none() -> Self {
        Self {
            checks: Checks::default(),
            isolation: Isolation::default(),
            filter: None,
            filter_text: "true".to_owned(),
            planned_schema_id: None,
            adds: BTreeSet::new(),
            removes: BTreeSet::new(),
            references: BTreeSet::new(),
            references_skip_deletes: false,
            dvs_for: BTreeSet::new(),
            replaced: Vec::new(),
            ignore_equality_deletes: false,
            max_intervening: DEFAULT_MAX_INTERVENING,
            start: None,
            partitions: None,
            hint: None,
            no_required_fields: false,
            staged_schema_id: None,
            own_mark: None,
            own_conflicts: false,
            pinned_head: false,
            load_first: false,
            writer: None,
            cherry_pick: None,
            fence: None,
            decided_from: None,
            restoring: None,
        }
    }

    /// Whether the sink's mark on `branch` of `m` is no longer what the write was decided from.
    pub(super) fn decision_changed(&self, m: &TableMetadata, branch: &str) -> bool {
        match (&self.own_mark, &self.decided_from) {
            (Some((mark, _)), Some((from, seen))) => {
                HeldMark::on(m, branch, mark, from.committed_through, seen) != *from
            }
            _ => false,
        }
    }

    /// Refuses a restore onto `m` when its default partitioning or write order uses a column
    /// the restored schema lacks: the table's metadata would name a column that is not there.
    pub(super) fn admit_layout(&self, m: &TableMetadata, table: &str) -> Result<(), KrishivError> {
        let Some((target, schema)) = &self.restoring else {
            return Ok(());
        };
        let partition = m.default_partition_spec().fields().iter();
        let sort = m.default_sort_order().fields.iter();
        let lost = partition
            .map(|f| f.source_id)
            .chain(sort.map(|f| f.source_id))
            .find(|id| schema.field_by_id(*id).is_none());
        let Some(id) = lost else {
            return Ok(());
        };
        Err(KrishivUnsupportedFeature {
            feature: format!(
                "restoring the Iceberg table {table} to snapshot {target}: its partitioning or \
                 write order uses the column with id {id}, which was added later"
            ),
        }
        .into())
    }

    /// The checks under a head whose current schema is `schema_id`: without the filter when the statement was planned
    /// under another schema ([`Self::planned_schema_id`]).
    pub(super) fn under(&self, schema_id: i32) -> Cow<'_, Self> {
        if self.filter.is_none() || self.planned_schema_id.is_none_or(|id| id == schema_id) {
            return Cow::Borrowed(self);
        }
        Cow::Owned(Self {
            filter: None,
            filter_text: "true".to_owned(),
            ..self.clone()
        })
    }

    /// Whether `summary` carries this write's mark (any epoch).
    pub(crate) fn is_own(&self, summary: &HashMap<String, String>) -> bool {
        self.own_mark
            .as_ref()
            .is_some_and(|(mark, _)| marked(summary).is_some_and(|(m, _)| m == *mark))
    }

    /// Whether `summary` carries this write's mark at its epoch or above: a replay of this
    /// group that landed (§3.2 step 5).
    pub(crate) fn is_own_at_or_above(&self, summary: &HashMap<String, String>) -> bool {
        self.own_mark.as_ref().is_some_and(|(mark, epoch)| {
            marked(summary).is_some_and(|(m, e)| m == *mark && e >= *epoch)
        })
    }

    /// The landed replay of this group on `branch` of `m` (§3.2 step 5), deterministically: a
    /// snapshot marked at this write's epoch before one above it (a replaying process may have
    /// gone on to commit the next epoch), then the lowest sequence number, then the lowest id.
    /// Snapshot ids are random, so the id alone would name the later epoch's snapshot. Only the
    /// branch's ancestry counts: the same mark and epoch on another branch is not this write.
    pub(crate) fn replay_in<'m>(&self, m: &'m TableMetadata, branch: &str) -> Option<&'m Snapshot> {
        let (mark, epoch) = self.own_mark.as_ref()?;
        let ancestry = ref_ancestry(m, branch);
        m.snapshots()
            .map(AsRef::as_ref)
            .filter(|s| ancestry.contains(&s.snapshot_id()))
            .filter_map(|s| {
                let (sm, e) = marked(&s.summary().additional_properties)?;
                (sm == *mark && e >= *epoch)
                    .then_some(((e != *epoch, s.sequence_number(), s.snapshot_id()), s))
            })
            .min_by_key(|(rank, _)| *rank)
            .map(|(_, s)| s)
    }

    /// Refuses a commit whose writer token or generation is below the one `m` stores for its
    /// scope, or whose stored text cannot be read (`KRISHIV_SINK_WRITER_FENCED`).
    pub(crate) fn admit_fence(&self, m: &TableMetadata, table: &str) -> Result<(), KrishivError> {
        match &self.fence {
            Some(f) => f.admit_text(table, m.properties().get(&f.property()).map(String::as_str)),
            None => Ok(()),
        }
    }

    /// Refuses the write when the sink's newest commit on `branch` of `m` is of a run outside
    /// its lineage, whatever its epoch. A newest commit without a writer (an older build's) is
    /// accepted, and so is every commit when the write names no writer.
    ///
    /// # Errors
    /// `KRISHIV_SINK_WRITER_CONFLICT`.
    pub(crate) fn admit_writer(
        &self,
        m: &TableMetadata,
        branch: &str,
        table: &str,
    ) -> Result<(), KrishivError> {
        let (Some((mark, _)), Some(lineage)) = (&self.own_mark, &self.writer) else {
            return Ok(());
        };
        let newest = ref_history(m, branch)
            .into_iter()
            .filter_map(|id| m.snapshot_by_id(id))
            .map(|s| &s.summary().additional_properties)
            .find(|summary| self.is_own(summary));
        match newest.and_then(stored_writer) {
            Some(writer) => lineage.admit(mark, table, &writer),
            None => Ok(()),
        }
    }

    fn added_data(&self) -> bool {
        self.checks.added_data_files && self.isolation == Isolation::Serializable
    }

    fn added_dvs(&self) -> bool {
        self.checks.added_dvs && !self.dvs_for.is_empty()
    }

    fn removed(&self) -> bool {
        self.checks.removed_data_files && !(self.removes.is_empty() && self.references.is_empty())
    }

    fn new_deletes(&self) -> bool {
        self.checks.new_deletes_for_replaced && !self.replaced.is_empty()
    }

    /// Whether the history's delete manifests are read whole (every live
    /// entry, as Java's `DeleteFileIndex`) for an intervening `op`.
    fn reads_live_deletes(&self, op: &Operation) -> bool {
        (self.checks.added_delete_files || self.new_deletes()) && ADDED_DELETES_OPS.contains(op)
    }

    /// Whether any check runs (else the walk is skipped, as for an append).
    pub(crate) fn runs(&self) -> bool {
        self.checks.history
            || self.checks.deleted_data_files
            || self.added_data()
            || self.checks.added_delete_files
            || self.added_dvs()
            || self.removed()
            || self.new_deletes()
            || !self.adds.is_empty()
            || self.cherry_pick.is_some()
    }

    /// Whether an intervening snapshot of `op` must be read for `content`.
    fn reads(&self, op: &Operation, content: ManifestContent) -> bool {
        let any = |on: bool, ops: &[Operation]| on && ops.contains(op);
        match content {
            ManifestContent::Data => {
                any(self.added_data() || !self.adds.is_empty(), ADDED_FILES_OPS)
                    || any(
                        self.removed() || self.checks.deleted_data_files,
                        FILES_EXIST_OPS,
                    )
            }
            ManifestContent::Deletes => {
                any(
                    self.checks.added_delete_files || self.new_deletes(),
                    ADDED_DELETES_OPS,
                ) || any(self.added_dvs(), ADDED_DVS_OPS)
            }
        }
    }
}

/// A check that fired (or the walk): the loop's conflict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Fired {
    /// The check's name.
    pub(crate) check: &'static str,
    /// The snapshot that conflicts (`None`: none known).
    pub(crate) snapshot_id: Option<i64>,
    /// Java's message text.
    pub(crate) message: String,
}

/// Java prints a null id as `null`.
fn id_text(id: Option<i64>) -> String {
    id.map_or_else(|| "null".to_owned(), |id| id.to_string())
}

/// The intervening snapshots from `head` back to (not including) `s0`, head
/// first, through `parent_of` (`None`: the snapshot is not in the table;
/// `Some(None)`: it has no parent). Java's `ancestorsBetween` then
/// `validationHistory`'s check (module docs).
///
/// # Errors
/// A [`Fired`] [`CHECK_HISTORY`] when the walk does not end at `s0` or holds
/// more than `max` snapshots.
pub(crate) fn walk(
    head: Option<i64>,
    s0: Option<i64>,
    max: usize,
    parent_of: impl Fn(i64) -> Option<Option<i64>>,
) -> Result<Vec<i64>, Fired> {
    let mut out = Vec::new();
    // No current state: nothing was added (`addedDataFiles`' `parent == null`).
    let Some(head) = head else {
        return Ok(out);
    };
    let mut at = head;
    // The parent of the last snapshot walked (`Some(None)`: none).
    let mut last_parent: Option<Option<i64>> = None;
    while Some(at) != s0 {
        let Some(parent) = parent_of(at) else {
            break;
        };
        if out.len() == max {
            return Err(Fired {
                check: CHECK_HISTORY,
                snapshot_id: Some(head),
                message: format!(
                    "more than {max} snapshots were committed to the branch since snapshot \
                     {}; \"krishiv.iceberg.commit.maxIntervening\" bounds the history a \
                     commit validates.",
                    id_text(s0)
                ),
            });
        }
        out.push(at);
        last_parent = Some(parent);
        match parent {
            Some(p) => at = p,
            None => break,
        }
    }
    match last_parent {
        // Sn = S0 (or Sn absent: Java's lookup fails the same way below).
        None if Some(head) == s0 => Ok(out),
        Some(parent) if parent == s0 => Ok(out),
        _ => Err(Fired {
            check: CHECK_HISTORY,
            snapshot_id: Some(head),
            message: format!(
                "Cannot determine history between starting snapshot {} and the last known \
                 ancestor {}",
                id_text(s0),
                id_text(out.last().copied())
            ),
        }),
    }
}

/// Whether the table still shows every snapshot committed to a branch since the attempt based on
/// `base`: the walk from `head` along the parents meets `base` or, after a rollback, one of its
/// ancestors. `false` when it ends before that (an expired parent, or a parent id cut by the
/// expiry): a commit of the attempt may be among the snapshots no longer listed. `parent_of` is
/// as in [`walk`].
pub(crate) fn history_complete(
    head: Option<i64>,
    base: Option<i64>,
    parent_of: impl Fn(i64) -> Option<Option<i64>>,
) -> bool {
    let mut line = HashSet::new();
    let mut next = base;
    while let Some(id) = next {
        if !line.insert(id) {
            break;
        }
        next = parent_of(id).flatten();
    }
    let Some(mut at) = head else {
        // No such branch: nothing of it is walked, so only a base still listed shows that the
        // snapshots after it were not expired.
        return base.is_none_or(|b| parent_of(b).is_some());
    };
    let mut seen = HashSet::new();
    while !line.contains(&at) {
        if !seen.insert(at) {
            return false;
        }
        match parent_of(at) {
            // Not listed: expired.
            None => return false,
            // The branch's first snapshot: complete when the attempt started from no snapshot.
            Some(None) => return base.is_none(),
            Some(Some(parent)) => at = parent,
        }
    }
    true
}

/// The manifests one intervening snapshot added, with their `ADDED` and
/// `DELETED` entries.
#[derive(Debug, Clone)]
pub(crate) struct Change {
    /// The intervening snapshot.
    pub(crate) snapshot_id: i64,
    /// Its operation.
    pub(crate) operation: Operation,
    /// One manifest it added.
    pub(crate) manifest: ManifestFileEntry,
    /// Its `ADDED` and `DELETED` entries, inherited; for a delete manifest
    /// the added delete files check reads, its `EXISTING` entries too.
    pub(crate) entries: Vec<LiveEntry>,
}

/// What the checks read: the changes of the intervening snapshots and the
/// table they are judged against.
#[derive(Debug, Clone)]
pub(crate) struct History {
    /// Every intervening snapshot and its operation, head first.
    pub(crate) snapshots: Vec<(i64, Operation)>,
    /// The manifests they added, of the content and operations the enabled
    /// checks read, in walk order.
    pub(crate) changes: Vec<Change>,
    /// S0's sequence number (0 when S0 is none or not in the table, as
    /// Java's `startingSequenceNumber`, `MergingSnapshotProducer.java:775-782`).
    pub(crate) start_sequence: i64,
    /// The table's format version is 1: no delete files.
    pub(crate) v1: bool,
    /// The table's default spec id.
    pub(crate) default_spec: i32,
}

impl History {
    /// The intervening snapshots of `ops`.
    fn ids(&self, ops: &[Operation]) -> HashSet<i64> {
        self.snapshots
            .iter()
            .filter(|(_, op)| ops.contains(op))
            .map(|(id, _)| *id)
            .collect()
    }

    /// The entries of `status` of the `content` manifests the snapshots of
    /// `ops` added, whose snapshot id is one of them, with their change.
    fn entries<'h>(
        &'h self,
        ops: &[Operation],
        content: ManifestContent,
        status: EntryStatus,
    ) -> impl Iterator<Item = (&'h Change, &'h LiveEntry)> {
        let ids = self.ids(ops);
        self.changes
            .iter()
            .filter(move |c| ops.contains(&c.operation) && c.manifest.content == content)
            .flat_map(|c| c.entries.iter().map(move |e| (c, e)))
            .filter(move |(_, e)| {
                let d = data_entry(e);
                d.status == status && ids.contains(&d.snapshot_id)
            })
    }
}

fn data_entry(e: &LiveEntry) -> &DataFileEntry {
    match e {
        LiveEntry::Data(d) => d,
        LiveEntry::Delete(d) => &d.entry,
    }
}

/// The table the checks judge files against: Sn's current schema, every
/// partition spec, and the writers' metrics modes.
pub(crate) struct Judge {
    fields: Vec<SchemaField>,
    specs: PartitionSpecs,
    metrics: WriterMetrics,
}

impl Judge {
    /// From the refreshed table `m`.
    pub(crate) fn of(m: &TableMetadata) -> Self {
        let schema = m.current_schema();
        let fields = schema_fields(schema);
        let specs = partition_specs(m, schema);
        let metrics = WriterMetrics::from_properties(
            m.properties().iter().map(|(k, v)| (k.as_str(), v.as_str())),
            &fields,
        );
        Self {
            fields,
            specs,
            metrics,
        }
    }

    /// From its parts (tests).
    #[cfg(test)]
    pub(crate) fn new(fields: Vec<SchemaField>, specs: PartitionSpecs) -> Self {
        Self {
            fields,
            specs,
            metrics: WriterMetrics::default(),
        }
    }

    fn pruner<'j>(&'j self, filter: &'j PushdownExpr) -> Pruner<'j> {
        Pruner::new(
            filter,
            &self.fields,
            &self.specs,
            PruneOptions::conservative(),
        )
        .with_metrics(&self.metrics)
    }
}

/// Java's `Iterators.toString` / a `Set`'s `toString`: `[a, b]`.
fn listed<'a>(paths: impl IntoIterator<Item = &'a str>) -> String {
    format!("[{}]", paths.into_iter().collect::<Vec<_>>().join(", "))
}

/// The checks over `history` (module docs); the first that fires.
pub(crate) fn check(history: &History, v: &Validation, judge: &Judge) -> Option<Fired> {
    let always = PushdownExpr::Constant(true);
    let pruner = judge.pruner(v.filter.as_ref().unwrap_or(&always));
    let matches = |c: &Change, f: &ContentFile| match &v.partitions {
        Some(set) => partition_key(&judge.specs, f.spec_id, &f.partition)
            .is_some_and(|k| set.keys.contains(&k)),
        None => pruner.manifest_may_match(&c.manifest) && pruner.file_may_match(&judged(f)),
    };
    if !v.adds.is_empty() {
        let found: Vec<_> = history
            .entries(ADDED_FILES_OPS, ManifestContent::Data, EntryStatus::Added)
            .filter(|(_, e)| v.adds.contains(&data_entry(e).file.path))
            .collect();
        let text = |p: String| {
            format!("Cannot complete import, a concurrent commit added the same data files: {p}")
        };
        if let Some(f) = fired(CHECK_DUPLICATE, &found, text) {
            return Some(f);
        }
    }
    if v.added_data() {
        let found: Vec<_> = history
            .entries(ADDED_FILES_OPS, ManifestContent::Data, EntryStatus::Added)
            .filter(|(c, e)| matches(c, &data_entry(e).file))
            .collect();
        let text = |p: String| match &v.partitions {
            Some(set) => format!(
                "Found conflicting files that can contain records matching partitions {}: {p}",
                set.text
            ),
            None => format!(
                "Found conflicting files that can contain records matching {}: {p}",
                v.filter_text
            ),
        };
        if let Some(f) = fired(CHECK_ADDED_DATA, &found, text) {
            return Some(f);
        }
    }
    if v.checks.added_delete_files && !history.v1 {
        let mut seen = HashSet::new();
        // `DeleteFileIndex` over the manifests the intervening `overwrite` /
        // `delete` snapshots added: every live entry (`ADDED` or `EXISTING`,
        // whichever snapshot added the file), `DeleteFileIndex.java:504`,
        // `:668`.
        let found: Vec<_> = history
            .changes
            .iter()
            .filter(|c| {
                ADDED_DELETES_OPS.contains(&c.operation)
                    && c.manifest.content == ManifestContent::Deletes
            })
            .flat_map(|c| c.entries.iter().map(move |e| (c, e)))
            .filter(|(c, e)| {
                let d = data_entry(e);
                // `afterSequenceNumber(startingSequenceNumber)`; a missing one
                // counts.
                d.status != EntryStatus::Deleted
                    && d.data_sequence_number
                        .is_none_or(|s| s > history.start_sequence)
                    && matches(c, &d.file)
            })
            // A `LinkedHashSet` of locations.
            .filter(|(_, e)| seen.insert(data_entry(e).file.path.clone()))
            .collect();
        let scope = v.partitions.as_ref().map_or(&v.filter_text, |s| &s.text);
        let text = |p: String| {
            format!(
                "Found new conflicting delete files that can apply to records matching {scope}: {p}"
            )
        };
        if let Some(f) = fired(CHECK_ADDED_DELETES, &found, text) {
            return Some(f);
        }
    }
    // `validateDeletedDataFiles` (`MergingSnapshotProducer.java:680-727`):
    // a data file matching the filter (or of the partitions) that an
    // intervening `overwrite`, `replace` or `delete` removed.
    if v.checks.deleted_data_files {
        let found: Vec<_> = history
            .entries(FILES_EXIST_OPS, ManifestContent::Data, EntryStatus::Deleted)
            .filter(|(c, e)| matches(c, &data_entry(e).file))
            .collect();
        let text = |p: String| match &v.partitions {
            Some(set) => format!(
                "Found conflicting deleted files that can apply to records matching {}: {p}",
                set.text
            ),
            None => format!(
                "Found conflicting deleted files that can contain records matching {}: {p}",
                v.filter_text
            ),
        };
        if let Some(f) = fired(CHECK_DELETED_DATA, &found, text) {
            return Some(f);
        }
    }
    if v.new_deletes()
        && !history.v1
        && let Some(f) = new_deletes_for_replaced(history, v, judge)
    {
        return Some(f);
    }
    if v.added_dvs()
        && let Some(f) = added_dvs(history, v, &pruner)
    {
        return Some(f);
    }
    if v.removed() {
        return removed(history, v);
    }
    None
}

/// `f` as the checks may prune it (review finding 2): an equality delete
/// applies to every row whose equality key matches, whatever its other
/// columns, so only the metrics of its `equality_ids` columns are kept (the
/// rest are unknown: a match). A full-row equality delete's metrics on other
/// columns describe the row images written, not the rows it deletes. Data
/// files, position deletes (their `row` metrics describe the deleted rows)
/// and DVs as they are.
fn judged(f: &ContentFile) -> Cow<'_, ContentFile> {
    if f.content != ContentKind::EqualityDeletes {
        return Cow::Borrowed(f);
    }
    let keys: HashSet<i32> = f.equality_ids.iter().flatten().copied().collect();
    let mut g = f.clone();
    g.value_counts.retain(|id, _| keys.contains(id));
    g.null_counts.retain(|id, _| keys.contains(id));
    g.nan_counts.retain(|id, _| keys.contains(id));
    g.lower_bounds.retain(|id, _| keys.contains(id));
    g.upper_bounds.retain(|id, _| keys.contains(id));
    Cow::Owned(g)
}

/// The conflict of a check that found the files `found` (none: no
/// conflict), naming the snapshot of the first.
fn fired(
    check: &'static str,
    found: &[(&Change, &LiveEntry)],
    message: impl Fn(String) -> String,
) -> Option<Fired> {
    let first = found.first()?.0.snapshot_id;
    let paths = listed(found.iter().map(|(_, e)| data_entry(e).file.path.as_str()));
    Some(Fired {
        check,
        snapshot_id: Some(first),
        message: message(paths),
    })
}

/// `validateNoNewDeletesForDataFiles` (`MergingSnapshotProducer.java:519-559`):
/// per intervening `overwrite`/`delete` snapshot, an index of the live delete
/// files of the delete manifests it added whose data sequence number is above
/// S0's and that may match the filter (`addedDeleteFilesIndexedPerSnapshot`,
/// `:604-640`); a replaced data file that any of them applies to, judged as
/// written at S0's sequence number (`forDataFile(startingSequenceNumber,
/// dataFile)`), is a conflict: "Cannot commit, found new delete for replaced
/// data file: %s". Under [`Validation::ignore_equality_deletes`] only position
/// deletes and DVs count (`containsPositionDeletes`, text "found new position
/// delete"). Java prints the `DataFile`; Krishiv its path. A delete
/// index that cannot be built or assigned counts as a conflict too
/// (conservative).
///
/// [`Validation::filter`] does not narrow this check, unlike Java's (which
/// passes its conflict detection filter): the write copies every row it keeps
/// out of a replaced file, also rows outside the condition, so a delete of
/// any of them counts.
fn new_deletes_for_replaced(history: &History, v: &Validation, judge: &Judge) -> Option<Fired> {
    use std::sync::Arc;

    use crate::plan::deletes::DeleteIndex;
    let mut by_snapshot: Vec<(i64, Vec<Arc<DeleteFileEntry>>)> = Vec::new();
    for c in history.changes.iter().filter(|c| {
        ADDED_DELETES_OPS.contains(&c.operation) && c.manifest.content == ManifestContent::Deletes
    }) {
        for e in &c.entries {
            let LiveEntry::Delete(d) = e else { continue };
            if d.entry.status == EntryStatus::Deleted
                || (v.ignore_equality_deletes && d.kind == DeleteKind::EqualityDelete)
                || d.entry
                    .data_sequence_number
                    .is_some_and(|s| s <= history.start_sequence)
            {
                continue;
            }
            match by_snapshot.iter_mut().find(|(id, _)| *id == c.snapshot_id) {
                Some((_, files)) => files.push(Arc::new(d.clone())),
                None => by_snapshot.push((c.snapshot_id, vec![Arc::new(d.clone())])),
            }
        }
    }
    let what = if v.ignore_equality_deletes {
        "position delete"
    } else {
        "delete"
    };
    let fire = |id: i64, path: &str| Fired {
        check: CHECK_NEW_DELETES,
        snapshot_id: Some(id),
        message: format!("Cannot commit, found new {what} for replaced data file: {path}"),
    };
    // One index per snapshot, built once for every replaced file (an index
    // that cannot be built matches every file).
    let indexes: Vec<(i64, Option<DeleteIndex>)> = by_snapshot
        .iter()
        .map(|(id, files)| {
            let index = DeleteIndex::new(files, &judge.specs)
                .map(|i| i.with_fields(&judge.fields, &judge.metrics))
                .ok();
            (*id, index)
        })
        .collect();
    for data in &v.replaced {
        let mut at_start = data.clone();
        at_start.data_sequence_number = Some(history.start_sequence);
        for (id, index) in &indexes {
            let applies = index
                .as_ref()
                .and_then(|i| i.for_data_file(&at_start).ok())
                .is_none_or(|d| !d.is_empty());
            if applies {
                return Some(fire(*id, &data.file.path));
            }
        }
    }
    None
}

/// `validateAddedDVs`: the first DV an intervening `overwrite`, `delete` or
/// `replace` added for a data file of [`Validation::dvs_for`].
fn added_dvs(history: &History, v: &Validation, pruner: &Pruner<'_>) -> Option<Fired> {
    let ops = ADDED_DVS_OPS;
    // `filterManifestsByPartition`: no manifest pruning without a filter, or
    // when some manifest has another spec than the table's default (a spec
    // change during the validation window).
    let considered: Vec<&Change> = history
        .changes
        .iter()
        .filter(|c| ops.contains(&c.operation) && c.manifest.content == ManifestContent::Deletes)
        .collect();
    let prune_manifests = v.filter.is_some()
        && considered
            .iter()
            .all(|c| c.manifest.spec_id == history.default_spec);
    let ids = history.ids(ops);
    for c in considered {
        // `ManifestFile::hasAddedFiles` (an unknown count may have some).
        if c.manifest.added_files == Some(0)
            || (prune_manifests && !pruner.manifest_may_match(&c.manifest))
        {
            continue;
        }
        for e in &c.entries {
            let LiveEntry::Delete(d) = e else { continue };
            let f = &d.entry.file;
            let Some(referenced) = &f.referenced_data_file else {
                continue;
            };
            if d.kind != DeleteKind::DeletionVector
                || d.entry.status != EntryStatus::Added
                || !ids.contains(&d.entry.snapshot_id)
                || !v.dvs_for.contains(referenced)
                || !pruner.file_may_match(&judged(f))
            {
                continue;
            }
            return Some(Fired {
                check: CHECK_ADDED_DVS,
                snapshot_id: Some(c.snapshot_id),
                message: format!(
                    "Found concurrently added DV for {referenced}: DV{{location={}, offset={}, \
                     length={}, referencedDataFile={referenced}}}",
                    f.path,
                    id_text(f.content_offset),
                    id_text(f.content_size_in_bytes),
                ),
            });
        }
    }
    None
}

/// The files of [`Validation::removes`] and [`Validation::references`] an
/// intervening snapshot removed (`DELETED` entries, by path).
///
/// Not the structural check (review finding 6): Java's "Missing required
/// files to delete" comes from `ManifestFilterManager` at `apply()`, against
/// Sn's live entries whoever removed the file, while this sees only the
/// `DELETED` entries intervening `overwrite`/`replace`/`delete` snapshots
/// wrote. It gives the early message; unit 2's re-application of the removals
/// to Sn (§7.3 step 4a.2) must still fail on a file that is not live.
fn removed(history: &History, v: &Validation) -> Option<Fired> {
    let gone = |ops: &[Operation], wanted: &BTreeSet<String>| -> Vec<(i64, String)> {
        history
            .entries(ops, ManifestContent::Data, EntryStatus::Deleted)
            .filter(|(_, e)| wanted.contains(&data_entry(e).file.path))
            .map(|(c, e)| (c.snapshot_id, data_entry(e).file.path.clone()))
            .collect()
    };
    let removes = gone(FILES_EXIST_OPS, &v.removes);
    if let Some((id, _)) = removes.first() {
        // `ManifestFilterManager`'s structural check (unverified text).
        return Some(Fired {
            check: CHECK_REMOVED,
            snapshot_id: Some(*id),
            message: format!(
                "Missing required files to delete: {}",
                removes
                    .iter()
                    .map(|(_, p)| p.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        });
    }
    let ops = if v.references_skip_deletes {
        FILES_EXIST_SKIP_DELETE_OPS
    } else {
        FILES_EXIST_OPS
    };
    let references = gone(ops, &v.references);
    let (id, _) = references.first()?;
    Some(Fired {
        check: CHECK_REMOVED,
        snapshot_id: Some(*id),
        message: format!(
            "Cannot commit, missing data files: {}",
            listed(references.iter().map(|(_, p)| p.as_str()))
        ),
    })
}

/// Reads the history of the intervening snapshots `walked` (head first) of
/// the table `m` for the checks of `v`.
///
/// # Errors
/// The read's I/O error; `KRISHIV_CATALOG_LIMIT_EXCEEDED` for a list or
/// manifest over `max_bytes`; `KRISHIV_UNSUPPORTED_FEATURE` for an encrypted
/// manifest; an internal error for one that does not parse; never a partial
/// history.
pub(crate) async fn read_history(
    io: &FileIO,
    m: &TableMetadata,
    walked: &[i64],
    s0: Option<i64>,
    v: &Validation,
    max_bytes: u64,
) -> Result<History, KrishivError> {
    let mut snapshots = Vec::with_capacity(walked.len());
    let mut changes = Vec::new();
    for id in walked {
        let Some(s) = m.snapshot_by_id(*id) else {
            continue;
        };
        // The sink's own commit below its epoch passes (§3.2 step 5).
        if v.is_own(&s.summary().additional_properties) {
            continue;
        }
        let op = s.summary().operation.clone();
        snapshots.push((*id, op.clone()));
        let wanted = |c: ManifestContent| v.reads(&op, c);
        if !wanted(ManifestContent::Data) && !wanted(ManifestContent::Deletes) {
            continue;
        }
        // A snapshot from before an upgrade to v2 has a v1 list when its
        // header does not say (as `plan_files`).
        let fallback = if s.sequence_number() == 0 {
            1
        } else {
            m.format_version() as u8
        };
        let list = read_manifest_list(io, s.manifest_list(), fallback, max_bytes).await?;
        for manifest in list {
            if manifest.added_snapshot_id != *id || !wanted(manifest.content) {
                continue;
            }
            // Java's `DeleteFileIndex` reads every live entry of a delete
            // manifest (review finding 1).
            let existing =
                manifest.content == ManifestContent::Deletes && v.reads_live_deletes(&op);
            let entries = read_changes(io, &manifest, existing, max_bytes).await?;
            changes.push(Change {
                snapshot_id: *id,
                operation: op.clone(),
                manifest,
                entries,
            });
        }
    }
    let start_sequence = s0
        .and_then(|id| m.snapshot_by_id(id))
        .map_or(0, |s| s.sequence_number());
    Ok(History {
        snapshots,
        changes,
        start_sequence,
        v1: m.format_version() == FormatVersion::V1,
        default_spec: m.default_partition_spec_id(),
    })
}

/// A manifest's `ADDED` and `DELETED` entries, inherited; its `EXISTING`
/// entries too when `existing`.
pub(super) async fn read_changes(
    io: &FileIO,
    manifest: &ManifestFileEntry,
    existing: bool,
    max_bytes: u64,
) -> Result<Vec<LiveEntry>, KrishivError> {
    let bytes = read_manifest(io, manifest, "encrypted Iceberg manifests", max_bytes).await?;
    let mut entries = inherit_changes(manifest, parse_manifest(&bytes, manifest.spec_id)?)?;
    entries.retain(|e| existing || data_entry(e).status != EntryStatus::Existing);
    Ok(entries)
}

/// Steps 2 and 3 against the refreshed table `m` whose branch head is
/// `head`, for a write that started at `s0`: `Ok(None)` when nothing
/// conflicts.
///
/// # Errors
/// As [`read_history`].
pub(crate) async fn validate(
    io: &FileIO,
    m: &TableMetadata,
    head: Option<i64>,
    s0: Option<i64>,
    v: &Validation,
    max_bytes: u64,
) -> Result<Option<Fired>, KrishivError> {
    if !v.runs() {
        return Ok(None);
    }
    // A cherry-pick has no other check, and its errors end the commit.
    if let Some(pick) = &v.cherry_pick {
        return pick.check(io, m, max_bytes).await.map(|()| None);
    }
    let v = &*v.under(m.current_schema_id());
    let parent_of = |id: i64| m.snapshot_by_id(id).map(|s| s.parent_snapshot_id());
    let walked = match walk(head, s0, v.max_intervening, parent_of) {
        Ok(w) => w,
        Err(f) => return Ok(Some(with_hint(f, v))),
    };
    if walked.is_empty() {
        return Ok(None);
    }
    if v.own_conflicts {
        let own = walked.iter().copied().find(|id| {
            m.snapshot_by_id(*id)
                .is_some_and(|s| v.is_own(&s.summary().additional_properties))
        });
        if let Some(id) = own {
            return Ok(Some(with_hint(
                Fired {
                    check: "own MV commit",
                    snapshot_id: Some(id),
                    message: format!(
                        "an earlier group of this MV sink committed snapshot {id} after the \
                         positions were resolved"
                    ),
                },
                v,
            )));
        }
    }
    let history = read_history(io, m, &walked, s0, v, max_bytes).await?;
    Ok(check(&history, v, &Judge::of(m)).map(|f| with_hint(f, v)))
}

/// The writer a snapshot's summary records.
pub(crate) fn stored_writer(summary: &HashMap<String, String>) -> Option<StoredWriter> {
    summary.get(SINK_WRITER).cloned().map(StoredWriter::Text)
}

/// The MV mark and epoch a snapshot summary carries.
pub(crate) fn marked(summary: &HashMap<String, String>) -> Option<(SinkMark, u64)> {
    SinkMark::from_iceberg_summary(|k| summary.get(k).map(String::as_str))
}

/// `f` with the validation's hint after its message.
fn with_hint(mut f: Fired, v: &Validation) -> Fired {
    if let Some(h) = &v.hint {
        f.message = format!("{} ({h})", f.message);
    }
    f
}

/// The snapshot ids on `branch`'s history in `m`, its head included (empty: no such branch, or
/// refs that cannot be read).
pub(crate) fn ref_ancestry(m: &TableMetadata, branch: &str) -> HashSet<i64> {
    ref_history(m, branch).into_iter().collect()
}

/// [`ref_ancestry`], newest first.
pub(crate) fn ref_history(m: &TableMetadata, branch: &str) -> Vec<i64> {
    let head = snapshot_refs(m)
        .ok()
        .and_then(|refs| match refs.get(branch) {
            Some(r) => Some(r.snapshot_id),
            None if branch == "main" => m.current_snapshot_id(),
            None => None,
        });
    ancestry(m, head)
}

/// The snapshot `next` and its ancestors, newest first. An expired one is the last.
fn ancestry(m: &TableMetadata, mut next: Option<i64>) -> Vec<i64> {
    let mut seen = HashSet::new();
    let mut history = Vec::new();
    while let Some(id) = next {
        if !seen.insert(id) {
            break;
        }
        history.push(id);
        next = m.snapshot_by_id(id).and_then(|s| s.parent_snapshot_id());
    }
    history
}
