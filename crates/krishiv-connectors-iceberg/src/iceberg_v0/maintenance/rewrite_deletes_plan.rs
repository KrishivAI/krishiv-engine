// SPDX-License-Identifier: Apache-2.0
//! The groups of `rewrite_position_delete_files` (design 0.4-W2 §4.5), without IO.
//!
//! A format 2 group is what Java's `BinPackRewritePositionDeletePlanner` packs: the planner of
//! `rewrite_data_files` ([`super::rewrite_plan`]) over delete files, its delete thresholds off.
//!
//! In format 3 the group's files become deletion vectors, and Java's groups can break the table
//! (two DVs for one data file, or a DV that hides a position delete file nobody merged). Krishiv
//! therefore adds two rules:
//! 1. A data file without a live DV gets one holding the positions of *every* position delete
//!    file that applies to it, also of those the options did not select. A data file with a live
//!    DV keeps exactly that DV's positions, since a live DV already replaces the older files.
//! 2. One call writes at most one DV per data file, so groups that share a data file without a
//!    live DV are joined, past `max-file-group-size-bytes` if need be.

use std::collections::{BTreeMap, BTreeSet};

use super::rewrite_options::RewriteOptions;
use super::rewrite_plan::{CandidateFile, plan};

/// One live position delete file or DV of the planned snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LiveDelete {
    /// Its partition: the id of its spec, then the values, one text each.
    pub partition: Vec<String>,
    /// Its bytes: a DV's are its blob's, not its Puffin file's.
    pub length: i64,
    /// A DV, not a position delete file.
    pub dv: bool,
    /// Whether the call's `where` keeps it.
    pub selected: bool,
    /// The live data files it applies to, as the caller numbers them. A DV has at most one. A
    /// data file with a live DV may be left out of a position delete file's list: the DV has replaced it there.
    pub applies: Vec<usize>,
}

/// A DV to write: the positions of `sources` for one data file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DvOutput {
    pub data_file: usize,
    /// Indexes of [`LiveDelete`]s: that data file's own DV alone, or position delete files.
    pub sources: Vec<usize>,
}

/// Delete files rewritten together, in one commit. Indexes are of the [`LiveDelete`]s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeletesGroup {
    /// The files the group replaces, ascending.
    pub removed: Vec<usize>,
    /// Format 3: the DVs it writes, by data file. Empty in format 2, whose writer packs the
    /// positions of `removed`; it may be empty in format 3 too (nothing live is left to delete).
    pub dvs: Vec<DvOutput>,
    /// Format 2: the size at which the writer starts another file.
    pub write_max_file_size: i64,
}

/// Plans the rewrite of `deletes`, every live position delete file and DV of the snapshot.
pub(crate) fn plan_deletes(
    deletes: &[LiveDelete],
    options: &RewriteOptions,
    deletion_vectors: bool,
) -> Vec<DeletesGroup> {
    // Java's early exit: a format 3 table with only DVs in scope has nothing to rewrite.
    if deletion_vectors && !deletes.iter().any(|d| d.selected && !d.dv) {
        return Vec::new();
    }
    let packed = pack_selected(deletes, options);
    let write_max_file_size = options.write_max_file_size();
    if !deletion_vectors {
        return packed
            .into_iter()
            .map(|mut removed| {
                removed.sort_unstable();
                DeletesGroup {
                    removed,
                    dvs: Vec::new(),
                    write_max_file_size,
                }
            })
            .collect();
    }
    let index = Index::new(deletes);
    join(packed, deletes, &index)
        .into_iter()
        .map(|files| dv_group(files, deletes, &index, write_max_file_size))
        .collect()
}

/// The commits of `groups`: one, or with partial progress at most `max_commits` of equal size
/// (`ceil(groups / max_commits)`).
pub(crate) fn batches<T>(groups: Vec<T>, options: &RewriteOptions) -> Vec<Vec<T>> {
    if groups.is_empty() {
        return Vec::new();
    }
    if !options.partial_progress {
        return vec![groups];
    }
    let per_commit = groups.len().div_ceil(options.max_commits.max(1));
    let mut out = Vec::new();
    let mut rest = groups.into_iter().peekable();
    while rest.peek().is_some() {
        out.push(rest.by_ref().take(per_commit).collect());
    }
    out
}

/// Java's groups of the selected files, in the job's order.
fn pack_selected(deletes: &[LiveDelete], options: &RewriteOptions) -> Vec<Vec<usize>> {
    let candidates = deletes
        .iter()
        .enumerate()
        .filter(|(_, d)| d.selected)
        .map(|(i, d)| CandidateFile {
            // Only an identity here: several DVs share one Puffin path.
            path: i.to_string(),
            partition: d.partition.clone(),
            default_spec: true,
            length: d.length,
            record_count: 0,
            delete_files: 0,
            file_scoped_deleted_records: 0,
        })
        .collect();
    plan(candidates, options)
        .groups
        .into_iter()
        .map(|g| g.files.iter().filter_map(|f| f.path.parse().ok()).collect())
        .collect()
}

/// Which deletes each data file has.
struct Index {
    /// Data files with a live DV.
    with_dv: BTreeSet<usize>,
    /// The position delete files applying to each data file.
    position_files: BTreeMap<usize, Vec<usize>>,
}

impl Index {
    fn new(deletes: &[LiveDelete]) -> Self {
        let mut with_dv = BTreeSet::new();
        let mut position_files: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for (i, d) in deletes.iter().enumerate() {
            for &data in &d.applies {
                if d.dv {
                    with_dv.insert(data);
                } else {
                    position_files.entry(data).or_default().push(i);
                }
            }
        }
        Self {
            with_dv,
            position_files,
        }
    }
}

/// Rule 2: joins, transitively, the groups that would write a DV for the same data file. A joined
/// group stands where its first member stood.
fn join(groups: Vec<Vec<usize>>, deletes: &[LiveDelete], index: &Index) -> Vec<Vec<usize>> {
    let mut parent: Vec<usize> = (0..groups.len()).collect();
    let mut writer: BTreeMap<usize, usize> = BTreeMap::new();
    for (g, files) in groups.iter().enumerate() {
        for data in files
            .iter()
            .filter(|&&f| !deletes[f].dv)
            .flat_map(|&f| &deletes[f].applies)
            .filter(|data| !index.with_dv.contains(data))
        {
            let first = *writer.entry(*data).or_insert(g);
            let (a, b) = (root(&mut parent, first), root(&mut parent, g));
            // The earlier group is the root.
            parent[a.max(b)] = a.min(b);
        }
    }
    let mut joined: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (g, files) in groups.into_iter().enumerate() {
        joined
            .entry(root(&mut parent, g))
            .or_default()
            .extend(files);
    }
    joined.into_values().collect()
}

/// The root of `g` in a union-find forest.
pub(super) fn root(parent: &mut [usize], mut g: usize) -> usize {
    while parent[g] != g {
        parent[g] = parent[parent[g]];
        g = parent[g];
    }
    g
}

/// Rule 1: the DVs of one joined group, and the files they replace.
fn dv_group(
    files: Vec<usize>,
    deletes: &[LiveDelete],
    index: &Index,
    write_max_file_size: i64,
) -> DeletesGroup {
    let mut sources: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for &f in &files {
        for &data in &deletes[f].applies {
            if deletes[f].dv {
                sources.insert(data, vec![f]);
            } else if !index.with_dv.contains(&data) {
                sources.entry(data).or_insert_with(|| {
                    index.position_files.get(&data).cloned().unwrap_or_default()
                });
            }
        }
    }
    let mut removed: BTreeSet<usize> = files.into_iter().collect();
    // A file only read here goes too when no data file needs it any more; one that still covers
    // another data file stays live.
    let read: BTreeSet<usize> = sources.values().flatten().copied().collect();
    removed.extend(read.into_iter().filter(|&f| {
        deletes[f]
            .applies
            .iter()
            .all(|data| sources.contains_key(data) || index.with_dv.contains(data))
    }));
    DeletesGroup {
        removed: removed.into_iter().collect(),
        dvs: sources
            .into_iter()
            .map(|(data_file, sources)| DvOutput { data_file, sources })
            .collect(),
        write_max_file_size,
    }
}

#[cfg(test)]
#[path = "rewrite_deletes_plan_tests.rs"]
mod tests;
