// SPDX-License-Identifier: Apache-2.0
//! What one automatic compaction rewrites: the choice in front of the planner of
//! `rewrite_data_files` ([`super::rewrite_plan`]). Pure over the candidate files.
//!
//! The procedure takes every file outside its size range, so a call after every few appends would
//! read the half-full file of the call before again each time. [`plan_auto`] therefore leaves out,
//! per partition, the largest small file while it is larger than all the other small files
//! together: a rewritten byte lands in a file at least twice as large as the one it came from,
//! so a 1 MiB file is rewritten about seven times at most on its way to 128 MiB.

use std::collections::{BTreeMap, HashSet};

use krishiv_common::error::KrishivError;
use krishiv_exec::planner::RewriteStrategy;

use super::rewrite_options::{DEFAULT_TARGET_FILE_SIZE, RewriteOptions};
use super::rewrite_plan::{CandidateFile, PlannedGroup, plan};

/// The groups of one automatic run.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct AutoPlan {
    /// The groups to rewrite, in the order of the partitions asked for.
    pub groups: Vec<PlannedGroup>,
    /// Partitions with groups the byte limit left for a later run, in the order asked for.
    pub rest: Vec<Vec<String>>,
}

/// The options of an automatic run: bin-pack to `target` bytes, never above the table's own
/// target, with groups of at most `max_bytes`. Everything else is the procedure's default.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for sizes that are not positive.
pub(crate) fn auto_options(
    target: i64,
    max_bytes: i64,
    table_target: Option<&str>,
) -> Result<RewriteOptions, KrishivError> {
    let own = RewriteOptions::parse(
        &BTreeMap::new(),
        RewriteStrategy::BinPack,
        table_target,
        &|_| true,
    )
    .map_or(DEFAULT_TARGET_FILE_SIZE, |o| o.target_file_size);
    let options = BTreeMap::from([
        (
            "target-file-size-bytes".to_owned(),
            target.min(own).to_string(),
        ),
        (
            "max-file-group-size-bytes".to_owned(),
            max_bytes.to_string(),
        ),
    ]);
    RewriteOptions::parse(&options, RewriteStrategy::BinPack, table_target, &|_| true)
}

/// Plans one automatic run over `files`: only files of the current spec, only in the `touched`
/// partitions and in their order, at most `max_bytes` of input. A file above the size range is
/// never split here; the table's own target may be larger than this run's.
pub(crate) fn plan_auto(
    files: Vec<CandidateFile>,
    touched: &[Vec<String>],
    options: &RewriteOptions,
    max_bytes: i64,
) -> AutoPlan {
    let mut by_partition: BTreeMap<Vec<String>, Vec<CandidateFile>> = BTreeMap::new();
    for f in files {
        // A file above the limit would never fit and would hold back its partition for ever.
        if f.default_spec && f.length <= max_bytes {
            by_partition.entry(f.partition.clone()).or_default().push(f);
        }
    }
    let mut out = AutoPlan::default();
    let mut left = max_bytes;
    for partition in touched {
        // `remove`: a partition named twice is planned once.
        let Some(files) = by_partition.remove(partition) else {
            continue;
        };
        for mut group in plan(worth_rewriting(files, options), options).groups {
            let input = group.input_bytes();
            if input > left {
                // Nothing after it is taken either: the oldest partition comes first next time.
                left = 0;
                if out.rest.last() != Some(partition) {
                    out.rest.push(partition.clone());
                }
                continue;
            }
            left -= input;
            group.global_index = out.groups.len() + 1;
            out.groups.push(group);
        }
    }
    out
}

/// The files of one partition a run takes, in their given order: those the delete rules choose,
/// and the small ones without those that outweigh all smaller ones together.
fn worth_rewriting(files: Vec<CandidateFile>, options: &RewriteOptions) -> Vec<CandidateFile> {
    let mut small: Vec<(usize, i64)> = files
        .iter()
        .enumerate()
        .filter(|(_, f)| f.length < options.min_file_size && !options.has_many_deletes(f))
        .map(|(i, f)| (i, f.length))
        .collect();
    small.sort_by_key(|&(_, length)| std::cmp::Reverse(length));
    let mut others: i128 = small.iter().map(|&(_, length)| i128::from(length)).sum();
    let mut kept: HashSet<usize> = HashSet::new();
    for (i, length) in small {
        others -= i128::from(length);
        if !kept.is_empty() || i128::from(length) <= others {
            kept.insert(i);
        }
    }
    files
        .into_iter()
        .enumerate()
        .filter(|(i, f)| kept.contains(i) || options.has_many_deletes(f))
        .map(|(_, f)| f)
        .collect()
}

#[cfg(test)]
#[path = "auto_plan_tests.rs"]
mod tests;
