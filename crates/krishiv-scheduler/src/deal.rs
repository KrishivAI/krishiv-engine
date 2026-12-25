// SPDX-License-Identifier: Apache-2.0
//! The [`StageSplits`] of a driver that listed its scans once, before the
//! stage starts: [`ScanDealer`] deals scan by scan, by [`ScanId`], and
//! [`TableDealer`] deals the files of named tables (P2-T178).
//!
//! A [`ScanDeal`] says how one scan is shared out: its files or its batches,
//! in contiguous ranges in task order, so reading the tasks in order gives the
//! rows of a one-task scan.
//!
//! Only the scans of a fragment's streaming pipeline are dealt
//! ([`streaming_scans`]); every task reads the others whole. A fragment
//! with a scan that has no deal (for [`TableDealer`], an unknown table or
//! anything but a table) is not dealt at all: one task reads it whole. A file
//! its format cannot split (gzip CSV, `multiLine` CSV or JSON) is dealt whole,
//! as a local scan keeps it ([`TableDealer::with_unsplittable`]).

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{
    PhysicalPlan, ScanDeal, ScanId, ScanNode, ScanSplits, SplitFileRef, plan_file_partitions,
};
use krishiv_io::split::SplitConfig;
use krishiv_plan::ReadSource;

use crate::fragment::streaming_scans;
use crate::stages::StageSplits;

/// Deals the streaming scans of `fragment` with the deal `of` gives each;
/// `None` when it has no such scan, or one of them has no deal.
fn deal_scans(
    fragment: &PhysicalPlan,
    tasks: u32,
    of: impl Fn(&ScanNode) -> Option<ScanDeal>,
) -> Option<Vec<BTreeMap<ScanId, ScanSplits>>> {
    let scans = streaming_scans(fragment.root());
    if scans.is_empty() {
        return None;
    }
    let tasks = usize::try_from(tasks).unwrap_or(usize::MAX);
    let mut out = vec![BTreeMap::new(); tasks];
    for scan in scans {
        for (task, splits) in out.iter_mut().zip(of(scan)?.deal(tasks)) {
            task.insert(scan.id, splits);
        }
    }
    Some(out)
}

/// Deals each scan of a query by its [`ScanId`], so one table read twice (at
/// two versions, say) is two deals. A scan without a [`ScanDeal`] supports no
/// splits: its fragment runs as one task.
#[derive(Debug, Clone, Default)]
pub struct ScanDealer {
    scans: BTreeMap<ScanId, ScanDeal>,
}

impl ScanDealer {
    /// A dealer of `scans`.
    #[must_use]
    pub fn new(scans: BTreeMap<ScanId, ScanDeal>) -> Self {
        Self { scans }
    }
}

impl StageSplits for ScanDealer {
    fn splits(
        &self,
        fragment: &PhysicalPlan,
        tasks: u32,
    ) -> Result<Option<Vec<BTreeMap<ScanId, ScanSplits>>>, KrishivError> {
        Ok(deal_scans(fragment, tasks, |scan| {
            self.scans.get(&scan.id).cloned()
        }))
    }
}

/// Deals the listed files of tables, by name, to tasks (see the module
/// docs).
#[derive(Debug, Clone)]
pub struct TableDealer {
    /// Each table's files in listing order, by its name parts joined
    /// with `.` as the plan names it (`spark_catalog.default.t`).
    files: BTreeMap<String, Vec<SplitFileRef>>,
    config: SplitConfig,
    /// The paths of files dealt whole.
    unsplittable: BTreeSet<String>,
}

impl TableDealer {
    /// A dealer of `files` (by table name, see [`TableDealer`]), planning
    /// splits with `config`.
    #[must_use]
    pub fn new(files: BTreeMap<String, Vec<SplitFileRef>>, config: SplitConfig) -> Self {
        Self {
            files,
            config,
            unsplittable: BTreeSet::new(),
        }
    }

    /// The same dealer keeping the files at `paths` whole: those its
    /// format's capabilities do not split (`is_splittable` false), so
    /// every byte of one is read by one task and `_metadata` reports the
    /// whole file, as a local scan does. Every other file is splittable.
    #[must_use]
    pub fn with_unsplittable(mut self, paths: impl IntoIterator<Item = String>) -> Self {
        self.unsplittable.extend(paths);
        self
    }
}

impl StageSplits for TableDealer {
    fn splits(
        &self,
        fragment: &PhysicalPlan,
        tasks: u32,
    ) -> Result<Option<Vec<BTreeMap<ScanId, ScanSplits>>>, KrishivError> {
        Ok(deal_scans(fragment, tasks, |scan| {
            let ReadSource::Table { name, .. } = &scan.scan.source else {
                return None;
            };
            let files = self.files.get(&name.join("."))?;
            let partitions = plan_file_partitions(&self.config, files, |f| {
                !self.unsplittable.contains(f.path.as_ref())
            });
            Some(ScanDeal::Files {
                files: files.clone(),
                partitions,
            })
        }))
    }
}
