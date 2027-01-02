// SPDX-License-Identifier: Apache-2.0
//! What a commit changed that removed files while the table kept no change data feed: the rows of the removed files
//! against the rows of the added ones, without those the commit only copied ([`CopiedRows`]).
//!
//! The removed files are read twice, and one unit is read by one reader: a commit that rewrites a large partition
//! is not read in parallel.

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::KrishivError;
use krishiv_exec::ivm::copied_rows::CopiedRows;
use krishiv_memory::ConsumerHandle;
use krishiv_types::batch::Batch;

use super::changes::{conform, internal};
use crate::commit::winner::{FileAction, WinningCommit};
use crate::engine::DeltaEngine;
use crate::table::scan::UnitReader;
use crate::table::{DeltaScanSource, DeltaTable, ScanUnit};

/// The files of one partition that a commit removed and added.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Group {
    pub(super) removed: Vec<String>,
    pub(super) added: Vec<String>,
}

/// The files whose change `commit` lists as one of data, by partition. A copied row keeps its partition, so each
/// group is compared on its own.
pub(super) fn groups(commit: WinningCommit) -> Vec<Group> {
    // A remove without `extendedFileMetadata` does not say its partition: then all files are one group.
    let unknown = commit.removes.iter().any(|f| f.partition_values.is_empty());
    let mut groups = BTreeMap::<_, Group>::new();
    let mut add = |file: FileAction, removed: bool| {
        if !file.data_change {
            return;
        }
        let partition: BTreeMap<_, _> = if unknown {
            BTreeMap::new()
        } else {
            file.partition_values.into_iter().collect()
        };
        let group = groups.entry(partition).or_default();
        if removed {
            group.removed.push(file.path);
        } else {
            group.added.push(file.path);
        }
    };
    for file in commit.removes {
        add(file, true);
    }
    for file in commit.adds {
        add(file, false);
    }
    groups.into_values().collect()
}

/// Some files of the table at one version.
pub(super) struct Side {
    source: Arc<DeltaScanSource>,
    files: Vec<ScanUnit>,
}

impl Side {
    /// The files `paths` of `table`, read by `source`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a path the table does not hold.
    pub(super) fn new(
        table: &DeltaTable,
        source: DeltaScanSource,
        paths: &[String],
    ) -> Result<Self, KrishivError> {
        let wanted: HashSet<&str> = paths.iter().map(String::as_str).collect();
        let files = table.units().iter();
        let files: Vec<_> = files
            .filter(|u| wanted.contains(u.path.as_str()))
            .cloned()
            .collect();
        if files.len() != wanted.len() {
            return Err(internal(format!(
                "version {} holds {} of the {} files a commit names",
                table.version(),
                files.len(),
                wanted.len()
            )));
        }
        Ok(Self {
            source: Arc::new(source),
            files,
        })
    }
}

/// The passes of [`CopiedRows`].
#[derive(Debug, Clone, Copy)]
enum Pass {
    Count,
    Insert,
    Retract,
}

/// One [`Group`], read.
pub(super) struct RewriteReader {
    engine: DeltaEngine,
    memory: Arc<ConsumerHandle>,
    removed: Side,
    added: Side,
    rows: CopiedRows,
    pass: Pass,
    /// The place of the pass's next file.
    next: usize,
    file: Option<UnitReader>,
}

impl RewriteReader {
    pub(super) fn new(
        engine: DeltaEngine,
        memory: Arc<ConsumerHandle>,
        schema: &SchemaRef,
        removed: Side,
        added: Side,
    ) -> Self {
        Self {
            engine,
            rows: CopiedRows::new(schema, memory.reservation()),
            memory,
            removed,
            added,
            pass: Pass::Count,
            next: 0,
            file: None,
        }
    }

    /// The next changes, under `schema`; `None` at the end.
    pub(super) async fn next(&mut self, schema: &SchemaRef) -> Result<Option<Batch>, KrishivError> {
        loop {
            let Some(file) = &mut self.file else {
                let side = match self.pass {
                    Pass::Insert => &self.added,
                    Pass::Count | Pass::Retract => &self.removed,
                };
                if let Some(unit) = side.files.get(self.next) {
                    let source = Arc::clone(&side.source);
                    let memory = self.memory.reservation();
                    self.file = Some(source.unit_reader(&self.engine, memory, unit).await?);
                    self.next += 1;
                    continue;
                }
                self.next = 0;
                self.pass = match self.pass {
                    Pass::Count => Pass::Insert,
                    Pass::Insert => Pass::Retract,
                    Pass::Retract => {
                        self.rows.finish()?;
                        return Ok(None);
                    }
                };
                continue;
            };
            let Some(batch) = file.next().await? else {
                self.file = None;
                continue;
            };
            let batch = conform(schema, &batch)?;
            let changed = match self.pass {
                Pass::Count => {
                    self.rows.count(&batch)?;
                    None
                }
                Pass::Insert => self.rows.inserted(batch)?,
                Pass::Retract => self.rows.retracted(batch)?,
            };
            if changed.is_some() {
                return Ok(changed);
            }
        }
    }
}
