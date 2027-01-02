// SPDX-License-Identifier: Apache-2.0
//! The tables a stream is joined with, followed from epoch to epoch (S13 part B): which of them can be, and the
//! catalog of a later epoch once their files changed.
//!
//! The files of a table are those of its listing when the query started, as in Spark: a file added later is not read,
//! one rewritten in place is read with its new content, and one that is gone fails the query, unless the table's reads
//! skip such files (`ignoreMissingFiles`): its rows are then left out until it is back.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use futures::{StreamExt as _, TryStreamExt as _};
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::{FileTable, ListedFile};
use krishiv_io::{FileRef, IoContext};
use krishiv_plan::{LogicalPlan, ReadSource, Scan};

use super::scans::collect_scans;
use super::{QueryCatalog, Scanned, TempTable, run_on};

/// How many files are asked about at once.
const HEADS: usize = 32;

/// Whether `source` is read from a list of files that stay where they are.
fn is_plain_files(source: &ReadSource) -> bool {
    #[cfg(feature = "jdbc")]
    if matches!(source, ReadSource::Files { format, .. } if crate::jdbc_write::handles(format)) {
        return false;
    }
    #[cfg(feature = "delta")]
    if crate::delta::is_delta(source) {
        return false;
    }
    matches!(source, ReadSource::Files { .. })
}

impl QueryCatalog {
    /// Refuses a streaming query that reads, besides its streams, a table whose changes cannot be followed.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` naming the first such table.
    pub(crate) fn refuse_unfollowed(&self, plan: &LogicalPlan) -> Result<(), KrishivError> {
        let mut scans = Vec::new();
        collect_scans(plan, &mut scans);
        match scans.into_iter().find_map(|scan| self.unfollowed(scan)) {
            Some(what) => Err(crate::streaming::unsupported(format!(
                "a streaming query that also reads {what}"
            ))),
            None => Ok(()),
        }
    }

    /// What `scan` reads, if it is a table that cannot be followed.
    fn unfollowed(&self, scan: &Scan) -> Option<String> {
        let name = match &scan.source {
            ReadSource::Local(_) => return None,
            source @ ReadSource::Files { format, .. } => {
                return (!is_plain_files(source)).then(|| format!("a {format} table"));
            }
            ReadSource::Connector { name, .. } => return Some(format!("the connector {name}")),
            ReadSource::Table { name, .. } => name,
            _ => return Some("this kind of source".to_owned()),
        };
        let followed = !crate::system::is_system_table(name)
            && !self.is_declared_scan(scan)
            && match self.loaded_for(name).as_deref() {
                Some(TempTable::Memory { .. }) => true,
                Some(TempTable::Files { source, .. }) => is_plain_files(source),
                _ => false,
            };
        (!followed).then(|| format!("the table {}", name.join(".")))
    }

    /// This catalog with the tables opened again whose files are not what they were; `None` when all are.
    ///
    /// # Errors
    /// Those of asking the store about a file and of reading its footer. A file that is gone fails as its read would,
    /// if the table's reads do not skip it.
    pub(crate) async fn reopened(&self) -> Result<Option<Self>, KrishivError> {
        let mut opened = self.opened_tables();
        let mut changed = false;
        for (key, table) in &mut opened {
            let Some(files) = self.changed_files(table).await? else {
                continue;
            };
            let (old, scans) = (Arc::clone(table), self.scans.clone());
            let again = run_on(&self.scans.runtime, async move {
                old.reopened(files, &scans.config, scans.slots).await
            })
            .await?;
            *table = Arc::new(again.with_column_widths(self.stored_widths(key)));
            changed = true;
        }
        Ok(changed.then(|| self.with_opened(opened)))
    }

    /// The files of `table` as they are now, if one of them is another than when it was opened.
    async fn changed_files(
        &self,
        table: &FileTable,
    ) -> Result<Option<Vec<ListedFile>>, KrishivError> {
        async fn now(
            io: &IoContext,
            ListedFile { file, .. }: ListedFile,
            skips: bool,
        ) -> Result<ListedFile, KrishivError> {
            match io.head(&file.store, &file.path).await? {
                Some(meta) => Ok(ListedFile {
                    file: FileRef::from_meta(file.store.clone(), &meta),
                    gone: false,
                }),
                None if skips => Ok(ListedFile { file, gone: true }),
                None => Err(krishiv_io::file_not_exist(&file)),
            }
        }
        let skips = table.ignores_missing_files();
        let (io, files) = (self.scans.io.clone(), table.listed().to_vec());
        run_on(&self.scans.runtime, async move {
            let asked = futures::stream::iter(files.clone());
            let found: Vec<ListedFile> = asked
                .map(|file| now(&io, file, skips))
                .buffered(HEADS)
                .try_collect()
                .await?;
            Ok((found != files).then_some(found))
        })
        .await
    }

    /// The same view of the session over the file tables `opened`.
    fn with_opened(&self, opened: Vec<(super::FilesKey, Arc<FileTable>)>) -> Self {
        let loaded = self.loaded.lock().unwrap_or_else(PoisonError::into_inner);
        let widths = self.widths.lock().unwrap_or_else(PoisonError::into_inner);
        Self {
            session: Arc::clone(&self.session),
            cache: Arc::clone(&self.cache),
            pinned: Mutex::new(HashMap::new()),
            files: Arc::clone(&self.files),
            delta: Arc::clone(&self.delta),
            scans: self.scans.clone(),
            loaded: Mutex::new(loaded.clone()),
            widths: Mutex::new(widths.clone()),
            bound_scans: Mutex::new(Vec::new()),
            opened: Mutex::new(opened),
            listed: Mutex::new(Vec::new()),
            connector_tables: Mutex::new(Vec::new()),
            epoch: self.epoch,
            namespace: self.namespace.clone(),
            catalog: self.catalog.clone(),
            path: self.path.clone(),
            system: self.system.clone(),
            scanned: Scanned::default(),
            estimate: Mutex::new(None),
        }
    }
}
