// SPDX-License-Identifier: Apache-2.0
//! A Paimon table as the target of a write.

use std::sync::Arc;

use krishiv_exec::planner::{TableCapabilities, TableProvider, WriteMode, WriteRequest};
use krishiv_exec::{ScanPushdown, Sink};
use krishiv_optimizer::TableStats;
use paimon::spec::{CoreOptions, MergeEngine};
use paimon::table::Table;
use tokio::runtime::Handle;

use crate::error::{from_paimon, internal, unsupported};
use crate::sink::{Job, Mode, PaimonWrite};
use crate::stored::StoredRows;
use crate::table::PaimonTable;

/// A [`PaimonTable`] that takes writes: `INSERT INTO`, `INSERT OVERWRITE` of the whole table and
/// of the partitions the new rows belong to. On a primary-key table an inserted row replaces the
/// one with its key, as in Spark.
///
/// A table opened at a snapshot, a tag, a time or a branch takes none. Neither does a primary-key
/// table whose readers skip files that no compaction has seen.
#[derive(Clone, Debug)]
pub struct WritablePaimonTable {
    table: PaimonTable,
    handle: Handle,
}

impl PaimonTable {
    /// This table as one that takes writes. The library runs them on `handle`.
    #[must_use]
    pub fn writable(&self, handle: Handle) -> WritablePaimonTable {
        WritablePaimonTable {
            table: self.clone(),
            handle,
        }
    }
}

/// Refuses a table whose readers would not see the new rows. With deletion vectors or the
/// first-row merge engine, a batch read skips the files of level 0, which are the ones we write;
/// Spark's writer compacts them before it commits.
fn check_visible(table: &Table, name: &str) -> krishiv_exec::Result<()> {
    if table.schema().primary_keys().is_empty() {
        return Ok(());
    }
    let options = CoreOptions::new(table.schema().options());
    let vectors = options.deletion_vectors_enabled() && !options.deletion_vectors_merge_on_read();
    let engine = options.merge_engine().map_err(|e| from_paimon(&e, name))?;
    if vectors || engine == MergeEngine::FirstRow {
        return Err(unsupported(
            name,
            "writing to a Paimon primary-key table with deletion vectors or the first-row merge \
             engine, which needs a compaction before the commit",
        ));
    }
    Ok(())
}

impl TableProvider for WritablePaimonTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        self.table.scan()
    }

    fn statistics(&self) -> Option<TableStats> {
        self.table.statistics()
    }

    fn scan_units(&self) -> Option<u64> {
        self.table.scan_units()
    }

    fn pinned(&self) -> bool {
        self.table.pinned()
    }

    fn capabilities(&self) -> TableCapabilities {
        let writable = self.table.inner.latest.is_some();
        let mut capabilities = TableCapabilities::default();
        capabilities.batch_write = writable;
        capabilities.truncate = writable;
        capabilities.overwrite_dynamic = writable;
        capabilities
    }

    fn writer(&self, request: &WriteRequest) -> krishiv_exec::Result<Arc<dyn Sink>> {
        self.capabilities()
            .check(&request.mode, &request.table_name)?;
        let inner = &self.table.inner;
        let Some(table) = &inner.latest else {
            return Err(internal("a Paimon snapshot takes no writes"));
        };
        check_visible(table, &request.table_name)?;
        let mode = match request.mode {
            WriteMode::Append => Mode::Append,
            WriteMode::Truncate => Mode::Truncate,
            WriteMode::OverwriteDynamic => Mode::Dynamic,
            _ => return Err(internal("a Paimon write of the rows a filter selects")),
        };
        let rows = StoredRows::new(
            &request.input_schema,
            table.schema().fields(),
            &request.table_name,
        )?;
        Ok(Arc::new(PaimonWrite::new(Job {
            handle: self.handle.clone(),
            table: table.clone(),
            name: request.table_name.clone(),
            root: table.location().to_owned(),
            mode,
            rows,
            idempotency_key: request.idempotency_key(),
        })))
    }
}
