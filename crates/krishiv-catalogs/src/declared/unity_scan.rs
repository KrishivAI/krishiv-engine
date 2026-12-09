// SPDX-License-Identifier: Apache-2.0
//! What a scan of a declared Unity table opens (design `0.4-unity.md` §2, UC-1): a Delta table
//! through `krishiv-connectors-delta`, or unpartitioned Parquet files as a [`FileTable`].
//!
//! Locations are placed by the query's [`ScanInputs::paths`], so the session's confinement
//! applies to them; with `storage = vended`, by the table's vended paths (`vended.rs`) instead. A
//! catalog-managed Delta table is refused by the connector's feature gate.
//! CSV and partitioned Parquet tables are refused until goldens from Spark with Unity Catalog's
//! connector say how it reads their options and partitions.
//!
//! A scan's provider never writes ([`ReadOnly`]). A write target (`open_for_write`, UC-6, §5) of a catalog
//! with `option.write = true` is an `EXTERNAL` Delta table opened with `READ_WRITE` access, written by the Delta
//! connector and committed to its `_delta_log` (UC tracks an external table by location only); managed, Parquet
//! and CSV tables are refused by name.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::error::KrishivError;
use krishiv_exec::ScanPushdown;
use krishiv_exec::files::PathLocator;
use krishiv_exec::planner::TableProvider;
use krishiv_optimizer::TableStats;
use krishiv_plan::analyzer::BoxFuture;
use krishiv_session::catalog_registry::{DeclaredTable, ScanInputs};

use super::file_scan::{open_delta, open_parquet, refused};
use super::vended::VendedRead;
use crate::unity::{UnityFormat, UnityTable};

/// How a refusal names the catalog.
const SOURCE: &str = "Unity Catalog";

/// One Unity table as a query loaded it.
#[derive(Debug)]
pub(super) struct UnityScan {
    /// The table's quoted three-part name, as errors print it.
    pub(super) relation: String,
    pub(super) table: UnityTable,
    /// `storage = vended`: the table's `temporary-table-credentials` read (`None` for `allowed-prefixes`).
    pub(super) vended: Option<VendedRead>,
    /// The same with `READ_WRITE`, for a write target (`None` unless the catalog writes with `storage = vended`).
    pub(super) vended_write: Option<VendedRead>,
    /// `option.write = true` (UC-6).
    pub(super) writes: bool,
    /// The vended locators of the providers opened, kept while the query holds the table: each owns the query's
    /// store registry, whose stores are unregistered when it drops.
    pub(super) held: Mutex<Vec<Arc<dyn PathLocator>>>,
}

impl UnityScan {
    fn refused(&self, operation: &str) -> KrishivError {
        refused(&self.relation, operation)
    }
}

impl UnityScan {
    /// The table's provider with `vended`'s access (or the query's own paths), as its format opens it.
    async fn opened(
        &self,
        mut inputs: ScanInputs,
        vended: Option<&VendedRead>,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        // `storage = vended`: the first answer is asked for here, never at load or `DESCRIBE` (design §4.2); only
        // its credentials and only under its prefix, refused before any storage request otherwise. UC's `file:`
        // answer has no credential: the session's own (embedded) paths read it.
        if let Some(v) = vended
            && let Some(paths) = v
                .paths(&inputs, None, &self.table.location, &self.relation)
                .await?
        {
            self.held
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(Arc::clone(&paths));
            inputs.paths = paths;
        }
        match self.table.format {
            UnityFormat::Delta => open_delta(
                &self.relation,
                &self.table.location,
                Some(&self.table.meta.columns),
                SOURCE,
                inputs,
            )
            .await
            .map(|(table, _)| table),
            UnityFormat::Parquet => {
                open_parquet(
                    &self.relation,
                    &self.table.location,
                    &self.table.meta.columns,
                    &self.table.partition_columns,
                    SOURCE,
                    inputs,
                )
                .await
            }
            UnityFormat::Csv => Err(self.refused("reading a CSV table of Unity Catalog")),
        }
    }

    /// What a write to this table is refused for, if anything (design `0.4-unity.md` §5): only `EXTERNAL` Delta
    /// tables are written. A managed table may be catalog-managed (its commits go through UC, UC-7); Parquet and
    /// CSV tables wait for goldens from Spark with Unity Catalog's connector.
    fn write_refusal(&self) -> Option<KrishivError> {
        match self.table.table_type.as_deref() {
            Some(t) if t.eq_ignore_ascii_case("EXTERNAL") => {}
            Some(_) => return Some(self.refused("writing a managed table of Unity Catalog")),
            None => {
                return Some(self.refused(
                    "writing a Unity Catalog table whose type the catalog does not give",
                ));
            }
        }
        match self.table.format {
            UnityFormat::Delta => None,
            UnityFormat::Parquet => Some(self.refused("writing a Parquet table of Unity Catalog")),
            UnityFormat::Csv => Some(self.refused("writing a CSV table of Unity Catalog")),
        }
    }
}

impl DeclaredTable for UnityScan {
    /// A read: `READ` access only, and a provider that never writes.
    fn open(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            let provider = self.opened(inputs, self.vended.as_ref()).await?;
            Ok(Arc::new(ReadOnly(provider)) as Arc<dyn TableProvider>)
        })
    }

    /// A write target (UC-6): with `option.write = true` an `EXTERNAL` Delta table opens with `READ_WRITE` access
    /// and writes through the Delta connector (its file-system commit; a catalog-managed protocol is refused by the
    /// connector's gate). Without it the table opens as a read does, so the write is refused for the missing
    /// capability, as Spark refuses a table without it.
    fn open_for_write(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            if !self.writes {
                return self.open(inputs).await;
            }
            if let Some(e) = self.write_refusal() {
                return Err(e);
            }
            self.opened(inputs, self.vended_write.as_ref()).await
        })
    }
}

/// A provider opened for a read: its scans and statistics, never a write (a `READ` answer must not serve one).
#[derive(Debug)]
struct ReadOnly(Arc<dyn TableProvider>);

// Every read method is forwarded; `capabilities`, `writer` and `row_level` stay at the trait's defaults on purpose
// (no write capability, a write refused, no row-level table), so a `READ` answer never serves a write.
impl TableProvider for ReadOnly {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        self.0.scan()
    }

    fn statistics(&self) -> Option<TableStats> {
        self.0.statistics()
    }

    fn scan_units(&self) -> Option<u64> {
        self.0.scan_units()
    }

    fn reads_rows_without_columns(&self) -> bool {
        self.0.reads_rows_without_columns()
    }

    fn pinned(&self) -> bool {
        self.0.pinned()
    }

    fn unique_keys(&self) -> Vec<Vec<String>> {
        self.0.unique_keys()
    }

    fn unit_spread(&self, column: &str) -> Option<f64> {
        self.0.unit_spread(column)
    }

    fn want_unique(&self, columns: &[String]) {
        self.0.want_unique(columns);
    }
}
