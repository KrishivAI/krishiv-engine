// SPDX-License-Identifier: Apache-2.0
//! What a scan of a declared Unity table opens (design `0.4-unity.md` §2, UC-1): a Delta table
//! through `krishiv-connectors-delta`, or unpartitioned Parquet files as a [`FileTable`].
//!
//! Locations are placed by the query's [`ScanInputs::paths`], so the session's confinement
//! applies to them; with `storage = vended`, by the table's vended paths (`vended.rs`) instead. A
//! catalog-managed Delta table is refused by the connector's feature gate.
//! CSV and partitioned Parquet tables are refused until goldens from Spark with Unity Catalog's
//! connector say how it reads their options and partitions.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_common::error::KrishivError;
use krishiv_exec::files::PathLocator;
use krishiv_exec::planner::TableProvider;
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
    /// The vended locators of the providers opened, kept while the query holds the table: each owns the query's
    /// store registry, whose stores are unregistered when it drops.
    pub(super) held: Mutex<Vec<Arc<dyn PathLocator>>>,
}

impl UnityScan {
    fn refused(&self, operation: &str) -> KrishivError {
        refused(&self.relation, operation)
    }
}

impl DeclaredTable for UnityScan {
    fn open(
        self: Arc<Self>,
        inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move {
            let mut inputs = inputs;
            // `storage = vended`: the first answer is asked for here, never at load or `DESCRIBE` (design §4.2); only
            // its credentials and only under its prefix, refused before any storage request otherwise. UC's `file:`
            // answer has no credential: the session's own (embedded) paths read it.
            if let Some(v) = &self.vended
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
                UnityFormat::Delta => {
                    open_delta(
                        &self.relation,
                        &self.table.location,
                        &self.table.meta.columns,
                        SOURCE,
                        inputs,
                    )
                    .await
                }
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
        })
    }
}
