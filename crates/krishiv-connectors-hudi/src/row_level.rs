// SPDX-License-Identifier: Apache-2.0
//! DELETE, UPDATE and MERGE.
//!
//! A statement reads the table with the address of each row ([`crate::address`]) and sends back the rows
//! that change. The commit upserts the new values and deletes the other rows by key, in one instant. It
//! fails when another write committed since the table was read, so nothing is lost between the two.
//!
//! As in Hudi, a table with an ordering column keeps the stored row when an UPDATE gives it a lower
//! ordering value.

use std::fmt;
use std::sync::Arc;

use krishiv_exec::planner::{
    CardinalityRule, INSERT_ONLY_OPTION, MergeOnRead, RowLevelCapabilities, RowLevelOperation,
    RowLevelTable, RowLevelWrite,
};
use krishiv_exec::{ScanPushdown, Sink};
use krishiv_plan::Expr;

use crate::address::{Addressed, has_address};
use crate::error::{refused, unsupported};
use crate::sink::{Change, HudiWrite, Job, newest_instant};
use crate::table::differ_in_case;
use crate::target::{META, WritableHudiTable, ordering_fields, writer_name};

/// The row-level statements of a Hudi table.
pub(crate) struct HudiRowLevel {
    target: WritableHudiTable,
    op: RowLevelOperation,
}

impl fmt::Debug for HudiRowLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HudiRowLevel")
            .field("op", &self.op)
            .field("table", &self.target.table)
            .finish()
    }
}

impl HudiRowLevel {
    /// `None` for a table whose rows have no stored key, or that has a column with a name the engine gives
    /// its own columns.
    pub(crate) fn new(target: &WritableHudiTable, op: RowLevelOperation) -> Option<Self> {
        has_address(target.table.schema()).then(|| Self {
            target: target.clone(),
            op,
        })
    }
}

impl RowLevelTable for HudiRowLevel {
    fn capabilities(&self) -> RowLevelCapabilities {
        let table = &self.target.table.inner.table;
        // On a merge-on-read table Hudi's delete loses against a higher ordering value.
        let deletes = !table.is_mor() && ordering_fields(&table.hudi_options()).is_some();
        let mut capabilities =
            RowLevelCapabilities::copy_on_write(CardinalityRule::TableCombines { deletes });
        capabilities.merge_on_read = true;
        capabilities
    }

    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        use krishiv_exec::planner::TableProvider;
        Ok(Arc::new(Addressed::new(self.target.table.scan()?, false)))
    }

    fn merge_reads(&self) -> Option<MergeOnRead> {
        self.target.table.addressed_reads()
    }

    /// As Hudi: a row's key and partition stay, and Hudi writes its own columns.
    fn fixed_columns(&self) -> Vec<String> {
        let options = self.target.table.inner.table.hudi_options();
        let named = [
            "hoodie.table.recordkey.fields",
            "hoodie.table.partition.fields",
        ];
        let named = named.iter().filter_map(|key| options.get(*key));
        // A partition field can carry the kind of its key generator (`day:SIMPLE`).
        let named = named.flat_map(|names| names.split(','));
        let named = named.map(|n| n.split(':').next().unwrap_or(n).trim().to_owned());
        named.chain(META.map(str::to_owned)).collect()
    }

    fn match_columns(&self) -> Vec<String> {
        let options = self.target.table.inner.table.hudi_options();
        let keys = options.get("hoodie.table.recordkey.fields");
        let keys = keys.into_iter().flat_map(|names| names.split(','));
        keys.map(|n| n.trim().to_owned())
            .filter(|n| !n.is_empty())
            .collect()
    }

    fn own_columns(&self) -> Vec<String> {
        META.map(str::to_owned).to_vec()
    }

    /// The address is the row's key.
    fn addresses_rows(&self) -> bool {
        true
    }

    /// A MERGE sends the rows that change, with their addresses, as UPDATE and DELETE do.
    fn merge_on_read(&self, _: Option<&Expr>, _: Option<&str>) -> bool {
        true
    }

    fn scan_files(&self, _: &[Vec<u8>]) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Err(unsupported("rewriting single files of a Hudi table"))
    }

    fn rewriter(&self, request: &RowLevelWrite) -> krishiv_exec::Result<Arc<dyn Sink>> {
        let inner = &self.target.table.inner;
        // The statements match the columns they set without case, and would set `a` with `A`.
        if !matches!(self.op, RowLevelOperation::Delete) && differ_in_case(inner.stored.fields()) {
            return Err(refused(
                &inner.name,
                "UPDATE or MERGE with columns that differ only in case",
            ));
        }
        Ok(Arc::new(HudiWrite::new(Job {
            tasks: self.target.tasks.clone(),
            times: crate::lock::Times::default(),
            place: self.target.place(&request.options)?,
            change: Change::RowLevel {
                instant: newest_instant(&inner.table),
                delete: matches!(self.op, RowLevelOperation::Delete),
                adds: request
                    .options
                    .get(INSERT_ONLY_OPTION)
                    .is_some_and(|v| v == "true"),
            },
            if_exists: None,
            columns: self.target.columns(),
            writer: writer_name(),
        })))
    }
}
