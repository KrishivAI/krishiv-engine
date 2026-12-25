// SPDX-License-Identifier: Apache-2.0
//! `CALL cat.system.compute_table_stats(table => ..)` on an Iceberg table: the table checks the
//! arguments and names the snapshot and columns ([`RowLevelTable::table_stats`]), an ordinary
//! query reads those columns at that snapshot (deletes applied), and the table sketches the rows,
//! writes the statistics file and commits it.
//!
//! [`RowLevelTable::table_stats`]: krishiv_exec::planner::RowLevelTable::table_stats

use std::sync::Arc;

use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::StreamExt;
use krishiv_common::error::KrishivError;
use krishiv_memory::ConsumerHandle;

use crate::call::quote_all;
use crate::session::{Session, internal};

/// The procedure's result: the path of the statistics file, no row for a table without a snapshot.
fn result(path: Option<String>) -> Result<RecordBatch, KrishivError> {
    let schema = Schema::new(vec![Field::new("statistics_file", DataType::Utf8, true)]);
    let paths: Vec<String> = path.into_iter().collect();
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(StringArray::from(paths))])
        .map_err(|e| internal(format!("the compute_table_stats result: {e}")))
}

impl Session {
    /// Runs `compute_table_stats` on the table `quoted` (its SQL name).
    ///
    /// # Errors
    /// The argument errors of the table, the read's and the commit's.
    pub(crate) async fn run_compute_table_stats(
        &self,
        quoted: &str,
        snapshot_id: Option<i64>,
        columns: Option<&[String]>,
    ) -> Result<RecordBatch, KrishivError> {
        let (table, _) = self.rewrite_target(quoted, "compute_table_stats").await?;
        let memory =
            ConsumerHandle::register(Arc::clone(&self.state.memory), "iceberg-table-stats", None);
        let Some(mut stats) = table
            .table_stats(snapshot_id, columns, memory.reservation())
            .await?
        else {
            return result(None);
        };
        let selected: Vec<String> = stats.columns().iter().map(|p| quote_all(p)).collect();
        let sql = format!(
            "SELECT {} FROM {quoted} VERSION AS OF {}",
            selected.join(", "),
            stats.snapshot_id()
        );
        let plain = self.for_rewrite();
        let analysis = plain.analyze_variable_query(&sql).await?;
        let (_, physical) = plain.physical(&analysis.analyzed, &analysis.env).await?;
        let mut stream = plain.run_internal(&physical, &analysis.env).await?;
        while let Some(batch) = stream.next().await {
            stats.update(&batch?)?;
        }
        drop(stream);
        let written = stats.finish().await;
        // A failed call may have committed its file.
        self.refresh_files();
        result(Some(written?))
    }
}
