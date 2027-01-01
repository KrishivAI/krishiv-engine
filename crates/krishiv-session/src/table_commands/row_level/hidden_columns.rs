// SPDX-License-Identifier: Apache-2.0
//! The columns a row-level statement's hidden target has besides the table's own, and how its
//! rewrite carries the row lineage ones (`RowLevelCapabilities::row_lineage`; Iceberg format
//! version 3): a row that only moves keeps its row id and its sequence number, an updated row
//! keeps its row id and gets the commit's sequence number, an inserted row gets both anew.

use krishiv_common::error::KrishivError;
use krishiv_exec::planner::{RowLevelTable, RowLineage};
use krishiv_exec::{ROW_FILE_COLUMN, ROW_POSITION_COLUMN};
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::DataType;

use super::ident;
use crate::Column;

/// `columns`, then the table's row lineage columns (if it has them), then its row id columns:
/// the order the table's row-level scan offers them in.
pub(in crate::table_commands) fn with_row_id(
    columns: &[TableColumn],
    table: &dyn RowLevelTable,
) -> Vec<TableColumn> {
    let column = |name: &str, data_type, nullable| TableColumn {
        name: name.to_owned(),
        data_type,
        nullable,
        char_varchar: None,
    };
    let mut all = columns.to_vec();
    if let Some(l) = table.capabilities().row_lineage {
        all.push(column(l.row_id, DataType::Long, true));
        all.push(column(l.last_updated, DataType::Long, true));
    }
    all.push(column(ROW_FILE_COLUMN, DataType::Binary, false));
    all.push(column(ROW_POSITION_COLUMN, DataType::Long, false));
    all
}

/// The lineage columns a rewrite selects right after the table's columns; none for a table
/// without them. `alias` is the target's. `changed`: whether the statement writes the row with
/// new values (`None`: it only moves rows). A row of a `MERGE` with no target row has both NULL,
/// as the join gives them.
pub(in crate::table_commands) fn carried(
    lineage: Option<RowLineage>,
    alias: &str,
    changed: Option<Column>,
) -> Result<Vec<Column>, KrishivError> {
    let Some(l) = lineage else {
        return Ok(Vec::new());
    };
    let own = |name: &str| crate::functions::expr(&format!("{}.{}", ident(alias), ident(name)));
    let last_updated = match changed {
        None => own(l.last_updated)?,
        Some(changed) => {
            let null = Column::new(krishiv_plan::Expr::literal(krishiv_plan::Literal::Null(
                Some(DataType::Long),
            )));
            crate::functions::call_function("if", [changed, null, own(l.last_updated)?])
        }
    };
    Ok(vec![
        own(l.row_id)?.alias(l.row_id),
        last_updated.alias(l.last_updated),
    ])
}
