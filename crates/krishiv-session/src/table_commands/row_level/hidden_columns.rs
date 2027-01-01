// SPDX-License-Identifier: Apache-2.0
//! The columns a row-level statement's hidden target has besides the table's own, and how its
//! rewrite carries the row lineage ones (`RowLevelCapabilities::row_lineage`; Iceberg format
//! version 3): a row that only moves keeps its row id and its sequence number, an updated row
//! keeps its row id and gets the commit's sequence number, an inserted row gets both anew.

use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::{
    RowLevelOperation, RowLevelTable, RowLineage, TableProviderResolver as _,
};
use krishiv_exec::{ROW_FILE_COLUMN, ROW_POSITION_COLUMN};
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::DataType;

use super::{Assignment, ident, logical_scan};
use crate::Column;
use crate::session::Session;
use crate::table_commands::assign::names_match;

/// Whether `name` is one of the columns `lineage` names. They are metadata columns: a statement may
/// assign one, and the assignment is dropped (a Spark 4.1.0 + Iceberg 1.12.0 run), as the table
/// gives every row its own. The name matches under the session's case rule, as any column's.
pub(in crate::table_commands) fn is_lineage(
    lineage: Option<RowLineage>,
    name: &str,
    case_sensitive: bool,
) -> bool {
    lineage.is_some_and(|l| {
        [l.row_id, l.last_updated]
            .iter()
            .any(|c| names_match(c, name, case_sensitive))
    })
}

/// `assignments` without those of a lineage column the table has no column of its own for.
pub(super) fn without_lineage(
    assignments: &[Assignment],
    columns: &[TableColumn],
    lineage: Option<RowLineage>,
    case_sensitive: bool,
) -> Vec<Assignment> {
    let dropped = |a: &Assignment| {
        !a.nested()
            && is_lineage(lineage, &a.column, case_sensitive)
            && !columns
                .iter()
                .any(|c| names_match(&c.name, &a.column, case_sensitive))
    };
    assignments
        .iter()
        .filter(|a| !dropped(a))
        .cloned()
        .collect()
}

impl Session {
    /// The lineage columns an `op` on the table `quoted` has under the settings `conf`, `None` when it has none or cannot be
    /// opened (the statement then fails for its own reason).
    pub(in crate::table_commands) async fn row_lineage(
        &self,
        op: RowLevelOperation,
        quoted: &str,
        conf: &Config,
    ) -> Option<RowLineage> {
        let plain = self.for_row_level(quoted, conf);
        let probe = plain
            .analyze_variable_query(&format!("SELECT * FROM {quoted}"))
            .await
            .ok()?;
        // Planning opens a declared catalog's table.
        plain
            .physical_probe(&probe.analyzed, &probe.env)
            .await
            .ok()?;
        let scan = logical_scan(probe.analyzed.plan.root())?;
        let provider = probe.env.catalog.provider(&scan).ok()?;
        provider.row_level(op)?.capabilities().row_lineage
    }
}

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
/// as the join gives them. `repeats`: the rows hold some target rows more than once, as Spark's
/// copy-on-write `MERGE` without a `MATCHED` clause writes one that several source rows match. The
/// first copy is the row; the others are new rows (both NULL), since no two rows may share an id.
pub(in crate::table_commands) fn carried(
    lineage: Option<RowLineage>,
    alias: &str,
    changed: Option<Column>,
    repeats: bool,
) -> Result<Vec<Column>, KrishivError> {
    let Some(l) = lineage else {
        return Ok(Vec::new());
    };
    let own = |name: &str| crate::functions::expr(&format!("{}.{}", ident(alias), ident(name)));
    let null = || {
        Column::new(krishiv_plan::Expr::literal(krishiv_plan::Literal::Null(
            Some(DataType::Long),
        )))
    };
    let null_if =
        |when: Column, value| crate::functions::call_function("if", [when, null(), value]);
    let mut row_id = own(l.row_id)?;
    let mut last_updated = own(l.last_updated)?;
    if let Some(changed) = changed {
        last_updated = null_if(changed, last_updated);
    }
    if repeats {
        let (alias, file, position) = (
            ident(alias),
            ident(ROW_FILE_COLUMN),
            ident(ROW_POSITION_COLUMN),
        );
        let again = crate::functions::expr(&format!(
            "row_number() OVER (PARTITION BY {alias}.{file}, {alias}.{position} \
             ORDER BY {alias}.{position}) > 1"
        ))?;
        row_id = null_if(again.clone(), row_id);
        last_updated = null_if(again, last_updated);
    }
    Ok(vec![
        row_id.alias(l.row_id),
        last_updated.alias(l.last_updated),
    ])
}
