// SPDX-License-Identifier: Apache-2.0
//! Column defaults on Delta tables (D5, DF-7): the checks of a new table's columns (each default by
//! `column_default.rs`), and the Delta DDL Krishiv refuses by name (CHECK constraints, generated and
//! identity columns, design note 0.4-delta-actions section 3.3).

use krishiv_sql::ast::{ColumnDef, TableElement};

use super::*;

impl Session {
    /// The `DEFAULT` of each column of `defs` checked (see [`Self::check_column_default`]),
    /// with `columns` the same columns as stored (their types).
    pub(super) async fn check_column_defaults(
        &self,
        defs: &[&ColumnDef],
        columns: &[StoreColumn],
        original: &str,
        statement: &str,
    ) -> Result<(), KrishivError> {
        for (def, column) in defs.iter().zip(columns) {
            if let Some(default) = &def.default {
                let text = original
                    .get(default.span.start..default.span.end)
                    .unwrap_or_default();
                self.check_column_default(
                    &column.name,
                    &column.data_type,
                    default,
                    text,
                    statement,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// The refusals of a Delta `CREATE TABLE` before anything is read or written: a table
    /// constraint is Spark's own `UNSUPPORTED_FEATURE.TABLE_OPERATION` (`DEFAULTS.json`
    /// `create_with_check`); a generated or identity column is refused by name with the writer
    /// feature it needs (design note 0.4-delta-actions section 3.3: the kernel refuses every
    /// later write to such a table). Then each column default is checked.
    ///
    /// `quoted` names the table in a refusal by name; `qualified` in Spark's (with its catalog).
    pub(super) async fn check_delta_create(
        &self,
        t: &CreateTable,
        quoted: &str,
        qualified: &str,
        original: &str,
    ) -> Result<(), KrishivError> {
        let constraint = t.elements.iter().any(|e| match e {
            TableElement::Column(def) => !def.constraints.is_empty(),
            _ => true,
        });
        if constraint {
            return Err(spark_table_constraint(qualified));
        }
        let mut features: Vec<&str> = Vec::new();
        for e in &t.elements {
            if let TableElement::Column(def) = e
                && let Some(g) = &def.generated
            {
                let feature = match g.kind {
                    krishiv_sql::ast::GeneratedKind::Identity(_) => "identityColumns",
                    _ => "generatedColumns",
                };
                if !features.contains(&feature) {
                    features.push(feature);
                }
            }
        }
        if !features.is_empty() {
            return Err(krishiv_connectors_delta::features::refuse_for_write(
                quoted, &features,
            ));
        }
        let defs: Vec<&ColumnDef> = t
            .elements
            .iter()
            .filter_map(|e| match e {
                TableElement::Column(def) => Some(&**def),
                _ => None,
            })
            .collect();
        if defs.iter().all(|d| d.default.is_none()) {
            return Ok(());
        }
        let columns = self.columns_of(t, original)?;
        self.check_column_defaults(&defs, &columns, original, "CREATE TABLE")
            .await
    }
}

/// Spark's refusal of a table constraint on a table whose catalog does not take constraints
/// (`UNSUPPORTED_FEATURE.TABLE_OPERATION`, operation `table constraint`, the name with its
/// catalog).
pub(super) fn spark_table_constraint(qualified: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: qualified.to_owned(),
        operation: "table constraint".to_owned(),
    }
    .into()
}
