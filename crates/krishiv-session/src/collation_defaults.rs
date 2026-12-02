// SPDX-License-Identifier: Apache-2.0
//! The collation checks `CREATE TABLE` and `ALTER TABLE .. ADD COLUMNS` need before they run (ADR
//! 0043 Decision 7, design `P2-collations.md` section 3.2): a schema default while schema-level
//! collations are off, and a collated map key, read on the type after the table's `DEFAULT
//! COLLATION` is applied (Spark checks the resolved type). Table and view defaults themselves are
//! honoured where the statement runs, except a CTAS under a table default, which is refused.

use krishiv_common::error::{
    KrishivError, UnsupportedFeatureCollationsInMapKeys, UnsupportedFeatureObjectLevelCollations,
    UnsupportedFeatureSchemaLevelCollations,
};
use krishiv_sql::ast::{AlterTableAction, Statement, TableElement};
use krishiv_types::DataType;

/// Whether `dt` holds a map whose key holds a collated string.
fn collated_map_key(dt: &DataType) -> bool {
    dt.any_type(&|x| matches!(x, DataType::Map(m) if m.key_type().contains_collation()))
}

/// The type of a column as the table stores it: `spec` under the table's `DEFAULT COLLATION`.
fn declared(
    spec: &krishiv_sql::ast::DataTypeSpec,
    default: Option<&krishiv_sql::ast::ObjectName>,
) -> Result<DataType, KrishivError> {
    match default {
        Some(c) => crate::table_commands::with_default_collation(spec, c).to_data_type(),
        None => spec.to_data_type(),
    }
}

/// Whether `dt` holds a map whose key holds a collated string (`pub(crate)`: `ADD COLUMNS` asks it
/// again once the table's default is known).
pub(crate) fn refuse_collated_map_key(dt: &DataType) -> Result<(), KrishivError> {
    if collated_map_key(dt) {
        return Err(UnsupportedFeatureCollationsInMapKeys {}.into());
    }
    Ok(())
}

/// Fails for a schema default collation with the switch off, or a collated map key.
///
/// # Errors
/// `UNSUPPORTED_FEATURE.SCHEMA_LEVEL_COLLATIONS`, `.OBJECT_LEVEL_COLLATIONS` (a CTAS under a table
/// default) and `.COLLATIONS_IN_MAP_KEYS` as Spark 4.2 raises them with its switches off.
///
/// With `schema_level` (`spark.sql.collation.schemaLevel.enabled`) a schema's default is stored and
/// shown (`DESCRIBE SCHEMA`); a table or view in such a schema is refused where it is created.
pub(crate) fn refuse_unhonoured(
    statement: &Statement,
    schema_level: bool,
) -> Result<(), KrishivError> {
    match statement {
        Statement::CreateNamespace(n) if n.collation.is_some() && !schema_level => {
            Err(UnsupportedFeatureSchemaLevelCollations {}.into())
        }
        Statement::CreateTable(t) => {
            // A CTAS query is not analysed under the table's default (its literals and casts would
            // stay `UTF8_BINARY` where Spark types them with it), so it is refused.
            if t.collation.is_some() && t.as_query.is_some() {
                return Err(UnsupportedFeatureObjectLevelCollations {}.into());
            }
            for element in &t.elements {
                if let TableElement::Column(c) = element
                    && let Ok(dt) = declared(&c.data_type, t.collation.as_ref())
                    && collated_map_key(&dt)
                {
                    return Err(UnsupportedFeatureCollationsInMapKeys {}.into());
                }
            }
            Ok(())
        }
        Statement::AlterTable(a) => match &a.action {
            AlterTableAction::AddColumns(columns) => {
                for c in columns {
                    if let Ok(dt) = c.data_type.to_data_type()
                        && collated_map_key(&dt)
                    {
                        return Err(UnsupportedFeatureCollationsInMapKeys {}.into());
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        },
        // A permanent view's default is honoured (its text analyses under it): nothing to refuse.
        _ => Ok(()),
    }
}
