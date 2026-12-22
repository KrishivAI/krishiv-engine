// SPDX-License-Identifier: Apache-2.0
//! The `PARTITIONED BY` elements of a `CREATE TABLE`.

use super::*;

/// The `PARTITIONED BY` elements as column names and typed columns (Spark refuses a mix of both).
pub(super) fn partition_fields(
    fields: &[krishiv_sql::ast::PartitionField],
) -> Result<(Vec<String>, Vec<&krishiv_sql::ast::PartitionColumn>), KrishivError> {
    use krishiv_sql::ast::PartitionFieldKind;
    let mut names = Vec::new();
    let mut typed = Vec::new();
    let mut references = Vec::new();
    for f in fields {
        match &f.kind {
            PartitionFieldKind::Column(c) => {
                let ColumnName::Ident(ident) = &c.name else {
                    return Err(unsupported("IDENTIFIER() column names"));
                };
                names.push(ident.value.clone());
                typed.push(c);
            }
            PartitionFieldKind::Transform(t) => match (&t.name, t.args.is_empty()) {
                (DdlName::Parts(n), true) if n.parts.len() == 1 => {
                    names.push(n.parts[0].value.clone());
                    references.push(n.parts[0].value.clone());
                }
                _ => return Err(unsupported("partition transforms")),
            },
            _ => return Err(unsupported("this PARTITIONED BY element")),
        }
    }
    if !typed.is_empty() && !references.is_empty() {
        // `AstBuilder.partitionExpressions` (`operationNotAllowed`).
        let columns = typed
            .iter()
            .map(|c| {
                let name = match &c.name {
                    ColumnName::Ident(i) => i.value.clone(),
                    _ => String::new(),
                };
                let t = c
                    .data_type
                    .to_data_type()
                    .map(|t| t.catalog_string())
                    .unwrap_or_default();
                format!("{name} {t}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        return Err(krishiv_common::error::LegacyErrorTemp0035 {
            message: format!(
                "PARTITION BY: Cannot mix partition expressions and partition columns:\nExpressions: {}\nColumns: {columns}",
                references.join(", ")
            ),
        }
        .into());
    }
    Ok((names, typed))
}
