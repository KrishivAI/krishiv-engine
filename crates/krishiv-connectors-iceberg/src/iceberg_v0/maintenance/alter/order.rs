// SPDX-License-Identifier: Apache-2.0
//! `WRITE ORDERED BY` and its relatives: the table's new default sort order (Iceberg's `BaseReplaceSortOrder`).

use iceberg::spec::{NullOrder, SortDirection, SortField, SortOrder, TableMetadata};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::WriteOrderField;
use krishiv_plan::{NullOrdering, SortDirection as WrittenDirection};

use super::columns::collection_around;
use super::terms::Term;
use super::{Change, unsupported};

/// Iceberg's id of the order without fields.
const UNSORTED: i64 = 0;

/// Makes `fields` the default sort order; `None` when it is already. An order the table had before is used again.
pub(super) fn change(
    table: &str,
    meta: &TableMetadata,
    fields: &[WriteOrderField],
    case_sensitive: bool,
) -> Result<Option<Change>, KrishivError> {
    let schema = meta.current_schema();
    let fields = fields
        .iter()
        .map(|field| {
            let bound =
                Term::read(table, &field.transform)?.bind(table, schema, case_sensitive, "sort")?;
            if let Some(collection) = collection_around(schema, bound.source_id) {
                let message = format!("Invalid sort field parent: {collection}");
                return Err(unsupported(table, message));
            }
            Ok(SortField {
                source_id: bound.source_id,
                transform: bound.transform,
                direction: match field.direction {
                    WrittenDirection::Ascending => SortDirection::Ascending,
                    WrittenDirection::Descending => SortDirection::Descending,
                },
                null_order: match field.nulls {
                    NullOrdering::NullsFirst => NullOrder::First,
                    NullOrdering::NullsLast => NullOrder::Last,
                },
            })
        })
        .collect::<Result<Vec<_>, KrishivError>>()?;
    let current = meta.default_sort_order();
    if current.fields == fields {
        return Ok(None);
    }
    let requirements = vec![TableRequirement::DefaultSortOrderIdMatch {
        default_sort_order_id: meta.default_sort_order_id(),
    }];
    let known = meta.sort_orders_iter().filter(|o| o.fields == fields);
    if let Some(sort_order_id) = known.map(|o| o.order_id).min() {
        let updates = vec![TableUpdate::SetDefaultSortOrder { sort_order_id }];
        return Ok(Some((requirements, updates)));
    }
    let sort_order = if fields.is_empty() {
        SortOrder::unsorted_order()
    } else {
        let last = meta.sort_orders_iter().map(|o| o.order_id).max();
        SortOrder::builder()
            .with_order_id(last.unwrap_or(UNSORTED).saturating_add(1))
            .with_fields(fields)
            .build(schema)
            .map_err(|e| unsupported(table, e.message().to_owned()))?
    };
    let updates = vec![
        TableUpdate::AddSortOrder { sort_order },
        TableUpdate::SetDefaultSortOrder { sort_order_id: -1 },
    ];
    Ok(Some((requirements, updates)))
}
