// SPDX-License-Identifier: Apache-2.0
//! The statements of Iceberg's SQL extensions as table changes, as the session translates them.

use krishiv_plan::analyzer::{FieldTransform, TableChange, TransformArg, WriteOrderField};
use krishiv_plan::{NullOrdering, SortDirection};
use krishiv_sql::ast::{
    DdlName, Expr, ExprKind, IdentifierFields, Literal, PartitionFieldChange, PartitionTransform,
    WriteOrdering, WriteSpec,
};

use super::{path_of, set, source};

pub(super) fn partition_field(change: &PartitionFieldChange, sql: &str) -> TableChange {
    match change {
        PartitionFieldChange::Add { field, name, .. } => TableChange::AddPartitionField {
            transform: transform(field, sql),
            name: name.as_ref().map(|n| n.value.clone()),
        },
        PartitionFieldChange::Drop { field, .. } => TableChange::DropPartitionField {
            transform: transform(field, sql),
        },
        PartitionFieldChange::Replace { from, to, name, .. } => {
            TableChange::ReplacePartitionField {
                from: transform(from, sql),
                to: transform(to, sql),
                name: name.as_ref().map(|n| n.value.clone()),
            }
        }
    }
}

pub(super) fn write_order(spec: &WriteSpec, sql: &str) -> Vec<TableChange> {
    let (items, locally) = match &spec.ordering {
        Some(WriteOrdering::Ordered { locally, fields }) => (fields.as_slice(), *locally),
        _ => (&[][..], false),
    };
    let mode = match (spec.distributed_by_partition, items.is_empty(), locally) {
        (true, ..) => Some("hash"),
        (_, true, _) => Some("none"),
        (.., true) => None,
        _ => Some("range"),
    };
    let fields = items
        .iter()
        .map(|item| {
            let ascending = item.asc.unwrap_or(true);
            let direction = if ascending {
                SortDirection::Ascending
            } else {
                SortDirection::Descending
            };
            let nulls = if item.nulls_first.unwrap_or(ascending) {
                NullOrdering::NullsFirst
            } else {
                NullOrdering::NullsLast
            };
            WriteOrderField::new(transform(&item.transform, sql), direction, nulls)
        })
        .collect();
    let mut changes = vec![TableChange::WriteOrder {
        fields,
        case_sensitive: false,
    }];
    changes.extend(mode.map(|m| set("write.distribution-mode", m)));
    changes
}

pub(super) fn identifier_fields(fields: &IdentifierFields) -> TableChange {
    let columns = fields.columns.iter().map(|c| path_of(c).join("."));
    let columns = columns.collect();
    if fields.set {
        TableChange::SetIdentifierFields { columns }
    } else {
        TableChange::DropIdentifierFields { columns }
    }
}

fn transform(t: &PartitionTransform, sql: &str) -> FieldTransform {
    let DdlName::Parts(name) = &t.name else {
        panic!("{:?}", t.name)
    };
    let parts: Vec<String> = name.parts.iter().map(|p| p.value.clone()).collect();
    if t.args.is_empty() {
        return FieldTransform::identity(parts);
    }
    let args = t.args.iter().map(|arg| argument(arg, sql)).collect();
    FieldTransform::new(parts.join("."), args)
}

fn argument(arg: &Expr, sql: &str) -> TransformArg {
    if let Some(path) = column(arg) {
        return TransformArg::Column(path);
    }
    if let ExprKind::Literal(Literal::Number { text, .. }) = &arg.kind
        && let Ok(value) = text.parse()
    {
        return TransformArg::Integer(value);
    }
    TransformArg::Other(source(arg, sql))
}

fn column(e: &Expr) -> Option<Vec<String>> {
    match &e.kind {
        ExprKind::Column(parts) => Some(parts.iter().map(|p| p.value.clone()).collect()),
        ExprKind::Field(inner, field) => {
            let mut path = column(inner)?;
            path.push(field.value.clone());
            Some(path)
        }
        _ => None,
    }
}
