// SPDX-License-Identifier: Apache-2.0
//! `UPDATE .. SET s.a = v`: the assignments of a struct column's fields as one assignment of the
//! column, rebuilt as delta-spark's `UpdateExpressionsSupport.generateUpdateExpressions` does.

use krishiv_types::DataType;

use super::{Assignment, TableColumn, ident};
use crate::introspection::sql_literal;

/// An assigned name part list below the current struct, and the value's text.
type FieldValue<'a> = (&'a [String], &'a str);

/// The type of the column or struct field `parts` names. `None` when a name is unknown, or when a
/// part before the last is no struct (the fields of an array's or map's structs are not
/// assignable).
pub(super) fn target_type<'a>(
    columns: &'a [TableColumn],
    parts: &[String],
) -> Option<&'a DataType> {
    target(columns, parts).map(|(_, t)| t)
}

/// The column or struct field `parts` name: its own name as the table spells it (what
/// delta-spark's `castIfNeeded` gets as the column name, `targetCol.name`) and its type.
pub(super) fn target<'a>(
    columns: &'a [TableColumn],
    parts: &[String],
) -> Option<(&'a str, &'a DataType)> {
    let (first, rest) = parts.split_first()?;
    let column = columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(first))?;
    let start = (column.name.as_str(), &column.data_type);
    rest.iter().try_fold(start, |(_, t), part| match t {
        DataType::Struct(s) => s
            .fields()
            .iter()
            .find(|f| f.name().eq_ignore_ascii_case(part))
            .map(|f| (f.name(), f.data_type())),
        _ => None,
    })
}

/// The reference to `parts` of the table read as `alias`.
pub(super) fn reference(alias: &str, parts: &[String]) -> String {
    let mut out = ident(alias);
    for part in parts {
        out.push('.');
        out.push_str(&ident(part));
    }
    out
}

/// The keys of the first assignment that sets a column or field together with one of its own
/// fields (`s` and `s.a`), as written.
pub(super) fn conflict(assignments: &[Assignment]) -> Option<Vec<String>> {
    let below = |a: &Assignment, of: &Assignment| {
        a.parts.len() >= of.parts.len()
            && a.parts
                .iter()
                .zip(&of.parts)
                .all(|(x, y)| x.eq_ignore_ascii_case(y))
    };
    assignments.iter().find_map(|of| {
        let keys: Vec<String> = assignments
            .iter()
            .filter(|a| below(a, of))
            .map(|a| a.column.clone())
            .collect();
        (keys.len() > 1).then_some(keys)
    })
}

/// `assignments` with the fields of each struct column as one assignment of the column: a
/// `named_struct` of the new values and, for the other fields, the row's own. A `NULL` struct so
/// becomes a struct whose other fields are `NULL`, as in delta-spark.
pub(super) fn by_column(
    alias: &str,
    columns: &[TableColumn],
    assignments: &[Assignment],
) -> Vec<Assignment> {
    let mut out: Vec<Assignment> = Vec::with_capacity(assignments.len());
    for a in assignments {
        let Some(top) = a.parts.first().filter(|_| a.nested()) else {
            out.push(a.clone());
            continue;
        };
        if out.iter().any(|o| o.column.eq_ignore_ascii_case(top)) {
            continue;
        }
        let Some(column) = columns.iter().find(|c| c.name.eq_ignore_ascii_case(top)) else {
            continue;
        };
        let values: Vec<FieldValue<'_>> = assignments
            .iter()
            .filter(|b| b.nested())
            .filter_map(|b| {
                let (first, rest) = b.parts.split_first()?;
                first
                    .eq_ignore_ascii_case(top)
                    .then(|| (rest, b.value.as_deref().unwrap_or("NULL")))
            })
            .collect();
        let path = reference(alias, std::slice::from_ref(&column.name));
        out.push(Assignment {
            column: column.name.clone(),
            parts: vec![column.name.clone()],
            value: Some(rebuilt(&column.data_type, &path, &values)),
            declared_default: false,
        });
    }
    out
}

/// The struct at `path` with `values` in place of the fields they name.
fn rebuilt(data_type: &DataType, path: &str, values: &[FieldValue<'_>]) -> String {
    let DataType::Struct(s) = data_type else {
        return path.to_owned();
    };
    let fields: Vec<String> = s
        .fields()
        .iter()
        .map(|f| {
            let own: Vec<FieldValue<'_>> = values
                .iter()
                .filter_map(|(parts, value)| {
                    let (first, rest) = parts.split_first()?;
                    first
                        .eq_ignore_ascii_case(f.name())
                        .then_some((rest, *value))
                })
                .collect();
            let field = format!("{path}.{}", ident(f.name()));
            let value = match own.iter().find(|(rest, _)| rest.is_empty()) {
                Some((_, value)) => format!("({value})"),
                None if own.is_empty() => field,
                None => rebuilt(f.data_type(), &field, &own),
            };
            format!("{}, {value}", sql_literal(f.name()))
        })
        .collect();
    format!("named_struct({})", fields.join(", "))
}

#[cfg(test)]
mod tests {
    use krishiv_types::{StructField, StructType};

    use super::*;

    fn set(parts: &[&str], value: &str) -> Assignment {
        Assignment {
            column: parts.join("."),
            parts: parts.iter().map(|p| (*p).to_owned()).collect(),
            value: Some(value.to_owned()),
            declared_default: false,
        }
    }

    fn columns() -> Vec<TableColumn> {
        let inner = StructType::new([
            StructField::new("x", DataType::Integer, true),
            StructField::new("it's", DataType::String, true),
        ]);
        let outer = StructType::new([
            StructField::new("a", DataType::Integer, true),
            StructField::new("in", DataType::Struct(inner), true),
        ]);
        [("id", DataType::Integer), ("s", DataType::Struct(outer))]
            .map(|(name, data_type)| TableColumn {
                name: name.to_owned(),
                data_type,
                nullable: true,
                char_varchar: None,
            })
            .to_vec()
    }

    #[test]
    fn fields_of_one_struct_become_one_assignment() {
        let sets = [
            set(&["S", "a"], "7"),
            set(&["id"], "1"),
            set(&["s", "in", "X"], "id + 1"),
        ];
        let out = by_column("t", &columns(), &sets);
        let got: Vec<(&str, Option<&str>)> = out
            .iter()
            .map(|a| (a.column.as_str(), a.value.as_deref()))
            .collect();
        assert_eq!(
            got,
            [
                (
                    "s",
                    Some(
                        "named_struct('a', (7), 'in', \
                         named_struct('x', (id + 1), 'it\\'s', `t`.`s`.`in`.`it's`))"
                    )
                ),
                ("id", Some("1")),
            ]
        );
        assert!(out.iter().all(|a| !a.nested()));
    }

    #[test]
    fn a_struct_and_its_own_field_conflict() {
        let sets = [
            set(&["id"], "1"),
            set(&["s", "in", "x"], "1"),
            set(&["s", "IN"], "NULL"),
        ];
        assert_eq!(
            conflict(&sets),
            Some(vec!["s.in.x".to_owned(), "s.IN".to_owned()])
        );
        assert_eq!(
            conflict(&[set(&["s", "a"], "1"), set(&["s", "in"], "NULL")]),
            None
        );
    }

    #[test]
    fn target_types_follow_structs_only() {
        let c = columns();
        let ty = |parts: &[&str]| target_type(&c, &set(parts, "").parts).cloned();
        assert_eq!(ty(&["S", "in", "x"]), Some(DataType::Integer));
        // The table's spelling, not the statement's.
        let name = |parts: &[&str]| target(&c, &set(parts, "").parts).map(|(n, _)| n.to_owned());
        assert_eq!(name(&["S", "IN", "X"]).as_deref(), Some("x"));
        assert_eq!(name(&["ID"]).as_deref(), Some("id"));
        assert_eq!(ty(&["s", "nope"]), None);
        assert_eq!(ty(&["id", "x"]), None);
    }
}
