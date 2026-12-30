// SPDX-License-Identifier: Apache-2.0
//! The JSON form of [`TableChange`]s: how a connector's internal `ALTER TABLE` procedure receives them. The text
//! lives within one call and is never stored, so it carries no version; `CALL` can pass any text, so reading checks
//! every field and refuses names it does not know.

use krishiv_types::DataType;
use serde_json::{Map, Value, json};

use super::{ColumnPosition, FieldTransform, TableChange, TransformArg, WriteOrderField};
use crate::expr::{NullOrdering, SortDirection};

/// The JSON text of `changes`, or `None` when one of them has no JSON form (clustering, constraints).
#[must_use]
pub fn table_changes_to_json(changes: &[TableChange]) -> Option<String> {
    let all: Option<Vec<Value>> = changes.iter().map(encode).collect();
    Some(Value::Array(all?).to_string())
}

/// The changes of a [`table_changes_to_json`] text.
///
/// # Errors
/// What is wrong with the text, for the caller's own error class.
pub fn table_changes_from_json(text: &str) -> Result<Vec<TableChange>, String> {
    let value: Value = serde_json::from_str(text).map_err(|e| format!("not JSON: {e}"))?;
    let Value::Array(items) = value else {
        return Err("not a JSON array".to_owned());
    };
    items.into_iter().map(decode).collect()
}

fn encode(change: &TableChange) -> Option<Value> {
    Some(match change {
        TableChange::SetProperty { key, value } => {
            json!({"change": "set-property", "key": key, "value": value})
        }
        TableChange::RemoveProperty { key } => json!({"change": "remove-property", "key": key}),
        TableChange::AddColumn {
            path,
            data_type,
            declared,
            nullable,
            comment,
            position,
            default,
        } => json!({
            "change": "add-column", "path": path, "type": data_type.json(), "declared": declared,
            "nullable": nullable, "comment": comment, "position": position.as_ref().map(encode_position),
            "default": default,
        }),
        TableChange::RenameColumn { path, new_name } => {
            json!({"change": "rename-column", "path": path, "name": new_name})
        }
        TableChange::UpdateColumnType {
            path,
            data_type,
            declared,
        } => json!({
            "change": "column-type", "path": path, "type": data_type.json(), "declared": declared,
        }),
        TableChange::UpdateColumnNullability { path, nullable } => {
            json!({"change": "column-nullability", "path": path, "nullable": nullable})
        }
        TableChange::UpdateColumnComment { path, comment } => {
            json!({"change": "column-comment", "path": path, "comment": comment})
        }
        TableChange::UpdateColumnPosition { path, position } => {
            json!({"change": "column-position", "path": path, "position": encode_position(position)})
        }
        TableChange::UpdateColumnDefault { path, default } => {
            json!({"change": "column-default", "path": path, "default": default})
        }
        TableChange::DeleteColumn { path, if_exists } => {
            json!({"change": "delete-column", "path": path, "if-exists": if_exists})
        }
        TableChange::DeleteAllColumns => json!({"change": "delete-all-columns"}),
        TableChange::AddPartitionField { transform, name } => json!({
            "change": "add-partition-field", "transform": encode_transform(transform), "name": name,
        }),
        TableChange::DropPartitionField { transform } => {
            json!({"change": "drop-partition-field", "transform": encode_transform(transform)})
        }
        TableChange::ReplacePartitionField { from, to, name } => json!({
            "change": "replace-partition-field", "from": encode_transform(from),
            "transform": encode_transform(to), "name": name,
        }),
        TableChange::WriteOrder {
            fields,
            case_sensitive,
        } => {
            let fields: Vec<Value> = fields.iter().map(encode_order).collect();
            json!({"change": "write-order", "fields": fields, "case-sensitive": case_sensitive})
        }
        TableChange::SetIdentifierFields { columns } => {
            json!({"change": "set-identifier-fields", "columns": columns})
        }
        TableChange::DropIdentifierFields { columns } => {
            json!({"change": "drop-identifier-fields", "columns": columns})
        }
        TableChange::ClusterBy { .. }
        | TableChange::AddConstraint { .. }
        | TableChange::DropConstraint { .. } => return None,
    })
}

fn encode_position(position: &ColumnPosition) -> Value {
    match position {
        ColumnPosition::First => json!("first"),
        ColumnPosition::After(name) => json!({"after": name}),
    }
}

fn encode_transform(transform: &FieldTransform) -> Value {
    let args: Vec<Value> = transform
        .args
        .iter()
        .map(|arg| match arg {
            TransformArg::Column(path) => json!({"column": path}),
            TransformArg::Integer(n) => json!({"integer": n}),
            TransformArg::Other(text) => json!({"other": text}),
        })
        .collect();
    json!({"name": transform.name, "args": args})
}

fn encode_order(field: &WriteOrderField) -> Value {
    json!({
        "transform": encode_transform(&field.transform),
        "descending": field.direction == SortDirection::Descending,
        "nulls-first": field.nulls == NullOrdering::NullsFirst,
    })
}

/// The fields of one change; each is taken once, and [`Fields::end`] refuses what is left.
struct Fields(Map<String, Value>);

impl Fields {
    fn optional<T>(
        &mut self,
        name: &str,
        read: impl FnOnce(Value) -> Option<T>,
    ) -> Result<Option<T>, String> {
        match self.0.remove(name) {
            None | Some(Value::Null) => Ok(None),
            Some(value) => read(value)
                .map(Some)
                .ok_or_else(|| format!("the field `{name}` has the wrong type")),
        }
    }

    fn required<T>(
        &mut self,
        name: &str,
        read: impl FnOnce(Value) -> Option<T>,
    ) -> Result<T, String> {
        self.optional(name, read)?
            .ok_or_else(|| format!("the field `{name}` is missing"))
    }

    /// A field that must be there and may be `null`: where `null` clears something, a missing field is a mistake.
    fn nullable<T>(
        &mut self,
        name: &str,
        read: impl FnOnce(Value) -> Option<T>,
    ) -> Result<Option<T>, String> {
        if !self.0.contains_key(name) {
            return Err(format!("the field `{name}` is missing"));
        }
        self.optional(name, read)
    }

    fn path(&mut self) -> Result<Vec<String>, String> {
        self.required("path", column_path)
    }

    fn data_type(&mut self) -> Result<DataType, String> {
        let text = self.required("type", string)?;
        DataType::from_json(&text).map_err(|e| format!("the field `type` is not a type: {e}"))
    }

    fn end(self) -> Result<(), String> {
        match self.0.keys().next() {
            Some(name) => Err(format!("unknown field `{name}`")),
            None => Ok(()),
        }
    }
}

fn string(value: Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s),
        _ => None,
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "a reader of `Fields::required`, which hands the value over"
)]
fn boolean(value: Value) -> Option<bool> {
    value.as_bool()
}

fn position(value: Value) -> Option<ColumnPosition> {
    match value {
        Value::String(s) if s == "first" => Some(ColumnPosition::First),
        Value::Object(mut fields) if fields.len() == 1 => fields
            .remove("after")
            .and_then(string)
            .map(ColumnPosition::After),
        _ => None,
    }
}

/// A path has at least one part.
fn column_path(value: Value) -> Option<Vec<String>> {
    list(value, string).filter(|parts| !parts.is_empty())
}

fn list<T>(value: Value, read: impl Fn(Value) -> Option<T>) -> Option<Vec<T>> {
    match value {
        Value::Array(items) => items.into_iter().map(read).collect(),
        _ => None,
    }
}

fn strings(value: Value) -> Option<Vec<String>> {
    list(value, string)
}

fn argument(value: Value) -> Option<TransformArg> {
    let mut f = object(value)?;
    let arg = if let Some(path) = f.optional("column", column_path).ok()? {
        TransformArg::Column(path)
    } else if let Some(n) = f.optional("integer", |v| v.as_i64()).ok()? {
        TransformArg::Integer(n)
    } else {
        TransformArg::Other(f.required("other", string).ok()?)
    };
    f.end().ok()?;
    Some(arg)
}

fn transform(value: Value) -> Option<FieldTransform> {
    let mut f = object(value)?;
    let name = f.required("name", string).ok()?;
    let args = f.required("args", |v| list(v, argument)).ok()?;
    f.end().ok()?;
    Some(FieldTransform::new(name, args))
}

fn order_field(value: Value) -> Option<WriteOrderField> {
    let mut f = object(value)?;
    let field = WriteOrderField::new(
        f.required("transform", transform).ok()?,
        if f.required("descending", boolean).ok()? {
            SortDirection::Descending
        } else {
            SortDirection::Ascending
        },
        if f.required("nulls-first", boolean).ok()? {
            NullOrdering::NullsFirst
        } else {
            NullOrdering::NullsLast
        },
    );
    f.end().ok()?;
    Some(field)
}

fn object(value: Value) -> Option<Fields> {
    match value {
        Value::Object(fields) => Some(Fields(fields)),
        _ => None,
    }
}

fn decode(value: Value) -> Result<TableChange, String> {
    let Value::Object(fields) = value else {
        return Err("a change is not a JSON object".to_owned());
    };
    let mut f = Fields(fields);
    let kind = f.required("change", string)?;
    let change = match kind.as_str() {
        "set-property" => TableChange::SetProperty {
            key: f.required("key", string)?,
            value: f.required("value", string)?,
        },
        "remove-property" => TableChange::RemoveProperty {
            key: f.required("key", string)?,
        },
        "add-column" => TableChange::AddColumn {
            path: f.path()?,
            data_type: f.data_type()?,
            declared: f.optional("declared", string)?,
            nullable: f.required("nullable", boolean)?,
            comment: f.optional("comment", string)?,
            position: f.optional("position", position)?,
            default: f.optional("default", string)?,
        },
        "rename-column" => TableChange::RenameColumn {
            path: f.path()?,
            new_name: f.required("name", string)?,
        },
        "column-type" => TableChange::UpdateColumnType {
            path: f.path()?,
            data_type: f.data_type()?,
            declared: f.optional("declared", string)?,
        },
        "column-nullability" => TableChange::UpdateColumnNullability {
            path: f.path()?,
            nullable: f.required("nullable", boolean)?,
        },
        "column-comment" => TableChange::UpdateColumnComment {
            path: f.path()?,
            comment: f.nullable("comment", string)?,
        },
        "column-position" => TableChange::UpdateColumnPosition {
            path: f.path()?,
            position: f.required("position", position)?,
        },
        "column-default" => TableChange::UpdateColumnDefault {
            path: f.path()?,
            default: f.nullable("default", string)?,
        },
        "delete-column" => TableChange::DeleteColumn {
            path: f.path()?,
            if_exists: f.required("if-exists", boolean)?,
        },
        "delete-all-columns" => TableChange::DeleteAllColumns,
        "add-partition-field" => TableChange::AddPartitionField {
            transform: f.required("transform", transform)?,
            name: f.optional("name", string)?,
        },
        "drop-partition-field" => TableChange::DropPartitionField {
            transform: f.required("transform", transform)?,
        },
        "replace-partition-field" => TableChange::ReplacePartitionField {
            from: f.required("from", transform)?,
            to: f.required("transform", transform)?,
            name: f.optional("name", string)?,
        },
        "write-order" => TableChange::WriteOrder {
            fields: f.required("fields", |v| list(v, order_field))?,
            case_sensitive: f.required("case-sensitive", boolean)?,
        },
        "set-identifier-fields" => TableChange::SetIdentifierFields {
            columns: f.required("columns", strings)?,
        },
        "drop-identifier-fields" => TableChange::DropIdentifierFields {
            columns: f.required("columns", strings)?,
        },
        other => return Err(format!("unknown change `{other}`")),
    };
    f.end()?;
    Ok(change)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|p| (*p).to_owned()).collect()
    }

    fn bucket() -> FieldTransform {
        FieldTransform::new(
            "bucket",
            vec![
                TransformArg::Integer(-16),
                TransformArg::Column(path(&["id"])),
                TransformArg::Other("'x'".into()),
            ],
        )
    }

    #[test]
    fn every_change_comes_back_as_it_went() {
        let nested = DataType::from_json(
            r#"{"type":"struct","fields":[{"name":"a b","type":"decimal(9,2)","nullable":false,"metadata":{"comment":"c"}}]}"#,
        )
        .unwrap();
        let add = |comment: Option<&str>, position, default: Option<&str>| TableChange::AddColumn {
            path: path(&["p", "x.y"]),
            data_type: nested.clone(),
            declared: default.map(|_| "char(3)".to_owned()),
            nullable: comment.is_none(),
            comment: comment.map(str::to_owned),
            position,
            default: default.map(str::to_owned),
        };
        let changes = vec![
            TableChange::SetProperty {
                key: "k".into(),
                value: "\"v\"\n".into(),
            },
            TableChange::RemoveProperty { key: "k".into() },
            add(None, None, None),
            add(Some(""), Some(ColumnPosition::First), Some("1")),
            add(Some("c"), Some(ColumnPosition::After("first".into())), None),
            TableChange::RenameColumn {
                path: path(&["a"]),
                new_name: "b".into(),
            },
            TableChange::UpdateColumnType {
                path: path(&["a"]),
                data_type: DataType::Long,
                declared: None,
            },
            TableChange::UpdateColumnNullability {
                path: path(&["a"]),
                nullable: true,
            },
            TableChange::UpdateColumnComment {
                path: path(&["a"]),
                comment: None,
            },
            TableChange::UpdateColumnPosition {
                path: path(&["a"]),
                position: ColumnPosition::First,
            },
            TableChange::UpdateColumnDefault {
                path: path(&["a"]),
                default: None,
            },
            TableChange::DeleteColumn {
                path: path(&["a"]),
                if_exists: true,
            },
            TableChange::DeleteAllColumns,
            TableChange::AddPartitionField {
                transform: bucket(),
                name: Some("shard".into()),
            },
            TableChange::DropPartitionField {
                transform: FieldTransform::identity(path(&["p", "x"])),
            },
            TableChange::ReplacePartitionField {
                from: FieldTransform::identity(path(&["a"])),
                to: bucket(),
                name: None,
            },
            TableChange::WriteOrder {
                fields: vec![
                    WriteOrderField::new(
                        bucket(),
                        SortDirection::Ascending,
                        NullOrdering::NullsLast,
                    ),
                    WriteOrderField::new(
                        FieldTransform::identity(path(&["a"])),
                        SortDirection::Descending,
                        NullOrdering::NullsFirst,
                    ),
                ],
                case_sensitive: true,
            },
            TableChange::SetIdentifierFields {
                columns: path(&["a", "p.x"]),
            },
            TableChange::DropIdentifierFields {
                columns: path(&["a"]),
            },
        ];
        let text = table_changes_to_json(&changes).unwrap();
        assert_eq!(table_changes_from_json(&text).unwrap(), changes);
    }

    #[test]
    fn changes_without_a_json_form_are_not_written() {
        let drop = TableChange::DropConstraint {
            name: "c".into(),
            if_exists: false,
        };
        assert_eq!(table_changes_to_json(&[drop]), None);
    }

    #[test]
    fn a_text_that_is_not_changes_is_refused() {
        for (text, want) in [
            ("nope", "not JSON"),
            ("{}", "not a JSON array"),
            ("[1]", "a change is not a JSON object"),
            ("[{}]", "the field `change` is missing"),
            (
                r#"[{"change":"drop-table"}]"#,
                "unknown change `drop-table`",
            ),
            (
                r#"[{"change":"remove-property"}]"#,
                "the field `key` is missing",
            ),
            (
                r#"[{"change":"remove-property","key":1}]"#,
                "the field `key` has the wrong type",
            ),
            (
                r#"[{"change":"remove-property","key":"k","value":"v"}]"#,
                "unknown field `value`",
            ),
            (
                r#"[{"change":"delete-column","path":[],"if-exists":false}]"#,
                "the field `path` has the wrong type",
            ),
            (
                r#"[{"change":"delete-column","path":["a",1],"if-exists":false}]"#,
                "the field `path` has the wrong type",
            ),
            (
                r#"[{"change":"column-comment","path":["a"]}]"#,
                "the field `comment` is missing",
            ),
            (
                r#"[{"change":"column-default","path":["a"]}]"#,
                "the field `default` is missing",
            ),
            (
                r#"[{"change":"column-type","path":["a"],"type":"\"nope\""}]"#,
                "the field `type` is not a type",
            ),
            (
                r#"[{"change":"column-position","path":["a"],"position":"last"}]"#,
                "the field `position` has the wrong type",
            ),
            (
                r#"[{"change":"drop-partition-field","transform":{"name":"x","args":[{}]}}]"#,
                "the field `transform` has the wrong type",
            ),
            (
                r#"[{"change":"drop-partition-field","transform":{"name":"x","args":[],"n":1}}]"#,
                "the field `transform` has the wrong type",
            ),
            (
                r#"[{"change":"write-order","fields":[1],"case-sensitive":true}]"#,
                "the field `fields` has the wrong type",
            ),
        ] {
            let got = table_changes_from_json(text).unwrap_err();
            assert!(got.starts_with(want), "{text}: {got}");
        }
    }
}
