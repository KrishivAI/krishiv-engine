// SPDX-License-Identifier: Apache-2.0
//! Column changes on a schema, without a table.

use arrow_schema_59::{DataType as L, Field as LanceArrow, Fields, Schema as LanceArrowSchema};
use krishiv_common::error::ErrorClass;

use super::*;

/// `id BIGINT NOT NULL, name STRING, s STRUCT<x INT, y STRING>, arr ARRAY<STRUCT<a INT>>,
/// m MAP<STRING, STRUCT<v INT>>`, with ids.
fn schema() -> Schema {
    let field = |name: &str, ty: L| LanceArrow::new(name, ty, true);
    let one = |name: &str| L::Struct(Fields::from(vec![field(name, L::Int32)]));
    let entries = L::Struct(Fields::from(vec![
        LanceArrow::new("key", L::Utf8, false),
        field("value", one("v")),
    ]));
    let mut schema = Schema::try_from(&LanceArrowSchema::new(vec![
        LanceArrow::new("id", L::Int64, false),
        field("name", L::Utf8),
        field(
            "s",
            L::Struct(Fields::from(vec![
                field("x", L::Int32),
                field("y", L::Utf8),
            ])),
        ),
        field("arr", L::List(Arc::new(field("item", one("a"))))),
        field(
            "m",
            L::Map(Arc::new(LanceArrow::new("entries", entries, false)), false),
        ),
    ]))
    .unwrap();
    schema.set_field_id(None);
    schema
}

fn path(text: &str) -> Vec<String> {
    text.split('.').map(str::to_owned).collect()
}

fn request(action: AlterAction) -> AlterRequest {
    AlterRequest {
        action,
        table: "`t`".to_owned(),
        case_sensitive: false,
    }
}

fn column(at: &str, position: Option<Position>) -> NewColumn {
    let mut parent = path(at);
    let name = parent.pop().unwrap();
    NewColumn {
        parent,
        field: ArrowField::new(name, ArrowType::Int32, true),
        position,
    }
}

fn add(columns: Vec<NewColumn>) -> AlterAction {
    AlterAction::AddColumns(columns)
}

fn change(at: &str, change: ColumnChange) -> AlterAction {
    AlterAction::ChangeColumn {
        path: path(at),
        change,
    }
}

fn drop(paths: &[&str], if_exists: bool) -> AlterAction {
    AlterAction::DropColumns {
        paths: paths.iter().map(|p| path(p)).collect(),
        if_exists,
    }
}

fn rename_to(at: &str, name: &str) -> AlterAction {
    AlterAction::RenameColumn {
        path: path(at),
        name: name.to_owned(),
    }
}

/// The schema after `action`, and the kind of change.
fn after(action: AlterAction) -> (Schema, Option<Edit>) {
    let mut schema = schema();
    let edit = edit(&mut schema, &request(action)).unwrap();
    (schema, edit)
}

fn refusal(action: AlterAction) -> (ErrorClass, String) {
    let error = edit(&mut schema(), &request(action)).unwrap_err();
    (error.error_class(), error.to_string())
}

fn names(fields: &[Field]) -> Vec<&str> {
    fields.iter().map(|f| f.name.as_str()).collect()
}

fn at<'a>(schema: &'a Schema, text: &str) -> &'a Field {
    field_at(
        &schema.fields,
        &locate(&schema.fields, &path(text), true).unwrap(),
    )
    .unwrap()
}

#[test]
fn columns_are_added_where_the_statement_says() {
    let (schema, edit) = after(add(vec![
        column("a", Some(Position::First)),
        column("b", Some(Position::After("A".to_owned()))),
        column("c", None),
    ]));
    assert_eq!(edit, Some(Edit::Added));
    let expected = ["a", "b", "id", "name", "s", "arr", "m", "c"];
    assert_eq!(names(&schema.fields), expected);

    let (schema, _) = after(add(vec![
        column("s.z", Some(Position::After("x".to_owned()))),
        column("arr.element.b", None),
        column("m.value.w", Some(Position::First)),
    ]));
    assert_eq!(names(&at(&schema, "s").children), ["x", "z", "y"]);
    assert_eq!(names(&at(&schema, "arr.element").children), ["a", "b"]);
    assert_eq!(names(&at(&schema, "m.value").children), ["w", "v"]);
}

#[test]
fn new_columns_get_ids_after_the_highest_one_and_the_others_keep_theirs() {
    let before = schema();
    let max = before.max_field_id().unwrap();
    // The table once had columns with ids up to `max + 5`.
    let (mut schema, _) = after(add(vec![column("s.z", Some(Position::First))]));
    schema.try_set_field_id(Some(max + 5)).unwrap();
    schema.validate().unwrap();
    assert_eq!(at(&schema, "s.z").id, max + 6);
    assert_eq!(at(&schema, "s.z").parent_id, at(&schema, "s").id);
    for name in ["id", "s", "s.x", "s.y", "arr.element.a", "m.value.v"] {
        assert_eq!(at(&schema, name).id, at(&before, name).id, "{name}");
    }
}

#[test]
fn a_column_that_cannot_be_added_is_refused() {
    let (class, text) = refusal(add(vec![column("NAME", None)]));
    assert_eq!(class, ErrorClass::FieldAlreadyExists);
    assert!(
        text.contains("Cannot add column, because `NAME` already exists in \"STRUCT<id: BIGINT NOT NULL, name: STRING"),
        "{text}"
    );

    let class = |action| refusal(action).0;
    let twice = vec![column("n", None), column("N", None)];
    assert_eq!(class(add(twice)), ErrorClass::ColumnAlreadyExists);
    let missing = add(vec![column("nope.x", None)]);
    assert_eq!(class(missing), ErrorClass::UnresolvedColumnWithSuggestion);
    for not_a_struct in ["name.x", "name.x.y", "arr.x.y"] {
        let expected = if not_a_struct == "arr.x.y" {
            ErrorClass::UnresolvedColumnWithSuggestion
        } else {
            ErrorClass::InvalidFieldName
        };
        let action = add(vec![column(not_a_struct, None)]);
        assert_eq!(class(action), expected, "{not_a_struct}");
    }
    let after = Some(Position::After("nope".to_owned()));
    let action = add(vec![column("n", after)]);
    assert_eq!(class(action), ErrorClass::FieldNotFound);

    let mut strict = column("n", None);
    strict.field = strict.field.with_nullable(false);
    let mut inside = column("n", None);
    let child = ArrowField::new("c", ArrowType::Int32, false);
    inside.field = ArrowField::new("n", ArrowType::Struct(vec![child].into()), true);
    let mut dotted = column("n", None);
    dotted.field = dotted.field.with_name("a.b");
    for column in [strict, inside, dotted, column("_rowid", None)] {
        let shown = format!("{column:?}");
        let expected = ErrorClass::UnsupportedFeatureTableOperation;
        assert_eq!(class(add(vec![column])), expected, "{shown}");
    }
}

#[test]
fn a_rename_keeps_the_column_and_its_id() {
    let (schema, edit) = after(rename_to("S.X", "xx"));
    assert_eq!(edit, Some(Edit::Changed));
    assert_eq!(
        at(&schema, "s.xx").id,
        at(&super::tests::schema(), "s.x").id
    );
    // Only the case.
    assert_eq!(names(&after(rename_to("id", "ID")).0.fields)[0], "ID");

    let (class, text) = refusal(rename_to("name", "Id"));
    assert_eq!(class, ErrorClass::FieldAlreadyExists);
    assert!(
        text.contains("Cannot rename column, because `Id`"),
        "{text}"
    );
    let class = refusal(rename_to("arr.element", "e")).0;
    assert_eq!(class, ErrorClass::UnsupportedFeatureTableOperation);
    let class = refusal(rename_to("m.key", "k")).0;
    assert_eq!(class, ErrorClass::UnsupportedFeatureTableOperation);
}

#[test]
fn columns_are_dropped_together() {
    let (schema, edit) = after(drop(&["name", "s", "s.x"], false));
    assert_eq!(edit, Some(Edit::Changed));
    assert_eq!(names(&schema.fields), ["id", "arr", "m"]);
    let (schema, edit) = after(drop(&["nope", "s.y"], true));
    assert_eq!(edit, Some(Edit::Changed));
    assert_eq!(names(&at(&schema, "s").children), ["x"]);
    assert_eq!(after(drop(&["nope", "s.nope"], true)).1, None);

    let (class, text) = refusal(drop(&["name", "nope"], false));
    assert_eq!(class, ErrorClass::UnresolvedColumnWithSuggestion);
    assert!(text.contains("`id`, `name`, `s`, `arr`, `m`"), "{text}");
    for paths in [
        &["arr.element.a"][..],
        &["s.x", "s.y"],
        &["id", "name", "s", "arr", "m"],
        &["m.value"],
    ] {
        let class = refusal(drop(paths, false)).0;
        let expected = ErrorClass::UnsupportedFeatureTableOperation;
        assert_eq!(class, expected, "{paths:?}");
    }
}

#[test]
fn one_column_changes() {
    let (schema, _) = after(change("s.x", ColumnChange::Comment("why".to_owned())));
    assert_eq!(at(&schema, "s.x").metadata[COMMENT], "why");

    assert!(at(&after(change("id", ColumnChange::DropNotNull)).0, "id").nullable);
    // It is NOT NULL already.
    let (schema, _) = after(change("id", ColumnChange::SetNotNull));
    assert!(!at(&schema, "id").nullable);
    let (class, text) = refusal(change("s.x", ColumnChange::SetNotNull));
    assert_eq!(class, ErrorClass::LegacyErrorTemp2330);
    assert!(text.contains("s.x"), "{text}");

    let to = |at, position| after(change(at, ColumnChange::Move(position))).0;
    let after_column = |name: &str| Position::After(name.to_owned());
    let moved = to("s", Position::First);
    assert_eq!(names(&moved.fields), ["s", "id", "name", "arr", "m"]);
    let moved = to("id", after_column("S"));
    assert_eq!(names(&moved.fields), ["name", "s", "id", "arr", "m"]);
    let moved = to("s", after_column("s"));
    assert_eq!(names(&moved.fields), ["id", "name", "s", "arr", "m"]);
    let class = refusal(change("s.x", ColumnChange::Move(after_column("id")))).0;
    assert_eq!(class, ErrorClass::FieldNotFound);
}

#[test]
fn comments_are_set_and_removed_together() {
    let (mut schema, _) = after(change("name", ColumnChange::Comment("old".to_owned())));
    let comments = |list: &[(&str, Option<&str>)]| {
        AlterAction::CommentColumns(
            list.iter()
                .map(|(at, text)| (path(at), text.map(str::to_owned)))
                .collect(),
        )
    };
    let set = comments(&[("id", Some("key")), ("s.x", Some("why")), ("name", None)]);
    edit(&mut schema, &request(set)).unwrap();
    assert_eq!(at(&schema, "id").metadata[COMMENT], "key");
    assert_eq!(at(&schema, "s.x").metadata[COMMENT], "why");
    assert!(!at(&schema, "name").metadata.contains_key(COMMENT));

    let class = refusal(comments(&[("id", Some("key")), ("nope", None)])).0;
    assert_eq!(class, ErrorClass::UnresolvedColumnWithSuggestion);
}

#[test]
fn names_follow_the_case_setting() {
    let mut strict = request(rename_to("ID", "n"));
    strict.case_sensitive = true;
    let error = edit(&mut schema(), &strict).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::UnresolvedColumnWithSuggestion
    );
    let mut strict = request(add(vec![column("ID", None)]));
    strict.case_sensitive = true;
    let mut schema = schema();
    edit(&mut schema, &strict).unwrap();
    assert_eq!(names(&schema.fields).last(), Some(&"ID"));
}
