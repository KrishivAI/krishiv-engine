// SPDX-License-Identifier: Apache-2.0
//! The planning of metadata-only DDL on a schema tree: names resolved as Spark resolves them,
//! the positions, Spark's errors and the `operationParameters` text. The oracle replay (a
//! Krishiv table against `DDL.json`) is krishiv-session `tests/delta_ddl.rs`.

use arrow_schema::{DataType as ArrowType, Field};
use delta_kernel::schema::{DataType, StructField, StructType};
use krishiv_common::error::{ErrorClass, KrishivError};

use super::tree::{Failure, Hop, Ty, of_struct, sql_fields, to_struct, type_name};
use super::*;

fn schema() -> Vec<Fld> {
    let s = StructType::try_new([
        StructField::nullable("id", DataType::LONG),
        StructField::not_null("name", DataType::STRING),
        StructField::nullable(
            "s",
            DataType::try_struct_type([
                StructField::nullable("x", DataType::INTEGER),
                StructField::nullable("y", DataType::STRING),
            ])
            .unwrap(),
        ),
        StructField::nullable(
            "arr",
            delta_kernel::schema::ArrayType::new(
                DataType::try_struct_type([StructField::nullable("a", DataType::INTEGER)]).unwrap(),
                true,
            ),
        ),
        StructField::nullable(
            "m",
            delta_kernel::schema::MapType::new(
                DataType::STRING,
                DataType::try_struct_type([StructField::nullable("v", DataType::INTEGER)]).unwrap(),
                true,
            ),
        ),
        StructField::nullable("p", DataType::STRING),
    ])
    .unwrap();
    of_struct(&s)
}

fn request(case_sensitive: bool) -> AlterRequest {
    AlterRequest {
        action: AlterAction::UnsetDescription,
        table: "`spark_catalog`.`default`.`t`".to_owned(),
        case_sensitive,
        user_metadata: None,
    }
}

fn column(parent: &[&str], name: &str, position: Option<Position>) -> NewColumn {
    NewColumn {
        parent: parent.iter().map(|p| (*p).to_owned()).collect(),
        field: Field::new(name, ArrowType::Int32, true),
        position,
    }
}

fn add(fields: &mut Vec<Fld>, columns: &[NewColumn]) -> Result<Map<String, Value>, KrishivError> {
    add_columns(fields, columns, &request(false), &[], false)
}

fn names(fields: &[Fld]) -> Vec<&str> {
    fields.iter().map(|f| f.name.as_str()).collect()
}

fn param(e: &KrishivError, key: &str) -> String {
    e.message_parameters()
        .iter()
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v.clone())
        .unwrap()
}

#[test]
fn paths_resolve_through_structs_arrays_and_maps_in_either_case() {
    let fields = schema();
    let l = locate(&fields, &["S".into(), "X".into()], false).unwrap();
    assert_eq!(l.names, ["s", "x"]);
    assert_eq!(l.hops, [Hop::Field(2), Hop::Field(0)]);
    let l = locate(
        &fields,
        &["arr".into(), "Element".into(), "a".into()],
        false,
    )
    .unwrap();
    assert_eq!(l.hops, [Hop::Field(3), Hop::Element, Hop::Field(0)]);
    let l = locate(&fields, &["m".into(), "value".into(), "v".into()], false).unwrap();
    assert_eq!(l.hops[1], Hop::Value);
    assert_eq!(
        locate(&fields, &["S".into()], true),
        Err(Failure::Missing(0))
    );
    assert_eq!(
        locate(&fields, &["s".into(), "nope".into()], false),
        Err(Failure::Missing(1))
    );
    assert_eq!(
        locate(&fields, &["name".into(), "x".into()], false),
        Err(Failure::NotStruct(1))
    );
    assert_eq!(
        locate(&fields, &["arr".into(), "x".into()], false),
        Err(Failure::Missing(1))
    );
}

#[test]
fn the_tree_round_trips_the_kernel_schema() {
    let fields = schema();
    let back = to_struct(&fields).unwrap();
    assert_eq!(of_struct(&back), fields);
    assert_eq!(
        sql_fields(&fields[2..4]),
        "s: STRUCT<x: INT, y: STRING>, arr: ARRAY<STRUCT<a: INT>>"
    );
    assert_eq!(sql_fields(&fields[1..2]), "name: STRING NOT NULL");
    assert_eq!(type_name(&fields[0].ty), "long");
    assert_eq!(type_name(&fields[4].ty), "map");
    assert!(matches!(fields[2].ty, Ty::Struct(_)));
}

#[test]
fn columns_go_at_the_end_first_or_after_a_sibling_and_each_sees_the_one_before() {
    let mut fields = schema();
    let parameters = add(
        &mut fields,
        &[
            column(&[], "a", None),
            column(&[], "b", Some(Position::First)),
            column(&[], "c", Some(Position::After("ID".into()))),
            column(&[], "d", Some(Position::After("c".into()))),
            column(&["s"], "z", Some(Position::After("x".into()))),
        ],
    )
    .unwrap();
    assert_eq!(
        names(&fields),
        ["b", "id", "c", "d", "name", "s", "arr", "m", "p", "a"]
    );
    let Ty::Struct(s) = &fields[5].ty else {
        panic!("s is a struct");
    };
    assert_eq!(names(s), ["x", "z", "y"]);
    let text = parameters["columns"].as_str().unwrap();
    assert!(text.contains(r#""position":"FIRST""#), "{text}");
    assert!(text.contains(r#""position":"AFTER id""#), "{text}");
    assert!(text.contains(r#""position":"AFTER c""#), "{text}");
    assert!(text.contains(r#""name":"s.z""#), "{text}");
    assert!(
        text.starts_with(
            r#"[{"column":{"name":"a","type":"integer","nullable":true,"metadata":{}}}"#
        )
    );
}

#[test]
fn a_declared_comment_and_char_type_are_written_as_spark_writes_them() {
    let mut fields = schema();
    let mut field = Field::new("v", ArrowType::Utf8, true);
    field.set_metadata(std::collections::HashMap::from([
        ("comment".to_owned(), "it's".to_owned()),
        (CHAR_VARCHAR.to_owned(), "varchar(5)".to_owned()),
    ]));
    let parameters = add(
        &mut fields,
        &[NewColumn {
            parent: vec![],
            field,
            position: None,
        }],
    )
    .unwrap();
    assert_eq!(
        parameters["columns"],
        r#"[{"column":{"name":"v","type":"varchar(5)","nullable":true,"metadata":{"comment":"it's"}}}]"#
    );
    let v = fields.last().unwrap();
    assert_eq!(v.comment(), Some("it's"));
    assert_eq!(
        v.metadata.get(CHAR_VARCHAR),
        Some(&MetadataValue::String("varchar(5)".to_owned()))
    );
}

#[test]
fn add_columns_fail_as_spark_fails() {
    let mut fields = schema();
    let e = add(&mut fields, &[column(&[], "ID", None)]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FieldAlreadyExists);
    assert_eq!(param(&e, "fieldNames"), "`ID`");
    assert_eq!(param(&e, "op"), "add");
    assert!(
        param(&e, "struct").starts_with("\"STRUCT<id: BIGINT, name: STRING NOT NULL, s: STRUCT<"),
        "{e}"
    );
    let e = add(&mut fields, &[column(&["s"], "x", None)]).unwrap_err();
    assert_eq!(param(&e, "fieldNames"), "`s`.`x`");
    let e = add(
        &mut fields,
        &[column(&[], "q", None), column(&[], "Q", None)],
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::ColumnAlreadyExists);
    assert_eq!(param(&e, "columnName"), "`Q`");
    let e = add(&mut fields, &[column(&["nope"], "x", None)]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
    assert_eq!(param(&e, "objectName"), "`nope`");
    assert_eq!(param(&e, "proposal"), "`id`, `name`, `s`, `arr`, `m`, `p`");
    let e = add(&mut fields, &[column(&["name"], "x", None)]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InvalidFieldName);
    assert_eq!(param(&e, "fieldName"), "`name`.`x`");
    assert_eq!(param(&e, "path"), "`name`");
    let e = add(&mut fields, &[column(&["m", "key"], "k", None)]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InvalidFieldName);
    assert_eq!(param(&e, "path"), "`m`.`key`");
    let e = add(
        &mut fields,
        &[column(&["s"], "w", Some(Position::After("zz".into())))],
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FieldNotFound);
    assert_eq!(param(&e, "fieldName"), "`w`");
    assert_eq!(param(&e, "fields"), "x, y");
    let mut not_null = column(&[], "n", None);
    not_null.field = Field::new("n", ArrowType::Int32, false);
    let e = add(&mut fields, &[not_null]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::DeltaOperationNotAllowed);
    assert_eq!(
        param(&e, "operation"),
        "NOT NULL in ALTER TABLE ADD COLUMNS"
    );
    // A failed statement leaves the schema as it was where it failed, never written.
    assert_eq!(names(&fields), ["id", "name", "s", "arr", "m", "p"]);
}

#[test]
fn a_column_that_needs_a_table_feature_the_table_lacks_is_refused() {
    let mut fields = schema();
    let mut ntz = column(&[], "t", None);
    ntz.field = Field::new(
        "t",
        ArrowType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
        true,
    );
    let e = add_columns(
        &mut fields,
        std::slice::from_ref(&ntz),
        &request(false),
        &[],
        false,
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    add_columns(
        &mut fields,
        &[ntz],
        &request(false),
        &["timestampNtz".to_owned()],
        false,
    )
    .unwrap();
}

#[test]
fn column_changes_resolve_and_fail_as_spark_fails() {
    let mut fields = schema();
    let comment = ColumnChange::Comment("the x".into());
    let p = change_column(
        &mut fields,
        &["S".into(), "X".into()],
        &comment,
        &request(false),
        false,
    )
    .unwrap();
    assert_eq!(
        p["column"],
        r#"{"name":"s.x","type":"integer","nullable":true,"metadata":{"comment":"the x"}}"#
    );
    let Ty::Struct(s) = &fields[2].ty else {
        panic!("s is a struct");
    };
    assert_eq!(s[0].comment(), Some("the x"));
    // DROP NOT NULL, and SET NOT NULL of a column that already is: the same commit as written.
    let p = change_column(
        &mut fields,
        &["name".into()],
        &ColumnChange::DropNotNull,
        &request(false),
        false,
    )
    .unwrap();
    assert_eq!(
        p["column"],
        r#"{"name":"name","type":"string","nullable":true,"metadata":{}}"#
    );
    assert!(fields[1].nullable);
    let mut fields = schema();
    let p = change_column(
        &mut fields,
        &["name".into()],
        &ColumnChange::SetNotNull,
        &request(false),
        false,
    )
    .unwrap();
    assert_eq!(
        p["column"],
        r#"{"name":"name","type":"string","nullable":false,"metadata":{}}"#
    );
    // A nullable column never becomes NOT NULL (delta-spark 4.4.1).
    let e = change_column(
        &mut fields,
        &["s".into(), "x".into()],
        &ColumnChange::SetNotNull,
        &request(false),
        false,
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::LegacyErrorTemp2330);
    assert_eq!(param(&e, "fieldName"), "s.x");
    let e = change_column(
        &mut fields,
        &["arr".into(), "element".into()],
        &ColumnChange::SetNotNull,
        &request(false),
        false,
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::LegacyErrorTemp2330);
    assert_eq!(param(&e, "fieldName"), "arr.element");
    let e = change_column(
        &mut fields,
        &["arr".into(), "element".into()],
        &ColumnChange::Comment("x".into()),
        &request(false),
        false,
    )
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    let e = change_column(
        &mut fields,
        &["s".into(), "missing".into()],
        &comment,
        &request(false),
        false,
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
    assert_eq!(param(&e, "objectName"), "`s`.`missing`");
    let e =
        change_column(&mut fields, &["ID".into()], &comment, &request(true), false).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnresolvedColumnWithSuggestion);
}

#[test]
fn a_column_with_krishivs_type_tag_is_refused_at_any_depth() {
    let tag = krishiv_types::arrow::SPARK_TYPE_METADATA_KEY.to_owned();
    let mut tagged = Field::new("c", ArrowType::Utf8, true);
    tagged.set_metadata(std::collections::HashMap::from([(
        tag.clone(),
        "string collate UNICODE_CI".to_owned(),
    )]));
    let mut inner = Field::new("i", ArrowType::Utf8, true);
    inner.set_metadata(std::collections::HashMap::from([(tag, "x".to_owned())]));
    let nested = Field::new("n", ArrowType::Struct(vec![inner].into()), true);
    for field in [tagged, nested] {
        let mut fields = schema();
        let e = add(
            &mut fields,
            &[NewColumn {
                parent: vec![],
                field,
                position: None,
            }],
        )
        .unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation
        );
        assert_eq!(names(&fields), ["id", "name", "s", "arr", "m", "p"]);
    }
}

#[test]
fn new_names_are_checked_for_characters_and_dotted_names_stay_distinct() {
    let mut fields = schema();
    let e = add(&mut fields, &[column(&["s"], "a b", None)]).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::DeltaInvalidCharactersInColumnNames
    );
    assert_eq!(param(&e, "invalidColumnNames"), "s.a b");
    // A name inside the new column's type is checked too, with its path.
    let mut nested = column(&[], "n", None);
    nested.field = Field::new(
        "n",
        ArrowType::Struct(vec![Field::new("x;y", ArrowType::Int32, true)].into()),
        true,
    );
    let e = add(&mut fields, &[nested]).unwrap_err();
    assert_eq!(param(&e, "invalidColumnNames"), "n.x;y");
    // `s.z` (a field of `s`) and a column called `s.z` are two names.
    let p = add(
        &mut fields,
        &[column(&["s"], "z", None), column(&[], "s.z", None)],
    )
    .unwrap();
    assert!(
        p["columns"].as_str().unwrap().contains(r#""name":"`s.z`""#),
        "{p:?}"
    );
    assert_eq!(history_name(&["s".into(), "q.r".into()]), "s.`q.r`");
}

#[test]
fn not_null_anywhere_in_a_new_column_is_refused() {
    let mut fields = schema();
    for ty in [
        ArrowType::Struct(vec![Field::new("x", ArrowType::Int32, false)].into()),
        ArrowType::List(
            Field::new(
                "item",
                ArrowType::Struct(vec![Field::new("x", ArrowType::Int32, false)].into()),
                true,
            )
            .into(),
        ),
    ] {
        let mut c = column(&[], "d", None);
        c.field = Field::new("d", ty, true);
        let e = add(&mut fields, &[c]).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::DeltaOperationNotAllowed);
    }
}

#[test]
fn the_type_tag_check_follows_every_wrapper_and_the_variant_extension() {
    let tag = krishiv_types::arrow::SPARK_TYPE_METADATA_KEY.to_owned();
    let mut inner = Field::new("i", ArrowType::Utf8, true);
    inner.set_metadata(std::collections::HashMap::from([(tag, "x".to_owned())]));
    let structure = ArrowType::Struct(vec![inner].into());
    let element = std::sync::Arc::new(Field::new("item", structure.clone(), true));
    assert!(carries_type_tag(&Field::new(
        "a",
        ArrowType::ListView(std::sync::Arc::clone(&element)),
        true
    )));
    assert!(carries_type_tag(&Field::new(
        "a",
        ArrowType::LargeListView(element),
        true
    )));
    assert!(carries_type_tag(&Field::new(
        "a",
        ArrowType::Dictionary(Box::new(ArrowType::Int32), Box::new(structure)),
        true
    )));
    let mut variant = Field::new("v", ArrowType::Struct(Vec::<Field>::new().into()), true);
    variant.set_metadata(std::collections::HashMap::from([(
        "ARROW:extension:name".to_owned(),
        "arrow.parquet.variant".to_owned(),
    )]));
    assert!(carries_type_tag(&variant));
    assert!(!carries_type_tag(&Field::new("p", ArrowType::Int32, true)));
}

#[test]
fn column_defaults_are_set_and_dropped_only_when_the_table_supports_them() {
    let mut fields = schema();
    let set = ColumnChange::SetDefault("5".into());
    let e = change_column(&mut fields, &["id".into()], &set, &request(false), false).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::WrongColumnDefaultsForDeltaFeatureNotEnabled
    );
    let p = change_column(&mut fields, &["id".into()], &set, &request(false), true).unwrap();
    assert!(p["column"].as_str().unwrap().contains("CURRENT_DEFAULT"));
    assert!(fields[0].metadata.contains_key(CURRENT_DEFAULT));
    // DROP DEFAULT removes it, and a drop of a default that is not there still succeeds.
    for _ in 0..2 {
        let p = change_column(
            &mut fields,
            &["id".into()],
            &ColumnChange::DropDefault,
            &request(false),
            true,
        )
        .unwrap();
        assert!(!p["column"].as_str().unwrap().contains("CURRENT_DEFAULT"));
    }
    assert!(!fields[0].metadata.contains_key(CURRENT_DEFAULT));
    // A default on a column inside an array element or a map is refused as the other changes are.
    for change in [set, ColumnChange::DropDefault] {
        let e = change_column(
            &mut fields,
            &["arr".into(), "element".into()],
            &change,
            &request(false),
            true,
        )
        .unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation
        );
    }
}

#[test]
fn a_new_column_with_a_default_is_refused() {
    let mut fields = schema();
    let mut c = column(&[], "d", None);
    c.field = c.field.with_metadata(
        [(CURRENT_DEFAULT.to_owned(), "1".to_owned())]
            .into_iter()
            .collect::<std::collections::HashMap<_, _>>(),
    );
    let e = add(&mut fields, &[c]).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::WrongColumnDefaultsForDeltaAlterTableAddColumnNotSupported
    );
}

#[test]
fn dropping_the_only_field_shows_the_schema_as_sparks_tree_string() {
    let s = StructType::try_new([StructField::nullable(
        "only",
        delta_kernel::schema::ArrayType::new(
            delta_kernel::schema::MapType::new(DataType::STRING, DataType::INTEGER, false),
            true,
        ),
    )])
    .unwrap();
    let mut fields = of_struct(&s);
    let e = mapping::drop_columns(
        &request(false),
        &mut fields,
        &[],
        true,
        &[vec!["only".into()]],
        false,
    )
    .err()
    .unwrap();
    // Spark 4.2.0 `StructType.treeString` (ArrayType and MapType `buildFormattedString`).
    assert_eq!(
        param(&e, "schema"),
        "root\n |-- only: array (nullable = true)\n |    |-- element: map (containsNull = true)\n \
         |    |    |-- key: string\n |    |    |-- value: integer (valueContainsNull = false)\n"
    );
}

#[test]
fn an_array_element_is_neither_renamed_nor_dropped() {
    let path = vec!["arr".to_owned(), "element".to_owned()];
    let mut fields = schema();
    let renamed = mapping::rename(&request(false), &mut fields, &[], true, &path, "x");
    let dropped = mapping::drop_columns(&request(false), &mut fields, &[], true, &[path], false);
    for e in [renamed.err().unwrap(), dropped.err().unwrap()] {
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation
        );
    }
    assert_eq!(fields, schema());
}
