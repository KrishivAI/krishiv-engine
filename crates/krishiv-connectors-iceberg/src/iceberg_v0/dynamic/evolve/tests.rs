// SPDX-License-Identifier: Apache-2.0
//! One test per row of the design's table of schema differences.

use iceberg::spec::{ListType, MapType as TableMap};
use krishiv_types::DecimalType;

use super::*;

const fn case(sensitive: bool) -> Rules {
    Rules {
        case_sensitive: sensitive,
        max_columns: 1_000,
    }
}

fn table(fields: Vec<NestedField>) -> TableStruct {
    TableStruct::new(fields.into_iter().map(Into::into).collect())
}

fn optional(id: i32, name: &str, ty: PrimitiveType) -> NestedField {
    NestedField::optional(id, name, Type::Primitive(ty))
}

fn required(id: i32, name: &str, ty: PrimitiveType) -> NestedField {
    NestedField::required(id, name, Type::Primitive(ty))
}

fn rows(fields: Vec<(&str, DataType)>) -> StructType {
    StructType::new(
        fields
            .into_iter()
            .map(|(n, t)| StructField::new(n, t, true))
            .collect::<Vec<_>>(),
    )
}

fn decimal(precision: u32, scale: u32) -> DataType {
    DataType::Decimal(DecimalType::try_new(precision, scale).unwrap())
}

fn column(from: Option<usize>, convert: Convert) -> Column {
    Column {
        from,
        check_null: false,
        convert,
    }
}

fn add(path: &[&str], data_type: DataType) -> TableChange {
    TableChange::AddColumn {
        path: path.iter().map(|p| (*p).to_owned()).collect(),
        data_type,
        declared: None,
        nullable: true,
        comment: None,
        position: None,
        default: None,
    }
}

fn widen(path: &[&str], data_type: DataType) -> TableChange {
    TableChange::UpdateColumnType {
        path: path.iter().map(|p| (*p).to_owned()).collect(),
        data_type,
        declared: None,
    }
}

/// One column `c` of each type.
fn one(t: PrimitiveType, r: DataType) -> Result<Fit, Conflict> {
    fit(
        &table(vec![optional(1, "c", t)]),
        &rows(vec![("c", r)]),
        case(false),
    )
}

#[test]
fn columns_match_by_name_in_any_order() {
    let t = table(vec![
        optional(1, "a", PrimitiveType::Int),
        optional(2, "b", PrimitiveType::String),
    ]);
    let r = rows(vec![("B", DataType::String), ("a", DataType::Integer)]);
    assert_eq!(
        fit(&t, &r, case(false)).unwrap(),
        Fit::Ready(vec![
            column(Some(1), Convert::Keep),
            column(Some(0), Convert::Keep),
        ])
    );
    // With case sensitivity `B` is another column.
    assert_eq!(
        fit(&t, &r, case(true)).unwrap(),
        Fit::Evolve(vec![add(&["B"], DataType::String)])
    );
}

#[test]
fn two_columns_of_one_name_are_a_conflict() {
    let t = table(vec![optional(1, "a", PrimitiveType::Int)]);
    let r = rows(vec![("a", DataType::Integer), ("A", DataType::Integer)]);
    assert_eq!(fit(&t, &r, case(false)).unwrap_err().column, "A");
    assert!(fit(&t, &r, case(true)).is_ok());
    assert!(created(&r, case(false)).is_err());
    assert!(created(&r, case(true)).is_ok());

    let t = table(vec![
        optional(1, "a", PrimitiveType::Int),
        optional(2, "A", PrimitiveType::Int),
    ]);
    let r = rows(vec![("a", DataType::Integer)]);
    assert_eq!(fit(&t, &r, case(false)).unwrap_err().column, "A");
    assert!(fit(&t, &r, case(true)).is_ok());
}

#[test]
fn a_new_column_is_added_optional_at_the_end() {
    let t = table(vec![optional(1, "a", PrimitiveType::Int)]);
    let r = StructType::new(vec![
        StructField::new("n", DataType::Short, false),
        StructField::new("a", DataType::Integer, true),
    ]);
    assert_eq!(
        fit(&t, &r, case(false)).unwrap(),
        Fit::Evolve(vec![add(&["n"], DataType::Integer)])
    );
}

#[test]
fn a_wider_input_widens_the_table() {
    for (t, r) in [
        (PrimitiveType::Int, DataType::Long),
        (PrimitiveType::Float, DataType::Double),
        (
            PrimitiveType::Decimal {
                precision: 10,
                scale: 2,
            },
            decimal(12, 2),
        ),
    ] {
        assert_eq!(
            one(t, r.clone()).unwrap(),
            Fit::Evolve(vec![widen(&["c"], r)])
        );
    }
}

#[test]
fn a_narrower_input_is_cast() {
    for (t, r) in [
        (PrimitiveType::Int, DataType::Byte),
        (PrimitiveType::Int, DataType::Short),
        (PrimitiveType::Long, DataType::Integer),
        (PrimitiveType::Double, DataType::Float),
        (
            PrimitiveType::Decimal {
                precision: 10,
                scale: 2,
            },
            decimal(8, 2),
        ),
    ] {
        assert_eq!(
            one(t, r).unwrap(),
            Fit::Ready(vec![column(Some(0), Convert::Cast)])
        );
    }
}

#[test]
fn any_other_difference_is_a_conflict_with_both_types() {
    for (t, r) in [
        (PrimitiveType::String, DataType::Integer),
        (PrimitiveType::Int, DataType::String),
        (PrimitiveType::Double, DataType::Integer),
        (PrimitiveType::Float, DataType::Long),
        (PrimitiveType::Date, DataType::Timestamp),
        (PrimitiveType::Timestamp, DataType::Timestamp),
        (PrimitiveType::Uuid, DataType::String),
        (PrimitiveType::Fixed(4), DataType::Binary),
        (
            PrimitiveType::Decimal {
                precision: 10,
                scale: 2,
            },
            decimal(12, 3),
        ),
    ] {
        assert!(one(t.clone(), r.clone()).is_err(), "{t} from {r:?}");
    }
    assert_eq!(
        one(PrimitiveType::Int, DataType::String).unwrap_err(),
        Conflict {
            column: "c".to_owned(),
            table: "INT".to_owned(),
            rows: "STRING".to_owned(),
        }
    );
    assert_eq!(
        one(PrimitiveType::Uuid, DataType::String)
            .unwrap_err()
            .table,
        "uuid"
    );
}

#[test]
fn a_missing_column_is_null_unless_the_table_requires_it() {
    let r = rows(vec![("a", DataType::Integer)]);
    let a = optional(1, "a", PrimitiveType::Int);
    assert_eq!(
        fit(
            &table(vec![a.clone(), optional(2, "b", PrimitiveType::Int)]),
            &r,
            case(false)
        )
        .unwrap(),
        Fit::Ready(vec![
            column(Some(0), Convert::Keep),
            column(None, Convert::Keep),
        ])
    );
    let conflict = fit(
        &table(vec![a, required(2, "b", PrimitiveType::Int)]),
        &r,
        case(false),
    )
    .unwrap_err();
    assert_eq!(
        (conflict.column.as_str(), conflict.table.as_str()),
        ("b", "INT NOT NULL")
    );
}

#[test]
fn a_nullable_input_of_a_required_column_is_checked_per_row() {
    let t = table(vec![required(1, "a", PrimitiveType::Int)]);
    for nullable in [true, false] {
        let r = StructType::new(vec![StructField::new("a", DataType::Integer, nullable)]);
        assert_eq!(
            fit(&t, &r, case(false)).unwrap(),
            Fit::Ready(vec![Column {
                from: Some(0),
                check_null: nullable,
                convert: Convert::Keep,
            }])
        );
    }
}

#[test]
fn nested_fields_follow_the_same_rules() {
    let inner = || Type::Struct(table(vec![optional(9, "x", PrimitiveType::Int)]));
    let t = table(vec![
        NestedField::optional(1, "s", inner()),
        NestedField::optional(
            2,
            "l",
            Type::List(ListType::new(
                NestedField::list_element(3, inner(), false).into(),
            )),
        ),
        NestedField::optional(
            4,
            "m",
            Type::Map(TableMap::new(
                NestedField::map_key_element(5, Type::Primitive(PrimitiveType::String)).into(),
                NestedField::map_value_element(6, inner(), false).into(),
            )),
        ),
    ]);
    let wide = || DataType::Struct(rows(vec![("x", DataType::Long), ("y", DataType::Date)]));
    let r = rows(vec![
        ("s", wide()),
        ("l", DataType::Array(ArrayType::new(wide(), true).into())),
        (
            "m",
            DataType::Map(MapType::new(DataType::String, wide(), true).into()),
        ),
    ]);
    assert_eq!(
        fit(&t, &r, case(false)).unwrap(),
        Fit::Evolve(vec![
            widen(&["s", "x"], DataType::Long),
            add(&["s", "y"], DataType::Date),
            widen(&["l", "element", "x"], DataType::Long),
            add(&["l", "element", "y"], DataType::Date),
            widen(&["m", "value", "x"], DataType::Long),
            add(&["m", "value", "y"], DataType::Date),
        ])
    );
}

#[test]
fn a_map_key_casts_but_does_not_change() {
    let map = |key: PrimitiveType| {
        table(vec![NestedField::optional(
            1,
            "m",
            Type::Map(TableMap::new(
                NestedField::map_key_element(2, Type::Primitive(key)).into(),
                NestedField::map_value_element(3, Type::Primitive(PrimitiveType::Int), false)
                    .into(),
            )),
        )])
    };
    let r = |key: DataType| {
        rows(vec![(
            "m",
            DataType::Map(MapType::new(key, DataType::Integer, true).into()),
        )])
    };
    assert_eq!(
        fit(&map(PrimitiveType::Int), &r(DataType::Long), case(false))
            .unwrap_err()
            .column,
        "m.key"
    );
    assert_eq!(
        fit(
            &map(PrimitiveType::Long),
            &r(DataType::Integer),
            case(false)
        )
        .unwrap(),
        Fit::Ready(vec![column(
            Some(0),
            Convert::Map(
                Box::new(column(Some(0), Convert::Cast)),
                Box::new(column(Some(1), Convert::Keep)),
            )
        )])
    );
}

#[test]
fn a_created_table_has_optional_columns_of_iceberg_types() {
    let r = StructType::new(vec![
        StructField::new("b", DataType::Byte, false),
        StructField::new(
            "l",
            DataType::Array(ArrayType::new(DataType::Short, false).into()),
            false,
        ),
    ]);
    assert_eq!(
        created(&r, case(false)).unwrap(),
        rows(vec![
            ("b", DataType::Integer),
            (
                "l",
                DataType::Array(ArrayType::new(DataType::Integer, true).into())
            ),
        ])
    );
    let r = rows(vec![("v", DataType::Null)]);
    assert_eq!(created(&r, case(false)).unwrap_err().column, "v");
}

#[test]
fn the_error_names_the_table_the_column_and_both_types() {
    let text = one(PrimitiveType::Int, DataType::String)
        .unwrap_err()
        .into_error("db.t")
        .to_string();
    for part in [
        "KRISHIV_STREAM_DYNAMIC_SCHEMA_CONFLICT",
        "db.t",
        "column c",
        "INT",
        "STRING",
    ] {
        assert!(text.contains(part), "{part} in {text}");
    }
}

#[test]
fn a_table_does_not_grow_over_the_column_limit() {
    let rules = |max_columns| Rules {
        case_sensitive: false,
        max_columns,
    };
    let t = table(vec![
        optional(1, "a", PrimitiveType::Int),
        optional(2, "b", PrimitiveType::Int),
    ]);
    // A struct counts with its fields.
    let s = DataType::Struct(rows(vec![("x", DataType::Date), ("y", DataType::Date)]));
    let r = rows(vec![("a", DataType::Integer), ("s", s)]);
    assert!(fit(&t, &r, rules(5)).is_ok());
    assert_eq!(fit(&t, &r, rules(4)).unwrap_err().column, "s.y");
    assert!(created(&r, rules(4)).is_ok());
    assert_eq!(created(&r, rules(3)).unwrap_err().column, "s.y");
    // A table over the limit still takes rows.
    let r = rows(vec![("a", DataType::Integer)]);
    assert!(matches!(fit(&t, &r, rules(1)), Ok(Fit::Ready(_))));
}
