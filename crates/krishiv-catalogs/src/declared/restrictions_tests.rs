// SPDX-License-Identifier: Apache-2.0
//! Read restrictions bound to a schema: which column, which value, which rows, and what is refused.

use krishiv_plan::Literal;
use krishiv_plan::analyzer::{RowColumnPolicy, TableColumn};
use krishiv_types::{ArrayType, DataType, DecimalType, StructField, StructType};
use serde_json::{Value, json};

use super::{Kind, bind, date, timestamp, value};
use crate::iceberg_rest::restrictions::{Action, ReadRestrictions, Refused};

/// Id, name, Iceberg type, Spark type; every column optional but `required`.
fn table() -> Vec<(i32, &'static str, Value, DataType)> {
    let point = StructType::new([
        StructField::new("x", DataType::Integer, true),
        StructField::new("tags", tags(), true),
    ]);
    vec![
        (1, "required", json!("int"), DataType::Integer),
        (2, "flag", json!("boolean"), DataType::Boolean),
        (3, "n", json!("int"), DataType::Integer),
        (4, "big", json!("long"), DataType::Long),
        (5, "f", json!("float"), DataType::Float),
        (6, "d", json!("double"), DataType::Double),
        (
            7,
            "price",
            json!("decimal(9, 2)"),
            DataType::Decimal(price()),
        ),
        (8, "day", json!("date"), DataType::Date),
        (9, "local", json!("timestamp"), DataType::TimestampNtz),
        (10, "at", json!("timestamptz"), DataType::Timestamp),
        (11, "name", json!("string"), DataType::String),
        (12, "key", json!("uuid"), DataType::String),
        (13, "code", json!("fixed[3]"), DataType::Binary),
        (14, "raw", json!("binary"), DataType::Binary),
        (
            15,
            "point",
            json!({"type": "struct", "fields": [
                {"id": 16, "name": "x", "required": false, "type": "int"},
                {"id": 17, "name": "tags", "required": false, "type":
                    {"type": "list", "element-id": 18, "element": "string", "element-required": false}},
            ]}),
            DataType::Struct(point),
        ),
        (19, "doc", json!("variant"), DataType::Variant),
    ]
}

fn tags() -> DataType {
    DataType::Array(ArrayType::new(DataType::String, true).into())
}

fn price() -> DecimalType {
    DecimalType::try_new(9, 2).unwrap()
}

fn bound(restrictions: &Value) -> Result<RowColumnPolicy, Refused> {
    let table = table();
    let fields: Vec<Value> = table
        .iter()
        .map(|(id, name, t, _)| json!({"id": id, "name": name, "required": *id == 1, "type": t}))
        .collect();
    let metadata = json!({"schemas": [
        {"schema-id": 0, "type": "struct", "fields": []},
        {"schema-id": 4, "type": "struct", "fields": fields},
    ]});
    let columns: Vec<TableColumn> = table
        .into_iter()
        .map(|(id, name, _, t)| TableColumn::new(name, t, id != 1))
        .collect();
    bind(
        &ReadRestrictions::from_json(Some(restrictions))?,
        &metadata,
        4,
        &columns,
    )
}

fn mask(id: i32, action: &str) -> Result<String, Refused> {
    let policy = bound(&json!({
        "required-column-projections": [{"field-id": id, "action": action}]
    }))?;
    assert!(policy.row_filter.is_none() && policy.column_masks.len() == 1);
    let (name, e) = policy.column_masks.first_key_value().unwrap();
    Ok(format!("{name}: {e}"))
}

fn filter(p: &Value) -> Result<String, Refused> {
    let policy = bound(&json!({ "required-row-filter": p }))?;
    assert!(policy.column_masks.is_empty());
    Ok(policy.row_filter.unwrap().to_string())
}

fn compare(op: &str, id: i32, constant: Value) -> Result<String, Refused> {
    filter(&json!({"type": op, "left": {"type": "reference", "id": id}, "right": constant}))
}

#[test]
fn each_action_takes_its_types_and_no_other() {
    let ids = |action: &str| -> Vec<i32> {
        table()
            .iter()
            .map(|c| c.0)
            .filter(|id| mask(*id, action).is_ok())
            .collect()
    };
    for action in ["mask-alphanum", "show-first-4", "show-last-4"] {
        assert_eq!(ids(action), [11], "{action}");
    }
    for action in ["truncate-to-year", "truncate-to-month"] {
        assert_eq!(ids(action), [8, 9, 10], "{action}");
    }
    for action in ["sha-256-global", "sha-256-query-local"] {
        assert_eq!(ids(action), [1, 3, 4, 11, 14], "{action}");
    }
    // Every column but the required one; every type Krishiv has a constant of.
    assert_eq!(
        ids("replace-with-null"),
        (2..=15).chain([19]).collect::<Vec<_>>()
    );
    assert_eq!(ids("mask-to-fixed-value"), (1..=15).collect::<Vec<_>>());
}

#[test]
fn a_mask_calls_the_internal_function_with_its_action() {
    let shown = mask(11, "show-last-4").unwrap();
    assert!(shown.starts_with("name: "), "{shown}");
    for part in ["iceberg_mask", "show-last-4"] {
        assert!(shown.contains(part), "{shown}");
    }
}

#[test]
fn fixed_values_are_the_ones_of_the_spec() {
    let column = |id: i32| table().into_iter().find(|c| c.0 == id).unwrap();
    let fixed = |id: i32| {
        let (_, _, t, spark) = column(id);
        super::fixed_value(Kind::of(&t), &spark).unwrap()
    };
    assert_eq!(fixed(2), Literal::Boolean(false));
    assert_eq!(fixed(3), Literal::Integer(0));
    assert_eq!(fixed(4), Literal::Long(0));
    assert_eq!(fixed(8), Literal::Date(0));
    assert_eq!(fixed(9), Literal::TimestampNtz(0));
    assert_eq!(fixed(10), Literal::Timestamp(0));
    assert_eq!(fixed(11), Literal::String("XXXXXXXX".to_owned()));
    assert_eq!(
        fixed(12),
        Literal::String("00000000-0000-0000-0000-000000000000".to_owned())
    );
    assert_eq!(fixed(13), Literal::Binary(vec![0, 0, 0]));
    assert_eq!(fixed(14), Literal::Binary(Vec::new()));
    // The type is the column's, or the analyzer would refuse the mask.
    for (id, _, _, spark) in table().into_iter().filter(|c| c.0 <= 15) {
        assert_eq!(fixed(id).data_type(), Some(spark), "{id}");
    }
    let Literal::Struct { fields, .. } = fixed(15) else {
        panic!("not a struct");
    };
    assert_eq!(fields[0], Literal::Integer(0));
    assert_eq!(fields[1].data_type(), Some(tags()));
}

#[test]
fn only_a_column_of_the_schema_read_can_be_restricted() {
    // Inside a struct, inside a list, and nowhere.
    for id in [16, 17, 18, 99] {
        assert!(mask(id, "mask-to-fixed-value").is_err(), "{id}");
        assert!(
            filter(&json!({"type": "is-null", "child": {"type": "reference", "id": id}})).is_err(),
            "{id}"
        );
    }
}

#[test]
fn a_schema_that_is_not_the_one_read_is_refused() {
    let r = ReadRestrictions::from_json(Some(&json!({
        "required-column-projections": [{"field-id": 1, "action": "mask-alphanum"}]
    })))
    .unwrap();
    let schema = |name: &str, t: &str| {
        json!({"schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": name, "required": false, "type": t},
        ]}]})
    };
    let columns = [TableColumn::new("a", DataType::String, true)];
    assert!(bind(&r, &schema("a", "string"), 0, &columns).is_ok());
    assert!(bind(&r, &schema("a", "string"), 1, &columns).is_err());
    assert!(bind(&r, &schema("b", "string"), 0, &columns).is_err());
    assert!(bind(&r, &schema("a", "int"), 0, &columns).is_err());
    assert!(bind(&r, &schema("a", "string"), 0, &[]).is_err());
    assert!(bind(&r, &json!({}), 0, &columns).is_err());
    // Format version 1 without a schema list.
    let v1 = json!({"schema": {"fields": [
        {"id": 1, "name": "a", "required": false, "type": "string"},
    ]}});
    assert!(bind(&r, &v1, 0, &columns).is_ok());
    assert!(bind(&r, &v1, 3, &columns).is_err());
    // Two names that differ only in case: a session that ignores case cannot tell them apart.
    let twins = json!({"schemas": [{"schema-id": 0, "fields": [
        {"id": 1, "name": "a", "required": false, "type": "string"},
        {"id": 2, "name": "A", "required": false, "type": "string"},
    ]}]});
    let columns = [
        TableColumn::new("a", DataType::String, true),
        TableColumn::new("A", DataType::String, true),
    ];
    assert!(bind(&r, &twins, 0, &columns).is_err());
}

#[test]
fn no_predicate_is_null() {
    for (op, builtin) in [("lt", "<"), ("lt-eq", "<="), ("gt", ">"), ("gt-eq", ">=")] {
        let int = compare(op, 3, json!(5)).unwrap();
        assert!(int.contains("isnotnull") && int.contains(builtin), "{int}");
        assert!(!int.contains("isnan"), "{int}");
        for id in [5, 6] {
            let float = compare(op, id, json!(5.5)).unwrap();
            assert!(float.contains("isnotnull"), "{float}");
            assert!(float.contains("isnan"), "{float}");
        }
    }
    for op in ["eq", "not-eq"] {
        let e = compare(op, 3, json!(5)).unwrap();
        assert!(e.contains("<=>"), "{e}");
    }
    for op in ["starts-with", "not-starts-with"] {
        let e = compare(op, 11, json!("ab")).unwrap();
        assert!(e.contains("isnotnull") && e.contains("startswith"), "{e}");
    }
    let set = |values: Value| {
        filter(&json!({
            "type": "not-in", "child": {"type": "reference", "id": 3}, "values": values,
        }))
        .unwrap()
    };
    assert!(set(json!([1, 2])).contains("isnotnull"));
    assert!(!set(json!([])).contains("isnotnull"));
}

#[test]
fn tests_and_constants_must_fit_the_column() {
    let c = |id: i32| json!({"type": "reference", "id": id});
    assert!(filter(&json!({"type": "is-nan", "child": c(5)})).is_ok());
    assert!(filter(&json!({"type": "is-nan", "child": c(3)})).is_err());
    assert!(compare("starts-with", 12, json!("00")).is_err());
    assert!(compare("starts-with", 14, json!("00")).is_err());
    assert!(compare("eq", 15, json!("{}")).is_err());
    assert!(compare("eq", 19, json!("{}")).is_err());

    let typed = |t: &str, v: Value| json!({"type": "literal", "value": v, "data-type": t});
    assert!(compare("eq", 3, typed("long", json!(5_000_000_000_i64))).is_ok());
    assert!(compare("eq", 4, typed("int", json!(5))).is_ok());
    assert!(compare("lt", 5, typed("double", json!(0.1))).is_ok());
    assert!(compare("eq", 7, typed("decimal(12,2)", json!("1234567890.12"))).is_ok());
    assert!(compare("eq", 7, typed("decimal(9,3)", json!("1.123"))).is_err());
    assert!(compare("eq", 3, typed("double", json!(5.0))).is_err());
    assert!(compare("eq", 3, typed("string", json!("5"))).is_err());
    assert!(compare("eq", 12, typed("string", json!("x"))).is_err());
    assert!(compare("eq", 3, typed("number", json!(5))).is_err());
}

#[test]
fn constants_are_read_in_the_single_value_form() {
    let uuid = "F79C3E09-677C-4BBD-A479-3F349CB785E7";
    for (kind, v, want) in [
        (Kind::Boolean, json!(true), Literal::Boolean(true)),
        (Kind::Int, json!(-34), Literal::Integer(-34)),
        (Kind::Long, json!(34), Literal::Long(34)),
        (Kind::Float, json!(1.5), Literal::Float(1.5)),
        (Kind::Double, json!(1), Literal::Double(1.0)),
        (
            Kind::Decimal(price()),
            json!("-14.20"),
            Literal::Decimal {
                unscaled: -1420,
                data_type: price(),
            },
        ),
        (Kind::Date, json!("2017-11-16"), Literal::Date(17486)),
        (
            Kind::Timestamp,
            json!("2017-11-16T22:31:08.000001"),
            Literal::TimestampNtz(1_510_871_468_000_001),
        ),
        (
            Kind::Timestamptz,
            json!("2017-11-16T22:31:08.000001+00:00"),
            Literal::Timestamp(1_510_871_468_000_001),
        ),
        (Kind::String, json!("é"), Literal::String("é".to_owned())),
        (
            Kind::Uuid,
            json!(uuid),
            Literal::String(uuid.to_ascii_lowercase()),
        ),
        (
            Kind::Fixed(2),
            json!("00fF"),
            Literal::Binary(vec![0, 0xff]),
        ),
        (Kind::Binary, json!(""), Literal::Binary(Vec::new())),
    ] {
        assert_eq!(value(&v, kind), Some(want), "{v}");
    }
    for (kind, v) in [
        (Kind::Boolean, json!("true")),
        (Kind::Int, json!(2_147_483_648_i64)),
        (Kind::Int, json!(1.0)),
        (Kind::Int, json!("1")),
        (Kind::Long, json!(9_223_372_036_854_775_808_u64)),
        (Kind::Float, json!(1e300)),
        (Kind::Double, json!("NaN")),
        (Kind::Decimal(price()), json!(14.20)),
        (Kind::Decimal(price()), json!("14.2")),
        (Kind::Decimal(price()), json!("14")),
        (Kind::Decimal(price()), json!("12345678.00")),
        (Kind::Decimal(price()), json!("+1.00")),
        (Kind::Decimal(price()), json!(".00")),
        (Kind::Date, json!(17486)),
        (Kind::Date, json!("2017-02-29")),
        (Kind::Date, json!("2017-1-01")),
        (Kind::Timestamp, json!("2017-11-16")),
        (Kind::Timestamp, json!("2017-11-16T22:31:08.0000001")),
        (Kind::Timestamp, json!("2017-11-16T22:31.5")),
        (Kind::Timestamp, json!("2017-11-16T24:00:00")),
        (Kind::Timestamp, json!("2017-11-16T22:31:08+00:00")),
        (Kind::Timestamptz, json!("2017-11-16T22:31:08")),
        (Kind::Timestamptz, json!("2017-11-16T22:31:08+02:00")),
        (Kind::Uuid, json!("f79c3e09677c4bbda4793f349cb785e7")),
        (Kind::Fixed(2), json!("00")),
        (Kind::Binary, json!("0")),
        (Kind::Binary, json!("zz")),
        (Kind::Other, json!("x")),
    ] {
        assert!(value(&v, kind).is_none(), "{v}");
    }
}

#[test]
fn days_and_microseconds_count_from_1970() {
    for (s, days) in [
        ("1970-01-01", 0),
        ("1969-12-31", -1),
        ("2000-02-29", 11_016),
        ("2000-03-01", 11_017),
        ("0001-01-01", -719_162),
        ("9999-12-31", 2_932_896),
    ] {
        assert_eq!(date(s), Some(days), "{s}");
    }
    assert_eq!(timestamp("1969-12-31T23:59:59.5"), Some(-500_000));
    assert_eq!(timestamp("1970-01-01T00:01"), Some(60_000_000));
}

#[test]
fn every_action_has_a_test_of_its_types() {
    // `each_action_takes_its_types_and_no_other` names them by hand: a new action must be added there.
    let named = [
        "mask-alphanum",
        "mask-to-fixed-value",
        "replace-with-null",
        "show-first-4",
        "show-last-4",
        "truncate-to-year",
        "truncate-to-month",
        "sha-256-global",
        "sha-256-query-local",
    ];
    assert_eq!(Action::ALL.map(Action::name), named);
}
