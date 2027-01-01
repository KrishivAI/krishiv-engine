// SPDX-License-Identifier: Apache-2.0
//! [`super::parse`]: every action and predicate of the spec against every type, and each refusal.

use serde_json::json;

use super::*;

fn field(id: i32, name: &str, ty: IcebergFieldType) -> IcebergField {
    IcebergField {
        id,
        name: name.to_owned(),
        required: false,
        ty,
    }
}

fn fields() -> Vec<IcebergField> {
    use IcebergFieldType as F;
    let p = |id, name, t| field(id, name, F::Primitive(t));
    let mut required = p(17, "req", IcebergType::Int);
    required.required = true;
    vec![
        p(1, "b", IcebergType::Boolean),
        p(2, "i", IcebergType::Int),
        p(3, "l", IcebergType::Long),
        p(4, "f", IcebergType::Float),
        p(5, "d", IcebergType::Double),
        p(
            6,
            "dec",
            IcebergType::Decimal {
                precision: 6,
                scale: 2,
            },
        ),
        p(7, "day", IcebergType::Date),
        p(8, "ntz", IcebergType::Timestamp),
        p(9, "ts", IcebergType::Timestamptz),
        p(10, "s", IcebergType::String),
        p(11, "u", IcebergType::Uuid),
        p(12, "fx", IcebergType::Fixed(2)),
        p(13, "bin", IcebergType::Binary),
        field(14, "v", F::Variant),
        field(
            15,
            "st",
            F::Struct(vec![
                p(20, "in", IcebergType::Uuid),
                p(21, "n", IcebergType::Int),
            ]),
        ),
        field(
            16,
            "m",
            F::Map {
                key: Box::new(p(22, "key", IcebergType::String)),
                value: Box::new(p(23, "value", IcebergType::String)),
            },
        ),
        required,
        field(
            18,
            "arr",
            F::List(Box::new(p(24, "element", IcebergType::Int))),
        ),
    ]
}

fn read(v: Value) -> Result<ReadRestriction, Refusal> {
    parse(&RawRestrictions(v), &fields())
}

fn filter(v: &Value) -> Result<Option<RowPredicate>, Refusal> {
    read(json!({"required-row-filter": v})).map(|r| r.row_filter)
}

/// The constant `v` compared with column `id`.
fn constant(id: i32, v: &Value) -> Result<Literal, Refusal> {
    let p = filter(&json!({"type": "eq", "left": {"type": "reference", "id": id}, "right": v}))?;
    match p {
        Some(RowPredicate::Compare { value, .. }) => Ok(value),
        _ => panic!("not a comparison"),
    }
}

fn projection(id: i64, action: &str) -> Result<ReadRestriction, Refusal> {
    read(json!({"required-column-projections": [{"field-id": id, "action": action}]}))
}

#[test]
fn an_action_takes_exactly_the_types_the_spec_lists() {
    // 17 is `req`, an `int`.
    let hashed = [2, 3, 10, 13, 17];
    let days = [7, 8, 9];
    for (action, ids) in [
        ("mask-alphanum", &[10][..]),
        ("show-first-4", &[10]),
        ("show-last-4", &[10]),
        ("truncate-to-year", &days),
        ("truncate-to-month", &days),
        ("sha-256-global", &hashed),
        ("sha-256-query-local", &hashed),
    ] {
        for f in fields() {
            let got = projection(f.id.into(), action);
            if ids.contains(&f.id) {
                let mask = got.unwrap().masks.remove(&f.name);
                let expected = MaskAction::parse(action).unwrap();
                assert!(
                    mask == Some(ColumnMask::Apply(expected)),
                    "{action} {}",
                    f.name
                );
            } else {
                assert_eq!(got, Err(ACTION_TYPE), "{action} {}", f.name);
            }
        }
    }
    for f in fields() {
        let null = projection(f.id.into(), "replace-with-null");
        if f.required {
            assert_eq!(null, Err(ACTION_TYPE));
        } else {
            assert!(null.unwrap().masks[&f.name] == ColumnMask::Null);
        }
    }
}

#[test]
fn a_fixed_value_keeps_what_the_spark_type_loses() {
    for (id, name, expected) in [
        (10, "s", FixedShape::Default),
        (11, "u", FixedShape::Uuid),
        (12, "fx", FixedShape::Fixed(2)),
        (14, "v", FixedShape::Variant),
        (
            15,
            "st",
            FixedShape::Struct(vec![FixedShape::Uuid, FixedShape::Default]),
        ),
        (16, "m", FixedShape::Default),
        (18, "arr", FixedShape::Default),
    ] {
        let r = projection(id, "mask-to-fixed-value").unwrap();
        assert!(
            r.masks[name] == ColumnMask::Apply(MaskAction::FixedValue(expected)),
            "{name}"
        );
    }
}

#[test]
fn projections_that_cannot_be_applied_refuse() {
    assert_eq!(projection(10, "redact"), Err(ACTION));
    assert_eq!(projection(10, "MASK-ALPHANUM"), Err(ACTION));
    for id in [99, 20, 22, 24, -1, i64::from(i32::MAX) + 11] {
        assert_eq!(projection(id, "replace-with-null"), Err(FIELD), "{id}");
    }
    let two = |a: i64, b: i64| {
        read(json!({"required-column-projections": [
            {"field-id": a, "action": "replace-with-null"}, {"field-id": b, "action": "replace-with-null"}]}))
    };
    assert_eq!(two(10, 10), Err(DUPLICATE));
    assert_eq!(two(15, 20), Err(FIELD));
    assert_eq!(two(2, 10).unwrap().masks.len(), 2);
    for bad in [
        json!("x"),
        json!([]),
        json!({"something-new": 1}),
        json!({"something-new": null}),
        json!({"required-column-projections": {}}),
        json!({"required-column-projections": [1]}),
        json!({"required-column-projections": [{"field-id": 10}]}),
        json!({"required-column-projections": [{"field-id": 10, "type": "mask-alphanum"}]}),
        json!({"required-column-projections": [{"field-id": "10", "action": "mask-alphanum"}]}),
        json!({"required-column-projections": [{"field-id": 10, "action": "mask-alphanum", "keep": 2}]}),
    ] {
        assert_eq!(read(bad.clone()), Err(SHAPE), "{bad}");
    }
}

#[test]
fn an_absent_or_always_true_filter_restricts_nothing() {
    for v in [json!(null), json!(true), json!({"type": "true"})] {
        assert!(filter(&v).unwrap().is_none());
    }
    assert!(filter(&json!(false)).unwrap() == Some(RowPredicate::Always(false)));
    assert!(filter(&json!({"type": "false"})).unwrap() == Some(RowPredicate::Always(false)));
}

#[test]
fn predicates_parse_in_both_spellings() {
    let s = json!({"type": "reference", "id": 10});
    let i = json!({"type": "reference", "id": 2});
    let not = |p| RowPredicate::Not(Box::new(p));
    let compare = |op, n| RowPredicate::Compare {
        op,
        column: "i".to_owned(),
        value: Literal::Integer(n),
    };
    let starts = RowPredicate::StartsWith {
        column: "s".to_owned(),
        prefix: "é".to_owned(),
    };
    let set = RowPredicate::In {
        column: "i".to_owned(),
        values: vec![Literal::Integer(1), Literal::Integer(2)],
    };
    for (v, expected) in [
        (
            json!({"type": "eq", "left": i, "right": 1}),
            compare(PredicateOp::Eq, 1),
        ),
        (
            json!({"type": "not-eq", "term": i, "value": 1}),
            not(compare(PredicateOp::Eq, 1)),
        ),
        (
            json!({"type": "lt", "left": i, "right": 1}),
            compare(PredicateOp::Lt, 1),
        ),
        (
            json!({"type": "lt", "left": 1, "right": i}),
            compare(PredicateOp::Gt, 1),
        ),
        (
            json!({"type": "lt-eq", "left": 1, "right": i}),
            compare(PredicateOp::GtEq, 1),
        ),
        (
            json!({"type": "gt", "left": 1, "right": i}),
            compare(PredicateOp::Lt, 1),
        ),
        (
            json!({"type": "gt-eq", "left": 1, "right": i}),
            compare(PredicateOp::LtEq, 1),
        ),
        (
            json!({"type": "gt-eq", "left": i, "right": {"type": "literal", "value": 1}}),
            compare(PredicateOp::GtEq, 1),
        ),
        (
            json!({"type": "starts-with", "left": s, "right": "é"}),
            starts.clone(),
        ),
        (
            json!({"type": "not-starts-with", "term": s, "value": "é"}),
            not(starts),
        ),
        (
            json!({"type": "in", "child": i, "values": [1, {"type": "literal", "value": 2}]}),
            set.clone(),
        ),
        (
            json!({"type": "not-in", "term": i,
            "values": {"type": "literals", "values": [1, 2], "data-type": "int"}}),
            not(set),
        ),
        (
            json!({"type": "is-null", "child": s}),
            RowPredicate::IsNull("s".to_owned()),
        ),
        (
            json!({"type": "not-null", "term": s}),
            not(RowPredicate::IsNull("s".to_owned())),
        ),
        (
            json!({"type": "not-nan", "child": {"type": "reference", "id": 4}}),
            not(RowPredicate::IsNan("f".to_owned())),
        ),
        (
            json!({"type": "or", "left": {"type": "not", "child": false},
            "right": {"type": "and", "left": true, "right": {"type": "is-nan", "child": {"type": "reference", "id": 5}}}}),
            RowPredicate::Or(vec![
                not(RowPredicate::Always(false)),
                RowPredicate::And(vec![
                    RowPredicate::Always(true),
                    RowPredicate::IsNan("d".to_owned()),
                ]),
            ]),
        ),
    ] {
        assert!(filter(&v).unwrap() == Some(expected), "{v}");
    }
}

#[test]
fn filters_that_cannot_be_applied_refuse() {
    let i = json!({"type": "reference", "id": 2});
    for (v, expected) in [
        (json!("x"), FILTER),
        (json!({"type": "xor", "left": true, "right": true}), FILTER),
        (json!({"type": "and", "left": true}), FILTER),
        (
            json!({"type": "and", "left": true, "right": true, "third": false}),
            FILTER,
        ),
        (json!({"type": "not"}), FILTER),
        (json!({"type": "true", "unless": 1}), FILTER),
        // By name, or through a function: the spec has a restriction bind by id.
        (json!({"type": "eq", "term": "i", "value": 1}), FILTER),
        (
            json!({"type": "eq", "left": {"type": "reference", "name": "i"}, "right": 1}),
            FILTER,
        ),
        (
            json!({"type": "eq", "left": {"type": "reference", "id": 2, "name": "i"}, "right": 1}),
            FILTER,
        ),
        (
            json!({"type": "eq", "left": {"type": "apply", "function": "bucket", "arguments": [16, i]}, "right": 1}),
            FILTER,
        ),
        (
            json!({"type": "eq", "term": {"type": "transform", "transform": "day", "term": "i"}, "value": 1}),
            FILTER,
        ),
        // Both spellings, and two columns or none.
        (
            json!({"type": "eq", "left": i, "term": i, "right": 1}),
            FILTER,
        ),
        (
            json!({"type": "eq", "left": i, "right": 1, "value": 2}),
            FILTER,
        ),
        (json!({"type": "eq", "left": i, "right": i}), FILTER),
        (json!({"type": "eq", "left": 1, "right": 1}), FILTER),
        (
            json!({"type": "eq", "left": i, "right": 1, "case-sensitive": false}),
            FILTER,
        ),
        (json!({"type": "is-nan", "child": i}), FILTER),
        (
            json!({"type": "starts-with", "left": {"type": "reference", "id": 11}, "right": "ab"}),
            FILTER,
        ),
        (
            json!({"type": "starts-with", "left": "ab", "right": {"type": "reference", "id": 10}}),
            FILTER,
        ),
        (json!({"type": "in", "child": i, "values": 1}), FILTER),
        (
            json!({"type": "in", "child": i, "values": {"type": "literals", "values": [1]}}),
            FILTER,
        ),
        (
            json!({"type": "eq", "left": {"type": "reference", "id": 20}, "right": "x"}),
            FILTER_FIELD,
        ),
        (
            json!({"type": "is-null", "child": {"type": "reference", "id": 99}}),
            FILTER_FIELD,
        ),
        (
            json!({"type": "eq", "left": i, "right": null}),
            FILTER_VALUE,
        ),
        (
            json!({"type": "in", "child": i, "values": [1, null]}),
            FILTER_VALUE,
        ),
        (
            json!({"type": "eq", "left": {"type": "reference", "id": 15}, "right": 1}),
            FILTER_VALUE,
        ),
    ] {
        assert_eq!(filter(&v).err(), Some(expected), "{v}");
    }
    let mut deep = json!(true);
    for _ in 0..200 {
        deep = json!({"type": "not", "child": deep});
    }
    assert_eq!(filter(&deep).err(), Some(FILTER));
}

#[test]
fn constants_take_the_columns_type() {
    let dec = |unscaled| Literal::Decimal {
        unscaled,
        data_type: DecimalType::try_new(6, 2).unwrap(),
    };
    let of = |v: Value, t: &str| json!({"type": "literal", "value": v, "data-type": t});
    let uuid = "eb26bdb1-a1d8-4aa6-990e-da940875492c";
    for (id, v, expected) in [
        (1, json!(true), Literal::Boolean(true)),
        (2, json!(-5), Literal::Integer(-5)),
        (3, json!(i64::MIN), Literal::Long(i64::MIN)),
        (3, of(json!(5), "int"), Literal::Long(5)),
        (4, json!(0.1), Literal::Float(0.1)),
        (4, json!(2), Literal::Float(2.0)),
        (5, json!(0.1), Literal::Double(0.1)),
        // A float constant keeps the float's value.
        (
            5,
            of(json!(0.1), "float"),
            Literal::Double(f64::from(0.1_f32)),
        ),
        (6, json!("123.4500"), dec(12_345)),
        (6, json!("-0.05"), dec(-5)),
        (6, json!("7"), dec(700)),
        (6, json!("0.00"), dec(0)),
        (6, of(json!("1.20"), "decimal(4, 2)"), dec(120)),
        (7, json!("1970-01-01"), Literal::Date(0)),
        (7, json!("2024-02-29"), Literal::Date(19_782)),
        (7, json!("1969-12-31"), Literal::Date(-1)),
        (7, json!("0001-01-01"), Literal::Date(-719_162)),
        (
            8,
            json!("1970-01-02T00:00:01.5"),
            Literal::TimestampNtz(86_401_500_000),
        ),
        (
            9,
            json!("1969-12-31T23:59:59.999999+00:00"),
            Literal::Timestamp(-1),
        ),
        (10, json!("Ünï"), Literal::String("Ünï".to_owned())),
        (
            11,
            json!(uuid.to_uppercase()),
            Literal::String(uuid.to_owned()),
        ),
        (12, json!("787A"), Literal::Binary(vec![0x78, 0x7a])),
        (
            12,
            of(json!("787a"), "fixed[2]"),
            Literal::Binary(vec![0x78, 0x7a]),
        ),
        (13, json!(""), Literal::Binary(vec![])),
    ] {
        assert!(constant(id, &v) == Ok(expected), "{id} {v}");
    }
    for (id, v) in [
        (1, json!("true")),
        (2, json!(2_147_483_648_i64)),
        (2, json!(1.0)),
        (2, json!("1")),
        (2, of(json!(1), "long")),
        (3, json!(u64::MAX)),
        (3, of(json!(5), "integer")),
        (4, json!(1e300)),
        (4, of(json!(1.0), "double")),
        (6, json!(1.5)),
        (6, json!("1.234")),
        (6, json!("12345.00")),
        (6, json!("2E+2")),
        (6, json!("+1")),
        (6, json!("1.")),
        (6, json!("")),
        (6, of(json!("1.2"), "decimal(6,1)")),
        (6, of(json!("1.20"), "decimal(7,2)")),
        (7, json!("2023-02-29")),
        (7, json!("2023-13-01")),
        (7, json!("2023-1-01")),
        (7, json!("2023-01-01-01")),
        (8, json!("2023-01-01")),
        (8, json!("2023-01-01T24:00:00")),
        (8, json!("2023-01-01T00:00:00.1234567")),
        (8, json!("2023-01-01T00:00:00+00:00")),
        (9, json!("2023-01-01T00:00:00")),
        (9, json!("2023-01-01T00:00:00+01:00")),
        (10, json!(1)),
        (10, of(json!("x"), "uuid")),
        (11, json!("eb26bdb1a1d84aa6990eda940875492c")),
        (12, json!("78")),
        (12, json!("é")),
        (13, json!("7")),
        (13, json!("zz")),
    ] {
        assert_eq!(constant(id, &v).err(), Some(FILTER_VALUE), "{id} {v}");
    }
}
