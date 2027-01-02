// SPDX-License-Identifier: Apache-2.0
//! Tests of the filter sent to a catalog: its exact JSON, and the property that it keeps every row
//! our own filter keeps.

use std::cmp::Ordering;

use krishiv_io::{CmpOp, Collation, ColumnPath, PushdownExpr, ScalarValue};
use proptest::prelude::*;
use serde_json::{Value, json};

use super::super::prop_tests::{Row, case, eval, fields};
use super::super::types::{IcebergType, SchemaField};
use super::{MAX_TERMS, SnapshotNames};

fn cmp(c: &str, op: CmpOp, value: ScalarValue) -> PushdownExpr {
    PushdownExpr::Cmp {
        column: ColumnPath::new(c),
        op,
        value,
        collation: Collation::Utf8Binary,
    }
}

fn long(c: &str, op: CmpOp, v: i64) -> PushdownExpr {
    cmp(c, op, ScalarValue::Int64(v))
}

fn contains() -> PushdownExpr {
    PushdownExpr::Contains {
        column: ColumnPath::new("s"),
        needle: "x".to_owned(),
        collation: Collation::Utf8Binary,
    }
}

/// The JSON sent when the snapshot's schema is the one read.
fn rest_filter<'a>(
    filters: impl IntoIterator<Item = &'a PushdownExpr>,
    fields: &[SchemaField],
) -> Option<Value> {
    named(filters, fields, &SnapshotNames::unchanged(fields))
}

fn named<'a>(
    filters: impl IntoIterator<Item = &'a PushdownExpr>,
    fields: &[SchemaField],
    names: &SnapshotNames,
) -> Option<Value> {
    super::rest_filter(filters, fields, names).map(|t| t.json())
}

fn of(e: &PushdownExpr) -> Option<Value> {
    rest_filter([e], &fields())
}

#[test]
fn the_older_form_is_sent() {
    assert_eq!(
        of(&long("a", CmpOp::LtEq, 5)),
        Some(json!({"type": "lt-eq", "term": "a", "value": 5}))
    );
    assert_eq!(
        of(&PushdownExpr::IsNull(ColumnPath::new("s"))),
        Some(json!({"type": "is-null", "term": "s"}))
    );
    assert_eq!(
        of(&PushdownExpr::In {
            column: ColumnPath::new("k"),
            values: vec![
                ScalarValue::Int32(1),
                ScalarValue::Null,
                ScalarValue::Int32(2)
            ],
            collation: Collation::Utf8Binary,
        }),
        Some(json!({"type": "in", "term": "k", "values": [1, 2]}))
    );
    assert_eq!(
        of(&PushdownExpr::StartsWith {
            column: ColumnPath::new("s"),
            prefix: "ab".to_owned(),
            collation: Collation::Utf8Binary,
        }),
        Some(json!({"type": "starts-with", "term": "s", "value": "ab"}))
    );
}

#[test]
fn several_conjuncts_are_one_tree_of_two_sided_and_nodes() {
    let parts = [1, 2, 3].map(|v| long("a", CmpOp::Gt, v));
    let gt = |v: i64| json!({"type": "gt", "term": "a", "value": v});
    assert_eq!(
        rest_filter(&parts, &fields()),
        Some(json!({
            "type": "and",
            "left": {"type": "and", "left": gt(1), "right": gt(2)},
            "right": gt(3),
        }))
    );
}

#[test]
fn a_part_that_cannot_be_sent_is_left_out_of_an_and_and_drops_an_or() {
    let a = || long("a", CmpOp::Lt, 1);
    let sent = json!({"type": "lt", "term": "a", "value": 1});
    assert_eq!(
        of(&PushdownExpr::And(vec![a(), contains()])),
        Some(sent.clone())
    );
    assert_eq!(of(&PushdownExpr::Or(vec![a(), contains()])), None);
    assert_eq!(rest_filter([&contains(), &a()], &fields()), Some(sent));
    assert_eq!(rest_filter([], &fields()), None);
    // Under a `not` an `and` is an `or` of what it denies.
    let not = |e| PushdownExpr::Not(Box::new(e));
    assert_eq!(of(&not(PushdownExpr::And(vec![a(), contains()]))), None);
    assert_eq!(of(&long("unknown", CmpOp::Eq, 1)), None);
    assert_eq!(of(&cmp("s", CmpOp::Eq, ScalarValue::Int64(1))), None);
}

#[test]
fn no_not_is_sent() {
    let e = PushdownExpr::Not(Box::new(cmp("d", CmpOp::Lt, ScalarValue::Float64(1.5))));
    assert_eq!(
        of(&e),
        Some(json!({
            "type": "or",
            "left": {"type": "gt-eq", "term": "d", "value": 1.5},
            "right": {"type": "is-nan", "term": "d"},
        }))
    );
}

#[test]
fn a_comparison_with_zero_holds_both_zeros() {
    for zero in [0.0, -0.0] {
        assert_eq!(
            of(&cmp("d", CmpOp::Eq, ScalarValue::Float64(zero))),
            Some(json!({
                "type": "and",
                "left": {"type": "gt-eq", "term": "d", "value": -f64::MIN_POSITIVE},
                "right": {"type": "lt-eq", "term": "d", "value": f64::MIN_POSITIVE},
            }))
        );
    }
}

#[test]
fn a_nested_column_is_named_by_its_path_unless_a_name_holds_a_dot() {
    let field = |parts: &[&str]| SchemaField {
        id: 1,
        path: ColumnPath(parts.iter().map(|p| (*p).to_owned()).collect()),
        ty: IcebergType::Int,
    };
    let ask = |parts: &[&str]| {
        let f = field(parts);
        let e = PushdownExpr::IsNotNull(f.path.clone());
        rest_filter([&e], &[f])
    };
    assert_eq!(
        ask(&["a", "b"]),
        Some(json!({"type": "not-null", "term": "a.b"}))
    );
    assert_eq!(ask(&["a.b"]), None);
}

#[test]
fn a_long_list_is_left_out() {
    let list = |n: usize| PushdownExpr::In {
        column: ColumnPath::new("k"),
        values: vec![ScalarValue::Int32(1); n],
        collation: Collation::Utf8Binary,
    };
    assert!(of(&list(MAX_TERMS)).is_some());
    assert_eq!(of(&list(MAX_TERMS + 1)), None);
}

/// A `NOT IN` reaches the filter as one `<>` for each value.
#[test]
fn a_long_list_of_denied_values_is_left_out() {
    let denied = |n: usize| {
        PushdownExpr::Not(Box::new(PushdownExpr::In {
            column: ColumnPath::new("k"),
            values: (0..n)
                .map(|v| ScalarValue::Int32(i32::try_from(v).unwrap()))
                .collect(),
            collation: Collation::Utf8Binary,
        }))
    };
    assert!(of(&denied(10)).is_some());
    assert_eq!(of(&denied(MAX_TERMS + 1)), None);
    let many: Vec<_> = (0..=i64::try_from(MAX_TERMS).unwrap())
        .map(|v| PushdownExpr::Not(Box::new(long("a", CmpOp::Eq, v))))
        .collect();
    assert_eq!(of(&PushdownExpr::Or(many)), None);
    // The other conjuncts of the filter are still sent.
    let a = long("a", CmpOp::Lt, 1);
    let whole = PushdownExpr::And(vec![denied(MAX_TERMS + 1), a.clone()]);
    assert_eq!(of(&whole), of(&a));
}

/// A catalog resolves the names in the snapshot's schema, where a name can be another column than the
/// one read.
#[test]
fn a_column_is_called_what_the_snapshots_schema_calls_it() {
    let field = |id, name: &str, ty| SchemaField {
        id,
        path: ColumnPath::new(name),
        ty,
    };
    let entry = |id, name: &str, ty| (id, ColumnPath::new(name), ty);
    // Since the snapshot: 1 was renamed from `old` to `id`, 2 from `id` to `b`, 3 was added and 4 widened.
    let read = [
        field(1, "id", IcebergType::Int),
        field(2, "b", IcebergType::Int),
        field(3, "new", IcebergType::Int),
        field(4, "wide", IcebergType::Long),
    ];
    let names = SnapshotNames::new(
        read.iter().map(|f| (f.id, f.path.clone(), f.ty.clone())),
        [
            entry(1, "old", IcebergType::Int),
            entry(2, "id", IcebergType::Int),
            entry(4, "wide", IcebergType::Int),
        ],
    );
    let ask = |name: &str| {
        named(
            [&cmp(name, CmpOp::Eq, ScalarValue::Int32(7))],
            &read,
            &names,
        )
    };
    assert_eq!(
        ask("id"),
        Some(json!({"type": "eq", "term": "old", "value": 7}))
    );
    assert_eq!(
        ask("b"),
        Some(json!({"type": "eq", "term": "id", "value": 7}))
    );
    assert_eq!(ask("new"), None, "the snapshot has no such column");
    assert_eq!(ask("wide"), None, "its bounds are of another type");
    assert_eq!(names.name(&ColumnPath::new("id")), Some("old"));
    assert_eq!(names.name(&ColumnPath::new("new")), None);
    assert_eq!(names.name(&ColumnPath::new("wide")), Some("wide"));
}

/// How a catalog compares floats: Java's total order, or no order at all for a NaN, which is what
/// bounds without NaN amount to.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Floats {
    Total,
    NoNan,
}

/// The JSON literal `v` against the stored value `x`.
fn order(x: &ScalarValue, v: &Value, floats: Floats) -> Option<Ordering> {
    use super::super::single_value::json_value;
    Some(match x {
        ScalarValue::Int64(x) => x.cmp(&v.as_i64()?),
        ScalarValue::Int32(x) => i64::from(*x).cmp(&v.as_i64()?),
        ScalarValue::Utf8(x) => x.as_str().cmp(v.as_str()?),
        ScalarValue::Float64(x) if floats == Floats::NoNan => x.partial_cmp(&v.as_f64()?)?,
        ScalarValue::Float64(x) => x.total_cmp(&v.as_f64()?),
        // ISO text of one width is in the order of the times.
        ScalarValue::TimestampMicros(_) => json_value(x, &IcebergType::Timestamptz)?
            .as_str()?
            .cmp(v.as_str()?),
        _ => return None,
    })
}

/// Whether the catalog keeps `row`, in Iceberg's two-valued logic.
fn keeps(f: &Value, row: &Row, floats: Floats) -> bool {
    let side = |k: &str| keeps(&f[k], row, floats);
    let value = || row.get(f["term"].as_str().unwrap());
    let text = |x: &ScalarValue| match x {
        ScalarValue::Utf8(s) => s.clone(),
        other => panic!("{other:?} is no text"),
    };
    let nan = |x: &ScalarValue| matches!(x, ScalarValue::Float64(d) if d.is_nan());
    let is = |want: fn(Ordering) -> bool| {
        value().is_some_and(|x| order(&x, &f["value"], floats).is_some_and(want))
    };
    match f["type"].as_str().unwrap() {
        "and" => side("left") && side("right"),
        "or" => side("left") || side("right"),
        "is-null" => value().is_none(),
        "not-null" => value().is_some(),
        "is-nan" => value().is_some_and(|x| nan(&x)),
        "not-nan" => !value().is_some_and(|x| nan(&x)),
        "lt" => is(Ordering::is_lt),
        "lt-eq" => is(Ordering::is_le),
        "gt" => is(Ordering::is_gt),
        "gt-eq" => is(Ordering::is_ge),
        "eq" => is(Ordering::is_eq),
        "not-eq" => value().is_none() || is(Ordering::is_ne),
        "in" => value().is_some_and(|x| {
            f["values"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| order(&x, v, floats) == Some(Ordering::Equal))
        }),
        "starts-with" => {
            value().is_some_and(|x| text(&x).starts_with(f["value"].as_str().unwrap()))
        }
        "not-starts-with" => {
            !value().is_some_and(|x| text(&x).starts_with(f["value"].as_str().unwrap()))
        }
        other => panic!("the spec has no {other}"),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1500))]

    /// The engine's filter is applied again above the scan, so a wider filter only costs time and a
    /// narrower one loses rows.
    #[test]
    fn every_row_our_filter_keeps_is_kept_by_the_filter_sent(c in case()) {
        let fields = fields();
        let all = rest_filter(&c.predicates, &fields);
        for floats in [Floats::Total, Floats::NoNan] {
            for row in &c.rows {
                for e in &c.predicates {
                    if let Some(f) = rest_filter([e], &fields)
                        && eval(e, row) == Some(true)
                    {
                        prop_assert!(keeps(&f, row, floats), "{row:?} of {e:?} lost by {f}");
                    }
                }
                if let Some(f) = &all
                    && c.predicates.iter().all(|e| eval(e, row) == Some(true))
                {
                    prop_assert!(keeps(f, row, floats), "{row:?} lost by {f}");
                }
            }
        }
    }
}
