// SPDX-License-Identifier: Apache-2.0
//! Tests of the proof that a residual filter follows from the filter sent.

use krishiv_io::{CmpOp, Collation, ColumnPath, PushdownExpr};
use serde_json::json;

use super::super::rest_filter::{SnapshotNames, rest_filter};
use super::super::server_plan::{PlanBuilder, ScanTasks};
use super::super::server_plan_tests::{data, snapshot};
use super::super::snapshot::TableSnapshot;
use super::*;

/// The test table with a column for each way a literal can be written.
fn table() -> TableSnapshot {
    let mut table = snapshot();
    for (id, name, ty) in [
        (3, "day", IcebergType::Date),
        (
            4,
            "price",
            IcebergType::Decimal {
                precision: 9,
                scale: 2,
            },
        ),
        (5, "at", IcebergType::Timestamp),
        (6, "ratio", IcebergType::Double),
        (7, "share", IcebergType::Float),
    ] {
        table.fields.push(SchemaField {
            id,
            path: ColumnPath::new(name),
            ty,
        });
    }
    table
}

fn cmp(c: &str, op: CmpOp, v: ScalarValue) -> PushdownExpr {
    PushdownExpr::cmp(ColumnPath::new(c), op, v)
}

fn id(op: CmpOp, v: i32) -> PushdownExpr {
    cmp("id", op, ScalarValue::Int32(v))
}

fn name(v: &str) -> PushdownExpr {
    cmp("name", CmpOp::Eq, ScalarValue::Utf8(v.to_owned()))
}

fn leaf(op: &str, term: &str, value: Value) -> Value {
    Value::from_iter([("type", json!(op)), ("term", json!(term)), ("value", value)])
}

fn node(op: &str, left: Value, right: Value) -> Value {
    Value::from_iter([("type", json!(op)), ("left", left), ("right", right)])
}

/// A file whose rows all have `id` 1, by its partition.
fn of_id_1() -> Value {
    let mut file = data("a");
    file["spec-id"] = json!(1);
    file["partition"] = json!([1]);
    file
}

/// How many tasks are read when `residual` is left of `sent` for `file`.
fn read(sent: &PushdownExpr, file: &Value, residual: Value) -> Result<usize, String> {
    let table = table();
    let names = SnapshotNames::unchanged(&table.fields);
    let sent = rest_filter([sent], &table.fields, &names).expect("a filter to send");
    let mut tasks = json!({ "file-scan-tasks": [{ "data-file": file }] });
    tasks["file-scan-tasks"][0]["residual-filter"] = residual;
    let tasks: ScanTasks = serde_json::from_value(tasks).map_err(|e| e.to_string())?;
    let mut builder = PlanBuilder::new(&table, &[], Some(sent));
    builder.add(Vec::new(), tasks.file_scan_tasks.unwrap())?;
    Ok(builder.finish().0.tasks.len())
}

#[track_caller]
fn accepted(sent: &PushdownExpr, file: &Value, residual: Value) {
    let shown = residual.to_string();
    assert_eq!(read(sent, file, residual), Ok(1), "{shown}");
}

#[track_caller]
fn refused(sent: &PushdownExpr, file: &Value, residual: Value, part: &str) {
    let shown = residual.to_string();
    let error = read(sent, file, residual).expect_err(&shown);
    assert!(error.contains(part), "{shown}: {error}");
}

const NOT_SENT: &str = "does not follow";

#[test]
fn the_filter_sent_is_known_in_any_nesting() {
    let sent = PushdownExpr::And(vec![
        id(CmpOp::Gt, 1),
        id(CmpOp::Lt, 9),
        PushdownExpr::Or(vec![name("a"), name("b")]),
    ]);
    let gt = || leaf("gt", "id", json!(1));
    let lt = || leaf("lt", "id", json!(9));
    let (a, b) = (
        || leaf("eq", "name", json!("a")),
        || leaf("eq", "name", json!("b")),
    );
    let file = data("a");
    accepted(
        &sent,
        &file,
        node("and", node("and", gt(), lt()), node("or", a(), b())),
    );
    accepted(
        &sent,
        &file,
        node("and", node("or", b(), a()), node("and", lt(), gt())),
    );
    accepted(&sent, &file, node("and", gt(), json!(true)));
    accepted(&sent, &file, gt());
    accepted(&sent, &file, node("or", gt(), leaf("eq", "id", json!(5))));
    // One side of the `or` alone drops rows of the other.
    refused(&sent, &file, a(), NOT_SENT);
    refused(
        &sent,
        &file,
        node("and", gt(), leaf("gt", "id", json!(3))),
        NOT_SENT,
    );
}

/// A row filter of the catalog's own has to be applied by the reader, which Krishiv does not do.
#[test]
fn a_comparison_that_was_not_sent_is_refused() {
    let sent = id(CmpOp::Gt, 1);
    let file = data("a");
    for other in [
        leaf("gt", "id", json!(2)),
        leaf("gt-eq", "id", json!(1)),
        leaf("gt", "name", json!("1")),
        leaf("eq", "name", json!("a")),
        leaf("gt", "unknown", json!(1)),
        leaf("gt", "id", json!("x")),
        json!({ "type": "not-null", "term": "name" }),
    ] {
        refused(&sent, &file, other.clone(), NOT_SENT);
        let and = node("and", leaf("gt", "id", json!(1)), other);
        refused(&sent, &file, and, NOT_SENT);
    }
}

#[test]
fn a_part_that_is_false_in_the_files_partition_can_be_gone() {
    let sent = PushdownExpr::Or(vec![
        PushdownExpr::And(vec![id(CmpOp::Eq, 1), name("a")]),
        PushdownExpr::And(vec![id(CmpOp::Eq, 2), name("b")]),
    ]);
    let (a, b) = (
        leaf("eq", "name", json!("a")),
        leaf("eq", "name", json!("b")),
    );
    accepted(&sent, &of_id_1(), a.clone());
    refused(&sent, &of_id_1(), b, NOT_SENT);
    // Without the partition nothing says that no row has `id` 2.
    refused(&sent, &data("a"), a, NOT_SENT);
}

#[test]
fn bounds_prove_for_numbers_and_never_for_text() {
    let bounds = |id: i32, value: Value| {
        let mut file = data("a");
        let one = |v: Value| json!({ "keys": [id], "values": [v] });
        file["value-counts"] = one(json!(10));
        file["null-value-counts"] = one(json!(0));
        file["lower-bounds"] = one(value.clone());
        file["upper-bounds"] = one(value);
        file
    };
    let b = || leaf("eq", "name", json!("b"));
    let by_id = PushdownExpr::Or(vec![id(CmpOp::Eq, 2), name("b")]);
    accepted(&by_id, &bounds(1, json!(1)), b());
    refused(&by_id, &bounds(1, json!(2)), b(), NOT_SENT);
    // A text bound can be cut short.
    let by_name = PushdownExpr::Or(vec![name("z"), name("b")]);
    refused(&by_name, &bounds(2, json!("b")), b(), NOT_SENT);
}

#[test]
fn a_file_without_a_row_left_is_not_read() {
    let sent = id(CmpOp::Eq, 1);
    for left in [
        json!(false),
        json!({ "type": "false" }),
        json!({ "type": "literal", "value": false }),
        node("and", json!(false), leaf("eq", "id", json!(1))),
    ] {
        assert_eq!(read(&sent, &data("a"), left.clone()), Ok(0), "{left}");
    }
}

#[test]
fn a_form_that_is_not_known_is_refused() {
    let sent = id(CmpOp::Eq, 1);
    let eq = || leaf("eq", "id", json!(1));
    for left in [
        json!({ "type": "not", "child": eq() }),
        json!({ "type": "and", "left": eq() }),
        json!({ "type": "like", "term": "id", "value": 1 }),
        json!({ "type": "eq", "term": { "type": "transform", "transform": "bucket[4]", "term": "id" }, "value": 1 }),
        json!({ "type": "eq", "term": "id" }),
        // The two forms of the spec in one predicate.
        json!({ "type": "eq", "term": "id", "value": 1, "right": 1 }),
        json!({ "type": "eq", "term": "id", "right": 1 }),
        json!({ "type": "eq", "left": { "type": "reference", "name": "id" }, "value": 1 }),
        json!({ "type": "not-null", "term": "id", "child": { "type": "reference", "id": 1 } }),
        // No reference, or one that says two things.
        json!({ "type": "eq", "left": "id", "right": 1 }),
        json!({ "type": "eq", "left": 1, "right": { "type": "reference", "name": "id" } }),
        json!({ "type": "eq", "left": { "type": "reference", "name": "id", "id": 1 }, "right": 1 }),
        json!({ "type": "eq", "left": { "type": "apply", "func-name": "abs", "arguments": [] }, "right": 1 }),
        json!({ "type": "in", "term": "id", "values": { "type": "literals" } }),
        // A type that is not known, or a typed set without one.
        json!({ "type": "in", "term": "id", "values": { "type": "literals", "values": [1] } }),
        json!({ "type": "in", "term": "id", "values": { "type": "literals", "values": [1], "data-type": "variant" } }),
        json!({ "type": "eq", "term": "id", "value": { "type": "literal", "value": 1, "data-type": "int32" } }),
        json!({ "type": "eq", "term": "id", "value": { "type": "literal", "value": 1, "data-type": null } }),
        json!({}),
        json!("true"),
        json!(1),
    ] {
        refused(&sent, &data("a"), left, "unknown form");
    }
    refused(&sent, &data("a"), json!(null), "null");
}

#[test]
fn literals_are_compared_as_values_of_the_column() {
    let file = data("a");
    let day = cmp("day", CmpOp::GtEq, ScalarValue::Date32(19_723));
    for v in [json!("2024-01-01"), json!(19_723)] {
        accepted(&day, &file, leaf("gt-eq", "day", v));
    }
    refused(&day, &file, leaf("gt-eq", "day", json!(19_724)), NOT_SENT);
    // The spec's other forms: a literal object, a reference, an operator in the older case.
    let sent = id(CmpOp::GtEq, 1);
    accepted(
        &sent,
        &file,
        json!({
            "type": "GT_EQ",
            "term": { "type": "reference", "term": "id" },
            "value": { "type": "literal", "value": 1 },
        }),
    );
    let list = |v: &[i32]| PushdownExpr::In {
        column: ColumnPath::new("id"),
        values: v.iter().map(|v| ScalarValue::Int32(*v)).collect(),
        collation: Collation::Utf8Binary,
    };
    let values = |v: &[i32]| json!({ "type": "in", "term": "id", "values": v });
    accepted(&list(&[1, 2, 3]), &file, values(&[3, 1, 2]));
    refused(&list(&[1, 2, 3]), &file, values(&[1, 2]), NOT_SENT);
    // A repeated value is one value.
    for one in [list(&[1]), list(&[1, 1]), id(CmpOp::Eq, 1)] {
        accepted(&one, &file, leaf("eq", "id", json!(1)));
        accepted(&one, &file, values(&[1]));
        accepted(&one, &file, values(&[1, 1]));
        refused(&one, &file, values(&[1, 2]), NOT_SENT);
        refused(&one, &file, values(&[]), NOT_SENT);
    }
    accepted(&list(&[1, 2, 1]), &file, values(&[2, 2, 1]));
    refused(&list(&[1, 2]), &file, leaf("eq", "id", json!(1)), NOT_SENT);
}

/// The spec's newer predicates: `left` and `right`, or `child`, and references by name or field id.
#[test]
fn both_forms_of_a_predicate_are_read() {
    let file = data("a");
    let by_name = |name: &str| json!({ "type": "reference", "name": name });
    let by_id = |id: i32| json!({ "type": "reference", "id": id });
    let day = cmp("day", CmpOp::GtEq, ScalarValue::Date32(19_723));
    let day_is =
        |left: Value, right: Value| json!({ "type": "gt-eq", "left": left, "right": right });
    let typed = json!({ "type": "literal", "value": "2024-01-01", "data-type": "date" });
    for right in [json!("2024-01-01"), typed] {
        accepted(&day, &file, day_is(by_name("day"), right.clone()));
        accepted(&day, &file, day_is(by_id(3), right.clone()));
        refused(&day, &file, day_is(by_name("at"), right.clone()), NOT_SENT);
        refused(&day, &file, day_is(by_id(5), right), NOT_SENT);
    }
    refused(&day, &file, day_is(by_id(3), json!("2024-01-02")), NOT_SENT);

    let not_null = PushdownExpr::IsNotNull(ColumnPath::new("id"));
    accepted(
        &not_null,
        &file,
        json!({ "type": "not-null", "child": by_name("id") }),
    );
    accepted(
        &not_null,
        &file,
        json!({ "type": "not-null", "child": by_id(1) }),
    );
    refused(
        &not_null,
        &file,
        json!({ "type": "not-null", "child": by_id(2) }),
        NOT_SENT,
    );

    let list = PushdownExpr::In {
        column: ColumnPath::new("id"),
        values: vec![ScalarValue::Int32(1), ScalarValue::Int32(2)],
        collation: Collation::Utf8Binary,
    };
    let typed = |v: &[i32]| json!({ "type": "literals", "values": v, "data-type": "int" });
    for values in [json!([2, 1]), typed(&[1, 2])] {
        accepted(
            &list,
            &file,
            json!({ "type": "in", "child": by_id(1), "values": values.clone() }),
        );
        accepted(
            &list,
            &file,
            json!({ "type": "in", "term": "id", "values": values }),
        );
    }
    refused(
        &list,
        &file,
        json!({ "type": "in", "child": by_id(1), "values": typed(&[1]) }),
        NOT_SENT,
    );
}

/// A literal that names its type is a value of that type: the same digits can be another number.
#[test]
fn a_literal_is_read_as_the_type_it_names() {
    let file = data("a");
    let typed = |ty: &str, v: &Value| json!({ "type": "literal", "value": v, "data-type": ty });
    let set = |ty: &str, v: &Value| json!({ "type": "literals", "values": [v], "data-type": ty });
    // Each typed literal as an `eq`, as a typed set of one, and as a typed element of a bare list.
    let forms = |column: &str, ty: &str, v: &Value| {
        let of = |values: Value| json!({ "type": "in", "term": column, "values": values });
        [
            leaf("eq", column, typed(ty, v)),
            of(set(ty, v)),
            of(json!([typed(ty, v)])),
        ]
    };
    let eq = |column: &str, v: ScalarValue| cmp(column, CmpOp::Eq, v);
    let price = ScalarValue::Decimal128 {
        unscaled: 1420,
        precision: 9,
        scale: 2,
    };
    let tenth = eq("ratio", ScalarValue::Float64(0.1));
    let tenth_of_float = eq("ratio", ScalarValue::Float64(f64::from(0.1_f32)));
    let share = eq("share", ScalarValue::Float32(0.1));
    // The two floats around an integer that a catalog rounds to the upper one, and a double first
    // to halfway between them.
    let between = json!(18_014_399_583_223_809_i64);
    let (low, high) = (18_014_398_509_481_984.0_f32, 18_014_400_656_965_632.0_f32);
    let wide = |v: f32| eq("ratio", ScalarValue::Float64(f64::from(v)));
    let (low_ratio, high_ratio) = (wide(low), wide(high));
    let low_share = eq("share", ScalarValue::Float32(low));
    let high_share = eq("share", ScalarValue::Float32(high));
    let price = eq("price", price);
    let day = eq("day", ScalarValue::Date32(19_723));
    let one = id(CmpOp::Eq, 1);
    for (sent, column, ty, v, follows) in [
        (&tenth, "ratio", "double", json!(0.1), true),
        (&tenth, "ratio", "float", json!(0.1), false),
        (&tenth_of_float, "ratio", "float", json!(0.1), true),
        (&tenth_of_float, "ratio", "double", json!(0.1), false),
        (&share, "share", "float", json!(0.1), true),
        (&share, "share", "double", json!(0.1), false),
        (&low_ratio, "ratio", "float", between.clone(), false),
        (&high_ratio, "ratio", "float", between.clone(), false),
        (
            &high_ratio,
            "ratio",
            "float",
            json!(18_014_400_656_965_632_i64),
            true,
        ),
        (&low_share, "share", "float", between.clone(), false),
        (&high_share, "share", "float", between.clone(), false),
        (&one, "id", "long", json!(1), true),
        (&one, "id", "long", json!(4_294_967_297_i64), false),
        (&one, "id", "double", json!(1), false),
        (&price, "price", "decimal(9,2)", json!("14.20"), true),
        (&price, "price", "decimal(3, 1)", json!("14.2"), true),
        // No value of the type it names.
        (&price, "price", "decimal(3,1)", json!("14.20001"), false),
        (&price, "price", "string", json!("14.20"), false),
        (&day, "day", "date", json!("2024-01-01"), true),
        (&day, "day", "string", json!("2024-01-01"), false),
        (&day, "day", "timestamp", json!("2024-01-01"), false),
    ] {
        for residual in forms(column, ty, &v) {
            if follows {
                accepted(sent, &file, residual);
            } else {
                refused(sent, &file, residual, NOT_SENT);
            }
        }
    }
    // Without a type it is read in the column's.
    for sent in [&low_share, &high_share] {
        refused(sent, &file, leaf("eq", "share", between.clone()), NOT_SENT);
    }
}

/// The work for one file is bounded, whatever the answer holds: a residual filter that does follow
/// is refused when the proof is too long.
#[test]
fn a_residual_filter_that_takes_too_long_is_refused() {
    fn any_of(values: &[i32]) -> Value {
        match values {
            [v] => leaf("eq", "id", json!(v)),
            _ => {
                let (left, right) = values.split_at(values.len() / 2);
                node("or", any_of(left), any_of(right))
            }
        }
    }
    let values: Vec<i32> = (0..900).collect();
    let sent = PushdownExpr::Or(values.iter().map(|v| id(CmpOp::Eq, *v)).collect());
    // Each value is looked for among all of them, once per part of the `and`.
    let part = any_of(&values);
    let times = |n: usize| (1..n).fold(part.clone(), |all, _| node("and", all, part.clone()));
    accepted(&sent, &data("a"), times(2));
    refused(&sent, &data("a"), times(12), NOT_SENT);
}
