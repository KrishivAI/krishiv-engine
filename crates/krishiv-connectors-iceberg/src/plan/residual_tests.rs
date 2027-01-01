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
    let mut builder = PlanBuilder::new(&table, Some(sent));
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
    accepted(&list(&[1]), &file, leaf("eq", "id", json!(1)));
}

/// The work for one file is bounded, whatever the answer holds.
#[test]
fn a_residual_filter_that_takes_too_long_is_refused() {
    let many = |op: fn(Vec<PushdownExpr>) -> PushdownExpr, from: i32| {
        op((from..from + 900).map(|v| id(CmpOp::Eq, v)).collect())
    };
    let sent = PushdownExpr::And(vec![
        many(PushdownExpr::Or, 0),
        many(PushdownExpr::Or, 10_000),
    ]);
    let mut left = leaf("eq", "id", json!(-1));
    for v in 2..60 {
        left = node("or", left, leaf("eq", "id", json!(-v)));
    }
    let mut all = left.clone();
    for _ in 0..60 {
        all = node("and", all, left.clone());
    }
    refused(&sent, &data("a"), all, NOT_SENT);
}
