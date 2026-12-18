// SPDX-License-Identifier: Apache-2.0
//! D1 and D2 against Spark 4.2.0 (`tests/fixtures/spark-4.2.0/stream-state-schema.json`, generator
//! `tests/scripts/gen_stream_state_schema_goldens.py`).
//!
//! SKELETON (2026-12-18, st-state): not in `lib.rs` yet, never compiled. The fixture is real; the
//! descriptors below restate each case's base and restarted query as the manifest's stored
//! operators and the plan's operators. Wire up with `plan_check.rs` in the S7a step 2 build.
//!
//! What the fixture fixes:
//! - Every refusal is `STREAM_FAILED` (XXKST) wrapping the class below; the runtime wraps, so
//!   `check_operators` returns the inner class only.
//! - Operator mismatch: `STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA` (42K03), params
//!   `OpsInMetadataSeq`, `OpsInCurBatchSeq`: `(OperatorId: <n> -> OperatorName: <name>)` joined by
//!   `", "`. **Spark numbers from the sink end**: in `dropDuplicates(k, k2).groupBy(k).count()` the
//!   aggregate (`stateStoreSave`) is 0 and the dedupe 1. The ordinal follows that order.
//! - Key, then value: `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` / `..._VALUE_...` (both XXKST), params
//!   `storedKeySchema` / `newKeySchema` (`storedValueSchema` / `newValueSchema`) in Spark's
//!   `StructType(StructField(name,Type,nullable),...)` form. The stored key field of a
//!   `coalesce(k, 0) AS k` key is `_groupingexpression`: names are not compared.
//! - `stateSchemaCheck = false`: every changed case starts (no comparison; Krishiv's `open` check is
//!   a separate test, design D2).

use krishiv_types::{DataType, StructField};

use super::*;

const FIXTURE: &str = include_str!("../../../../tests/fixtures/spark-4.2.0/stream-state-schema.json");

fn key(nullable: bool, ty: DataType) -> Vec<StructField> {
    vec![StructField::new("k", ty, nullable)]
}

fn count() -> StructField {
    StructField::new("count", DataType::Long, false)
}

fn sum_long() -> StructField {
    StructField::new("sum", DataType::Long, true)
}

fn sum_double() -> StructField {
    StructField::new("sum", DataType::Double, true)
}

/// `groupBy(<key>).agg(<values>)`: one `stateStoreSave` operator.
fn agg(key: Vec<StructField>, values: Vec<StructField>) -> Vec<OperatorDescriptor> {
    vec![OperatorDescriptor::new(OperatorKind::StateStoreSave, key, values)]
}

/// `dropDuplicates(<keys>)`: one `dedupe` operator, value schema Spark's empty-placeholder row.
fn dedupe(key: Vec<StructField>) -> Vec<OperatorDescriptor> {
    vec![OperatorDescriptor::new(OperatorKind::Dedupe, key, vec![])]
}

/// The case's (stored, plan) operators, by fixture name.
fn descriptors(name: &str) -> (Vec<OperatorDescriptor>, Vec<OperatorDescriptor>) {
    let int = |n| key(n, DataType::Integer);
    let k_k2 = vec![
        StructField::new("k", DataType::Integer, true),
        StructField::new("k2", DataType::Integer, true),
    ];
    match name {
        "same_query" | "aggregate_alias_renamed" | "key_renamed" | "filter_added_before_aggregate" => {
            (agg(int(true), vec![count()]), agg(int(true), vec![count()]))
        }
        "aggregate_to_dropDuplicates" => (agg(int(true), vec![count()]), dedupe(int(true))),
        "dropDuplicates_to_aggregate" => (dedupe(int(true)), agg(int(true), vec![count()])),
        "stateful_operator_removed" => (agg(int(true), vec![count()]), vec![]),
        "first_of_two_operators_removed" => {
            // Sink end first: the aggregate is ordinal 0, the dedupe 1.
            let mut stored = agg(int(true), vec![count()]);
            stored.extend(dedupe(k_k2));
            (stored, agg(int(true), vec![count()]))
        }
        "key_not_null_to_nullable" | "no_check_key_not_null_to_nullable" => {
            (agg(int(false), vec![count()]), agg(int(true), vec![count()]))
        }
        "key_nullable_to_not_null" => (agg(int(true), vec![count()]), agg(int(false), vec![count()])),
        "value_not_null_to_nullable_count_to_sum" => (agg(int(true), vec![count()]), agg(int(true), vec![sum_long()])),
        "value_nullable_to_not_null_sum_to_count" => (agg(int(true), vec![sum_long()]), agg(int(true), vec![count()])),
        "key_int_to_long" | "no_check_key_int_to_long" => (
            agg(int(true), vec![count()]),
            agg(key(true, DataType::Long), vec![count()]),
        ),
        "key_int_to_string" => (agg(int(true), vec![count()]), agg(key(true, DataType::String), vec![count()])),
        "key_field_added" => (agg(int(true), vec![count()]), agg(k_k2, vec![count()])),
        "value_nullable_field_added" => (agg(int(true), vec![count()]), agg(int(true), vec![count(), sum_long()])),
        "value_field_removed" => (agg(int(true), vec![count(), sum_long()]), agg(int(true), vec![count()])),
        "value_type_long_to_double" | "no_check_value_long_to_double" => {
            (agg(int(true), vec![sum_long()]), agg(int(true), vec![sum_double()]))
        }
        "dropDuplicates_key_added" => (dedupe(int(true)), dedupe(k_k2)),
        other => panic!("fixture case {other} has no descriptors; add them here"),
    }
}

/// Every fixture case: started vs refused, and the inner error class.
#[test]
fn spark_api_restarts_match_spark_4_2_0() {
    let fixture: serde_json::Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["spark_version"], "4.2.0");
    for case in fixture["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let (stored, plan) = descriptors(name);
        let schema_check = case["conf"]["spark.sql.streaming.stateStore.stateSchemaCheck"] != "false";
        let got = check_operators(&stored, &plan, Matching::Ordinal, schema_check);
        match case["outcome"].as_str().unwrap() {
            "started" => assert!(got.is_ok(), "{name}: {got:?}"),
            "refused" => {
                let want = case["errors"][1]["error_class"].as_str().unwrap();
                let err = got.expect_err(name);
                assert_eq!(err.error_class(), want, "{name}");
                // TODO(S7a step 2): compare the params, rendered in Spark's StructType form.
            }
            other => panic!("{name}: outcome {other}"),
        }
    }
}

/// D1, pipelines: match by lineage; an unrelated change keeps the id (E22), an operator with two
/// equal lineages is told apart by order, and no unique match refuses.
#[test]
#[ignore = "skeleton: lineage matching is S7a step 2"]
fn pipelines_match_by_lineage() {}

/// D2: `stateSchemaCheck = false`, (long, long) read as (long, double) is refused at `open`.
#[test]
#[ignore = "skeleton: needs the operator open path (S2)"]
fn no_check_still_refuses_a_changed_type_at_open() {}

/// D2: a refused restart, then a corrected one: `Structure`; after an unexplained death `Full` is
/// still due (the end record carries the owed `verify`).
#[test]
#[ignore = "skeleton: lives in recovery/start/tests.rs once check_plan is real"]
fn a_refused_restart_keeps_the_owed_verify() {}
