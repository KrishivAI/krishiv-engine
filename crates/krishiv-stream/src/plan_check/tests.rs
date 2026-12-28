// SPDX-License-Identifier: Apache-2.0
//! D1 and D2 against Spark 4.2.0 (`tests/fixtures/spark-4.2.0/stream-state-schema.json`, generator
//! `tests/scripts/gen_stream_state_schema_goldens.py`).
//!
//! The descriptors below restate each case's base and restarted query as the manifest's stored
//! operators and the plan's operators, with the field names Spark stored.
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

use krishiv_types::{Collation, DataType, StructField};

use krishiv_common::error::ErrorClass;

use super::*;

const FIXTURE: &str =
    include_str!("../../../../tests/fixtures/spark-4.2.0/stream-state-schema.json");

fn key(nullable: bool, ty: DataType) -> Vec<StructField> {
    vec![StructField::new("k", ty, nullable)]
}

/// A key Spark computed (`coalesce(k, 0)`, `cast(k AS long)`): stored as `_groupingexpression`.
fn grouping(nullable: bool, ty: DataType) -> Vec<StructField> {
    vec![StructField::new("_groupingexpression", ty, nullable)]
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
    vec![OperatorDescriptor::new(
        OperatorKind::StateStoreSave,
        key,
        values,
    )]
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
        "same_query"
        | "aggregate_alias_renamed"
        | "key_renamed"
        | "filter_added_before_aggregate" => {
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
        "key_not_null_to_nullable" | "no_check_key_not_null_to_nullable" => (
            agg(grouping(false, DataType::Integer), vec![count()]),
            agg(int(true), vec![count()]),
        ),
        "key_nullable_to_not_null" => (
            agg(int(true), vec![count()]),
            agg(int(false), vec![count()]),
        ),
        "value_not_null_to_nullable_count_to_sum" => (
            agg(int(true), vec![count()]),
            agg(int(true), vec![sum_long()]),
        ),
        "value_nullable_to_not_null_sum_to_count" => (
            agg(int(true), vec![sum_long()]),
            agg(int(true), vec![count()]),
        ),
        "key_int_to_long" | "no_check_key_int_to_long" => (
            agg(int(true), vec![count()]),
            agg(grouping(true, DataType::Long), vec![count()]),
        ),
        "key_int_to_string" => (
            agg(int(true), vec![count()]),
            agg(grouping(true, DataType::String), vec![count()]),
        ),
        "key_field_added" => (agg(int(true), vec![count()]), agg(k_k2, vec![count()])),
        "value_nullable_field_added" => (
            agg(int(true), vec![count()]),
            agg(int(true), vec![count(), sum_long()]),
        ),
        "value_field_removed" => (
            agg(int(true), vec![count(), sum_long()]),
            agg(int(true), vec![count()]),
        ),
        "value_type_long_to_double" | "no_check_value_long_to_double" => (
            agg(int(true), vec![sum_long()]),
            agg(int(true), vec![sum_double()]),
        ),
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
        let schema_check =
            case["conf"]["spark.sql.streaming.stateStore.stateSchemaCheck"] != "false";
        let got = check_operators(&stored, &plan, Matching::Ordinal, schema_check);
        match case["outcome"].as_str().unwrap() {
            "started" => assert!(got.is_ok(), "{name}: {got:?}"),
            "refused" => {
                let want = case["errors"][1]["error_class"].as_str().unwrap();
                let err = got.expect_err(name);
                assert_eq!(err.error_class().name(), want, "{name}");
                let params = case["errors"][1]["params"].as_object().unwrap();
                for (k, v) in params {
                    let got = err
                        .message_parameters()
                        .iter()
                        .find(|(n, _)| n == k)
                        .map(|(_, v)| v.as_str());
                    assert_eq!(got, v.as_str(), "{name}: {k}");
                }
            }
            other => panic!("{name}: outcome {other}"),
        }
    }
}

/// D1, pipelines: match by lineage; an unrelated change keeps the id (E22), an operator with two
/// equal lineages is told apart by order, and no unique match refuses.
#[test]
fn pipelines_match_by_lineage() {
    let int = key(true, DataType::Integer);
    let a = |l| {
        OperatorDescriptor::new(OperatorKind::StateStoreSave, int.clone(), vec![count()])
            .with_lineage(l)
    };
    let d = |l| OperatorDescriptor::new(OperatorKind::Dedupe, int.clone(), vec![]).with_lineage(l);
    let stored = [a(7), d(9)];
    // Reordered, and a new operator: pairs by lineage, the new one has no pair.
    let plan = [d(9), d(3), a(7)];
    assert_eq!(
        match_operators(&stored, &plan, Matching::Lineage, true).unwrap(),
        vec![(0, 2), (1, 0)]
    );
    // Ordinal matching refuses the same plan.
    assert!(check_operators(&stored, &plan, Matching::Ordinal, true).is_err());
    // Equal lineages pair in order.
    let twins = [a(7), a(7)];
    assert_eq!(
        match_operators(&twins, &twins, Matching::Lineage, true).unwrap(),
        vec![(0, 0), (1, 1)]
    );
    // A stored lineage with fewer plan operators, a removed one, or a changed kind: refused.
    let not_match = |plan: &[OperatorDescriptor]| {
        check_operators(&twins, plan, Matching::Lineage, true)
            .unwrap_err()
            .error_class()
    };
    assert_eq!(
        not_match(&[a(7)]),
        ErrorClass::StreamingStatefulOperatorNotMatchInStateMetadata
    );
    assert_eq!(
        not_match(&[a(8), a(8)]),
        ErrorClass::StreamingStatefulOperatorNotMatchInStateMetadata
    );
    assert_eq!(
        not_match(&[d(7), d(7)]),
        ErrorClass::StreamingStatefulOperatorNotMatchInStateMetadata
    );
    // A paired operator's schemas are still compared.
    let long = OperatorDescriptor::new(
        OperatorKind::StateStoreSave,
        key(true, DataType::Long),
        vec![count()],
    )
    .with_lineage(7);
    let err = check_operators(&[a(7)], &[long], Matching::Lineage, true).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::StateStoreKeySchemaNotCompatible
    );
    // No stored operators: nothing to match.
    assert!(
        match_operators(&[], &plan, Matching::Lineage, true)
            .unwrap()
            .is_empty()
    );
}

/// D2 on nested types: array elements and map values follow the nullability rule, struct field
/// names are ignored, and a state only the plan has is new.
#[test]
fn nested_schemas_follow_the_nullability_rule() {
    use krishiv_types::{ArrayType, MapType, StructType};
    let one = |ty| {
        vec![OperatorDescriptor::new(
            OperatorKind::StateStoreSave,
            vec![StructField::new("k", ty, true)],
            vec![],
        )]
    };
    let ok = |old, new| check_operators(&one(old), &one(new), Matching::Ordinal, true).is_ok();
    let arr = |n| DataType::Array(ArrayType::new(DataType::Integer, n).into());
    let map = |n| DataType::Map(MapType::new(DataType::String, DataType::Long, n).into());
    let st = |name: &str, n| {
        DataType::Struct(StructType::new([StructField::new(
            name,
            DataType::Integer,
            n,
        )]))
    };
    assert!(ok(arr(true), arr(false)));
    assert!(!ok(arr(false), arr(true)));
    assert!(ok(map(true), map(false)));
    assert!(!ok(map(false), map(true)));
    assert!(ok(st("a", true), st("b", false)));
    assert!(!ok(st("a", false), st("a", true)));
    assert!(!ok(arr(true), map(true)));
    // A join-like operator gains a state: the new state is not compared.
    let mut plan = one(DataType::Integer);
    let right = plan[0].states["default"].clone();
    plan[0].states.insert("right".into(), right);
    assert!(check_operators(&one(DataType::Integer), &plan, Matching::Ordinal, true).is_ok());
    // Every kind has Spark's name.
    assert_eq!(
        OperatorKind::TransformWithState.spark_name(),
        "transformWithStateExec"
    );
}

/// D2: `stateSchemaCheck = false`, (long, long) read as (long, double) is refused at `open`.
#[test]
#[ignore = "skeleton: needs the operator open path (S2)"]
fn no_check_still_refuses_a_changed_type_at_open() {}

/// `check_manifest_operators` puts stored operators in ordinal order, returns their ids, and under
/// lineage matching refuses a lineage another version computed.
#[test]
fn manifest_operators_pair_by_ordinal_and_check_the_lineage_version() {
    use krishiv_state::StateOperatorId;
    let agg = |lineage| {
        OperatorDescriptor::new(
            OperatorKind::StateStoreSave,
            key(true, DataType::Long),
            vec![count()],
        )
        .with_lineage(lineage)
    };
    let dedupe = |lineage| {
        OperatorDescriptor::new(OperatorKind::Dedupe, key(true, DataType::Long), vec![])
            .with_lineage(lineage)
    };
    // Ids in reverse of the ordinals: the dedupe (id 3) is ordinal 1, the aggregate (id 9) 0.
    let mut stored = BTreeMap::from([
        (
            StateOperatorId(3),
            StoredOperator {
                ordinal: 1,
                lineage_version: LINEAGE_VERSION,
                descriptor: dedupe(7),
                ttl: None,
            },
        ),
        (
            StateOperatorId(9),
            StoredOperator {
                ordinal: 0,
                lineage_version: LINEAGE_VERSION,
                descriptor: agg(8),
                ttl: None,
            },
        ),
    ]);
    let plan = [agg(8), dedupe(7)];
    for matching in [Matching::Ordinal, Matching::Lineage] {
        assert_eq!(
            check_manifest_operators(&stored, &plan, matching, true).unwrap(),
            vec![(StateOperatorId(9), 0), (StateOperatorId(3), 1)]
        );
    }
    if let Some(op) = stored.get_mut(&StateOperatorId(3)) {
        op.lineage_version = LINEAGE_VERSION + 1;
    }
    assert!(check_manifest_operators(&stored, &plan, Matching::Ordinal, true).is_ok());
    let err = check_manifest_operators(&stored, &plan, Matching::Lineage, true).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::StreamingStatefulOperatorNotMatchInStateMetadata
    );
    assert!(
        check_manifest_operators(&BTreeMap::new(), &plan, Matching::Lineage, true)
            .unwrap()
            .is_empty()
    );
    for kind in OperatorKind::ALL {
        assert_eq!(OperatorKind::from_spark_name(kind.spark_name()), Some(kind));
    }
    assert_eq!(OperatorKind::from_spark_name("stateStoreRestore"), None);
}

/// D5 (Fable r1 P2): a stored value encoding above the plan operator's is the version error,
/// with the schema check on or off and under both matchings; equal or older is read.
#[test]
fn a_newer_value_encoding_is_the_version_error_even_without_the_schema_check() {
    let with = |v: u8| {
        let mut ops = agg(key(true, DataType::Long), vec![count()]);
        for s in ops[0].states.values_mut() {
            s.value_encoding_version = v;
        }
        ops
    };
    for matching in [Matching::Ordinal, Matching::Lineage] {
        for schema_check in [true, false] {
            let r = check_operators(&with(2), &with(1), matching, schema_check);
            let err = r.unwrap_err();
            assert_eq!(
                err.error_class(),
                ErrorClass::InvalidLogVersionMaxSupportedVersion
            );
            let msg = format!("{err:?}");
            assert!(
                msg.contains("state `default` of the `stateStoreSave` operator"),
                "{msg}"
            );
            assert!(check_operators(&with(1), &with(1), matching, schema_check).is_ok());
            assert!(check_operators(&with(1), &with(2), matching, schema_check).is_ok());
        }
    }
}

/// Fable r1 nit 4: within a paired operator, states pair by name under both matchings: a stored
/// state the plan dropped is not compared and a plan state with no stored one is new, even when
/// their schemas differ; a state both have is still compared.
#[test]
fn states_pair_by_name_within_an_operator() {
    let with = |names: &[(&str, DataType)]| {
        let mut op = OperatorDescriptor::new(OperatorKind::StateStoreSave, vec![], vec![]);
        op.states = names
            .iter()
            .map(|(n, ty)| {
                (
                    (*n).to_owned(),
                    StateSchemas {
                        key: key(true, ty.clone()),
                        value: vec![count()],
                        value_encoding_version: 1,
                    },
                )
            })
            .collect();
        vec![op]
    };
    let stored = with(&[("dropped", DataType::Long), ("kept", DataType::Long)]);
    let plan = with(&[("kept", DataType::Long), ("added", DataType::String)]);
    let changed = with(&[("kept", DataType::String)]);
    for matching in [Matching::Ordinal, Matching::Lineage] {
        assert!(check_operators(&stored, &plan, matching, true).is_ok());
        assert_eq!(
            check_operators(&stored, &changed, matching, true)
                .unwrap_err()
                .error_class(),
            ErrorClass::StateStoreKeySchemaNotCompatible
        );
    }
}

/// A normalized key's state name also says whether the key is collated, so a key column whose
/// collation changed has a state of another name. It is still the same state: refused as a key
/// schema change under both matchings, not taken for a new one.
#[test]
fn a_key_whose_collation_changed_is_a_key_schema_change() {
    let keyed = |name: &str, ty| {
        let op =
            OperatorDescriptor::new(OperatorKind::StateStoreSave, key(true, ty), vec![count()]);
        vec![op.with_state_name(name.to_owned())]
    };
    let plain = keyed("agg.k1", DataType::String);
    let collated = keyed("agg.k1.c1", DataType::CollatedString(Collation::UTF8_LCASE));
    for matching in [Matching::Ordinal, Matching::Lineage] {
        for same in [&plain, &collated] {
            assert!(check_operators(same, same, matching, true).is_ok());
        }
        for (stored, plan) in [(&plain, &collated), (&collated, &plain)] {
            assert_eq!(
                check_operators(stored, plan, matching, true)
                    .unwrap_err()
                    .error_class(),
                ErrorClass::StateStoreKeySchemaNotCompatible
            );
        }
    }
}
