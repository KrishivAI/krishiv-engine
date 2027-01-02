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
                places: BTreeMap::new(),
                ttl: None,
            },
        ),
        (
            StateOperatorId(9),
            StoredOperator {
                ordinal: 0,
                lineage_version: LINEAGE_VERSION,
                descriptor: agg(8),
                places: BTreeMap::new(),
                ttl: None,
            },
        ),
    ]);
    let plan = [agg(8), dedupe(7)];
    for matching in [Matching::Ordinal, Matching::Lineage] {
        assert_eq!(
            check_manifest_operators(&stored, &plan, matching, true, OnDefinitionChange::Spark)
                .unwrap(),
            vec![(StateOperatorId(9), 0), (StateOperatorId(3), 1)]
        );
    }
    if let Some(op) = stored.get_mut(&StateOperatorId(3)) {
        op.lineage_version = LINEAGE_VERSION + 1;
    }
    assert!(
        check_manifest_operators(
            &stored,
            &plan,
            Matching::Ordinal,
            true,
            OnDefinitionChange::Spark
        )
        .is_ok()
    );
    let err = check_manifest_operators(
        &stored,
        &plan,
        Matching::Lineage,
        true,
        OnDefinitionChange::Spark,
    )
    .unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::StreamingStatefulOperatorNotMatchInStateMetadata
    );
    assert!(
        check_manifest_operators(
            &BTreeMap::new(),
            &plan,
            Matching::Lineage,
            true,
            OnDefinitionChange::Spark
        )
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

/// The name of an aggregate's state says how its key is laid out: with another layout the plan would start from
/// nothing, so it is refused under every setting.
#[test]
fn an_aggregate_whose_key_is_laid_out_in_another_way_is_refused() {
    let named = |kind, name: &str| {
        let op = OperatorDescriptor::new(kind, key(true, DataType::Timestamp), vec![count()]);
        [op.with_state_name(name.to_owned())]
    };
    let save = OperatorKind::StateStoreSave;
    for matching in [Matching::Ordinal, Matching::Lineage] {
        for schema_check in [true, false] {
            let check = |kind, stored, plan| {
                let (stored, plan) = (named(kind, stored), named(kind, plan));
                check_operators(&stored, &plan, matching, schema_check)
            };
            for (stored, plan) in [
                ("agg.k1", "wagg0.k1"),
                ("wagg0.k1", "agg.k1"),
                ("wagg0.k1", "wagg1.k1"),
                ("wagg0.k1", "wagg0e0.k1"),
            ] {
                let error = check(save, stored, plan).unwrap_err();
                assert_eq!(error.error_class(), NOT_MATCH, "{stored} to {plan}");
            }
            assert!(check(save, "wagg0.k1", "wagg0.k1").is_ok());
            let other = OperatorKind::TransformWithState;
            assert!(check(other, "a", "b").is_ok(), "its states come and go");
        }
    }
}

/// A state whose key format changed is not one dropped and one added: the query would go on empty.
#[test]
fn a_changed_key_format_is_refused_also_without_the_schema_check() {
    let with = |names: &[&str]| {
        let mut op = OperatorDescriptor::new(OperatorKind::Dedupe, vec![], vec![]);
        let schemas = StateSchemas {
            key: key(true, DataType::String),
            value: vec![count()],
            value_encoding_version: 1,
        };
        op.states = names
            .iter()
            .map(|n| ((*n).to_owned(), schemas.clone()))
            .collect();
        vec![op]
    };
    let changes = [
        ("dedup_keys.k1", "dedup_keys.k1.c1"),
        ("dedup_keys.k1.c1", "dedup_keys.k1"),
        ("dedup_keys.k1.c1", "dedup_keys.k1.c2"),
        ("dedup_keys.k1", "dedup_keys.k2"),
    ];
    for matching in [Matching::Ordinal, Matching::Lineage] {
        for schema_check in [true, false] {
            for (old, new) in changes {
                let e = check_operators(&with(&[old]), &with(&[new]), matching, schema_check)
                    .unwrap_err();
                assert_eq!(
                    e.error_class(),
                    ErrorClass::StateStoreKeySchemaNotCompatible
                );
            }
            // Another state, and one that stays beside a new one.
            for (old, new) in [
                (&["a.k1"][..], &["b.k1.c1"][..]),
                (&["a.k1"], &["a.k1", "a.k1.c1"]),
            ] {
                assert!(check_operators(&with(old), &with(new), matching, schema_check).is_ok());
            }
        }
    }
}

const NOT_MATCH: ErrorClass = ErrorClass::StreamingStatefulOperatorNotMatchInStateMetadata;

/// An aggregate over a string key with one long value: `min(v)`, `max(v)`, ... differ in `detail`
/// only.
fn defined(lineage: u64, detail: u64) -> OperatorDescriptor {
    let states = vec![StructField::new("v", DataType::Long, true)];
    OperatorDescriptor::new(
        OperatorKind::StateStoreSave,
        key(true, DataType::String),
        states,
    )
    .with_lineage(lineage)
    .with_detail(detail)
}

/// The operators as a checkpoint of hash version `version` stored them, ids from 0.
fn stored_as(
    version: u16,
    ops: &[OperatorDescriptor],
) -> BTreeMap<krishiv_state::StateOperatorId, StoredOperator> {
    (0..)
        .zip(ops)
        .map(|(ordinal, op)| {
            (
                krishiv_state::StateOperatorId(ordinal),
                StoredOperator {
                    ordinal,
                    lineage_version: version,
                    descriptor: op.clone(),
                    places: BTreeMap::new(),
                    ttl: None,
                },
            )
        })
        .collect()
}

/// The plan index of each stored operator, or the error's class and its text with the cause.
fn restart(
    stored: &BTreeMap<krishiv_state::StateOperatorId, StoredOperator>,
    plan: &[OperatorDescriptor],
    matching: Matching,
    on_change: OnDefinitionChange,
) -> Result<Vec<usize>, (ErrorClass, String)> {
    check_manifest_operators(stored, plan, matching, true, on_change)
        .map(|pairs| pairs.into_iter().map(|(_, p)| p).collect())
        .map_err(|e| (e.error_class(), format!("{e:?}")))
}

/// F3: two aggregates of one kind and one schema swap places. Spark starts and mixes their state;
/// so does `spark`, with a text to warn with. `error` refuses, a pipeline follows the hashes.
#[test]
fn swapped_operators_are_seen_by_their_hashes() {
    let (min, max) = (defined(7, 1), defined(8, 2));
    let stored = stored_as(LINEAGE_VERSION, &[min.clone(), max.clone()]);
    let same = [min.clone(), max.clone()];
    let swapped = [max, min];
    let (spark, error) = (OnDefinitionChange::Spark, OnDefinitionChange::Error);

    assert_eq!(definition_changes(&stored, &same), None);
    assert_eq!(
        restart(&stored, &same, Matching::Ordinal, error),
        Ok(vec![0, 1])
    );

    assert_eq!(
        restart(&stored, &swapped, Matching::Ordinal, spark),
        Ok(vec![0, 1])
    );
    let changes = definition_changes(&stored, &swapped).unwrap();
    for at in ["operator 0 (`stateStoreSave`)", "operator 1"] {
        assert!(changes.contains(at), "{changes}");
    }
    let (class, text) = restart(&stored, &swapped, Matching::Ordinal, error).unwrap_err();
    assert_eq!(class, NOT_MATCH);
    assert!(text.contains(&changes), "{text}");

    assert_eq!(
        restart(&stored, &swapped, Matching::Lineage, spark),
        Ok(vec![1, 0])
    );
}

/// What changed is said for each operator: its input or keys, its functions or output, or both.
#[test]
fn definition_changes_name_what_changed() {
    let stored = stored_as(LINEAGE_VERSION, &[defined(7, 1)]);
    for (plan, want) in [
        (defined(8, 1), "its input or keys changed"),
        (defined(7, 2), "its functions or output changed"),
        (
            defined(8, 2),
            "its input or keys, and its functions or output, changed",
        ),
    ] {
        let text = definition_changes(&stored, &[plan]).unwrap();
        assert!(text.ends_with(want), "{text}");
    }
    assert_eq!(
        definition_changes(&BTreeMap::new(), &[defined(7, 1)]),
        None,
        "nothing restored"
    );
}

/// F3: `min(v)` became `max(v)`: a pipeline refuses whatever the setting, and with the schema
/// check off; two aggregates over one input that swap places keep their own state.
#[test]
fn a_pipeline_refuses_a_changed_detail() {
    let stored = stored_as(LINEAGE_VERSION, &[defined(7, 1)]);
    for on_change in [OnDefinitionChange::Spark, OnDefinitionChange::Error] {
        let (class, text) =
            restart(&stored, &[defined(7, 2)], Matching::Lineage, on_change).unwrap_err();
        assert_eq!(class, NOT_MATCH);
        assert!(text.contains("its functions or output changed"), "{text}");
    }
    assert!(check_operators(&[defined(7, 1)], &[defined(7, 2)], Matching::Lineage, false).is_err());
    let two = stored_as(LINEAGE_VERSION, &[defined(7, 1), defined(7, 2)]);
    assert_eq!(
        restart(
            &two,
            &[defined(7, 2), defined(7, 1)],
            Matching::Lineage,
            OnDefinitionChange::Spark
        ),
        Ok(vec![1, 0])
    );
    // One of two is certain, so the other's change is known too; with both changed nothing is.
    for plan in [
        [defined(7, 1), defined(7, 3)],
        [defined(7, 3), defined(7, 4)],
    ] {
        assert!(
            restart(&two, &plan, Matching::Lineage, OnDefinitionChange::Spark).is_err(),
            "{plan:?}"
        );
    }
}

/// F21a: a name keeps a pipeline operator's state across an edit upstream of it, and only that:
/// its own functions, kind and schemas are still checked.
#[test]
fn a_name_keeps_the_state_across_an_upstream_edit() {
    let spark = OnDefinitionChange::Spark;
    let named = |lineage, detail| defined(lineage, detail).with_name("totals");
    let stored = stored_as(LINEAGE_VERSION, &[named(7, 1), defined(9, 1)]);
    // Reordered, the upstream of `totals` edited.
    assert_eq!(
        restart(
            &stored,
            &[defined(9, 1), named(8, 1)],
            Matching::Lineage,
            spark
        ),
        Ok(vec![1, 0])
    );
    // The same edit without a name.
    let unnamed = stored_as(LINEAGE_VERSION, &[defined(7, 1)]);
    assert_eq!(
        restart(&unnamed, &[defined(8, 1)], Matching::Lineage, spark)
            .unwrap_err()
            .0,
        NOT_MATCH
    );

    let one = stored_as(LINEAGE_VERSION, &[named(7, 1)]);
    // min -> max under the same name.
    let (class, text) = restart(&one, &[named(7, 2)], Matching::Lineage, spark).unwrap_err();
    assert_eq!(class, NOT_MATCH);
    assert!(text.contains("named `totals`"), "{text}");
    // Another kind under the same name.
    let dedupe = OperatorDescriptor::new(OperatorKind::Dedupe, key(true, DataType::String), vec![])
        .with_lineage(7)
        .with_detail(1)
        .with_name("totals");
    assert_eq!(
        restart(&one, &[dedupe], Matching::Lineage, spark)
            .unwrap_err()
            .0,
        NOT_MATCH
    );
    // Another key type under the same name.
    let mut long = named(8, 1);
    for state in long.states.values_mut() {
        state.key = key(true, DataType::Long);
    }
    assert_eq!(
        restart(&one, &[long], Matching::Lineage, spark)
            .unwrap_err()
            .0,
        ErrorClass::StateStoreKeySchemaNotCompatible
    );
}

/// A name given to, or taken from, an unchanged operator keeps its state; two different names are
/// two operators, whatever the hashes say. Names tell equal operators apart, and do nothing for a
/// Spark-API query.
#[test]
fn names_pair_before_hashes_and_only_in_pipelines() {
    let spark = OnDefinitionChange::Spark;
    let (a, b) = (defined(7, 1).with_name("a"), defined(7, 1).with_name("b"));
    let bare = defined(7, 1);
    let on = |stored: &[OperatorDescriptor], plan: &[OperatorDescriptor], matching| {
        restart(&stored_as(LINEAGE_VERSION, stored), plan, matching, spark)
    };
    let one = std::slice::from_ref;
    assert_eq!(on(one(&bare), one(&a), Matching::Lineage), Ok(vec![0]));
    assert_eq!(on(one(&a), one(&bare), Matching::Lineage), Ok(vec![0]));
    assert_eq!(
        on(one(&a), one(&b), Matching::Lineage).unwrap_err().0,
        NOT_MATCH
    );
    // Compared byte by byte.
    let upper = defined(7, 1).with_name("A");
    assert!(on(one(&a), one(&upper), Matching::Lineage).is_err());

    let (stored, plan) = ([a.clone(), b.clone()], [b, a]);
    assert_eq!(on(&stored, &plan, Matching::Lineage), Ok(vec![1, 0]));
    assert_eq!(on(&stored, &plan, Matching::Ordinal), Ok(vec![0, 1]));
    assert_eq!(
        definition_changes(&stored_as(LINEAGE_VERSION, &stored), &plan),
        None
    );
}

/// Hashes are compared in the version the checkpoint stored: this one, or the one before when the
/// plan has it. With any other a pipeline is refused, and a Spark-API query is told so.
#[test]
fn hashes_are_compared_in_the_version_of_the_checkpoint() {
    let (spark, error) = (OnDefinitionChange::Spark, OnDefinitionChange::Error);
    let before = LINEAGE_VERSION - 1;
    let old = stored_as(before, &[defined(70, 10)]);
    let with_previous =
        |lineage, detail| [defined(7, 1).with_previous(OperatorHashes { lineage, detail })];

    let same = with_previous(70, 10);
    assert_eq!(definition_changes(&old, &same), None);
    for matching in [Matching::Ordinal, Matching::Lineage] {
        assert_eq!(restart(&old, &same, matching, error), Ok(vec![0]));
    }
    let changed = with_previous(70, 11);
    assert!(definition_changes(&old, &changed).is_some());
    for matching in [Matching::Ordinal, Matching::Lineage] {
        assert!(restart(&old, &changed, matching, error).is_err());
    }

    // The plan has no hashes of the version before, or the checkpoint is of a newer one, or of two.
    let newer = stored_as(LINEAGE_VERSION + 1, &[defined(7, 1)]);
    let mut mixed = stored_as(LINEAGE_VERSION, &[defined(7, 1), defined(8, 1)]);
    if let Some(op) = mixed.values_mut().next() {
        op.lineage_version = before;
    }
    for (stored, plan) in [
        (&old, vec![defined(70, 10)]),
        (&newer, same.to_vec()),
        (&mixed, vec![defined(7, 1), defined(8, 1)]),
    ] {
        assert!(restart(stored, &plan, Matching::Ordinal, spark).is_ok());
        let text = definition_changes(stored, &plan).unwrap();
        assert!(text.contains("cannot be compared"), "{text}");
        for (matching, on_change) in [(Matching::Ordinal, error), (Matching::Lineage, spark)] {
            let (class, text) = restart(stored, &plan, matching, on_change).unwrap_err();
            assert_eq!(class, NOT_MATCH);
            assert!(text.contains("cannot be compared"), "{text}");
        }
    }
}

/// Names are 1 to 128 characters (not bytes) and unique, also when nothing is restored.
#[test]
fn bad_names_in_a_plan_are_refused() {
    let named = |name: &str| defined(7, 1).with_name(name);
    let longest = "é".repeat(OperatorDescriptor::MAX_NAME_CHARS);
    check_plan_names(&[named(&longest), named("a"), defined(7, 1), defined(7, 1)]).unwrap();
    for (plan, why) in [
        (vec![named("")], "0 characters"),
        (vec![named(&"a".repeat(129))], "129 characters"),
        (vec![named("a"), defined(7, 1), named("a")], "have the name"),
    ] {
        for matching in [Matching::Ordinal, Matching::Lineage] {
            let (class, text) =
                restart(&BTreeMap::new(), &plan, matching, OnDefinitionChange::Spark).unwrap_err();
            assert_eq!(class, ErrorClass::InternalError);
            assert!(text.contains(why), "{text}");
        }
    }
}

#[test]
fn on_definition_change_follows_the_conf() {
    let read = |value: Option<&str>| {
        let mut config = Config::default();
        if let Some(value) = value {
            config
                .set(STREAM_RESTORE_ON_DEFINITION_CHANGE.key, value)
                .unwrap();
        }
        OnDefinitionChange::from_config(&config)
    };
    assert_eq!(read(None), OnDefinitionChange::Spark);
    assert_eq!(read(Some("spark")), OnDefinitionChange::Spark);
    assert_eq!(read(Some("error")), OnDefinitionChange::Error);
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
