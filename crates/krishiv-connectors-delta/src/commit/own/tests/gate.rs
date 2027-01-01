// SPDX-License-Identifier: Apache-2.0
//! The gate of design §3: legacy and upgraded protocols, with and without a gated feature in use,
//! and `kernel_refuses` against the kernel's own answer.

use std::collections::{BTreeSet, HashMap};

use delta_kernel::SnapshotRef;
use delta_kernel::schema::{ArrayType, DataType, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use serde_json::{Value, json};

use super::{Capture, Env, prepared, staged};
use crate::commit::own::{check_writable, in_use, kernel_refuses, plannable};
use crate::commit::run::transaction;
use crate::features::ReadProtocol;

fn names(features: &[&str]) -> Vec<String> {
    features.iter().map(|f| (*f).to_owned()).collect()
}

fn legacy() -> ReadProtocol {
    ReadProtocol {
        min_reader_version: 1,
        ..ReadProtocol::default()
    }
}

fn listed(features: &[&str]) -> ReadProtocol {
    ReadProtocol {
        writer_features: Some(names(features)),
        ..legacy()
    }
}

fn set(used: &[&'static str]) -> BTreeSet<&'static str> {
    used.iter().copied().collect()
}

#[track_caller]
fn refusal(protocol: &ReadProtocol, writer: i32, used: &[&'static str]) -> String {
    let error = check_writable("delta.`t`", protocol, writer, &set(used)).unwrap_err();
    error.to_string()
}

#[track_caller]
fn assert_names(error: &str, features: &str) {
    assert!(
        error.contains("DELTA_UNSUPPORTED_FEATURES_FOR_WRITE"),
        "{error}"
    );
    assert!(error.contains(&format!("\": {features}.")), "{error}");
}

/// The features a legacy writer version's upgrade to table features lists.
fn upgraded(writer: i32) -> Vec<&'static str> {
    let mut features = vec!["appendOnly", "invariants"];
    if writer >= 3 {
        features.push("checkConstraints");
    }
    if writer >= 4 {
        features.extend(["changeDataFeed", "generatedColumns"]);
    }
    if writer >= 5 {
        features.push("columnMapping");
    }
    if writer >= 6 {
        features.push("identityColumns");
    }
    features.push("inCommitTimestamp");
    features
}

fn column(name: &str, metadata: Option<(&str, &str)>) -> StructField {
    StructField::nullable(name, DataType::INTEGER).with_metadata(metadata)
}

fn schema(field: StructField) -> StructType {
    StructType::try_new([field]).unwrap()
}

#[test]
fn a_table_that_uses_no_gated_feature_is_written() {
    for writer in 1..=6 {
        check_writable("t", &legacy(), writer, &set(&[])).unwrap();
        check_writable("t", &listed(&upgraded(writer)), 7, &set(&[])).unwrap();
    }
    check_writable("t", &listed(&[]), 7, &set(&[])).unwrap();
}

#[test]
fn a_feature_in_use_is_refused_by_name() {
    for (feature, since) in [
        ("invariants", 2),
        ("checkConstraints", 3),
        ("generatedColumns", 4),
        ("identityColumns", 6),
    ] {
        for writer in since..=6 {
            assert_names(&refusal(&legacy(), writer, &[feature]), feature);
            assert_names(&refusal(&listed(&upgraded(writer)), 7, &[feature]), feature);
        }
    }
}

#[test]
fn a_feature_the_protocol_does_not_support_is_not_in_use() {
    check_writable("t", &legacy(), 1, &set(&["invariants"])).unwrap();
    let used = set(&["generatedColumns", "identityColumns"]);
    check_writable("t", &legacy(), 3, &used).unwrap();
    check_writable("t", &listed(&["appendOnly"]), 7, &used).unwrap();
}

#[test]
fn check_constraints_and_variant_are_refused_whatever_the_protocol() {
    for feature in ["checkConstraints", "variantType"] {
        for writer in 1..=6 {
            assert_names(&refusal(&legacy(), writer, &[feature]), feature);
        }
        assert_names(&refusal(&listed(&["appendOnly"]), 7, &[feature]), feature);
    }
}

#[test]
fn features_are_named_once_in_the_protocols_order() {
    let used = ["checkConstraints", "generatedColumns", "invariants"];
    assert_names(
        &refusal(&legacy(), 4, &used),
        "invariants, checkConstraints, generatedColumns",
    );
    let p = listed(&["rowTracking", "generatedColumns", "somethingNew"]);
    assert_names(
        &refusal(&p, 7, &["checkConstraints", "generatedColumns"]),
        "rowTracking, generatedColumns, somethingNew, checkConstraints",
    );
}

#[test]
fn a_reader_feature_is_judged_like_a_writer_feature() {
    let mut p = listed(&["checkConstraints"]);
    p.min_reader_version = 3;
    p.reader_features = Some(names(&["columnMapping"]));
    check_writable("t", &p, 7, &set(&[])).unwrap();
    p.reader_features = Some(names(&["columnMapping", "somethingNew"]));
    assert_names(&refusal(&p, 7, &[]), "somethingNew");
}

#[test]
fn a_writer_version_outside_one_to_seven_is_an_invalid_protocol() {
    for writer in [0, 8] {
        let error = refusal(&legacy(), writer, &[]);
        assert!(error.contains("DELTA_INVALID_PROTOCOL_VERSION"), "{error}");
        assert!(error.contains("[1, 2, 3, 4, 5, 6, 7]"), "{error}");
    }
}

#[test]
fn in_use_reads_the_configuration_and_nested_columns() {
    let none = HashMap::new();
    let plain = schema(column("a", None));
    assert_eq!(in_use(&none, &plain), set(&[]));
    // Turning a feature's property on is not using a gated feature.
    let config = HashMap::from([("delta.appendOnly".to_owned(), "true".to_owned())]);
    assert_eq!(in_use(&config, &plain), set(&[]));
    let config = HashMap::from([("delta.constraints.c".to_owned(), "a > 0".to_owned())]);
    assert_eq!(in_use(&config, &plain), set(&["checkConstraints"]));

    for (key, feature) in [
        ("delta.invariants", "invariants"),
        ("delta.generationExpression", "generatedColumns"),
        ("delta.identity.start", "identityColumns"),
    ] {
        let marked = column("a", Some((key, "1")));
        assert_eq!(in_use(&none, &schema(marked.clone())), set(&[feature]));
        let inner = DataType::from(schema(marked));
        let nested = StructField::nullable("s", inner.clone());
        assert_eq!(in_use(&none, &schema(nested)), set(&[feature]));
        let array = StructField::nullable("l", ArrayType::new(inner, true));
        assert_eq!(in_use(&none, &schema(array)), set(&[feature]));
    }

    let variant = StructField::nullable("v", DataType::unshredded_variant());
    assert_eq!(in_use(&none, &schema(variant)), set(&["variantType"]));
}

/// Commits `protocol` alone to the table of `env`.
fn put_protocol(env: &Env, protocol: &Value) {
    let version = env.snapshot().version() + 1;
    let next = env.log.join(format!("{version:020}.json"));
    std::fs::write(next, format!("{}\n", json!({"protocol": protocol}))).unwrap();
}

/// `kernel_refuses` is a copy of the kernel's rule: a kernel that changes it fails here.
#[test]
fn the_kernel_refuses_the_protocols_the_gate_says() {
    let mut protocols: Vec<Value> = Vec::new();
    for writer in 1..=6 {
        let reader = if writer >= 5 { 2 } else { 1 };
        protocols.push(json!({"minReaderVersion": reader, "minWriterVersion": writer}));
        protocols.push(json!({"minReaderVersion": reader, "minWriterVersion": 7,
            "writerFeatures": upgraded(writer)}));
    }
    let mut refused = 0;
    for protocol in &protocols {
        let env = Env::of("partitioned");
        put_protocol(&env, protocol);
        let snapshot = env.snapshot();
        let writer = i32::try_from(protocol["minWriterVersion"].as_i64().unwrap()).unwrap();
        let read = ReadProtocol::of(&snapshot);
        let used = in_use(&read.configuration, &snapshot.schema());
        check_writable("t", &read, writer, &used).unwrap();
        let plan = plannable("t", &snapshot).unwrap();
        assert_eq!(plan.version(), snapshot.version());
        assert_eq!(plan.schema(), snapshot.schema());
        assert_eq!(
            plan.table_configuration().metadata(),
            snapshot.table_configuration().metadata()
        );
        // A table the kernel takes is planned as it is.
        assert_eq!(
            std::sync::Arc::ptr_eq(&plan, &snapshot),
            !kernel_refuses(&read, writer)
        );
        env.on_pool(move |e| {
            let p = prepared(&plan, staged());
            let capture = Box::new(Capture(std::sync::Arc::default()));
            let txn = transaction(e, plan, &p, capture).unwrap();
            txn.write_state().unwrap();
            txn.stats_schema().unwrap();
        });
        let kernel = env.on_pool(move |e| {
            let p = prepared(&snapshot, staged());
            let capture = Box::new(Capture(std::sync::Arc::default()));
            let built = transaction(e, snapshot, &p, capture);
            built.err().map(|e| e.to_string())
        });
        assert_eq!(
            kernel.is_some(),
            kernel_refuses(&read, writer),
            "{protocol}: {kernel:?}"
        );
        refused += usize::from(kernel.is_some());
    }
    // Writer 3 to 6, and the tables upgraded from them.
    assert_eq!(refused, 8);
}

/// Column mapping survives the planning protocol at reader version 2, where no reader feature
/// says it: the files of a mapped legacy table must carry its physical names.
#[test]
fn a_mapped_legacy_table_is_planned_with_its_mapping() {
    let env = Env::of("column-mapping-name");
    put_protocol(&env, &json!({"minReaderVersion": 2, "minWriterVersion": 5}));
    let snapshot = env.snapshot();
    let mode = |s: &SnapshotRef| s.table_configuration().column_mapping_mode();
    assert_eq!(mode(&snapshot), ColumnMappingMode::Name);
    let plan = plannable("t", &snapshot).unwrap();
    assert!(!std::sync::Arc::ptr_eq(&plan, &snapshot));
    assert_eq!(mode(&plan), ColumnMappingMode::Name);
}

/// A table that uses a gated feature is not planned: the features left would hide it.
#[test]
fn a_table_that_uses_a_gated_feature_is_not_planned() {
    let env = Env::of("partitioned").with_properties(
        &[("delta.constraints.positive", "id > 0")],
        &["checkConstraints"],
    );
    let error = plannable("t", &env.snapshot()).unwrap_err().to_string();
    assert_names(&error, "checkConstraints");
}
