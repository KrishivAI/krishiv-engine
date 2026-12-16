// SPDX-License-Identifier: Apache-2.0
//! `ReadSource::Connector` (IE-11d E-2): equality, the canonical encoding, the
//! printer (option keys only) and `Debug` never showing a secret.

use std::collections::BTreeMap;

use krishiv_common::secret::OptionValue;
use krishiv_types::{DataType, StructField, StructType};

use crate::{LogicalPlan, Plan, PlanNode, ReadSource, normalized_plan_hash};

fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, OptionValue> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, *v)))
        .collect()
}

fn read(name: &str, o: BTreeMap<String, OptionValue>) -> LogicalPlan {
    LogicalPlan::new(PlanNode::Read(ReadSource::Connector {
        name: name.to_owned(),
        options: o,
        user_schema: None,
    }))
}

fn plan(p: LogicalPlan) -> Plan {
    Plan::try_new(p).unwrap()
}

#[test]
fn the_encoding_tells_connectors_options_and_schemas_apart() {
    let base = plan(read("range", options(&[("rows", "10")])));
    let same = plan(read("range", options(&[("rows", "10")])));
    assert_eq!(base.structural_hash(), same.structural_hash());
    let other_name = plan(read("other", options(&[("rows", "10")])));
    let other_option = plan(read("range", options(&[("rows", "11")])));
    let declared = plan(LogicalPlan::new(PlanNode::Read(
        ReadSource::Connector {
            name: "range".to_owned(),
            options: options(&[("rows", "10")]),
            user_schema: None,
        }
        .with_schema(StructType::new([StructField::new(
            "id",
            DataType::Long,
            false,
        )])),
    )));
    for p in [&other_name, &other_option, &declared] {
        assert_ne!(base.structural_hash(), p.structural_hash());
        assert_ne!(normalized_plan_hash(&base), normalized_plan_hash(p));
    }
}

#[test]
fn a_connector_read_is_not_a_files_read() {
    let files = plan(LogicalPlan::new(PlanNode::Read(ReadSource::files(
        "range",
        Vec::new(),
        options(&[("rows", "10")]),
    ))));
    let connector = plan(read("range", options(&[("rows", "10")])));
    assert_ne!(files.structural_hash(), connector.structural_hash());
}

#[test]
fn the_printer_shows_option_keys_and_never_values() {
    let p = read(
        "range",
        options(&[("rows", "10"), ("host", "db.internal.example")]),
    );
    let text = p.to_string();
    assert!(text.contains("Connector range {host, rows}"), "{text}");
    assert!(!text.contains("db.internal.example"), "{text}");
}

#[test]
fn debug_never_prints_a_secret_option() {
    let p = read("range", options(&[("password", "hunter2-canary")]));
    assert!(!format!("{p:?}").contains("hunter2-canary"));
    assert!(!p.to_string().contains("hunter2-canary"));
}

#[test]
fn with_schema_declares_the_schema_of_a_connector_read() {
    let schema = StructType::new([StructField::new("id", DataType::Long, false)]);
    let r = ReadSource::Connector {
        name: "range".to_owned(),
        options: BTreeMap::new(),
        user_schema: None,
    }
    .with_schema(schema.clone());
    assert!(matches!(
        r,
        ReadSource::Connector { user_schema: Some(s), .. } if s == schema
    ));
}
