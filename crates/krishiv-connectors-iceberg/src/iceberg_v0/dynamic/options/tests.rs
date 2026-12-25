// SPDX-License-Identifier: Apache-2.0
//! Tests of the sink's options.

use krishiv_common::error::ErrorClass;

use super::*;

const NEEDED: [(&str, &str); 2] = [
    ("dynamicTableColumn", "target"),
    ("dynamicNamespace", "lake.events"),
];

fn map(more: &[(&str, &str)]) -> BTreeMap<String, OptionValue> {
    let all = NEEDED.iter().chain(more);
    all.map(|(k, v)| ((*k).to_owned(), OptionValue::Plain((*v).to_owned())))
        .collect()
}

fn ok(more: &[(&str, &str)]) -> DynamicOptions {
    DynamicOptions::parse(&map(more), true).unwrap().options
}

/// The message of the refusal, which has to name `option`.
fn refused(option: &str, value: &str) -> String {
    let error = DynamicOptions::parse(&map(&[(option, value)]), true).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivInvalidFormatOptionValue
    );
    let message = error.message().to_owned();
    assert!(message.contains(&format!("\"{option}\"")), "{message}");
    message
}

#[test]
fn two_options_are_enough_and_the_rest_has_the_documented_defaults() {
    let options = ok(&[]);
    assert_eq!(
        options,
        DynamicOptions {
            table_column: "target".to_owned(),
            catalog: "lake".to_owned(),
            namespace: vec!["events".to_owned()],
            payload: None,
            create_tables: true,
            partition_by: Vec::new(),
            table_properties: BTreeMap::new(),
            require_property: None,
            evolve: true,
            dead_letter: None,
            defer: true,
            skip: false,
            on_lost: OnLost::Fail,
            branch: None,
            max_defer_age: Duration::from_secs(3_600),
            table_refresh: Duration::from_secs(60),
            commit_timeout: Duration::from_secs(30),
            commit_parallelism: 64,
            catalog_max_in_flight: 32,
            max_open_files: 64,
            max_creates_per_minute: 300,
            max_tables: 10_000,
            max_columns: 1_000,
            max_namespace_depth: 4,
        }
    );
}

#[test]
fn every_option_is_read_whatever_the_case_of_its_name() {
    let options = ok(&[
        ("DYNAMICPAYLOADCOLUMN", "body"),
        ("dynamicschemacolumn", "ddl"),
        ("dynamicCreateTables", "FALSE"),
        ("dynamicPartitionBy", " days(ts), bucket(16, id) "),
        ("DynamicTableProperty.write.Format", "parquet"),
        ("dynamicRequireTableProperty", "owner = events=1"),
        ("dynamicEvolve", "none"),
        ("dynamicDeadLetterTable", "lake.ops.`dead.rows`"),
        ("onTableError", "fail"),
        ("onIncompatibleGroup", "skip"),
        ("onLostCommitMark", "Commit"),
        ("branch", "audit"),
        ("dynamicMaxDeferAge", "24h"),
        ("dynamicTableRefresh", "0"),
        ("dynamicCommitTimeout", "1500"),
        ("dynamicCommitParallelism", "1"),
        ("dynamicCatalogMaxInFlight", "2"),
        ("dynamicMaxOpenFiles", "3"),
        ("dynamicMaxTableCreatesPerMinute", "4"),
        ("dynamicMaxTables", "5"),
        ("dynamicMaxColumnsPerTable", "6"),
        ("dynamicMaxNamespaceDepth", "0"),
    ]);
    let text = str::to_owned;
    assert_eq!(
        options,
        DynamicOptions {
            table_column: text("target"),
            catalog: text("lake"),
            namespace: vec![text("events")],
            payload: Some(Payload {
                payload: text("body"),
                schema: text("ddl"),
            }),
            create_tables: false,
            partition_by: partition_by::parse("days(ts), bucket(16, id)").unwrap(),
            table_properties: BTreeMap::from([
                (text("owner"), text("events=1")),
                (text("write.Format"), text("parquet")),
            ]),
            require_property: Some((text("owner"), text("events=1"))),
            evolve: false,
            dead_letter: Some(Target {
                namespace: vec![text("ops")],
                table: text("dead.rows"),
            }),
            defer: false,
            skip: true,
            on_lost: OnLost::Commit,
            branch: Some(text("audit")),
            max_defer_age: Duration::from_secs(86_400),
            table_refresh: Duration::ZERO,
            commit_timeout: Duration::from_millis(1_500),
            commit_parallelism: 1,
            catalog_max_in_flight: 2,
            max_open_files: 3,
            max_creates_per_minute: 4,
            max_tables: 5,
            max_columns: 6,
            max_namespace_depth: 0,
        }
    );
}

#[test]
fn the_required_options_are_required() {
    for (name, _) in NEEDED {
        let mut options = map(&[]);
        options.remove(name);
        let error = DynamicOptions::parse(&options, true).unwrap_err();
        assert!(error.message().contains(name), "{}", error.message());
        options.insert(name.to_owned(), OptionValue::Plain("  ".to_owned()));
        assert!(DynamicOptions::parse(&options, true).is_err());
    }
    assert!(DynamicOptions::wanted(&map(&[])));
    assert!(!DynamicOptions::wanted(&BTreeMap::new()));
}

#[test]
fn a_namespace_is_a_catalog_and_at_least_one_level() {
    let mut options = map(&[]);
    let mut parse = |text: &str| {
        let value = OptionValue::Plain(text.to_owned());
        options.insert("dynamicNamespace".to_owned(), value);
        DynamicOptions::parse(&options, true).map(|p| p.options.namespace)
    };
    assert_eq!(parse("lake.a.`b.c`").unwrap(), ["a", "b.c"]);
    for text in [
        "lake",
        "lake.",
        ".events",
        "lake.a b",
        "lake.`..`",
        "lake.`a",
        "lake.`a/b`",
    ] {
        assert!(parse(text).is_err(), "{text}");
    }
}

#[test]
fn a_wrong_value_is_refused_and_named() {
    for (option, value) in [
        ("dynamicCreateTables", "yes"),
        ("dynamicEvolve", "all"),
        ("onTableError", "skip"),
        ("onIncompatibleGroup", "defer"),
        ("onLostCommitMark", "ignore"),
        ("branch", ""),
        ("dynamicMaxDeferAge", "25h"),
        ("dynamicMaxDeferAge", "0"),
        ("dynamicMaxDeferAge", "18446744073709551615d"),
        ("dynamicCommitTimeout", "0s"),
        ("dynamicCommitTimeout", "999us"),
        ("dynamicTableRefresh", "-1s"),
        ("dynamicTableRefresh", "1 week"),
        ("dynamicCommitParallelism", "0"),
        ("dynamicMaxTables", "1000001"),
        ("dynamicMaxColumnsPerTable", "many"),
        ("dynamicMaxNamespaceDepth", "-1"),
        ("dynamicRequireTableProperty", "owner"),
        ("dynamicRequireTableProperty", "=x"),
        ("dynamicRequireTableProperty", "krishiv.sink-id=x"),
        ("dynamicTableProperty.krishiv.sink-id", "x"),
        ("dynamicTableProperty.", "x"),
        ("dynamicDeadLetterTable", "lake.refused"),
        ("dynamicDeadLetterTable", "other.events.refused"),
        ("dynamicPayloadColumn", "body"),
        ("dynamicSchemaColumn", "ddl"),
    ] {
        refused(option, value);
    }
    assert!(refused("dynamicPartitionBy", "weeks(ts)").contains("weeks(ts)"));
    assert!(refused("onTableError", "x").contains("`defer` or `fail`"));
}

#[test]
fn the_three_columns_of_shape_b_differ() {
    for (payload, schema) in [("target", "ddl"), ("body", "target"), ("body", "body")] {
        let columns = [
            ("dynamicPayloadColumn", payload),
            ("dynamicSchemaColumn", schema),
        ];
        let result = DynamicOptions::parse(&map(&columns), true);
        assert!(result.is_err(), "{payload} {schema}");
    }
}

#[test]
fn an_unknown_dynamic_option_is_refused_or_reported() {
    let options = map(&[("dynamicMaxTable", "5"), ("checkpointLocation", "/c")]);
    let error = DynamicOptions::parse(&options, true).unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivUnknownFormatOption);
    assert!(error.message().contains("\"dynamicMaxTable\""));
    let parsed = DynamicOptions::parse(&options, false).unwrap();
    assert_eq!(parsed.ignored, ["dynamicMaxTable"]);
    assert_eq!(parsed.options, ok(&[]));
}

#[test]
fn an_option_set_twice_in_two_cases_is_refused() {
    assert!(DynamicOptions::parse(&map(&[("DYNAMICNAMESPACE", "lake.b")]), true).is_err());
    // The case of a property's key counts.
    let two = [
        ("dynamicTableProperty.a", "1"),
        ("dynamictableproperty.A", "2"),
    ];
    assert_eq!(ok(&two).table_properties.len(), 2);
    let same = [
        ("dynamicTableProperty.a", "1"),
        ("dynamictableproperty.a", "2"),
    ];
    assert!(DynamicOptions::parse(&map(&same), true).is_err());
}

#[test]
fn a_required_property_and_a_table_property_agree() {
    let both = |value| {
        let options = map(&[
            ("dynamicRequireTableProperty", "owner=events"),
            ("dynamicTableProperty.owner", value),
        ]);
        DynamicOptions::parse(&options, true)
    };
    assert_eq!(both("events").unwrap().options.table_properties.len(), 1);
    assert!(both("others").is_err());
}

#[test]
fn a_secret_is_refused_and_not_shown() {
    for option in ["dynamicTableProperty.token", "dynamicPartitionBy"] {
        let mut options = map(&[]);
        let value = OptionValue::reference("scope", "hidden-key");
        options.insert(option.to_owned(), value);
        let error = DynamicOptions::parse(&options, true).unwrap_err();
        assert!(error.message().contains("<secret>"), "{}", error.message());
        assert!(!error.message().contains("hidden-key"));
    }
}

#[test]
fn the_router_and_the_commit_rules_follow_the_options() {
    let options = ok(&[
        ("dynamicDeadLetterTable", "lake.events.refused"),
        ("dynamicMaxNamespaceDepth", "1"),
        ("dynamicCommitParallelism", "7"),
        ("onTableError", "fail"),
    ]);
    let router = options.router();
    let target = router.resolve(Some("eu.orders")).unwrap();
    assert_eq!(target.namespace, ["events", "eu"]);
    assert_eq!(target.table, "orders");
    assert!(router.resolve(Some("a.b.orders")).is_err());
    assert!(router.resolve(Some("Refused")).is_err());
    let rules = options.commit_rules();
    assert_eq!((rules.parallel, rules.defer, rules.skip), (7, false, false));
    assert_eq!(rules.timeout, Duration::from_secs(30));
}
