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
        version: None,
        snapshot: None,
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
            version: None,
            snapshot: None,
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

/// A connector read has a source tag of its own: tag 5 is a table read with a time-travel
/// clause, and the two layouts share their first fields (a name, then options).
#[test]
fn a_connector_read_has_its_own_source_tag() {
    let p = plan(read("range", options(&[])));
    let bytes = p.canonical_encoding();
    // The `Read` record: plan tag 1, the source tag, then the name (a u64 length and its bytes).
    let mut want = vec![1_u8, 8, 5, 0, 0, 0, 0, 0, 0, 0];
    want.extend_from_slice(b"range");
    assert!(bytes.windows(want.len()).any(|w| w == want), "{bytes:?}");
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

/// A key only the connector's option table calls sensitive looks ordinary before analysis.
#[test]
fn debug_of_a_connector_read_prints_option_keys_only() {
    let p = read("range", options(&[("memo", "hunter2-canary")]));
    let text = format!("{p:?}");
    assert!(!text.contains("hunter2-canary"), "{text}");
    assert!(text.contains("memo"), "{text}");
}

/// A read the user wrote has no version and no snapshot, and keeps the bytes it had before the
/// two fields; each of them, once set, tells the plans apart.
#[test]
fn a_version_and_a_snapshot_are_part_of_the_source() {
    let source = ReadSource::connector("range".to_owned(), options(&[("rows", "10")]));
    let plan_of = |s: ReadSource| plan(LogicalPlan::new(PlanNode::Read(s)));
    let v = |major, minor| crate::ConnectorVersion { major, minor };
    let sources = [
        source.clone(),
        source.clone().with_connector_version(v(1, 2)),
        source.clone().with_connector_version(v(2, 1)),
        source.clone().with_connector_snapshot(Some(0)),
        source.clone().with_connector_snapshot(Some(1)),
        source
            .clone()
            .with_connector_version(v(1, 2))
            .with_connector_snapshot(Some(1)),
    ];
    for (i, a) in sources.iter().enumerate() {
        for (j, b) in sources.iter().enumerate() {
            assert_eq!(a == b, i == j, "{a:?} and {b:?}");
            assert_eq!(
                plan_of(a.clone()).structural_hash() == plan_of(b.clone()).structural_hash(),
                i == j,
                "{a:?} and {b:?}"
            );
        }
    }
    assert_eq!(source.clone().with_connector_snapshot(None), source);
}

#[test]
fn with_schema_declares_the_schema_of_a_connector_read() {
    let schema = StructType::new([StructField::new("id", DataType::Long, false)]);
    let r = ReadSource::Connector {
        name: "range".to_owned(),
        options: BTreeMap::new(),
        user_schema: None,
        version: None,
        snapshot: None,
    }
    .with_schema(schema.clone());
    assert!(matches!(
        r,
        ReadSource::Connector { user_schema: Some(s), .. } if s == schema
    ));
}

mod analysis {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use krishiv_common::error::{ErrorClass, KrishivError};
    use krishiv_common::secret::OptionValue;
    use krishiv_types::{DataType, StructType};

    use super::{options, plan, read};
    use crate::analyzer::testing::{block_on, context};
    use crate::analyzer::{
        AnalyzedPlan, Analyzer as _, BoxFuture, ConnectorResolver, ConnectorSchema,
        DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
    };
    use crate::{ConnectorVersion, PlanNode, ReadSource};

    /// Reports `id: bigint` and `name: string`, or refuses.
    struct Stub(bool);

    impl ConnectorResolver for Stub {
        fn version(&self, _: &str) -> Result<ConnectorVersion, KrishivError> {
            Ok(ConnectorVersion { major: 2, minor: 7 })
        }

        fn schema<'a>(
            &'a self,
            _: &'a str,
            _: &'a BTreeMap<String, OptionValue>,
            _: Option<&'a StructType>,
        ) -> BoxFuture<'a, Result<ConnectorSchema, KrishivError>> {
            let refuse = self.0;
            Box::pin(async move {
                if refuse {
                    return Err(krishiv_common::error::KrishivExperimentalFeatureDisabled {
                        feature: "the connector SDK".to_owned(),
                        key: "krishiv.experimental.connectorSdk".to_owned(),
                    }
                    .into());
                }
                Ok(ConnectorSchema {
                    columns: vec![
                        TableColumn::new("id", DataType::Long, false),
                        TableColumn::new("name", DataType::String, true),
                    ],
                    snapshot: Some(41),
                    options: BTreeMap::from([(
                        "marked".to_owned(),
                        OptionValue::Plain("by the resolver".to_owned()),
                    )]),
                })
            })
        }
    }

    fn analyze(resolver: Option<Arc<dyn ConnectorResolver>>) -> Result<AnalyzedPlan, KrishivError> {
        let mut ctx = context(MemoryCatalog::default(), ResolutionConf::default());
        ctx.connectors = resolver;
        let p = plan(read("range", options(&[("rows", "10")])));
        block_on(DefaultAnalyzer.analyze(&p, &ctx)).map_err(|e| e.error)
    }

    #[test]
    fn a_connector_read_resolves_to_the_reported_columns() {
        let a = analyze(Some(Arc::new(Stub(false)))).unwrap();
        let names: Vec<_> = a.output.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "name"]);
        assert!(!a.output[0].nullable && a.output[1].nullable);
        // Depends on what the connector reports: never served from a cache.
        assert!(a.reads_files);
        assert!(matches!(&a.plan.root().node, PlanNode::Scan(s)
        if matches!(s.source, ReadSource::Connector {
            version: Some(ConnectorVersion { major: 2, minor: 7 }),
            snapshot: Some(41),
            ref options,
            ..
        } if options.keys().eq(["marked"]))));
    }

    #[test]
    fn without_a_resolver_a_connector_read_is_unsupported() {
        let e = analyze(None).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    }

    /// Denies `USAGE` on every secret scope and allows everything else.
    struct NoSecrets;

    impl crate::analyzer::AccessPolicy for NoSecrets {
        fn version(&self) -> crate::analyzer::PolicyVersion {
            crate::analyzer::PolicyVersion(1)
        }
        fn check<'a>(
            &'a self,
            _: &'a crate::analyzer::Principal,
            s: &'a crate::analyzer::Securable,
            _: crate::analyzer::Privilege,
        ) -> BoxFuture<'a, Result<crate::analyzer::AccessDecision, KrishivError>> {
            let d = if matches!(s, crate::analyzer::Securable::Secret { .. }) {
                crate::analyzer::AccessDecision::Deny {
                    reason: String::new(),
                }
            } else {
                crate::analyzer::AccessDecision::Allow
            };
            Box::pin(std::future::ready(Ok(d)))
        }
    }

    /// A resolved connector scan (a temporary view's stored plan, analyzed again on every read)
    /// is checked like a fresh read: a secret reference in its options needs `USAGE` each time.
    #[test]
    fn a_resolved_connector_scan_still_needs_usage_on_its_secrets() {
        let source = ReadSource::Connector {
            name: "range".to_owned(),
            options: BTreeMap::from([("token".to_owned(), OptionValue::reference("prod", "k"))]),
            user_schema: None,
            version: None,
            snapshot: None,
        };
        for resolved in [false, true] {
            let node = if resolved {
                PlanNode::Scan(crate::Scan {
                    source: source.clone(),
                    output: Vec::new(),
                    version: None,
                    variant_requests: Vec::new(),
                    identity: None,
                })
            } else {
                PlanNode::Read(source.clone())
            };
            let mut ctx = context(MemoryCatalog::default(), ResolutionConf::default());
            ctx.connectors = Some(Arc::new(Stub(false)));
            ctx.policy = Arc::new(NoSecrets);
            let p = plan(crate::LogicalPlan::new(node));
            let e = block_on(DefaultAnalyzer.analyze(&p, &ctx))
                .unwrap_err()
                .error;
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivInsufficientPermissions,
                "resolved: {resolved}"
            );
        }
    }

    #[test]
    fn the_resolvers_refusal_is_the_analysis_error() {
        let e = analyze(Some(Arc::new(Stub(true)))).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivExperimentalFeatureDisabled
        );
    }
}
