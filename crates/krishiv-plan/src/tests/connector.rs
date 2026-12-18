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

mod analysis {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use krishiv_common::error::{ErrorClass, KrishivError};
    use krishiv_common::secret::OptionValue;
    use krishiv_types::{DataType, StructType};

    use super::{options, plan, read};
    use crate::analyzer::testing::{block_on, context};
    use crate::analyzer::{
        AnalyzedPlan, Analyzer as _, BoxFuture, ConnectorResolver, DefaultAnalyzer, MemoryCatalog,
        ResolutionConf, TableColumn,
    };
    use crate::{PlanNode, ReadSource};

    /// Reports `id: bigint` and `name: string`, or refuses.
    struct Stub(bool);

    impl ConnectorResolver for Stub {
        fn schema<'a>(
            &'a self,
            _: &'a str,
            _: &'a BTreeMap<String, OptionValue>,
            _: Option<&'a StructType>,
        ) -> BoxFuture<'a, Result<Vec<TableColumn>, KrishivError>> {
            let refuse = self.0;
            Box::pin(async move {
                if refuse {
                    return Err(krishiv_common::error::KrishivExperimentalFeatureDisabled {
                        feature: "the connector SDK".to_owned(),
                        key: "krishiv.experimental.connectorSdk".to_owned(),
                    }
                    .into());
                }
                Ok(vec![
                    TableColumn::new("id", DataType::Long, false),
                    TableColumn::new("name", DataType::String, true),
                ])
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
            if matches!(s.source, ReadSource::Connector { .. })));
    }

    #[test]
    fn without_a_resolver_a_connector_read_is_unsupported() {
        let e = analyze(None).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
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
