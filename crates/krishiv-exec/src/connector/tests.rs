// SPDX-License-Identifier: Apache-2.0
//! The registry, the option conversion, the error mapping and the schema resolver.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType as Arrow, Field, Schema, SchemaRef};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::secret::OptionValue;
use krishiv_connector_sdk::{
    BoxFuture, BoxStream, Connector, ConnectorError, ConnectorVersion, OpenRequest, PlanContext,
    ReadContext, ReadTask, ScanPlan, ScanRequest, Table,
};
use krishiv_plan::analyzer::ConnectorResolver as _;

use super::{ConnectorRegistry, ConnectorSchemas, krishiv_error, sdk_options};

#[derive(Debug)]
struct Fixed;

impl Table for Fixed {
    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", Arrow::Int64, false),
            Field::new("name", Arrow::Utf8, true),
        ]))
    }
    fn plan_scan<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        Box::pin(async { Err(ConnectorError::unsupported("not scanned in these tests")) })
    }
    fn read<'a>(
        &'a self,
        _: ReadTask<'a>,
        _: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<
            BoxStream<'static, Result<arrow_array::RecordBatch, ConnectorError>>,
            ConnectorError,
        >,
    > {
        Box::pin(async { Err(ConnectorError::unsupported("not read in these tests")) })
    }
}

/// Opens `Fixed`, or fails as the option `fail` says.
struct Named(&'static str);

impl Connector for Named {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed(self.0)
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        req: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        Box::pin(async move {
            // Echoes the token it was given, as a careless connector would.
            if let Some(t) = req.options.secret("token") {
                return Err(ConnectorError::io(format!(
                    "login with {} failed",
                    t.expose()
                )));
            }
            Ok(Arc::new(Fixed) as Arc<dyn Table>)
        })
    }
}

fn registry() -> Arc<ConnectorRegistry> {
    let r = ConnectorRegistry::new();
    r.register(Arc::new(Named("Range"))).unwrap();
    Arc::new(r)
}

fn opts(pairs: &[(&str, &str)]) -> BTreeMap<String, OptionValue> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, *v)))
        .collect()
}

fn block<F: std::future::Future>(f: F) -> F::Output {
    krishiv_plan::analyzer::testing::block_on(f)
}

fn class(e: &KrishivError) -> ErrorClass {
    e.error_class()
}

#[test]
fn names_are_case_insensitive_and_unique() {
    let r = registry();
    assert!(r.get("RANGE").is_ok());
    assert_eq!(r.names(), ["range"]);
    let dup = r.register(Arc::new(Named("range"))).unwrap_err();
    assert_eq!(class(&dup), ErrorClass::DataSourceAlreadyExists);
    assert_eq!(
        class(&r.get("nope").err().unwrap()),
        ErrorClass::DataSourceNotFound
    );
}

#[test]
fn the_resolver_reports_the_connectors_columns() {
    let r = ConnectorSchemas::new(registry(), true);
    let cols = block(r.schema("range", &opts(&[("rows", "3")]), None)).unwrap();
    let got: Vec<_> = cols
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.nullable))
        .collect();
    assert_eq!(got, [("id", false), ("name", true)]);
}

#[test]
fn the_key_off_is_refused_before_the_name_is_looked_up() {
    let r = ConnectorSchemas::new(registry(), false);
    let e = block(r.schema("nope", &opts(&[]), None)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivExperimentalFeatureDisabled);
    assert!(e.to_string().contains("krishiv.experimental.connectorSdk"));
}

#[test]
fn an_unknown_name_is_data_source_not_found() {
    let r = ConnectorSchemas::new(registry(), true);
    let e = block(r.schema("nope", &opts(&[]), None)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::DataSourceNotFound);
}

#[test]
fn a_secret_the_connector_echoes_never_reaches_the_error() {
    let r = ConnectorSchemas::new(registry(), true);
    let e = block(r.schema("range", &opts(&[("token", "hunter2-hunter2")]), None)).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivConnectorIo);
    let text = format!("{e} {e:?}");
    assert!(!text.contains("hunter2"), "{text}");
    assert!(text.contains("***"));
}

#[test]
fn a_secret_reference_is_refused() {
    let mut o = opts(&[]);
    o.insert("token".into(), OptionValue::reference("scope", "key"));
    let e = sdk_options("range", &o).unwrap_err();
    assert_eq!(class(&e), ErrorClass::KrishivConnectorInvalidOption);
}

#[test]
fn each_kind_maps_to_its_class() {
    let o = krishiv_connector_sdk::Options::new();
    let cases = [
        (
            ConnectorError::unsupported("x"),
            ErrorClass::KrishivUnsupportedFeature,
        ),
        (
            ConnectorError::invalid_option("a", "x"),
            ErrorClass::KrishivConnectorInvalidOption,
        ),
        (
            ConnectorError::not_found("x"),
            ErrorClass::KrishivConnectorNotFound,
        ),
        (ConnectorError::io("x"), ErrorClass::KrishivConnectorIo),
        (
            ConnectorError::cancelled(),
            ErrorClass::KrishivConnectorCancelled,
        ),
        (
            ConnectorError::other("C", "XX000", "x"),
            ErrorClass::KrishivConnectorIo,
        ),
    ];
    for (e, want) in cases {
        assert_eq!(class(&krishiv_error("range", &o, &e)), want, "{e}");
    }
}

#[test]
fn a_short_secret_is_scrubbed_too_and_an_empty_one_changes_nothing() {
    let mut o = krishiv_connector_sdk::Options::new();
    o.insert(
        "pin",
        krishiv_connector_sdk::OptionValue::Secret(krishiv_connector_sdk::Secret::new("q7")),
    );
    o.insert(
        "empty",
        krishiv_connector_sdk::OptionValue::Secret(krishiv_connector_sdk::Secret::new("")),
    );
    let e = krishiv_error("range", &o, &ConnectorError::io("login q7 refused"));
    let text = format!("{e} {e:?}");
    assert!(!text.contains("q7"), "{text}");
    assert!(text.contains("login *** refused"), "{text}");
}

/// Secret parts of a URL option, quoted alone by a careless connector, are hidden too: a password,
/// a query value, and a token given as the whole user info.
#[test]
fn the_secret_parts_of_a_url_never_reach_an_error() {
    for (url, parts) in [
        (
            "https://svc:p4ss-w0rd@db.example/x?token=tk-8841&mode=ro",
            ["p4ss-w0rd", "tk-8841"],
        ),
        ("https://tok-9921@db.example/x", ["tok-9921", "tok-9921"]),
    ] {
        let mut o = krishiv_connector_sdk::Options::new();
        o.insert(
            "url",
            krishiv_connector_sdk::OptionValue::Secret(krishiv_connector_sdk::Secret::new(url)),
        );
        for part in parts {
            let e = krishiv_error("range", &o, &ConnectorError::io(format!("denied {part}")));
            let text = format!("{e} {e:?}");
            assert!(!text.contains(part), "{url}: {text}");
        }
    }
}

/// A plan of more partitions than a scan has split ids for is refused when the first one past the
/// span is claimed, never tagged with an id a `UNION ALL` neighbour owns.
#[derive(Debug)]
struct Wide;

impl Table for Wide {
    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("p", Arrow::Int64, false)]))
    }
    fn plan_scan<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        let parts = (0..=super::scan::SPLIT_SPAN)
            .map(|_| krishiv_connector_sdk::Partition::new(Vec::new()))
            .collect();
        Box::pin(async move { Ok(ScanPlan::new(parts, true)) })
    }
    fn read<'a>(
        &'a self,
        _: ReadTask<'a>,
        _: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<
            BoxStream<'static, Result<arrow_array::RecordBatch, ConnectorError>>,
            ConnectorError,
        >,
    > {
        Box::pin(async {
            let s: BoxStream<'static, _> = Box::pin(futures::stream::empty());
            Ok(s)
        })
    }
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test drives one source on its own thread"
)]
fn a_partition_past_the_split_span_is_refused() {
    use crate::planner::TableProvider as _;
    use crate::{
        ExecConfig, OperatorId, QueryContext, QueryId, ScanPushdowns, TaskContext, TokioExecutor,
        WorkloadClass,
    };

    let table = super::ConnectorTable::new(
        "wide",
        krishiv_connector_sdk::Options::new(),
        Arc::new(Wide),
    );
    let source = table
        .scan()
        .unwrap()
        .build(ScanPushdowns::default())
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let err = rt.block_on(async {
        let query = QueryContext::new(
            QueryId(6),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default()),
        );
        let ctx = TaskContext::new(
            query,
            TokioExecutor::deterministic(1).unwrap(),
            krishiv_memory::SpillOwner::new(),
            OperatorId(1),
            "scan",
        );
        let global = source.global_state(&ctx).unwrap();
        let mut local = source.local_state(&ctx, &global).unwrap();
        loop {
            match source.get_data(&mut local, &global).await {
                Ok(Some(_)) => {}
                Ok(None) => return None,
                Err(e) => return Some(e),
            }
        }
    });
    let e = err.expect("the partition past the span is refused");
    assert_eq!(class(&e), ErrorClass::KrishivConnectorIo, "{e}");
}

/// Three partitions of one row each, the row holding the partition's index.
#[derive(Debug)]
struct Three;

impl Table for Three {
    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("p", Arrow::Int64, false)]))
    }
    fn plan_scan<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: PlanContext,
    ) -> BoxFuture<'a, Result<ScanPlan, ConnectorError>> {
        let parts = (0..3_u8)
            .map(|i| krishiv_connector_sdk::Partition::new(vec![i]))
            .collect();
        Box::pin(async move { Ok(ScanPlan::new(parts, true)) })
    }
    fn read<'a>(
        &'a self,
        task: ReadTask<'a>,
        _: ReadContext,
    ) -> BoxFuture<
        'a,
        Result<
            BoxStream<'static, Result<arrow_array::RecordBatch, ConnectorError>>,
            ConnectorError,
        >,
    > {
        let p = i64::from(task.partition.bytes[0]);
        let schema = self.schema();
        Box::pin(async move {
            let b = arrow_array::RecordBatch::try_new(
                schema,
                vec![Arc::new(arrow_array::Int64Array::from(vec![p]))],
            )
            .map_err(|e| ConnectorError::io(e.to_string()))?;
            let s: BoxStream<'static, _> = Box::pin(futures::stream::iter(vec![Ok(b)]));
            Ok(s)
        })
    }
}

/// A batch carries the split of the connector partition it was read from (the scan's base plus
/// the partition's index), whichever driver claimed it.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a test drives one source on its own thread"
)]
fn a_batch_is_tagged_with_the_partition_it_came_from() {
    use crate::planner::TableProvider as _;
    use crate::{
        ExecConfig, OperatorId, QueryContext, QueryId, ScanPushdowns, TaskContext, TokioExecutor,
        WorkloadClass,
    };
    use arrow_array::cast::AsArray as _;

    let table = super::ConnectorTable::new(
        "three",
        krishiv_connector_sdk::Options::new(),
        Arc::new(Three),
    );
    let source = table
        .scan()
        .unwrap()
        .build(ScanPushdowns::default())
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let tagged = rt.block_on(async {
        let query = QueryContext::new(
            QueryId(5),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            krishiv_memory::TreePool::new(&krishiv_memory::MemoryConfig::default()),
        );
        // A second driver of the scan (partition 7) that happens to claim every partition.
        let ctx = TaskContext::new(
            query,
            TokioExecutor::deterministic(1).unwrap(),
            krishiv_memory::SpillOwner::new(),
            OperatorId(1),
            "scan",
        )
        .with_partition_base(100)
        .with_partition(107);
        let global = source.global_state(&ctx).unwrap();
        let mut local = source.local_state(&ctx, &global).unwrap();
        let mut tagged = Vec::new();
        while let Some(b) = source.get_data(&mut local, &global).await.unwrap() {
            let p = b
                .data()
                .column(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .value(0);
            tagged.push((p, b.split()));
        }
        tagged
    });
    assert_eq!(tagged, [(0, Some(100)), (1, Some(101)), (2, Some(102))]);
}

#[test]
fn a_copy_holds_the_same_connectors_and_then_goes_its_own_way() {
    let r = registry();
    let c = r.copy();
    assert_eq!(c.names(), ["range"]);
    c.register(Arc::new(Named("other"))).unwrap();
    assert_eq!(r.names(), ["range"]);
    assert_eq!(c.names(), ["other", "range"]);
}

#[test]
fn paths_named_twice_or_as_no_json_array_are_refused() {
    let save = vec!["y".to_owned()];
    for (pairs, paths) in [
        (&[("path", "x")][..], save.clone()),
        (&[("paths", r#"["x"]"#)][..], save),
        (&[("path", "x"), ("paths", r#"["y"]"#)][..], Vec::new()),
        (&[("paths", "x")][..], Vec::new()),
    ] {
        let e = super::open_arguments("range", &opts(pairs), paths).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivConnectorInvalidOption,
            "{pairs:?}"
        );
    }
}

/// A connector with an option table: `n` is declared harmless, `code` sensitive.
struct Tabled;

impl Connector for Tabled {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("tabled")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn options(&self) -> Option<Cow<'_, [krishiv_connector_sdk::OptionSpec]>> {
        use krishiv_connector_sdk::{OptionKind, OptionSpec};
        Some(Cow::Owned(vec![
            OptionSpec::new("n", OptionKind::String, "Rows."),
            OptionSpec::new("code", OptionKind::String, "A code.").sensitive(),
        ]))
    }
    fn open<'a>(
        &'a self,
        _: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        Box::pin(async { Ok(Arc::new(Fixed) as Arc<dyn Table>) })
    }
}

#[test]
fn the_option_table_decides_what_a_plan_hides() {
    let options: BTreeMap<String, OptionValue> = ["N", "code", "other", "path"]
        .into_iter()
        .map(|k| (k.to_owned(), OptionValue::Plain(format!("v-{k}"))))
        .collect();
    let hidden = |marked: &BTreeMap<String, OptionValue>| -> Vec<String> {
        marked
            .iter()
            .filter(|(_, v)| !matches!(v, OptionValue::Plain(_)))
            .map(|(k, _)| k.clone())
            .collect()
    };
    let marked = super::mark_sensitive(&Tabled, &options);
    assert_eq!(hidden(&marked), ["code", "other"]);
    assert!(!format!("{marked:?}").contains("v-other"));
    // A connector with a table is never handed an unknown key as plain text: a newer version
    // of it may have marked that key sensitive. One without a table reads ordinary options.
    assert_eq!(
        hidden(&super::handed_options(&Tabled, &marked)),
        ["code", "other"]
    );
    assert!(hidden(&super::handed_options(&Named("x"), &marked)).is_empty());
    // Without a table every option is hidden, the paths too.
    assert_eq!(
        hidden(&super::mark_sensitive(&Named("x"), &options)),
        ["N", "code", "other", "path"]
    );
}

#[test]
fn keys_differing_only_in_case_are_refused() {
    let options: BTreeMap<String, OptionValue> = ["Password", "password"]
        .into_iter()
        .map(|k| (k.to_owned(), OptionValue::from_user(k, "CANARY")))
        .collect();
    let error = super::sdk_options("x", &options).unwrap_err().to_string();
    assert!(error.contains("different cases"), "{error}");
    assert!(!error.contains("CANARY"), "{error}");
}

#[test]
fn several_paths_with_credentials_are_never_shown() {
    let url = "https://user:CANARY@host/a";
    let escaped = r#"["https:\/\/user:CANARY\u0040host/a"]"#;
    for value in [
        format!(r#"["{url}","https://host/b"]"#),
        format!(r#"["/data/t","{url}"]"#),
        escaped.to_owned(),
        url.to_owned(),
    ] {
        // As `from_user` classifies it, and as analysis does a value that reached it plain.
        for given in [
            OptionValue::from_user("paths", value.clone()),
            OptionValue::Plain(value.clone()),
        ] {
            let options = BTreeMap::from([("paths".to_owned(), given)]);
            let marked = super::mark_sensitive(&Tabled, &options);
            assert!(!format!("{marked:?}").contains("CANARY"), "{value}");
        }
    }
    let two = OptionValue::from_user("paths", format!(r#"["/t","{url}"]"#));
    assert!(!format!("{two:?}").contains("CANARY"));
    let harmless = BTreeMap::from([(
        "paths".to_owned(),
        OptionValue::from_user("paths", r#"["https://host/a","/data/b"]"#),
    )]);
    assert_eq!(super::mark_sensitive(&Tabled, &harmless), harmless);
}

/// Paths with credentials in a list, and credentials no option marks, never reach an error.
#[test]
fn listed_paths_and_unmarked_credentials_never_reach_an_error() {
    let mut o = krishiv_connector_sdk::Options::new();
    o.insert(
        "paths",
        krishiv_connector_sdk::OptionValue::Secret(krishiv_connector_sdk::Secret::new(
            r#"["s3://b/a","https://u:pw-5521@h/x?sig=sg-7730"]"#,
        )),
    );
    for quoted in [
        "https://u:pw-5521@h/x?sig=sg-7730",
        "pw-5521",
        "sg-7730",
        "postgres://app:zz-9013@db/x",
    ] {
        let e = krishiv_error("range", &o, &ConnectorError::io(format!("no {quoted}")));
        let text = format!("{e} {e:?}");
        for canary in ["pw-5521", "sg-7730", "zz-9013"] {
            assert!(!text.contains(canary), "{quoted}: {text}");
        }
    }
}

#[test]
fn the_engines_own_keys_do_not_reach_the_connector() {
    let options = opts(&[("krishiv.internal.write-target", "id"), ("rows", "3")]);
    let (handed, _) = super::open_arguments("range", &options, Vec::new()).unwrap();
    assert!(handed.get("krishiv.internal.write-target").is_none());
    assert!(handed.get("rows").is_some());
}
