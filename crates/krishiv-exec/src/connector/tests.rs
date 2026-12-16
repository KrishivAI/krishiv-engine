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
        ConnectorVersion { major: 0, minor: 1 }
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
    let got: Vec<_> = cols.iter().map(|c| (c.name.as_str(), c.nullable)).collect();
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
