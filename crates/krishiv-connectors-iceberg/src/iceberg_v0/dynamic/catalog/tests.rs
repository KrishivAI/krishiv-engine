// SPDX-License-Identifier: Apache-2.0
//! Tests of the sink's catalog over scripted [`SinkTables`]; the REST catalog behind it is tested
//! in krishiv-catalogs.

use std::collections::HashMap;

use futures::executor::block_on;
use krishiv_plan::analyzer::FieldTransform;
use krishiv_types::{DataType, StructField, StructType};
use serde_json::json;

use super::super::super::maintenance::alter::new_spec;
use super::super::super::types::new_schema;
use super::super::evolve::{Rules, created};
use super::super::partition_by;
use super::*;

/// Has a view under `v`, what `table` makes under `t`, and nothing else.
struct Fixed {
    table: fn() -> Result<NamedTable, KrishivError>,
}

impl std::fmt::Debug for Fixed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Fixed")
    }
}

#[async_trait::async_trait]
impl SinkTables for Fixed {
    async fn open(&self, _: &[String], name: &str) -> Result<NamedTable, KrishivError> {
        match name {
            "t" => (self.table)(),
            "v" => Ok(NamedTable::View),
            _ => Ok(NamedTable::Missing),
        }
    }

    async fn create_table(
        &self,
        _: &[String],
        _: &str,
        _: &Value,
    ) -> Result<CreateOutcome, KrishivError> {
        Ok(CreateOutcome::Unknown("timed out".into()))
    }

    async fn create_namespace(&self, _: &[String]) -> Result<CreateOutcome, KrishivError> {
        Ok(CreateOutcome::Exists)
    }
}

fn target(table: &str) -> Target {
    Target {
        namespace: vec!["db".into()],
        table: table.into(),
    }
}

fn spec(partition: &[FieldTransform]) -> NewTableSpec {
    let rows = StructType::new(vec![
        StructField::new("id", DataType::Long, true),
        StructField::new("name", DataType::String, true),
    ]);
    let rules = Rules {
        case_sensitive: false,
        max_columns: 10,
    };
    let columns = created(&rows, rules).unwrap_or_else(|_| panic!("fits"));
    let schema = new_schema(&columns).unwrap();
    NewTableSpec {
        partition: new_spec("t", &schema, partition, false).unwrap(),
        schema,
        properties: HashMap::from([("k".to_owned(), "v".to_owned())]),
    }
}

#[test]
fn the_request_is_the_create_table_body_of_the_specification() {
    let body = request("t", &spec(&partition_by::parse("bucket(4, id)").unwrap())).unwrap();
    assert_eq!(body["name"], json!("t"));
    assert_eq!(body["stage-create"], json!(false));
    assert_eq!(body["properties"], json!({"k": "v"}));
    assert_eq!(body["schema"]["type"], json!("struct"));
    assert_eq!(body["schema"]["fields"][0]["name"], json!("id"));
    assert_eq!(body["schema"]["fields"][1]["type"], json!("string"));
    assert_eq!(body["partition-spec"]["spec-id"], json!(0));
    let field = &body["partition-spec"]["fields"][0];
    assert_eq!(field["transform"], json!("bucket[4]"));
    assert_eq!(field["source-id"], body["schema"]["fields"][0]["id"]);

    let body = request("t", &spec(&[])).unwrap();
    assert_eq!(
        body["partition-spec"],
        json!({"spec-id": 0, "fields": []}),
        "an unpartitioned table"
    );
}

fn rules(required: Option<(&str, &str)>) -> LoadRules {
    LoadRules {
        required: required.map(|(k, v)| (k.to_owned(), v.to_owned())),
        dialect: ReadDialect::Current,
        branch: WriteBranchRequest::default(),
    }
}

#[test]
fn a_view_is_no_table_and_outcomes_are_passed_on() {
    let catalog = SinkCatalog::new(
        Arc::new(Fixed {
            table: || Ok(NamedTable::Missing),
        }),
        None,
        rules(None),
    );
    block_on(async {
        let view = catalog.open(&target("v")).await;
        assert!(matches!(view, Ok(Opened::View)));
        let missing = catalog.open(&target("no")).await;
        assert!(matches!(missing, Ok(Opened::Missing)));
        assert!(catalog.load(&target("v")).await.unwrap().is_none());
        assert!(catalog.load(&target("no")).await.unwrap().is_none());
        let created = catalog.create_table(&target("t"), &spec(&[])).await;
        assert_eq!(created.unwrap(), Created::Unknown("timed out".into()));
        let created = catalog.create_namespace(&["db".to_owned()]).await;
        assert_eq!(created.unwrap(), Created::Exists);
    });
}

#[cfg(feature = "testing")]
#[test]
fn a_table_without_a_commit_endpoint_is_refused() {
    use krishiv_common::config::Config;
    use krishiv_common::error::ErrorClass;

    use super::super::super::testing::{LocalIo, write_table};
    use crate::{IcebergMetadata, StorageRegistration};

    let read_only = || {
        let dir = tempfile::tempdir().unwrap();
        let written = write_table(dir.path()).unwrap();
        let io = LocalIo::new(dir.path()).unwrap();
        Ok(NamedTable::Table(Box::new(IcebergTable::from_metadata(
            &StorageRegistration::new(io.io(), io.paths()),
            &IcebergMetadata::from_json(written.metadata)?,
            &written.metadata_location,
            &["db".to_owned()],
            "t",
            &Config::new(),
        )?)))
    };
    let catalog = SinkCatalog::new(Arc::new(Fixed { table: read_only }), None, rules(None));
    let errors = [
        block_on(catalog.open(&target("t"))).err().unwrap(),
        block_on(catalog.load(&target("t"))).err().unwrap(),
    ];
    for e in errors {
        assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
        assert!(e.to_string().contains("read-only"), "{e}");
    }
}
