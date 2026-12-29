// SPDX-License-Identifier: Apache-2.0
//! [`GluePointerStore`] and the `TableInput` it sends (IF-2 PR 4), against Iceberg 1.12.0's
//! `IcebergToGlueConverter` and `GlueTableOperations`: the type strings, the columns of an evolved table, the
//! parameters and description, and every answer of the swap from a stateful fake Glue server ([`FakeGlue`], shared
//! with the end-to-end tests).

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use krishiv_common::error::ErrorClass;
use krishiv_common::secret::SecretString;
use krishiv_connectors_iceberg::pointer_store::spec::{
    ListType, MapType, NestedField, PrimitiveType, StructType, TableMetadata, Type,
};
use krishiv_connectors_iceberg::{Pointer, PointerStore, Proposed, SwapOutcome};
use serde_json::{Map, Value, json};
use url::Url;

use super::glue_commit::{GluePointerStore, GlueWriteSettings, glue_type, table_input};
use crate::declared::table::EmbeddedLocations;
use crate::glue::{GlueCatalog, GlueConfig, GlueTableValue};
use crate::http_test_server::{Reply, Server, serve};
use crate::location::RemoteLocationPolicy;

/// A scripted answer to the next `UpdateTable`.
#[derive(Debug, Clone)]
pub(super) enum Fault {
    /// An error answer with this status and error type; nothing applied.
    Refuse(u16, &'static str),
    /// Applied, then a 500 instead of the answer.
    LoseAfterApply,
}

/// What the fake holds: one table, its version, the bodies of the updates it was sent.
#[derive(Debug, Default)]
pub(super) struct GlueState {
    pub(super) table: Map<String, Value>,
    pub(super) version: u64,
    pub(super) updates: Vec<Value>,
    pub(super) gets: usize,
    pub(super) faults: VecDeque<Fault>,
    /// `GetTable` leaves `VersionId` out.
    pub(super) hide_version: bool,
}

/// A Glue server holding `db.t`: `GetTable` answers it with its `VersionId`; `UpdateTable` checks the
/// `VersionId` as Glue does (`ConcurrentModificationException`) and replaces the table with the `TableInput`.
pub(super) struct FakeGlue {
    pub(super) server: Server,
    state: Arc<Mutex<GlueState>>,
}

fn error(status: u16, code: &str) -> Reply {
    Reply::Json(
        status,
        format!(r#"{{"__type": "com.amazonaws.glue#{code}", "Message": "no"}}"#),
    )
}

impl FakeGlue {
    pub(super) fn start(table: Map<String, Value>) -> Self {
        let state = Arc::new(Mutex::new(GlueState {
            table,
            version: 1,
            ..GlueState::default()
        }));
        let shared = Arc::clone(&state);
        let server = serve(move |r| {
            let target = r
                .header("x-amz-target")
                .and_then(|t| t.strip_prefix("AWSGlue."))
                .unwrap_or("")
                .to_owned();
            let body: Value = serde_json::from_str(&r.body).unwrap_or(Value::Null);
            let mut s = shared.lock().unwrap();
            match target.as_str() {
                "GetTable" if s.table.is_empty() => error(400, "EntityNotFoundException"),
                "GetTable" if body["Name"] == "t" && body["DatabaseName"] == "db" => {
                    s.gets += 1;
                    let mut t = s.table.clone();
                    if !s.hide_version {
                        t.insert("VersionId".to_owned(), json!(s.version.to_string()));
                    }
                    Reply::Json(200, json!({ "Table": t }).to_string())
                }
                "CreateTable" => {
                    if let Some(Fault::Refuse(status, code)) = s.faults.pop_front() {
                        return error(status, code);
                    }
                    error(400, "AlreadyExistsException")
                }
                "UpdateTable" => {
                    s.updates.push(body.clone());
                    if let Some(Fault::Refuse(status, code)) = s.faults.front().cloned() {
                        s.faults.pop_front();
                        return error(status, code);
                    }
                    if body["VersionId"] != json!(s.version.to_string()) {
                        return error(400, "ConcurrentModificationException");
                    }
                    let mut t = body["TableInput"].as_object().unwrap().clone();
                    t.insert("DatabaseName".to_owned(), json!("db"));
                    s.table = t;
                    s.version += 1;
                    if matches!(s.faults.front(), Some(Fault::LoseAfterApply)) {
                        s.faults.pop_front();
                        return error(500, "InternalServiceException");
                    }
                    Reply::Json(200, "{}".to_owned())
                }
                _ => error(400, "EntityNotFoundException"),
            }
        });
        Self { server, state }
    }

    pub(super) fn state(&self) -> MutexGuard<'_, GlueState> {
        self.state.lock().unwrap()
    }

    /// `Parameters` of the table as held.
    pub(super) fn parameter(&self, key: &str) -> Option<String> {
        self.state().table["Parameters"][key]
            .as_str()
            .map(str::to_owned)
    }
}

/// A Glue table entry for the Iceberg table at `metadata_location`, as Iceberg's `GlueCatalog` creates it.
pub(super) fn iceberg_entry(metadata_location: &str, extra: &Value) -> Map<String, Value> {
    let mut t = json!({
        "Name": "t",
        "DatabaseName": "db",
        "TableType": "EXTERNAL_TABLE",
        "Owner": "someone",
        "StorageDescriptor": {"Columns": [], "Location": "file:///unused"},
        "Parameters": {"table_type": "ICEBERG", "metadata_location": metadata_location},
    });
    if let (Some(t), Some(extra)) = (t.as_object_mut(), extra.as_object()) {
        for (k, v) in extra {
            t.insert(k.clone(), v.clone());
        }
    }
    t.as_object().unwrap().clone()
}

fn metadata_text(version: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/iceberg-hms/spark-4.1/metadata")
        .join(format!("t-{version}.metadata.json"));
    std::fs::read_to_string(path).unwrap()
}

fn metadata(version: &str) -> TableMetadata {
    serde_json::from_str(&metadata_text(version)).unwrap()
}

/// `t-00001` evolved: schema 1 (current) keeps `id` (with a doc) and `ts`, renames `name` to `title`, adds `extra`; schema
/// 0 is the old one. Properties name a description and two write locations.
fn evolved() -> TableMetadata {
    let mut m: Value = serde_json::from_str(&metadata_text("00001")).unwrap();
    let old = m["schemas"][0].clone();
    let mut new = old.clone();
    new["schema-id"] = json!(1);
    new["fields"] = json!([
        {"id": 1, "name": "id", "required": false, "type": "long", "doc": "the key"},
        {"id": 2, "name": "title", "required": true, "type": "string"},
        {"id": 3, "name": "ts", "required": false, "type": "timestamptz"},
        {"id": 100, "name": "extra", "required": false, "type": "uuid"},
    ]);
    // The schema list in id order is not assumed: the new one first.
    m["schemas"] = json!([new, old]);
    m["current-schema-id"] = json!(1);
    m["last-column-id"] = json!(100);
    let props = m["properties"].as_object_mut().unwrap();
    props.insert("comment".to_owned(), json!("a table"));
    props.insert("write.metadata.path".to_owned(), json!("s3://b/meta"));
    props.insert("write.data.path".to_owned(), json!("s3://b/data"));
    serde_json::from_value(m).unwrap()
}

fn p(t: PrimitiveType) -> Type {
    Type::Primitive(t)
}

#[test]
fn glue_types_follow_iceberg_to_glue_converter() {
    for (t, want) in [
        (PrimitiveType::Boolean, "boolean"),
        (PrimitiveType::Int, "int"),
        (PrimitiveType::Long, "bigint"),
        (PrimitiveType::Float, "float"),
        (PrimitiveType::Double, "double"),
        (PrimitiveType::Date, "date"),
        (PrimitiveType::Time, "string"),
        (PrimitiveType::String, "string"),
        (PrimitiveType::Uuid, "string"),
        (PrimitiveType::Timestamp, "timestamp"),
        (PrimitiveType::Timestamptz, "timestamp"),
        (PrimitiveType::TimestampNs, "timestamp_nano"),
        (PrimitiveType::TimestamptzNs, "timestamp_nano"),
        (PrimitiveType::Fixed(16), "binary"),
        (PrimitiveType::Binary, "binary"),
        (
            PrimitiveType::Decimal {
                precision: 10,
                scale: 2,
            },
            "decimal(10,2)",
        ),
    ] {
        assert_eq!(glue_type(&Type::Primitive(t)), want);
    }
    let nested = Type::Struct(StructType::new(vec![
        Arc::new(NestedField::optional(
            1,
            "a",
            Type::List(ListType::new(Arc::new(NestedField::required(
                2,
                "element",
                p(PrimitiveType::Int),
            )))),
        )),
        Arc::new(NestedField::optional(
            3,
            "m",
            Type::Map(MapType::new(
                Arc::new(NestedField::required(4, "key", p(PrimitiveType::String))),
                Arc::new(NestedField::optional(5, "value", p(PrimitiveType::Long))),
            )),
        )),
    ]));
    assert_eq!(
        glue_type(&nested),
        "struct<a:array<int>,m:map<string,bigint>>"
    );
}

/// The existing table: `title` and `name` carry comments a person set in Glue; `Description` is replaced by the
/// `comment` property.
fn existing() -> GlueTableValue {
    let mut t = iceberg_entry(
        "s3://old.metadata.json",
        &json!({
            "Description": "old description",
            "VersionId": "7",
            "StorageDescriptor": {"Columns": [
                {"Name": "title", "Type": "string", "Comment": "set in Glue"},
                {"Name": "name", "Type": "string", "Comment": "older"},
                {"Name": "title", "Type": "string", "Comment": "second, ignored"},
            ]},
        }),
    );
    t.get_mut("Parameters")
        .unwrap()
        .as_object_mut()
        .unwrap()
        .insert("owner_tag".to_owned(), json!("kept"));
    GlueTableValue { table: t }
}

#[test]
fn the_table_input_is_the_one_iceberg_sends() {
    let (new, base) = (evolved(), metadata("00000"));
    let input = table_input(
        "t",
        &existing(),
        &Proposed::new("s3://new.metadata.json", &new, &base),
        "s3://old.metadata.json",
    );
    assert_eq!(input["Name"], "t");
    assert_eq!(input["TableType"], "EXTERNAL_TABLE");
    assert_eq!(input["Description"], "a table");
    assert!(
        input.get("Owner").is_none(),
        "TableInput carries only Java's fields"
    );
    assert_eq!(
        input["Parameters"],
        json!({
            "table_type": "ICEBERG",
            "metadata_location": "s3://new.metadata.json",
            "previous_metadata_location": "s3://old.metadata.json",
            "owner_tag": "kept",
            // Krishiv's own, beside Iceberg's: how a create with a lost reply knows its entry again.
            "uuid": new.uuid().to_string(),
        })
    );
    let sd = &input["StorageDescriptor"];
    assert_eq!(sd["Location"], new.location());
    assert_eq!(
        sd["AdditionalLocations"],
        json!(["s3://b/data", "s3://b/meta"])
    );
    let cols = sd["Columns"].as_array().unwrap();
    let col = |i: usize| (cols[i]["Name"].as_str().unwrap(), &cols[i]);
    // The current schema first, then the old schema's columns not already named.
    let names: Vec<&str> = (0..cols.len()).map(|i| col(i).0).collect();
    assert_eq!(&names[..6], ["id", "title", "ts", "extra", "name", "ntz"]);
    assert_eq!(names.len(), 16);
    assert_eq!(names.iter().filter(|n| **n == "id").count(), 1);
    assert_eq!(
        cols[0],
        json!({"Name": "id", "Type": "bigint", "Comment": "the key", "Parameters": {
            "iceberg.field.id": "1", "iceberg.field.optional": "true", "iceberg.field.current": "true"}})
    );
    assert_eq!(cols[1]["Comment"], "set in Glue");
    assert_eq!(cols[1]["Parameters"]["iceberg.field.optional"], "false");
    assert_eq!(cols[2]["Type"], "timestamp");
    assert_eq!(cols[3]["Type"], "string");
    assert!(cols[3].get("Comment").is_none());
    assert_eq!(cols[4]["Comment"], "older");
    assert_eq!(cols[4]["Parameters"]["iceberg.field.current"], "false");
}

#[test]
fn without_a_comment_property_the_description_is_kept() {
    let (new, base) = (metadata("00001"), metadata("00000"));
    let input = table_input(
        "t",
        &existing(),
        &Proposed::new("s3://n", &new, &base),
        "s3://o",
    );
    assert_eq!(input["Description"], "old description");
    assert_eq!(input["StorageDescriptor"]["AdditionalLocations"], json!([]));
    let mut bare = existing();
    bare.table.remove("Description");
    let input = table_input("t", &bare, &Proposed::new("s3://n", &new, &base), "");
    assert!(input.get("Description").is_none());
    assert!(
        input["Parameters"]
            .get("previous_metadata_location")
            .is_none()
    );
}

const BASE: &str = "file:/warehouse/db1.db/t/metadata/00000.metadata.json";
const NEW: &str = "file:/warehouse/db1.db/t/metadata/00001.metadata.json";

struct Rig {
    fake: FakeGlue,
    store: GluePointerStore,
    swapped: Arc<AtomicUsize>,
}

fn rig(skip_archive: bool) -> Rig {
    let fake = FakeGlue::start(iceberg_entry(BASE, &json!({})));
    let mut c = GlueConfig::new("eu-west-1", "AKIDEXAMPLE", SecretString::new("secret")).unwrap();
    c.endpoint = Url::parse(&fake.server.base).unwrap();
    c.allow_http = true;
    let catalog = GlueCatalog::new("glue", c, Arc::new(RemoteLocationPolicy::default())).unwrap();
    let swapped = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&swapped);
    let store = GluePointerStore::new(
        catalog,
        "db".to_owned(),
        "t".to_owned(),
        "`glue`.`db`.`t`".to_owned(),
        Arc::new(GlueWriteSettings { skip_archive }),
        Arc::new(EmbeddedLocations::default()),
        Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }),
    );
    Rig {
        fake,
        store,
        swapped,
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn swap(r: &Rig, base: &str) -> SwapOutcome {
    let (new, old) = (metadata("00001"), metadata("00000"));
    runtime().block_on(
        r.store
            .swap(&Pointer::new(base, None), Proposed::new(NEW, &new, &old)),
    )
}

#[test]
fn a_swap_updates_the_table_at_its_version() {
    let r = rig(true);
    assert_eq!(
        runtime().block_on(r.store.current()).unwrap().location,
        BASE
    );
    assert!(matches!(swap(&r, BASE), SwapOutcome::Swapped));
    assert_eq!(r.swapped.load(Ordering::SeqCst), 1);
    assert_eq!(r.fake.parameter("metadata_location").unwrap(), NEW);
    assert_eq!(
        r.fake.parameter("previous_metadata_location").unwrap(),
        BASE
    );
    let s = r.fake.state();
    assert_eq!(s.updates.len(), 1);
    assert_eq!(s.updates[0]["VersionId"], "1");
    assert_eq!(s.updates[0]["SkipArchive"], true);
    assert_eq!(s.updates[0]["DatabaseName"], "db");
    assert_eq!(s.version, 2);
}

#[test]
fn skip_archive_is_the_option() {
    let r = rig(false);
    assert!(matches!(swap(&r, BASE), SwapOutcome::Swapped));
    assert_eq!(r.fake.state().updates[0]["SkipArchive"], false);
}

#[test]
fn a_moved_pointer_is_a_conflict_and_nothing_is_sent() {
    let r = rig(true);
    assert!(matches!(swap(&r, "s3://other"), SwapOutcome::Conflict));
    assert!(r.fake.state().updates.is_empty());
    assert_eq!(r.swapped.load(Ordering::SeqCst), 0);
}

/// The name holds another table: only a refusal for the name says that nothing was created. After an answer that
/// says nothing, that entry may be this table after two commits, so the new metadata file must stay.
#[test]
fn a_create_over_another_entry_is_a_conflict_only_if_refused_for_the_name() {
    let r = rig(true);
    let new = metadata("00001");
    let create = || {
        runtime().block_on(krishiv_connectors_iceberg::TableCreator::create(
            &r.store, NEW, &new,
        ))
    };
    assert!(matches!(create(), SwapOutcome::Conflict));
    r.fake
        .state()
        .faults
        .push_back(Fault::Refuse(500, "InternalServiceException"));
    assert!(matches!(create(), SwapOutcome::Unknown(_)));
}

#[test]
fn a_moved_version_is_a_conflict() {
    let r = rig(true);
    r.fake
        .state()
        .faults
        .push_back(Fault::Refuse(400, "ConcurrentModificationException"));
    assert!(matches!(swap(&r, BASE), SwapOutcome::Conflict));
    assert_eq!(r.fake.parameter("metadata_location").unwrap(), BASE);
}

#[test]
fn a_table_without_a_version_id_is_refused_before_anything_is_sent() {
    let r = rig(true);
    r.fake.state().hide_version = true;
    match swap(&r, BASE) {
        SwapOutcome::Failed(e) => assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure),
        other => panic!("{other:?}"),
    }
    assert!(r.fake.state().updates.is_empty());
    assert_eq!(r.swapped.load(Ordering::SeqCst), 0);
}

#[test]
fn another_refusal_fails_and_a_server_error_is_unknown() {
    let r = rig(true);
    r.fake
        .state()
        .faults
        .push_back(Fault::Refuse(400, "InvalidInputException"));
    match swap(&r, BASE) {
        SwapOutcome::Failed(e) => assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure),
        other => panic!("{other:?}"),
    }
    assert_eq!(r.swapped.load(Ordering::SeqCst), 0);
    r.fake
        .state()
        .faults
        .push_back(Fault::Refuse(500, "InternalServiceException"));
    assert!(matches!(swap(&r, BASE), SwapOutcome::Unknown(_)));
    assert_eq!(r.swapped.load(Ordering::SeqCst), 1);
    r.fake.state().faults.push_back(Fault::LoseAfterApply);
    assert!(matches!(swap(&r, BASE), SwapOutcome::Unknown(_)));
    assert_eq!(r.fake.parameter("metadata_location").unwrap(), NEW);
}

#[test]
fn current_refuses_a_table_that_is_not_iceberg_or_has_no_pointer() {
    let r = rig(true);
    r.fake.state().table["Parameters"] = json!({"table_type": "HIVE"});
    let e = runtime().block_on(r.store.current()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    r.fake.state().table["Parameters"] = json!({"table_type": "iceberg"});
    let e = runtime().block_on(r.store.current()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    // A table Glue no longer has.
    r.fake.state().table = Map::new();
    let e = runtime().block_on(r.store.current()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    assert!(matches!(swap(&r, BASE), SwapOutcome::Failed(_)));
    assert!(r.fake.state().updates.is_empty());
}

/// The location rules of the read path hold on the commit path: a pointer the metastore moved to a
/// location the catalog refuses is not read, and nothing is written there.
#[test]
fn current_refuses_a_location_the_policy_refuses() {
    let mut r = rig(true);
    r.store = r
        .store
        .clone()
        .with_policy(Arc::new(RemoteLocationPolicy::default()));
    for bad in [
        "file:///etc/krishiv/secret.metadata.json",
        "s3://user:pw@bucket/t/metadata/00000-a.metadata.json",
        "s3://bucket/t/../../other/metadata/00000-a.metadata.json",
        "gopher://h/x.metadata.json",
    ] {
        r.fake.state().table["Parameters"] =
            json!({"table_type": "ICEBERG", "metadata_location": bad});
        let e = runtime().block_on(r.store.current()).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogLocationRefused,
            "{bad}: {e}"
        );
    }
}

/// A refused location names the declared catalog as written, not the quoted relation's first segment.
#[test]
fn a_refused_location_names_the_catalog() {
    let r = rig(true);
    let e = r
        .store
        .check_location("s3://b/../x")
        .unwrap_err()
        .to_string();
    assert!(e.contains("glue"), "{e}");
    assert!(!e.contains("`glue`.`glue`"), "{e}");
}
