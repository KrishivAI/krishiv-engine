// SPDX-License-Identifier: Apache-2.0
//! The Hive side of an Iceberg commit (`hive_commit.rs`) against Spark's own goldens and a stateful fake metastore:
//! the parameters and columns Spark 4.1 + Iceberg 1.12.0 left in a Hive 2.3.10 metastore after a create, an
//! append, an overwrite and a property change (`tests/fixtures/iceberg-hms/spark-4.1/`), replayed from Spark's own
//! metadata files; both swap modes; the lock's waits, timeout and heartbeat; every answer of the alter.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use krishiv_common::error::ErrorClass;
use krishiv_connectors_iceberg::pointer_store::spec::{
    ListType, MapType, NestedField, PrimitiveType, StructType, TableMetadata, Type,
};
use krishiv_connectors_iceberg::{Pointer, PointerStore, Proposed, SwapOutcome};
use thrift::protocol::TType;

use super::hive_commit::{
    HmsPointerStore, HmsWriteSettings, altered_table, hive_type, lock_mode, storage_descriptor,
    table_parameters,
};
use crate::declared::table::EmbeddedLocations;
use crate::hive::catalog::HiveCatalog;
use crate::hive::client::HmsConfig;
use crate::hive::fake_metastore::{AlterFault, FakeMetastore, State, iceberg_table};
use crate::hive::value::TValue;
use crate::location::RemoteLocationPolicy;

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg-hms/spark-4.1")
}

fn golden(step: &str) -> serde_json::Value {
    let text =
        std::fs::read_to_string(fixtures().join("hms").join(format!("{step}.json"))).unwrap();
    serde_json::from_str(&text).unwrap()
}

fn params(step: &str) -> BTreeMap<String, String> {
    serde_json::from_value(golden(step)["parameters"].clone()).unwrap()
}

fn metadata(version: &str) -> TableMetadata {
    let text = std::fs::read_to_string(
        fixtures()
            .join("metadata")
            .join(format!("t-{version}.metadata.json")),
    )
    .unwrap();
    serde_json::from_str(&text).unwrap()
}

/// Each of Spark's commits on `t`, replayed: the parameters Krishiv computes from the metastore's parameters
/// before and Spark's metadata files are the ones Spark left (the server's `transient_lastDdlTime` aside; the
/// snapshot summary compared as a map, as its key order is not kept).
#[test]
fn table_parameters_are_the_ones_spark_left() {
    let settings = HmsWriteSettings::default();
    for (before, after, base, new) in [
        ("01-create", "02-append", "00000", "00001"),
        ("02-append", "03-overwrite", "00001", "00002"),
        ("03-overwrite", "04-setprop", "00002", "00003"),
    ] {
        let (was, want) = (params(before), params(after));
        let got = table_parameters(
            was.clone(),
            &want["metadata_location"],
            &metadata(new),
            Some(&metadata(base)),
            Some(&was["metadata_location"]),
            &settings,
        );
        let keys = |m: &BTreeMap<String, String>| {
            m.keys()
                .filter(|k| *k != "transient_lastDdlTime")
                .cloned()
                .collect::<Vec<_>>()
        };
        assert_eq!(keys(&got), keys(&want), "{after}");
        for (k, v) in &want {
            match k.as_str() {
                "transient_lastDdlTime" => {}
                "current-snapshot-summary" => {
                    let parse = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
                    assert_eq!(parse(&got[k]), parse(v), "{after} {k}");
                }
                _ => assert_eq!(&got[k], v, "{after} {k}"),
            }
        }
    }
}

/// The storage descriptor of Spark's create: every column's Hive type and comment, both timestamps as `timestamp`.
#[test]
fn the_storage_descriptor_is_the_one_spark_wrote() {
    let sd = storage_descriptor(&metadata("00000"), false).unwrap();
    let want = &golden("01-create")["sd"];
    let Some(TValue::List(_, cols)) = sd.field(1) else {
        panic!("{sd:?}")
    };
    let got: Vec<serde_json::Value> = cols
        .iter()
        .map(|c| {
            serde_json::json!([
                c.field(1).and_then(TValue::as_str),
                c.field(2).and_then(TValue::as_str),
                c.field(3).and_then(TValue::as_str),
            ])
        })
        .collect();
    assert_eq!(serde_json::Value::Array(got), want["cols"]);
    let text = |id| sd.field(id).and_then(TValue::as_str).unwrap().to_owned();
    assert_eq!(text(2), want["location"].as_str().unwrap());
    assert_eq!(text(3), want["inputFormat"].as_str().unwrap());
    assert_eq!(text(4), want["outputFormat"].as_str().unwrap());
    assert_eq!(sd.field(5), Some(&TValue::Bool(false)));
    assert_eq!(sd.field(6), Some(&TValue::I32(0)));
    let serde = sd.field(7).unwrap();
    assert_eq!(
        serde.field(2).and_then(TValue::as_str),
        want["serdeLib"].as_str()
    );
    // With `engine.hive.enabled`, Iceberg's own Hive classes.
    let hive = storage_descriptor(&metadata("00000"), true).unwrap();
    assert!(
        hive.field(3)
            .and_then(TValue::as_str)
            .unwrap()
            .ends_with("HiveIcebergInputFormat")
    );
}

fn field(id: i32, name: &str, t: Type) -> Arc<NestedField> {
    Arc::new(NestedField::optional(id, name, t))
}

#[test]
fn hive_types_follow_hive_schema_util() {
    let p = |t| Type::Primitive(t);
    for (t, want) in [
        (p(PrimitiveType::Time), "string"),
        (p(PrimitiveType::Uuid), "string"),
        (p(PrimitiveType::Fixed(16)), "binary"),
        (p(PrimitiveType::Timestamptz), "timestamp"),
        (
            Type::List(ListType::new(field(2, "element", p(PrimitiveType::Int)))),
            "array<int>",
        ),
        (
            Type::Map(MapType::new(
                Arc::new(NestedField::required(3, "key", p(PrimitiveType::String))),
                field(4, "value", p(PrimitiveType::Long)),
            )),
            "map<string,bigint>",
        ),
        (
            Type::Struct(StructType::new(vec![
                field(5, "a", p(PrimitiveType::Boolean)),
                field(
                    6,
                    "b",
                    Type::Struct(StructType::new(vec![field(7, "c", p(PrimitiveType::Date))])),
                ),
            ])),
            "struct<a:boolean,b:struct<c:date>>",
        ),
    ] {
        assert_eq!(hive_type(&t).unwrap(), want);
    }
    // Java throws for nanosecond timestamps: the commit fails before anything is sent.
    assert!(hive_type(&p(PrimitiveType::TimestampNs)).is_err());
    assert!(
        hive_type(&Type::List(ListType::new(field(
            8,
            "element",
            p(PrimitiveType::TimestamptzNs)
        ))))
        .is_err()
    );
}

#[test]
fn the_lock_mode_is_the_base_table_property_else_the_catalog_option() {
    let mut settings = HmsWriteSettings::default();
    let base = metadata("00000");
    assert!(lock_mode(&base, &settings));
    settings.lock_enabled = false;
    assert!(!lock_mode(&base, &settings));
    let text = std::fs::read_to_string(fixtures().join("metadata/t-00000.metadata.json"))
        .unwrap()
        .replace(
            "\"properties\":{",
            "\"properties\":{\"engine.hive.lock-enabled\":\"TRUE\",",
        );
    let locked: TableMetadata = serde_json::from_str(&text).unwrap();
    assert!(lock_mode(&locked, &settings), "{:?}", locked.properties());
}

/// Fast lock polling for tests.
fn settings(lock: bool) -> HmsWriteSettings {
    HmsWriteSettings {
        lock_enabled: lock,
        lock_timeout: Duration::from_millis(300),
        lock_check_min: Duration::from_millis(1),
        lock_check_max: Duration::from_millis(5),
        user: "etl".to_owned(),
        hostname: "worker-1".to_owned(),
        ..HmsWriteSettings::default()
    }
}

const BASE: &str =
    "file:/warehouse/db1.db/t/metadata/00000-0b787ea3-f064-46bf-bb47-a6cf747b86a5.metadata.json";
const NEW: &str =
    "file:/warehouse/db1.db/t/metadata/00001-dc834494-e94b-4cab-adbd-80c011ef29df.metadata.json";

struct Rig {
    fake: FakeMetastore,
    store: HmsPointerStore,
    swapped: Arc<AtomicUsize>,
}

fn rig(state: State, settings: HmsWriteSettings) -> Rig {
    let mut state = state;
    state.tables.insert(
        ("db1".to_owned(), "t".to_owned()),
        iceberg_table("db1", "t", BASE, "file:/warehouse/db1.db/t"),
    );
    rig_on(FakeMetastore::start(state), settings)
}

fn rig_on(fake: FakeMetastore, settings: HmsWriteSettings) -> Rig {
    let mut config = HmsConfig::new(fake.address.clone());
    config.request_timeout = Duration::from_secs(5);
    let catalog = HiveCatalog::new(
        "hms",
        config,
        1000,
        Arc::new(RemoteLocationPolicy::default()),
    );
    let swapped = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&swapped);
    let store = HmsPointerStore::new(
        catalog,
        "db1".to_owned(),
        "t".to_owned(),
        "`hms`.`db1`.`t`".to_owned(),
        Arc::new(settings),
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

#[test]
fn a_create_over_another_table_is_a_conflict() {
    let mut state = State::default();
    state
        .databases
        .insert("db1".to_owned(), TValue::Struct(Vec::new()));
    let r = rig(state, settings(false));
    let new = metadata("00001");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let outcome = runtime.block_on(krishiv_connectors_iceberg::TableCreator::create(
        &r.store, NEW, &new,
    ));
    assert!(matches!(outcome, SwapOutcome::Conflict), "{outcome:?}");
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

fn calls(r: &Rig, method: &str) -> usize {
    r.fake.state().calls.iter().filter(|c| *c == method).count()
}

/// Lock mode: lock, read, alter, unlock; the table that goes back keeps the fields a typed read drops, and its
/// parameters are Spark's.
#[test]
fn a_locked_swap_moves_the_pointer_and_keeps_every_other_field() {
    let r = rig(State::default(), settings(true));
    assert!(matches!(swap(&r, BASE), SwapOutcome::Swapped));
    assert_eq!(r.swapped.load(Ordering::SeqCst), 1);
    let s = r.fake.state();
    assert_eq!(
        s.calls,
        [
            "lock",
            "get_table",
            "alter_table_with_environment_context",
            "unlock"
        ]
    );
    let table = &s.tables[&("db1".to_owned(), "t".to_owned())];
    for (id, want) in [
        (17, TValue::string("hive")),
        (18, TValue::I32(1)),
        (19, TValue::I64(-1)),
        (12, TValue::string("EXTERNAL_TABLE")),
        (3, TValue::string("spark")),
    ] {
        assert_eq!(table.field(id), Some(&want), "field {id}");
    }
    let p = table.field(9).and_then(TValue::as_string_map).unwrap();
    assert_eq!(p["metadata_location"], NEW);
    assert_eq!(p["previous_metadata_location"], BASE);
    assert_eq!(p["numRows"], "2");
    assert_eq!(p["DO_NOT_UPDATE_STATS"], "true");
    assert_eq!(p["EXTERNAL"], "TRUE");
    assert_eq!(
        s.environments,
        [BTreeMap::from([(
            "DO_NOT_UPDATE_STATS".to_owned(),
            "true".to_owned()
        )])]
    );
    // EXCLUSIVE, TABLE, db1.t, the caller and an agent of Krishiv's.
    let request = &s.lock_requests[0];
    let Some(TValue::List(TType::Struct, components)) = request.field(1) else {
        panic!("{request:?}")
    };
    assert_eq!(components[0].field(1), Some(&TValue::I32(3)));
    assert_eq!(components[0].field(2), Some(&TValue::I32(2)));
    assert_eq!(components[0].field(4).and_then(TValue::as_str), Some("t"));
    assert_eq!(request.field(3).and_then(TValue::as_str), Some("etl"));
    assert_eq!(request.field(4).and_then(TValue::as_str), Some("worker-1"));
    assert!(
        request
            .field(5)
            .and_then(TValue::as_str)
            .unwrap()
            .starts_with("Krishiv-")
    );
    assert!(s.held.is_empty());
}

#[test]
fn a_waiting_lock_is_polled_until_granted() {
    let r = rig(
        State {
            lock_waits: 3,
            ..State::default()
        },
        settings(true),
    );
    assert!(matches!(swap(&r, BASE), SwapOutcome::Swapped));
    assert_eq!(calls(&r, "check_lock"), 3);
}

/// A lock not granted in time is a conflict: nothing was sent, and the lock request is released.
#[test]
fn a_lock_not_granted_in_time_is_a_conflict() {
    let r = rig(
        State {
            lock_waits: usize::MAX,
            ..State::default()
        },
        settings(true),
    );
    assert!(matches!(swap(&r, BASE), SwapOutcome::Conflict));
    assert_eq!(calls(&r, "alter_table_with_environment_context"), 0);
    assert_eq!(r.fake.state().unlocked.len(), 1);
    assert_eq!(r.swapped.load(Ordering::SeqCst), 0);
}

/// A swap future dropped while the lock is awaited stops the blocking task: it releases the lock and sends no alter.
#[test]
fn a_dropped_swap_stops_before_the_alter() {
    let mut s = settings(true);
    s.lock_timeout = Duration::from_secs(20);
    let r = rig(
        State {
            lock_waits: usize::MAX,
            ..State::default()
        },
        s,
    );
    let (new, old) = (metadata("00001"), metadata("00000"));
    let rt = runtime();
    let timed_out = rt.block_on(async {
        tokio::time::timeout(
            Duration::from_millis(100),
            r.store
                .swap(&Pointer::new(BASE, None), Proposed::new(NEW, &new, &old)),
        )
        .await
    });
    assert!(timed_out.is_err(), "the swap should still be waiting");
    let deadline = Instant::now() + Duration::from_secs(5);
    while r.fake.state().unlocked.is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(r.fake.state().unlocked.len(), 1, "the lock is released");
    assert_eq!(calls(&r, "alter_table_with_environment_context"), 0);
}

/// Another writer moved the pointer: a conflict found before the alter, the lock released.
#[test]
fn a_moved_pointer_is_a_conflict_before_the_alter() {
    let r = rig(State::default(), settings(true));
    assert!(matches!(swap(&r, NEW), SwapOutcome::Conflict));
    assert_eq!(calls(&r, "alter_table_with_environment_context"), 0);
    assert_eq!(calls(&r, "unlock"), 1);
}

/// No-lock mode on Hive 4: the alter carries the expected pointer and the metastore refuses a moved one, a
/// conflict; with the pointer where it was read, it lands.
#[test]
fn a_no_lock_swap_asks_hive_4_to_check_the_pointer() {
    let r = rig(
        State {
            hive4: true,
            ..State::default()
        },
        settings(false),
    );
    assert!(matches!(swap(&r, BASE), SwapOutcome::Swapped));
    {
        let s = r.fake.state();
        assert_eq!(
            calls_of(&s),
            ["get_table", "alter_table_with_environment_context"]
        );
        let env = &s.environments[0];
        assert_eq!(env["expected_parameter_key"], "metadata_location");
        assert_eq!(env["expected_parameter_value"], BASE);
    }
    // Read stale (the pointer still at BASE), while the table moved on to NEW: Hive 4 refuses.
    let stale = iceberg_table("db1", "t", BASE, "file:/warehouse/db1.db/t");
    r.fake.state().get_table_answers.push_back(stale);
    assert!(matches!(swap(&r, BASE), SwapOutcome::Conflict));
}

fn calls_of(s: &State) -> Vec<&str> {
    s.calls.iter().map(String::as_str).collect()
}

/// After the alter was sent, an answer that says nothing is unknown: lost after it applied, lost before, or a
/// `MetaException`. The cached answer is dropped either way.
#[test]
fn an_alter_without_a_clear_answer_is_unknown() {
    for fault in [
        AlterFault::LoseAfterApply,
        AlterFault::LoseBeforeApply,
        AlterFault::Meta("boom".to_owned()),
    ] {
        let r = rig(
            State {
                alter_faults: [fault.clone()].into(),
                ..State::default()
            },
            settings(true),
        );
        assert!(
            matches!(swap(&r, BASE), SwapOutcome::Unknown(_)),
            "{fault:?}"
        );
        assert_eq!(r.swapped.load(Ordering::SeqCst), 1);
        // The lock is released on every path (on a new connection).
        assert_eq!(calls(&r, "unlock"), 1, "{fault:?}");
    }
}

#[test]
fn a_failed_heartbeat_stops_the_swap_before_the_alter() {
    let mut s = settings(true);
    s.heartbeat_interval = Duration::ZERO;
    let r = rig(
        State {
            heartbeat_refused: true,
            ..State::default()
        },
        s.clone(),
    );
    let SwapOutcome::Failed(e) = swap(&r, BASE) else {
        panic!()
    };
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    assert_eq!(calls(&r, "alter_table_with_environment_context"), 0);
    assert_eq!(calls(&r, "unlock"), 1);
    // A heartbeat the metastore takes lets the alter go.
    let r = rig(State::default(), s);
    assert!(matches!(swap(&r, BASE), SwapOutcome::Swapped));
    assert_eq!(calls(&r, "heartbeat"), 1);
}

#[test]
fn a_metastore_that_cannot_lock_fails_with_a_hint() {
    let r = rig(
        State {
            lock_error: Some("Internal error processing lock".to_owned()),
            ..State::default()
        },
        settings(true),
    );
    let SwapOutcome::Failed(e) = swap(&r, BASE) else {
        panic!()
    };
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    assert_eq!(calls(&r, "alter_table_with_environment_context"), 0);
}

#[test]
fn nothing_is_sent_for_an_encrypted_table() {
    let r = rig(State::default(), settings(true));
    let text = std::fs::read_to_string(fixtures().join("metadata/t-00001.metadata.json")).unwrap();
    let encrypted: TableMetadata = serde_json::from_str(&text.replace(
        "\"properties\":{",
        "\"properties\":{\"encryption.key-id\":\"k\",",
    ))
    .unwrap();
    let base = metadata("00000");
    let out = runtime().block_on(r.store.swap(
        &Pointer::new(BASE, None),
        Proposed::new(NEW, &encrypted, &base),
    ));
    assert!(matches!(out, SwapOutcome::Failed(_)), "{out:?}");
    assert!(r.fake.state().calls.is_empty());
}

#[test]
fn an_unreachable_metastore_fails_and_sends_nothing() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    drop(listener);
    let fake = FakeMetastore::start(State::default());
    let mut r = rig_on(fake, settings(false));
    let mut config = HmsConfig::new(address);
    config.request_timeout = Duration::from_millis(500);
    let catalog = HiveCatalog::new(
        "hms",
        config,
        1000,
        Arc::new(RemoteLocationPolicy::default()),
    );
    r.store = HmsPointerStore::new(
        catalog,
        "db1".to_owned(),
        "t".to_owned(),
        "`hms`.`db1`.`t`".to_owned(),
        Arc::new(settings(false)),
        Arc::new(EmbeddedLocations::default()),
        Arc::new(|| {}),
    );
    assert!(matches!(swap(&r, BASE), SwapOutcome::Failed(_)));
    assert!(runtime().block_on(r.store.current()).is_err());
}

/// The pointer: the table's `metadata_location`; a table that is not Iceberg, gone, or without a pointer is
/// refused.
#[test]
fn the_current_pointer_is_the_metadata_location() {
    let r = rig(State::default(), settings(true));
    let p = runtime().block_on(r.store.current()).unwrap();
    assert_eq!(p, Pointer::new(BASE, None));
    let mut hive = iceberg_table("db1", "t", BASE, "file:/w");
    hive.set_field(
        9,
        TValue::string_map(&BTreeMap::from([(
            "EXTERNAL".to_owned(),
            "TRUE".to_owned(),
        )])),
    );
    r.fake
        .state()
        .tables
        .insert(("db1".to_owned(), "t".to_owned()), hive);
    let e = runtime().block_on(r.store.current()).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    let mut empty = iceberg_table("db1", "t", "", "file:/w");
    empty.set_field(
        9,
        TValue::string_map(&BTreeMap::from([(
            "table_type".to_owned(),
            "iceberg".to_owned(),
        )])),
    );
    r.fake
        .state()
        .tables
        .insert(("db1".to_owned(), "t".to_owned()), empty);
    let e = runtime().block_on(r.store.current()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure, "{e}");
    r.fake.state().tables.clear();
    let e = runtime().block_on(r.store.current()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure, "{e}");
    // A swap of a table that is gone fails before anything is sent.
    assert!(matches!(swap(&r, BASE), SwapOutcome::Failed(_)));
    assert_eq!(calls(&r, "alter_table_with_environment_context"), 0);
}

/// `altered_table` over a table without parameters still writes Java's set.
#[test]
fn a_table_without_parameters_gets_them() {
    let mut bare = iceberg_table("db1", "t", BASE, "file:/w");
    if let TValue::Struct(fields) = &mut bare {
        fields.retain(|(id, _)| *id != 9);
    }
    let (new, old) = (metadata("00001"), metadata("00000"));
    let out = altered_table(
        bare,
        &Proposed::new(NEW, &new, &old),
        BASE,
        &HmsWriteSettings::default(),
    )
    .unwrap();
    let p = out.field(9).and_then(TValue::as_string_map).unwrap();
    assert_eq!(p["table_type"], "ICEBERG");
    assert_eq!(p["metadata_location"], NEW);
    // A property size limit of 0 keeps the JSON values out, as Java does.
    let none = HmsWriteSettings {
        max_property_size: 0,
        keep_stats: true,
        ..HmsWriteSettings::default()
    };
    let p = table_parameters(BTreeMap::new(), NEW, &new, Some(&old), None, &none);
    for k in [
        "current-schema",
        "current-snapshot-id",
        "default-partition-spec",
        "DO_NOT_UPDATE_STATS",
    ] {
        assert!(!p.contains_key(k), "{k}");
    }
    assert!(!p.contains_key("previous_metadata_location"));
    assert_eq!(p["snapshot-count"], "1");
}

/// The location rules of the read path hold on the commit path: a pointer the metastore moved to a
/// location the catalog refuses is not returned.
#[test]
fn current_refuses_a_location_the_policy_refuses() {
    let mut r = rig(State::default(), settings(false));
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
        r.fake.state().tables.insert(
            ("db1".to_owned(), "t".to_owned()),
            iceberg_table("db1", "t", bad, "file:/warehouse/db1.db/t"),
        );
        let e = runtime().block_on(r.store.current()).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogLocationRefused,
            "{bad}: {e}"
        );
    }
}
