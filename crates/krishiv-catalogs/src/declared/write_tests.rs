// SPDX-License-Identifier: Apache-2.0
//! Writes into declared Iceberg REST tables (PR-36c part 2) over real loopback HTTP: a fake REST
//! catalog that applies each `CommitTableRequest` as a server does (requirements checked, updates
//! applied by the connector's test helper, the metadata file written), a provider opened through
//! the declared catalog with `option.write = true`, an append committed through it and read back
//! by SQL; a lost 200 found by the `snapshots=all` probe; a 409 after a foreign commit rebased;
//! read-only by default.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{
    LocalIo, WrittenTable, append, append_batch, apply_commit, write_table,
};
use krishiv_exec::planner::TableProvider;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogFactory, ScanInputs, ScopedStores,
};
use krishiv_session::{PushStart, PushTarget};
use krishiv_store::egress::PrivateAddresses;

use super::IcebergRestFactory;
use super::read_tests::{pairs, rows, session};
use super::tests::{FORM, decl, deps, ident, path};
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};

const TABLE: &str = "/v1/namespaces/db/tables/t";

/// The catalog offers the table's load and commit, and the planning of its scans.
const CONFIG: &str = r#"{"defaults": {}, "overrides": {}, "endpoints": [
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan"
]}"#;

/// What the fake catalog does with the next commit.
#[derive(Debug, Clone, Copy)]
pub(super) enum Fault {
    /// Applied and answered.
    Answer,
    /// Applied; the connection closes without an answer.
    LostAfterApply,
    /// Applied; the connection closes, and from then on the table cannot be loaded ([`Lake::unreadable`]), so the
    /// writer never learns what became of its commit.
    UnknownAfterApply,
    /// Not applied: a 503.
    Unavailable,
    /// Not applied: a 403 with a `krishiv_error_class` ([`LEASE_LOST`]).
    RefusedWithClass,
    /// Applied and answered; then another writer rewrites the table: a newer snapshot with the same rows.
    FollowedByAnother,
    /// Applied and answered; then another writer rolls the table back to the snapshot before this commit.
    FollowedByRollback,
    /// Applied and answered; then the table is dropped and made again: another id, the same rows.
    FollowedByRecreation,
}

/// The class of a [`Fault::RefusedWithClass`] answer.
pub(super) const LEASE_LOST: &str = "KRISHIV_TRACKING_LEASE_LOST";

/// The catalog's one table.
pub(super) struct Lake {
    pub(super) metadata: serde_json::Value,
    location: String,
    root: String,
    version: u32,
    script: VecDeque<Fault>,
    /// Where another writer moves the table (metadata, its location) before the next commit.
    overtaking: Option<(serde_json::Value, String)>,
    pub(super) rival: Option<Version>,
    /// Every load is answered with a 500.
    pub(super) unreadable: bool,
    /// `loadTable` says that the catalog plans the table's scans.
    server_planned: bool,
    /// Whether the catalog offers the planning call ([`CONFIG`]).
    offers_plan: bool,
}

/// A version of the table: its metadata and the metadata file's location.
pub(super) type Version = (serde_json::Value, String);

impl Lake {
    /// The table moves to `other`'s state just before the next commit is checked.
    pub(super) fn overtake(&mut self, other: &Lake) {
        self.overtaking = Some((other.metadata.clone(), other.location.clone()));
    }

    /// Whether a commit has arrived since [`Lake::overtake`].
    pub(super) fn overtaken(&self) -> bool {
        self.overtaking.is_none()
    }

    pub(super) fn version(&self) -> Version {
        (self.metadata.clone(), self.location.clone())
    }

    /// Serves `before` again until the next commit arrives, and puts the current version back
    /// just before that commit is applied: whatever moved the table from `before` to here commits
    /// between the next statement's read and its commit.
    pub(super) fn race_from(&mut self, before: Version) {
        self.rival = Some(self.version());
        (self.metadata, self.location) = before;
    }

    /// What the catalog does with the next commits.
    pub(super) fn then(&mut self, faults: &[Fault]) {
        self.script.extend(faults);
    }

    fn load(&self) -> Reply {
        if self.unreadable {
            let error = r#"{"error": {"message": "down", "type": "ServerError", "code": 500}}"#;
            return Reply::Json(500, error.to_owned());
        }
        Reply::Json(200, self.load_body())
    }

    fn load_body(&self) -> String {
        serde_json::json!({
            "metadata-location": self.location,
            "metadata": self.metadata,
            "config": if self.server_planned {
                serde_json::json!({"scan-planning-mode": "server"})
            } else {
                serde_json::json!({})
            },
        })
        .to_string()
    }

    /// A `replace` snapshot over the files of the current one.
    fn rewrite(&mut self) {
        let current = self.metadata["current-snapshot-id"].clone();
        let snapshots = self.metadata["snapshots"].as_array_mut().unwrap();
        let mut next = (snapshots.iter().find(|s| s["snapshot-id"] == current))
            .unwrap()
            .clone();
        let id = current.as_i64().unwrap() ^ 1;
        let sequence = next["sequence-number"].as_i64().unwrap() + 1;
        next["snapshot-id"] = id.into();
        next["parent-snapshot-id"] = current;
        next["sequence-number"] = sequence.into();
        next["summary"] = serde_json::json!({"operation": "replace"});
        snapshots.push(next);
        self.metadata["current-snapshot-id"] = id.into();
        self.metadata["refs"]["main"]["snapshot-id"] = id.into();
        self.metadata["last-sequence-number"] = sequence.into();
        self.version += 1;
        self.location = format!(
            "{}/metadata/v{}-rest.metadata.json",
            self.root, self.version
        );
    }

    /// The parent of the current snapshot is the current one.
    fn roll_back(&mut self) {
        let current = &self.metadata["current-snapshot-id"];
        let snapshots = self.metadata["snapshots"].as_array().unwrap();
        let newest = snapshots.iter().find(|s| s["snapshot-id"] == *current);
        let parent = newest.unwrap()["parent-snapshot-id"].clone();
        self.metadata["current-snapshot-id"] = parent.clone();
        self.metadata["refs"]["main"]["snapshot-id"] = parent;
    }

    fn commit(&mut self, body: &[u8]) -> Reply {
        if let Some((metadata, location)) = self.overtaking.take() {
            self.metadata = metadata;
            self.location = location;
        }
        if let Some(rival) = self.rival.take() {
            (self.metadata, self.location) = rival;
        }
        let fault = self.script.pop_front().unwrap_or(Fault::Answer);
        if matches!(fault, Fault::RefusedWithClass) {
            let error = serde_json::json!({"error": {
                "message": "the writer no longer holds the lease",
                "type": "ForbiddenException",
                "code": 403,
                "krishiv_error_class": LEASE_LOST,
            }});
            return Reply::Json(403, error.to_string());
        }
        if matches!(fault, Fault::Unavailable) {
            return Reply::Json(503, "{}".to_owned());
        }
        self.version += 1;
        let next = format!(
            "{}/metadata/v{}-rest.metadata.json",
            self.root, self.version
        );
        match apply_commit(&self.metadata, &self.location, body, &next) {
            Ok(m) => {
                self.metadata = m;
                self.location = next;
                match fault {
                    Fault::Answer => Reply::Json(200, self.load_body()),
                    Fault::FollowedByAnother => {
                        let answer = self.load_body();
                        self.rewrite();
                        Reply::Json(200, answer)
                    }
                    Fault::FollowedByRollback => {
                        let answer = self.load_body();
                        self.roll_back();
                        Reply::Json(200, answer)
                    }
                    Fault::FollowedByRecreation => {
                        let answer = self.load_body();
                        self.metadata["table-uuid"] = "00000000-0000-4000-8000-0000000000ee".into();
                        Reply::Json(200, answer)
                    }
                    // The other two returned above.
                    Fault::LostAfterApply | Fault::Unavailable | Fault::RefusedWithClass => {
                        Reply::Raw(Vec::new())
                    }
                    Fault::UnknownAfterApply => {
                        self.unreadable = true;
                        Reply::Raw(Vec::new())
                    }
                }
            }
            Err(refusal) => Reply::Json(refusal.status, refusal.body()),
        }
    }
}

/// A REST catalog over `table` with `script` for its commits.
pub(super) fn catalog(table: &WrittenTable, script: &[Fault]) -> (Server, Arc<Mutex<Lake>>) {
    serve_lake(lake_of(table, script))
}

fn lake_of(table: &WrittenTable, script: &[Fault]) -> Lake {
    Lake {
        metadata: table.metadata.clone(),
        location: table.metadata_location.clone(),
        root: table.location.clone(),
        version: 100,
        script: script.iter().copied().collect(),
        overtaking: None,
        rival: None,
        unreadable: false,
        server_planned: false,
        offers_plan: true,
    }
}

/// A REST catalog with each of `tables` as `db.<name>`, and the state of each, in their order.
pub(super) fn catalog_of(tables: &[(&str, &WrittenTable)]) -> (Server, Vec<Arc<Mutex<Lake>>>) {
    let lakes = tables.iter().map(|(name, table)| {
        let path = format!("/v1/namespaces/db/tables/{name}");
        (path, lake_of(table, &[]))
    });
    serve_lakes(lakes.collect())
}

/// A second catalog that starts from the state of `lake` and commits on its own, over the same
/// files: what it holds later is what another writer made of the table.
pub(super) fn fork(lake: &Mutex<Lake>) -> (Server, Arc<Mutex<Lake>>) {
    let lake = lake.lock().unwrap();
    serve_lake(Lake {
        metadata: lake.metadata.clone(),
        location: lake.location.clone(),
        root: lake.root.clone(),
        version: lake.version + 1000,
        script: VecDeque::new(),
        overtaking: None,
        rival: None,
        unreadable: false,
        server_planned: false,
        offers_plan: true,
    })
}

fn serve_lake(lake: Lake) -> (Server, Arc<Mutex<Lake>>) {
    let (server, mut lakes) = serve_lakes(vec![(TABLE.to_owned(), lake)]);
    (server, lakes.remove(0))
}

/// A server with each lake at its path.
fn serve_lakes(lakes: Vec<(String, Lake)>) -> (Server, Vec<Arc<Mutex<Lake>>>) {
    let lakes: Vec<_> = lakes
        .into_iter()
        .map(|(at, lake)| (at, Arc::new(Mutex::new(lake))))
        .collect();
    let states = lakes.iter().map(|(_, lake)| Arc::clone(lake)).collect();
    let server = serve(move |r: &Seen| {
        if path(r) == "/v1/config" {
            let mut config: serde_json::Value = serde_json::from_str(CONFIG).unwrap();
            if !lakes
                .iter()
                .all(|(_, lake)| lake.lock().unwrap().offers_plan)
            {
                let endpoints = config["endpoints"].as_array_mut().unwrap();
                endpoints.retain(|e| !e.as_str().unwrap().ends_with("/plan"));
            }
            return Reply::Json(200, config.to_string());
        }
        let lake = lakes.iter().find(|(at, _)| at == path(r));
        match (r.method.as_str(), lake) {
            ("GET", Some((_, lake))) => lake.lock().unwrap().load(),
            ("POST", Some((_, lake))) => lake.lock().unwrap().commit(r.body.as_bytes()),
            _ => Reply::Json(
                404,
                r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#
                    .into(),
            ),
        }
    });
    (server, states)
}

/// The declared catalog `lake` on `server` (`option.write` when given), its loads never cached.
fn built(server: &Server, write: Option<&str>) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
    let mut pairs = vec![
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
    ];
    if let Some(w) = write {
        pairs.push(("krishiv.catalog.lake.option.write", w));
    }
    let d = decl(&pairs, DeclMode::Embedded);
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    IcebergRestFactory.validate(&d, &deps)?;
    IcebergRestFactory::build_with_ttl(&d, &deps, Duration::ZERO)
}

/// `db.t` of `catalog` opened as a provider, at its current version.
fn open(catalog: &Arc<dyn CallerCatalog>, io: &LocalIo) -> Arc<dyn TableProvider> {
    let loaded = block_on(catalog.load_declared(
        &CatalogCaller::server("lake"),
        &ident(&["db"], "t"),
        krishiv_plan::TableRead::Current,
        FORM,
    ))
    .unwrap()
    .unwrap();
    let config = Arc::new(Config::new());
    let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
    let inputs = ScanInputs::new(io.io(), io.paths(), config, 1, stores);
    block_on(loaded.table.unwrap().open(inputs)).unwrap()
}

fn commits(server: &Server) -> usize {
    server
        .seen()
        .iter()
        .filter(|s| s.method == "POST" && path(s) == TABLE)
        .count()
}

fn probes(server: &Server) -> Vec<String> {
    server
        .seen()
        .iter()
        .filter(|s| s.method == "GET" && path(s) == TABLE && s.target.contains('?'))
        .map(|s| s.target.clone())
        .collect()
}

fn read_back(server: &Server) -> Vec<(i64, String)> {
    rows(&session(server, None), "SELECT id, name FROM lake.db.t")
}

/// An append into a writable declared table: one `CommitTableRequest` (identifier, the
/// `assert-ref-snapshot-id` of the snapshot the table was opened at), committed, and the rows
/// read back through SQL.
#[test]
fn an_append_commits_through_the_rest_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, lake) = catalog(&table, &[]);
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = built(&server, Some("true")).unwrap();
    let provider = open(&cat, &io);
    assert!(provider.capabilities().batch_write);
    append(&*provider, &[(4, "d")]).unwrap();
    assert_eq!(commits(&server), 1);
    let post = server
        .seen()
        .into_iter()
        .find(|s| s.method == "POST")
        .unwrap();
    let body: serde_json::Value = serde_json::from_str(&post.body).unwrap();
    assert_eq!(
        body["identifier"],
        serde_json::json!({"namespace": ["db"], "name": "t"})
    );
    let head = table.snapshots[1];
    assert!(
        body["requirements"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["type"] == "assert-ref-snapshot-id" && r["snapshot-id"] == head),
        "{body}"
    );
    assert_eq!(
        lake.lock().unwrap().metadata["snapshots"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        read_back(&server),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")])
    );
}

/// An append with `mergeSchema` whose rows bring a column sends one commit: the wider schema and
/// the snapshot together, on condition that the schema is the one the write read. The rows of
/// before read NULL in the new column. The lost 200 is found by the probe, so neither the rows
/// nor the column are added twice.
#[test]
fn an_append_adds_a_column_in_its_own_commit() {
    for script in [&[][..], &[Fault::LostAfterApply]] {
        let dir = tempfile::tempdir().unwrap();
        let table = write_table(dir.path()).unwrap();
        let (server, lake) = catalog(&table, script);
        let io = LocalIo::new(dir.path()).unwrap();
        let cat = built(&server, Some("true")).unwrap();
        let schema_before = table.metadata["current-schema-id"].clone();
        let schema = Arc::new(Schema::new(vec![
            Field::new("score", DataType::Int64, true),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![40])),
                Arc::new(Int64Array::from(vec![4])),
            ],
        )
        .unwrap();
        let options = [("mergeSchema", "true")];
        append_batch(&*open(&cat, &io), batch, &options, None).unwrap();

        assert_eq!(commits(&server), 1);
        let post = server
            .seen()
            .into_iter()
            .find(|s| s.method == "POST")
            .unwrap();
        let body: serde_json::Value = serde_json::from_str(&post.body).unwrap();
        let actions: Vec<&str> = body["updates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|u| u["action"].as_str().unwrap())
            .collect();
        for action in ["add-schema", "set-current-schema", "add-snapshot"] {
            assert!(actions.contains(&action), "{action}: {actions:?}");
        }
        assert!(
            body["requirements"].as_array().unwrap().iter().any(|r| {
                r["type"] == "assert-current-schema-id" && r["current-schema-id"] == schema_before
            }),
            "{body}"
        );
        assert_ne!(
            lake.lock().unwrap().metadata["current-schema-id"],
            schema_before
        );
        let sql = "SELECT id, coalesce(name, concat('score ', score)) FROM lake.db.t";
        assert_eq!(
            rows(&session(&server, None), sql),
            pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "score 40")])
        );
        let sql = "SELECT id, name FROM lake.db.t WHERE score IS NULL";
        assert_eq!(
            rows(&session(&server, None), sql),
            pairs(&[(1, "a"), (2, "b"), (3, "c")])
        );
    }
}

/// The 200 is lost after the catalog applied the commit: the loop probes with `snapshots=all`,
/// finds its snapshot and stops; nothing is sent twice.
#[test]
fn a_lost_200_is_found_by_the_snapshots_all_probe() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _) = catalog(&table, &[Fault::LostAfterApply]);
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = built(&server, Some("true")).unwrap();
    append(&*open(&cat, &io), &[(4, "d")]).unwrap();
    assert_eq!(commits(&server), 1);
    assert_eq!(probes(&server), [format!("{TABLE}?snapshots=all")]);
    assert_eq!(
        read_back(&server),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")])
    );
}

/// Two writers opened at the same snapshot: the second's first request fails its
/// `assert-ref-snapshot-id` (409), the loop refreshes with `snapshots=all` and rebases onto the
/// first writer's snapshot; both appends are in the table once.
#[test]
fn a_409_after_a_foreign_commit_is_rebased() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _) = catalog(&table, &[]);
    let io = LocalIo::new(dir.path()).unwrap();
    let cat = built(&server, Some("true")).unwrap();
    let first = open(&cat, &io);
    let second = open(&cat, &io);
    append(&*first, &[(4, "d")]).unwrap();
    append(&*second, &[(5, "e")]).unwrap();
    assert_eq!(commits(&server), 3);
    assert_eq!(probes(&server), [format!("{TABLE}?snapshots=all")]);
    assert_eq!(
        read_back(&server),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")])
    );
}

/// The catalog takes over the planning of the table's scans after a write began: the write does not go on to read
/// the table's manifests itself. Not applied after a conflict; unknown, its files kept, after a lost answer.
#[test]
fn a_write_stops_when_the_catalog_takes_over_the_planning() {
    let data_files =
        |dir: &std::path::Path| std::fs::read_dir(dir.join("db/t/data")).unwrap().count();
    let faults = [None, Some(Fault::LostAfterApply), Some(Fault::Unavailable)];
    // A catalog that offers no planning call has another error for such a table.
    for (fault, offers_plan) in faults.iter().flat_map(|f| [(*f, true), (*f, false)]) {
        let lost = fault.is_some();
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        for (key, value) in [
            ("num-retries", "1"),
            ("min-wait-ms", "1"),
            ("max-wait-ms", "1"),
        ] {
            table.metadata["properties"][format!("commit.status-check.{key}")] = value.into();
        }
        let (server, lake) = catalog(&table, fault.as_slice());
        lake.lock().unwrap().offers_plan = offers_plan;
        let io = LocalIo::new(dir.path()).unwrap();
        let cat = built(&server, Some("true")).unwrap();
        let writer = open(&cat, &io);
        if !lost {
            append(&*open(&cat, &io), &[(4, "d")]).unwrap();
        }
        let (sent, files) = (commits(&server), data_files(dir.path()));
        lake.lock().unwrap().server_planned = true;
        let e = append(&*writer, &[(5, "e")]).unwrap_err();
        // Never sent again: a request that was not applied the first time would commit now.
        assert_eq!(commits(&server), sent + 1, "{fault:?}, {offers_plan}: {e}");
        let why = if offers_plan {
            "whose scans the catalog plans"
        } else {
            "server-side scan planning"
        };
        assert!(e.to_string().contains(why), "{e}");
        if lost {
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivIcebergCommitStateUnknown
            );
            assert!(data_files(dir.path()) > files, "the files were deleted");
        }
    }
}

/// A landed commit drops the table's cached `loadTable` answer: with a 30 s TTL a writer opened
/// after a commit starts from the metadata that commit left (no 409, no probe).
#[test]
fn a_landed_commit_drops_the_cached_load() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _) = catalog(&table, &[]);
    let io = LocalIo::new(dir.path()).unwrap();
    let d = decl(
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        DeclMode::Embedded,
    );
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    IcebergRestFactory.validate(&d, &deps).unwrap();
    let cat = IcebergRestFactory::build_with_ttl(&d, &deps, Duration::from_secs(30)).unwrap();
    let first = open(&cat, &io);
    append(&*first, &[(4, "d")]).unwrap();
    let second = open(&cat, &io);
    append(&*second, &[(5, "e")]).unwrap();
    assert_eq!(commits(&server), 2);
    assert!(probes(&server).is_empty());
}

/// Without `option.write` (or with `false`) the tables stay read-only: no write capability, no
/// writer; a value other than true/false is refused at startup.
#[test]
fn declared_tables_are_read_only_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _) = catalog(&table, &[]);
    let io = LocalIo::new(dir.path()).unwrap();
    for write in [None, Some("false")] {
        let cat = built(&server, write).unwrap();
        let provider = open(&cat, &io);
        assert!(!provider.capabilities().batch_write);
        assert!(
            provider
                .row_level(krishiv_exec::planner::RowLevelOperation::Delete)
                .is_none()
        );
        let e = append(&*provider, &[(4, "d")]).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation
        );
    }
    assert_eq!(commits(&server), 0);
    let e = built(&server, Some("maybe")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivInvalidConfigValue);
    assert!(e.to_string().contains("option.write"), "{e}");
}

#[test]
fn create_table_sends_not_null_as_required_iceberg_fields() {
    // The catalog is an Iceberg one, so `NOT NULL` is kept with or without `USING iceberg`.
    for using in [" USING iceberg", ""] {
        let server = serve(|seen| {
            if seen.target.starts_with("/v1/config") {
                Reply::Json(200, r#"{"defaults":{},"overrides":{}}"#.to_owned())
            } else if seen.method == "POST" {
                Reply::Json(400, "{}".to_owned())
            } else {
                Reply::Json(404, "{}".to_owned())
            }
        });
        let s = super::read_tests::session_with(
            DeclMode::Embedded,
            &[
                ("krishiv.catalog.lake.type", "iceberg-rest"),
                ("krishiv.catalog.lake.uri", server.base.as_str()),
                ("krishiv.catalog.lake.storage", "allowed-prefixes"),
                ("krishiv.catalog.lake.option.write", "true"),
            ],
            &[],
        );
        let sql = format!(
            "CREATE TABLE lake.db.t (a INT NOT NULL, b INT, s STRUCT<y: INT NOT NULL, z: INT>){using}"
        );
        let outcome = futures::executor::block_on(async { s.sql(&sql).await?.collect().await });
        assert!(outcome.is_err(), "the server refuses the create");
        let body = server
            .seen()
            .into_iter()
            .find(|r| r.method == "POST" && r.target.ends_with("/tables"))
            .map(|r| r.body)
            .expect("a createTable request");
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        let required = |fields: &serde_json::Value| -> Vec<serde_json::Value> {
            let fields = fields.as_array().unwrap();
            fields.iter().map(|f| f["required"].clone()).collect()
        };
        let fields = &body["schema"]["fields"];
        assert_eq!(required(fields), [true, false, false], "{sql}");
        assert_eq!(
            required(&fields[2]["type"]["fields"]),
            [true, false],
            "{sql}"
        );
    }
}

/// Push ingest opens a declared table at the version the catalog has and commits against the one
/// its previous commit left there.
#[test]
fn push_ingest_commits_twice_through_the_rest_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = super::read_tests::session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    );
    let batch = |id: i64, name: &str| {
        let ids: arrow_array::ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![id]));
        let names: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(vec![name]));
        arrow_array::RecordBatch::try_from_iter([("id", ids), ("name", names)]).unwrap()
    };
    let target = || PushTarget {
        catalog: Some("lake".to_owned()),
        schema: Some("db".to_owned()),
        table: "t".to_owned(),
        stream: "a".to_owned(),
    };
    block_on(async {
        let schema = batch(0, "").schema();
        let mut push = s
            .open_push(target(), Arc::clone(&schema), PushStart::New)
            .await
            .unwrap();
        for (offset, id, name) in [(1, 4, "d"), (2, 5, "e")] {
            let group = futures::stream::iter([Ok((batch(id, name), offset))]);
            assert_eq!(push.append(group).await.unwrap(), 1);
        }
        drop(push);
        let again = s
            .open_push(target(), schema, PushStart::Resume)
            .await
            .unwrap();
        assert_eq!(again.committed(), Some(2));
    });
    assert_eq!(commits(&server), 2);
    assert_eq!(
        read_back(&server),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")])
    );
}
