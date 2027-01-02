// SPDX-License-Identifier: Apache-2.0
//! Writes into declared Iceberg REST tables (PR-36c part 2) over real loopback HTTP: a fake REST
//! catalog that applies each `CommitTableRequest` as a server does (requirements checked, updates
//! applied by the connector's test helper, the metadata file written), a provider opened through
//! the declared catalog with `option.write = true`, an append committed through it and read back
//! by SQL; a lost 200 found by the `snapshots=all` probe; a 409 after a foreign commit rebased;
//! read-only by default.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};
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
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve, serve_parallel};

const TABLE: &str = "/v1/namespaces/db/tables/t";

/// What the fake catalog does with the next commit.
#[derive(Debug, Clone, Copy)]
pub(super) enum Fault {
    /// Applied and answered.
    Answer,
    /// Applied; the connection closes without an answer.
    LostAfterApply,
    /// Not applied: a 403 with a `krishiv_error_class` ([`LEASE_LOST`]).
    RefusedWithClass,
}

/// The class of a [`Fault::RefusedWithClass`] answer.
pub(super) const LEASE_LOST: &str = "KRISHIV_TRACKING_LEASE_LOST";

/// Where [`Hold`] stops a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum At {
    /// The answer of a `loadTable` that is already made, so that it is old when it arrives.
    Loaded,
    /// The commit of an automatic compaction, before it is applied.
    Compaction,
    /// The answer to the commit of an automatic compaction that was applied.
    #[cfg(feature = "streaming")]
    Compacted,
}

/// Stops one request at a point of the server.
struct Hold {
    at: At,
    reached: mpsc::Sender<()>,
    go_on: mpsc::Receiver<()>,
}

/// The catalog's one table.
pub(super) struct Lake {
    hold: Option<Hold>,
    pub(super) metadata: serde_json::Value,
    location: String,
    root: String,
    version: u32,
    script: VecDeque<Fault>,
    /// The same for the commits of automatic compactions, which `script` leaves alone while this
    /// is set.
    compaction_script: Option<VecDeque<Fault>>,
    /// Where another writer moves the table (metadata, its location) before the next commit.
    overtaking: Option<(serde_json::Value, String)>,
    pub(super) rival: Option<Version>,
    /// The `config` of a `loadTable` answer.
    pub(super) config: serde_json::Value,
}

/// A version of the table: its metadata and the metadata file's location.
pub(super) type Version = (serde_json::Value, String);

impl Lake {
    /// The table moves to `other`'s state just before the next commit is checked.
    pub(super) fn overtake(&mut self, other: &Lake) {
        self.overtaking = Some((other.metadata.clone(), other.location.clone()));
    }

    /// Stops the next request that comes to `at`: the first end hears of it, the second lets it go
    /// on.
    pub(super) fn hold(&mut self, at: At) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let ((reached, heard), (go, go_on)) = (mpsc::channel(), mpsc::channel());
        self.hold = Some(Hold { at, reached, go_on });
        (heard, go)
    }

    /// Answers the next commits with `script`.
    pub(super) fn answer_with(&mut self, script: &[Fault]) {
        self.script = script.iter().copied().collect();
    }

    /// Answers the next commits of automatic compactions with `script`, whatever else commits
    /// between them.
    pub(super) fn answer_compactions_with(&mut self, script: &[Fault]) {
        self.compaction_script = Some(script.iter().copied().collect());
    }

    /// How many answers of [`Lake::answer_compactions_with`] are left.
    pub(super) fn compaction_answers_left(&self) -> usize {
        self.compaction_script.as_ref().map_or(0, VecDeque::len)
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

    fn load_body(&self) -> String {
        serde_json::json!({
            "metadata-location": self.location,
            "metadata": self.metadata,
            "config": self.config,
        })
        .to_string()
    }

    fn commit(&mut self, body: &[u8]) -> Reply {
        if let Some((metadata, location)) = self.overtaking.take() {
            self.metadata = metadata;
            self.location = location;
        }
        if let Some(rival) = self.rival.take() {
            (self.metadata, self.location) = rival;
        }
        let script = match &mut self.compaction_script {
            Some(script) if compacts(body) => script,
            _ => &mut self.script,
        };
        let fault = script.pop_front().unwrap_or(Fault::Answer);
        if matches!(fault, Fault::RefusedWithClass) {
            let error = serde_json::json!({"error": {
                "message": "the writer no longer holds the lease",
                "type": "ForbiddenException",
                "code": 403,
                "krishiv_error_class": LEASE_LOST,
            }});
            return Reply::Json(403, error.to_string());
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
                    // `RefusedWithClass` returned above.
                    Fault::LostAfterApply | Fault::RefusedWithClass => Reply::Raw(Vec::new()),
                }
            }
            Err(refusal) => Reply::Json(refusal.status, refusal.body()),
        }
    }
}

/// Waits while a test holds requests at `at`. The lake is free meanwhile.
fn wait_at(lake: &Mutex<Lake>, at: At) {
    let hold = lake.lock().unwrap().hold.take_if(|hold| hold.at == at);
    if let Some(hold) = hold {
        let _ = hold.reached.send(());
        // An error when the test ended.
        let _ = hold.go_on.recv();
    }
}

/// Whether the commit request adds the snapshot of an automatic compaction.
fn compacts(body: &[u8]) -> bool {
    let request: serde_json::Value = serde_json::from_slice(body).unwrap();
    request["updates"].as_array().is_some_and(|updates| {
        updates
            .iter()
            .any(|u| u["snapshot"]["summary"]["krishiv.auto-compact"] == "true")
    })
}

/// A REST catalog over `table` with `script` for its commits.
pub(super) fn catalog(table: &WrittenTable, script: &[Fault]) -> (Server, Arc<Mutex<Lake>>) {
    serve_lake(Lake {
        metadata: table.metadata.clone(),
        location: table.metadata_location.clone(),
        root: table.location.clone(),
        version: 100,
        script: script.iter().copied().collect(),
        compaction_script: None,
        hold: None,
        overtaking: None,
        rival: None,
        config: serde_json::json!({}),
    })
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
        compaction_script: None,
        hold: None,
        overtaking: None,
        rival: None,
        config: serde_json::json!({}),
    })
}

/// The catalog of `t` with a second table `u` beside it, each with its own history.
#[cfg(feature = "streaming")]
pub(super) fn catalog_of_two(t: &WrittenTable, u: &WrittenTable) -> Server {
    catalog_of(&[("t", t), ("u", u)]).0
}

/// A catalog of the tables of `db` with these names, each with its own history.
#[cfg(feature = "streaming")]
pub(super) fn catalog_of(tables: &[(&str, &WrittenTable)]) -> (Server, Vec<Arc<Mutex<Lake>>>) {
    let lakes: Vec<(String, Arc<Mutex<Lake>>)> = tables
        .iter()
        .enumerate()
        .map(|(i, (name, table))| {
            let mut metadata = table.metadata.clone();
            // Two tables that `write_table` makes have one uuid.
            metadata["table-uuid"] = format!("00000000-0000-4000-8000-{:012x}", i + 10).into();
            let lake = Lake {
                metadata,
                location: table.metadata_location.clone(),
                root: table.location.clone(),
                version: 100,
                script: VecDeque::new(),
                compaction_script: None,
                hold: None,
                overtaking: None,
                rival: None,
                config: serde_json::json!({}),
            };
            (
                format!("/v1/namespaces/db/tables/{name}"),
                Arc::new(Mutex::new(lake)),
            )
        })
        .collect();
    let states = lakes.iter().map(|(_, lake)| Arc::clone(lake)).collect();
    let server = serve(move |r: &Seen| {
        if path(r) == "/v1/config" {
            return Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into());
        }
        let Some((_, lake)) = lakes.iter().find(|(at, _)| at == path(r)) else {
            return Reply::Json(
                404,
                r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#
                    .into(),
            );
        };
        let mut lake = lake.lock().unwrap();
        match r.method.as_str() {
            "POST" => lake.commit(r.body.as_bytes()),
            _ => Reply::Json(200, lake.load_body()),
        }
    });
    (server, states)
}

fn serve_lake(lake: Lake) -> (Server, Arc<Mutex<Lake>>) {
    serve_lake_at(lake, TABLE, None)
}

/// [`catalog`] with the table at the path `at` instead, and another table, which takes no commit,
/// at `beside`.
pub(super) fn catalog_beside(
    table: &WrittenTable,
    at: &'static str,
    beside: &'static str,
) -> (Server, Arc<Mutex<Lake>>) {
    let lake = Lake {
        metadata: table.metadata.clone(),
        location: table.metadata_location.clone(),
        root: table.location.clone(),
        version: 100,
        script: VecDeque::new(),
        compaction_script: None,
        hold: None,
        overtaking: None,
        rival: None,
        config: serde_json::json!({}),
    };
    serve_lake_at(lake, at, Some(beside))
}

fn serve_lake_at(
    lake: Lake,
    at: &'static str,
    beside: Option<&'static str>,
) -> (Server, Arc<Mutex<Lake>>) {
    let other = lake.load_body();
    let lake = Arc::new(Mutex::new(lake));
    let state = Arc::clone(&lake);
    let server = serve_parallel(move |r: &Seen| match (r.method.as_str(), path(r)) {
        (_, "/v1/config") => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        ("GET", p) if p == at => {
            let body = state.lock().unwrap().load_body();
            wait_at(&state, At::Loaded);
            Reply::Json(200, body)
        }
        ("GET", p) if Some(p) == beside => Reply::Json(200, other.clone()),
        ("POST", p) if p == at => {
            let compacts = compacts(r.body.as_bytes());
            if compacts {
                wait_at(&state, At::Compaction);
            }
            let reply = state.lock().unwrap().commit(r.body.as_bytes());
            #[cfg(feature = "streaming")]
            if compacts && matches!(reply, Reply::Json(200, _)) {
                wait_at(&state, At::Compacted);
            }
            reply
        }
        _ => Reply::Json(
            404,
            r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#.into(),
        ),
    });
    (server, lake)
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
