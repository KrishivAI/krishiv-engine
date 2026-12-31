// SPDX-License-Identifier: Apache-2.0
//! Every write to a table of a declared Iceberg REST catalog is a commit request to that catalog
//! (E23): one request per table version, so a catalog that announces its own commits announces each
//! write. A write with an always-false filter and a refused one send none.

use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;

use super::read_tests::session_under;
use super::tests::path;
use super::write_tests::{Lake, catalog};
use crate::iceberg_rest::test_server::Server;

struct Catalog {
    _dir: tempfile::TempDir,
    server: Server,
    lake: Arc<Mutex<Lake>>,
    session: Session,
    /// Requests already looked at.
    seen: usize,
}

impl Catalog {
    /// A session with the writable declared catalog `lake` over the test table `db.t`.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let table = write_table(dir.path()).unwrap();
        let (server, lake) = catalog(&table, &[]);
        let session = session_under(
            None,
            DeclMode::Embedded,
            &[
                ("krishiv.catalog.lake.type", "iceberg-rest"),
                ("krishiv.catalog.lake.uri", server.base.as_str()),
                ("krishiv.catalog.lake.storage", "allowed-prefixes"),
                ("krishiv.catalog.lake.option.write", "true"),
            ],
            &[],
        );
        Self {
            _dir: dir,
            server,
            lake,
            session,
            seen: 0,
        }
    }

    fn run(&self, sql: &str) -> Result<(), KrishivError> {
        block_on(async { self.session.sql(sql).await?.collect().await }).map(|_| ())
    }

    /// The snapshots each commit request since the last call adds, one entry per request.
    fn sent(&mut self) -> Vec<Vec<i64>> {
        let all = self.server.seen();
        let sent = all
            .iter()
            .skip(self.seen)
            .filter(|s| s.method == "POST")
            .map(|s| {
                assert_eq!(path(s), "/v1/namespaces/db/tables/t", "{}", s.body);
                let body: serde_json::Value = serde_json::from_str(&s.body).unwrap();
                body["updates"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|u| u["action"] == "add-snapshot")
                    .map(|u| u["snapshot"]["snapshot-id"].as_i64().unwrap())
                    .collect()
            })
            .collect();
        self.seen = all.len();
        sent
    }

    /// Runs `sql` and checks that it sends one commit request, whose one new snapshot is then the
    /// table's current one.
    fn commits_once(&mut self, sql: &str) {
        self.run(sql).unwrap();
        let sent = self.sent();
        let current = self.lake.lock().unwrap().metadata["current-snapshot-id"]
            .as_i64()
            .unwrap();
        assert_eq!(sent, [vec![current]], "{sql}");
    }

    /// Runs `sql` and checks that it sends one commit request that adds no snapshot.
    fn commits_metadata_only(&mut self, sql: &str) {
        self.run(sql).unwrap();
        assert_eq!(self.sent(), [Vec::<i64>::new()], "{sql}");
    }

    fn sends_nothing(&mut self, sql: &str) {
        self.run(sql).unwrap();
        assert_eq!(self.sent(), Vec::<Vec<i64>>::new(), "{sql}");
    }
}

#[test]
fn each_sql_write_is_one_commit_to_the_catalog() {
    let mut lake = Catalog::new();
    lake.commits_once("INSERT INTO lake.db.t VALUES (4, 'd'), (5, 'e')");
    // Part of a file, then a whole one.
    lake.commits_once("DELETE FROM lake.db.t WHERE id = 1");
    lake.commits_once("DELETE FROM lake.db.t WHERE id = 3");
    lake.commits_once("UPDATE lake.db.t SET name = 'z' WHERE id = 4");
    lake.commits_once(
        "MERGE INTO lake.db.t t USING (SELECT 2L AS id, 'y' AS name UNION ALL SELECT 6L, 'f') s \
         ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET name = s.name \
         WHEN NOT MATCHED THEN INSERT *",
    );
    lake.commits_once("INSERT OVERWRITE lake.db.t VALUES (7, 'g')");
}

/// Spark commits a write that matches no row (`SparkTable.deleteWhere` skips only an always-false
/// filter), so the catalog hears of it like any other.
#[test]
fn only_an_always_false_delete_sends_no_commit() {
    let mut lake = Catalog::new();
    lake.commits_once("DELETE FROM lake.db.t WHERE id = 99");
    lake.commits_once("UPDATE lake.db.t SET name = 'z' WHERE id = 99");
    lake.sends_nothing("DELETE FROM lake.db.t WHERE false");
}

#[test]
fn a_dataframe_append_is_one_commit() {
    let mut lake = Catalog::new();
    block_on(async {
        lake.session
            .sql("SELECT 4L AS id, 'd' AS name")
            .await?
            .write()
            .insert_into("lake.db.t")
            .await
    })
    .unwrap();
    assert_eq!(lake.sent().concat().len(), 1);
}

#[test]
fn a_refused_statement_sends_no_commit() {
    let mut lake = Catalog::new();
    lake.run("CREATE TABLE lake.db.u AS SELECT 1 AS id")
        .unwrap_err();
    assert_eq!(lake.sent(), Vec::<Vec<i64>>::new());
}

/// Each file group of a rewrite is one commit (the test table makes one group), an expire and a
/// branch change are commits that add no snapshot, and a call with nothing to do sends none.
#[test]
fn maintenance_and_ref_changes_commit_through_the_catalog() {
    let mut lake = Catalog::new();
    let rewrite = "CALL lake.system.rewrite_data_files(table => 'lake.db.t', \
                   options => map('min-input-files', '2'))";
    lake.commits_once(rewrite);
    lake.sends_nothing(rewrite);
    let expire = "CALL lake.system.expire_snapshots(table => 'lake.db.t', \
                  older_than => TIMESTAMP '9999-01-01 00:00:00', retain_last => 1)";
    lake.commits_metadata_only(expire);
    lake.sends_nothing(expire);
    lake.commits_metadata_only("ALTER TABLE lake.db.t CREATE TAG v1");
}
