// SPDX-License-Identifier: Apache-2.0
//! `CALL lake.system.compute_table_stats(..)` run as SQL through a declared REST catalog: the
//! returned path is the committed statistics file, its distinct counts are those of the
//! snapshot's live rows, and wrong arguments fail with Iceberg's texts and commit nothing.

use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use serde_json::{Value, json};

use super::write_tests::{Lake, catalog};
use crate::iceberg_rest::test_server::Server;

struct Table {
    _dir: tempfile::TempDir,
    _server: Server,
    lake: Arc<Mutex<Lake>>,
    s: Session,
}

fn sql(s: &Session, text: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(text).await?.collect().await })
}

impl Table {
    /// `db.t (id int, name string, s struct<a:int>)`, empty, deleting by merge-on-read.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        table.metadata = json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": table.location,
            "last-sequence-number": 0,
            "last-updated-ms": 0,
            "last-column-id": 4,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": false, "type": "int"},
                {"id": 2, "name": "name", "required": false, "type": "string"},
                {"id": 3, "name": "s", "required": false, "type": {"type": "struct", "fields": [
                    {"id": 4, "name": "a", "required": false, "type": "int"},
                ]}},
            ]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {"write.delete.mode": "merge-on-read"},
            "snapshots": [],
        });
        let (server, lake) = catalog(&table, &[]);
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
        Self {
            _dir: dir,
            _server: server,
            lake,
            s,
        }
    }

    /// Four rows: 4 ids, 2 names (and a null), 3 values of `s.a`.
    fn filled() -> Self {
        let t = Self::new();
        t.run(
            "INSERT INTO lake.db.t VALUES (1, 'a', named_struct('a', 1)), \
             (2, 'b', named_struct('a', 2)), (3, 'b', named_struct('a', 3)), \
             (4, NULL, named_struct('a', 3))",
        );
        t
    }

    fn run(&self, text: &str) {
        sql(&self.s, text).unwrap();
    }

    fn metadata(&self) -> Value {
        self.lake.lock().unwrap().metadata.clone()
    }

    fn snapshot(&self) -> i64 {
        self.metadata()["current-snapshot-id"].as_i64().unwrap()
    }

    /// The procedure's rows.
    fn call(&self, args: &str) -> Result<Vec<String>, KrishivError> {
        let batches = sql(
            &self.s,
            &format!("CALL lake.system.compute_table_stats(table => 'db.t'{args})"),
        )?;
        Ok(batches
            .iter()
            .flat_map(|b| {
                assert_eq!(b.schema().field(0).name(), "statistics_file");
                let paths = b.column(0).as_string::<i32>();
                paths
                    .iter()
                    .map(|p| p.unwrap().to_owned())
                    .collect::<Vec<_>>()
            })
            .collect())
    }

    /// The committed statistics of `snapshot`: the file's path and `(field id, ndv)` per blob.
    fn statistics(&self, snapshot: i64) -> Option<(String, Vec<(i64, String)>)> {
        let metadata = self.metadata();
        let file = metadata["statistics"]
            .as_array()?
            .iter()
            .find(|f| f["snapshot-id"] == snapshot)?;
        let blobs = file["blob-metadata"].as_array().unwrap().iter().map(|b| {
            assert_eq!(b["type"], "apache-datasketches-theta-v1");
            let ndv = b["properties"]["ndv"].as_str().unwrap().to_owned();
            (b["fields"][0].as_i64().unwrap(), ndv)
        });
        let path = file["statistics-path"].as_str().unwrap().to_owned();
        Some((path, blobs.collect()))
    }
}

fn ndvs(of: &[(i64, &str)]) -> Vec<(i64, String)> {
    of.iter().map(|&(id, n)| (id, n.to_owned())).collect()
}

#[test]
fn the_returned_file_is_committed_with_the_distinct_counts() {
    let t = Table::filled();
    let snapshot = t.snapshot();
    let paths = t.call("").unwrap();
    let (path, counts) = t.statistics(snapshot).unwrap();
    assert_eq!(paths, [path.clone()]);
    assert!(path.contains(&format!("/metadata/{snapshot}-")), "{path}");
    assert!(path.ends_with(".stats"), "{path}");
    assert!(std::path::Path::new(path.trim_start_matches("file://")).exists());
    assert_eq!(counts, ndvs(&[(1, "4"), (2, "2")]));
    assert_eq!(t.snapshot(), snapshot);
}

#[test]
fn a_column_list_may_name_a_nested_column() {
    let t = Table::filled();
    t.call(", columns => array('s.a')").unwrap();
    let (_, counts) = t.statistics(t.snapshot()).unwrap();
    assert_eq!(counts, ndvs(&[(4, "3")]));
}

#[test]
fn deleted_rows_are_not_counted_and_an_older_snapshot_still_has_them() {
    let t = Table::filled();
    let older = t.snapshot();
    t.run("DELETE FROM lake.db.t WHERE id = 1");
    let newer = t.snapshot();
    assert_ne!(older, newer);
    t.call("").unwrap();
    assert_eq!(t.statistics(newer).unwrap().1, ndvs(&[(1, "3"), (2, "1")]));
    assert_eq!(t.statistics(older), None);
    t.call(&format!(", snapshot_id => {older}")).unwrap();
    assert_eq!(t.statistics(older).unwrap().1, ndvs(&[(1, "4"), (2, "2")]));
}

#[test]
fn a_table_without_a_snapshot_gives_no_row() {
    let t = Table::new();
    assert_eq!(t.call("").unwrap(), Vec::<String>::new());
    assert!(
        t.metadata()["statistics"]
            .as_array()
            .is_none_or(Vec::is_empty)
    );
}

#[test]
fn wrong_arguments_fail_with_icebergs_texts_and_commit_nothing() {
    let t = Table::filled();
    for (args, want) in [
        (", snapshot_id => 7", "Snapshot not found: 7"),
        // The snapshot is checked before the columns.
        (
            ", snapshot_id => 7, columns => array('x')",
            "Snapshot not found: 7",
        ),
        (", columns => array()", "Columns cannot be null/empty"),
        (", columns => array('x')", "Can't find column x in table {"),
        (
            ", columns => array('s')",
            "Can't compute stats on non-primitive type column: s (struct<4: a: optional int>)",
        ),
    ] {
        let e = t.call(args).unwrap_err().to_string();
        assert!(e.contains(want), "{args}: {e}");
    }
    assert_eq!(t.statistics(t.snapshot()), None);
}
