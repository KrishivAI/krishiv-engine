// SPDX-License-Identifier: Apache-2.0
//! An AI index on an Iceberg table of a declared REST catalog: after every change of the table the
//! index search finds the rows of the exact one, `DROP AI INDEX` takes the folder away, and
//! `remove_orphan_files` on the table leaves it. The Delta side is
//! `krishiv-session/tests/delta_vector_search.rs`.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use futures::executor::block_on;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use serde_json::{Value, json};

use super::write_tests::{Lake, catalog};
use crate::iceberg_rest::test_server::Server;

const Q: &str = "array(100.3, 4.1)";
const CREATE: &str =
    "CREATE AI INDEX i ON lake.db.t (v) OPTIONS (index_type 'ivf_flat', metric 'l2')";

/// An empty table `id int, v array<float>`.
fn metadata(location: &str) -> Value {
    json!({
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c2",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 0,
        "last-column-id": 3,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": false, "type": "int"},
            {"id": 2, "name": "v", "required": false, "type": {
                "type": "list", "element-id": 3, "element": "float", "element-required": false,
            }},
        ]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "snapshots": [],
    })
}

struct Table {
    dir: tempfile::TempDir,
    _server: Server,
    lake: Arc<Mutex<Lake>>,
    s: Session,
}

impl Table {
    /// `lake.db.t` with 300 rows, no two equally far from [`Q`].
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut table = write_table(dir.path()).unwrap();
        table.metadata = metadata(&table.location);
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
        let rows: Vec<String> = (0..300)
            .map(|i| {
                format!(
                    "({i}, array(CAST({} AS FLOAT), CAST({} AS FLOAT)))",
                    i + 1,
                    (i * 7) % 11
                )
            })
            .collect();
        sql(
            &s,
            &format!("INSERT INTO lake.db.t VALUES {}", rows.join(", ")),
        );
        Self {
            dir,
            _server: server,
            lake,
            s,
        }
    }

    /// The index folders beside the table.
    fn folders(&self) -> Vec<PathBuf> {
        std::fs::read_dir(self.dir.path().join("db"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                let name = p.file_name().unwrap().to_string_lossy();
                name.starts_with("__ai_index_")
            })
            .collect()
    }

    fn properties(&self) -> String {
        self.lake.lock().unwrap().metadata["properties"].to_string()
    }

    /// The search with every list of the index read, the exact one and an ordinary `ORDER BY`
    /// find the same rows, and the first of them used the index.
    #[track_caller]
    fn same_rows(&self, step: &str) {
        let search = |more: &str| {
            format!("SELECT id FROM vector_search(TABLE(lake.db.t), 'v', {Q}, top_k => 5{more})")
        };
        let sorted = ids(&sql(
            &self.s,
            "SELECT id FROM lake.db.t ORDER BY vector_l2_distance(v, \
             array(CAST(100.3 AS FLOAT), CAST(4.1 AS FLOAT))) NULLS LAST LIMIT 5",
        ));
        assert_eq!(sorted.len(), 5, "{step}");
        assert_eq!(
            ids(&sql(&self.s, &search(", exact => true"))),
            sorted,
            "{step}: exact"
        );
        sql(&self.s, "SET krishiv.aiIndex.nprobe = 1000000");
        assert_eq!(ids(&sql(&self.s, &search(""))), sorted, "{step}: index");
        let plan = sql(&self.s, &format!("EXPLAIN {}", search("")));
        let plan = plan[0].column(0).as_string::<i32>().value(0).to_owned();
        assert!(plan.contains("approximate"), "{step}: {plan}");
    }
}

#[track_caller]
fn sql(s: &Session, text: &str) -> Vec<RecordBatch> {
    block_on(async { s.sql(text).await?.collect().await }).unwrap_or_else(|e| panic!("{text}: {e}"))
}

fn ids(batches: &[RecordBatch]) -> Vec<i32> {
    batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect()
}

/// Every file below `dir`, sorted.
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(dir) = todo.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                todo.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

#[test]
fn an_index_and_the_exact_search_agree_after_every_change() {
    let t = Table::new();
    sql(&t.s, CREATE);
    assert_eq!(t.folders().len(), 1);
    assert!(
        t.properties().contains("krishiv.ai-index"),
        "{}",
        t.properties()
    );
    t.same_rows("built");
    for step in [
        // Beside the best rows, so a missed file or a deleted row shows.
        "INSERT INTO lake.db.t VALUES (1000, array(100.25f, 4f)), (1001, array(500f, 1f))",
        "DELETE FROM lake.db.t WHERE id IN (99, 100)",
        "UPDATE lake.db.t SET v = array(100.5f, 4f) WHERE id = 7",
        "REFRESH AI INDEX i ON lake.db.t",
        "DELETE FROM lake.db.t WHERE id = 1000",
        "INSERT INTO lake.db.t VALUES (99, array(100f, 4f)), (1002, NULL)",
        "REFRESH AI INDEX i ON lake.db.t",
        "DELETE FROM lake.db.t WHERE id % 3 = 0",
    ] {
        sql(&t.s, step);
        t.same_rows(step);
    }
    sql(&t.s, "DROP AI INDEX i ON lake.db.t");
    assert!(t.folders().is_empty(), "{:?}", t.folders());
    assert!(
        !t.properties().contains("krishiv.ai-index"),
        "{}",
        t.properties()
    );
}

#[test]
fn remove_orphan_files_leaves_the_index() {
    let t = Table::new();
    sql(&t.s, CREATE);
    let folder = t.folders().remove(0);
    let index = files(&folder);
    assert!(!index.is_empty());
    let orphan = t.dir.path().join("db/t/data/orphan.parquet");
    std::fs::write(&orphan, b"left behind").unwrap();
    // Every file is older than the procedure's default age, so only its place spares the index.
    let old = SystemTime::now() - Duration::from_secs(10 * 24 * 3600);
    for file in index.iter().chain([&orphan]) {
        std::fs::File::options()
            .write(true)
            .open(file)
            .unwrap()
            .set_modified(old)
            .unwrap();
    }
    sql(
        &t.s,
        "CALL lake.system.remove_orphan_files(table => 'db.t')",
    );
    assert!(!orphan.exists(), "the procedure removed nothing");
    assert_eq!(files(&folder), index);
    t.same_rows("after remove_orphan_files");
}
