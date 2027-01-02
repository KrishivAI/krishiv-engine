// SPDX-License-Identifier: Apache-2.0
//! A collected result of a table with delete files, larger than the query's memory limit: its
//! drivers hand in their rows in order, so a driver ahead of its turn parks its scan's share and the
//! one whose turn it is passes the scan gate. Both calls go through the source that applies the
//! deletes.

use std::time::Duration;

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::{EngineRuntime, Session};

use super::dml_tests::{run, writable};
use super::write_tests::catalog;

/// The rows with an id from 100, each `repeat(id, 200)`: about 480 MB.
const ROWS: i64 = 400_000;
/// The query's memory limit.
const LIMIT: u64 = 32 << 20;

#[test]
fn an_ordered_read_of_a_table_with_deletes_does_not_hang_under_a_small_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = write_table(dir.path()).unwrap();
    let properties = &mut table.metadata["properties"];
    properties["write.delete.mode"] = "merge-on-read".into();
    // Many row groups, so every driver has one to read.
    properties["write.parquet.row-group-size-bytes"] = "4194304".into();
    let (server, lake) = catalog(&table, &[]);
    {
        let s = writable(&server);
        run(
            &s,
            &format!(
                "INSERT INTO lake.db.t SELECT id, repeat(cast(id AS STRING), 200) \
                 FROM range(100, {})",
                100 + ROWS
            ),
        )
        .unwrap();
        run(&s, "DELETE FROM lake.db.t WHERE id % 1000 = 0").unwrap();
    }
    assert!(
        lake.lock().unwrap().metadata["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["summary"]["added-position-deletes"].is_string()),
        "the DELETE wrote no delete file"
    );

    // The drivers whatever the host has.
    let executor = krishiv_exec::TokioExecutor::new(&krishiv_exec::ExecutorConfig {
        compute_threads: 12,
        io_threads: 2,
        blocking_threads: 4,
        io_blocking_threads: 2,
        release_when_idle: true,
    })
    .unwrap();
    let setup = krishiv_session::catalog_registry::CatalogSetup::new(
        krishiv_session::catalog_decl::DeclMode::Embedded,
    )
    .factory(std::sync::Arc::new(super::IcebergRestFactory))
    .setting("krishiv.catalog.lake.type", "iceberg-rest")
    .setting("krishiv.catalog.lake.uri", server.base.as_str())
    .setting("krishiv.catalog.lake.storage", "allowed-prefixes");
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .executor(executor)
        .config("krishiv.memory.limit", "32MB")
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let sql = "SELECT id, cast(name AS BINARY) b FROM lake.db.t WHERE id >= 100";
        let read = block_on(async { s.sql(sql).await?.collect_with_profile().await });
        let _ = tx.send(read.map_err(|e| e.to_string()));
    });
    let (batches, profile) = rx
        .recv_timeout(Duration::from_secs(120))
        .expect("the query hung")
        .unwrap();

    let mut ids: Vec<i64> = Vec::new();
    for b in &batches {
        let of_batch = b.column(0).as_primitive::<arrow_array::types::Int64Type>();
        let names = b.column(1).as_binary_view();
        for (id, name) in of_batch.values().iter().zip(names) {
            assert_eq!(name.unwrap(), id.to_string().repeat(200).as_bytes());
            ids.push(*id);
        }
    }
    ids.sort_unstable();
    let expected: Vec<i64> = (100..100 + ROWS).filter(|id| id % 1000 != 0).collect();
    assert!(
        ids == expected,
        "{} rows, not {}",
        ids.len(),
        expected.len()
    );
    let memory = profile.metrics.memory;
    assert!(memory.peak_reserved <= LIMIT, "{memory:?}");
    assert!(memory.scan_unreserved_peak <= LIMIT / 4, "{memory:?}");
}
