// SPDX-License-Identifier: Apache-2.0
//! Step 1 of `tests/scripts/iceberg_mv_delta_readback.sh` (`#[ignore]`d: the default gate never
//! runs it): the Iceberg MV sink writes a format v2 MV table through `commit_delta` (a seed, a
//! keyed update + delete + insert, a delete-only change, a bag change deleting one of two
//! copies) into `$KRISHIV_ICEBERG_MV_OUT/wh`, and records in `$KRISHIV_ICEBERG_MV_OUT/KRISHIV-MV.json`
//! the metadata file, each snapshot's id, operation and Iceberg summary, and the rows Krishiv
//! reads at each snapshot. Step 2 (`iceberg_mv_delta_readback.py`) has PyIceberg read the same
//! table (its own scan with the position deletes applied, its own listing of the live files) and
//! compares: rows at every snapshot, and the summary's `total-records`, `total-data-files`,
//! `total-delete-files` and `total-position-deletes` against the files PyIceberg lists.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
use krishiv_exec::mv_table::{MvDelta, SinkCommit, TableVersion, commit_delta};
use krishiv_exec::{ExecutorConfig, TokioExecutor};
use krishiv_memory::{MemoryConfig, MemoryPool as _, TreePool};
use krishiv_types::batch::{Batch, Weights};
use serde_json::json;

use super::mv_sink_tests::{Fixture, commit, own, snapshot_of};
use super::provider_tests::{env_in, ixn_schema, provider_session};
use super::sink_tests::{Catalog, create, input_schema, local_path};
use super::table::IcebergTable;
use crate::plan::VersionSpec;

const OUT_VAR: &str = "KRISHIV_ICEBERG_MV_OUT";

fn named(rows: &[(i64, &str)]) -> RecordBatch {
    let names: Vec<String> = rows.iter().map(|r| r.1.to_owned()).collect();
    let names: ArrayRef = match krishiv_types::DataType::String.to_arrow() {
        arrow_schema::DataType::Utf8View => Arc::new(arrow_array::StringViewArray::from(names)),
        _ => Arc::new(arrow_array::StringArray::from(names)),
    };
    RecordBatch::try_new(
        input_schema(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|r| (r.0 % 3) as i32).collect::<Vec<_>>(),
            )),
            names,
        ],
    )
    .unwrap()
}

fn change(key: Option<Vec<usize>>, rows: &[(i64, &str, i64)]) -> MvDelta {
    let data = named(&rows.iter().map(|r| (r.0, r.1)).collect::<Vec<_>>());
    let batch = Batch::with_weights(
        data,
        Weights::Column(Int64Array::from(
            rows.iter().map(|r| r.2).collect::<Vec<_>>(),
        )),
    )
    .unwrap();
    MvDelta::new("cat.db.mv", key, vec![batch]).unwrap()
}

/// Krishiv's rows at snapshot `id`, as `[id, x, name]` arrays sorted by their JSON text.
fn rows_at(f: &Fixture, id: i64) -> Vec<serde_json::Value> {
    let table = f
        .env
        .rt
        .block_on(IcebergTable::load(
            &f.env.reg,
            &f.catalog.location(),
            "db",
            "t",
        ))
        .unwrap();
    let p = f.env.provider(&table, &VersionSpec::Id(id)).unwrap();
    let text = super::provider_tests::render(
        &provider_session(p)
            .run("SELECT id, x, name FROM t")
            .unwrap(),
    );
    let mut rows: Vec<serde_json::Value> = text
        .iter()
        .map(|r| {
            let mut c = r.split('|');
            let id: i64 = c.next().unwrap().parse().unwrap();
            let x: i64 = c.next().unwrap().parse().unwrap();
            json!({"id": id, "x": x, "name": c.next().unwrap()})
        })
        .collect();
    rows.sort_by_key(ToString::to_string);
    rows
}

#[test]
#[ignore = "step 1 of tests/scripts/iceberg_mv_delta_readback.sh (step 2 needs PyIceberg)"]
fn krishiv_writes_an_mv_table_by_row_deltas() {
    let out = PathBuf::from(
        std::env::var(OUT_VAR).unwrap_or_else(|_| panic!("{OUT_VAR} names the output directory")),
    );
    std::fs::create_dir_all(&out).unwrap();
    let _ = std::fs::remove_dir_all(out.join("wh"));
    let dir = tempfile::Builder::new()
        .prefix("wh")
        .rand_bytes(0)
        .tempdir_in(&out)
        .unwrap();
    let store = Arc::new(object_store::local::LocalFileSystem::new());
    let env = env_in(dir, store, krishiv_io::IoConfig::default());
    let props = [
        ("write.delete.mode", "merge-on-read"),
        ("write.merge.mode", "merge-on-read"),
    ];
    let table = create(&env, ixn_schema(), false, &props);
    let catalog = Catalog::new(&table);
    let pool = TreePool::new(&MemoryConfig::default()).child("q", None);
    let f = Fixture { env, catalog, pool };
    let executor = TokioExecutor::new(&ExecutorConfig {
        compute_threads: 2,
        blocking_threads: 2,
        ..ExecutorConfig::default()
    })
    .unwrap();
    let sink = f.sink("main").with_executor(executor);
    let mut version: TableVersion = f
        .append(
            &sink,
            &commit(own(), 1),
            vec![named(&[
                (0, "n0"),
                (1, "n1"),
                (2, "n2"),
                (3, "n3"),
                (4, "n4"),
                (2, "n2"),
            ])],
        )
        .unwrap();
    let mut snapshots = vec![snapshot_of(&version)];
    let changes = [
        // A keyed update, delete and insert.
        change(
            Some(vec![0]),
            &[(1, "n1", -1), (1, "u1", 1), (3, "n3", -1), (7, "n7", 1)],
        ),
        // A delete only.
        change(Some(vec![0]), &[(0, "n0", -1)]),
        // A bag change: one of the two copies of (2, n2), and two copies inserted.
        change(None, &[(2, "n2", -1), (8, "n8", 2)]),
    ];
    let uuid = f.uuid();
    for (epoch, delta) in (2..).zip(&changes) {
        let out = f
            .env
            .rt
            .block_on(commit_delta(
                &sink,
                &commit(own(), epoch),
                version,
                &uuid,
                delta,
            ))
            .unwrap();
        let SinkCommit::Committed { version: v } = out else {
            panic!("epoch {epoch} not committed: {out:?}");
        };
        snapshots.push(snapshot_of(&v));
        version = v;
    }
    let m = f.catalog.metadata();
    let record: Vec<serde_json::Value> = snapshots
        .iter()
        .map(|id| {
            let s = m.snapshot_by_id(*id).unwrap();
            json!({
                "id": id,
                "operation": s.summary().operation.as_str(),
                "summary": s.summary().additional_properties,
                "rows": rows_at(&f, *id),
            })
        })
        .collect();
    let metadata = local_path(&f.catalog.location());
    let doc = json!({
        "metadata": metadata.display().to_string(),
        "snapshots": record,
    });
    std::fs::write(
        out.join("KRISHIV-MV.json"),
        serde_json::to_vec_pretty(&doc).unwrap(),
    )
    .unwrap();
    let _kept = f.env.dir.keep();
}
