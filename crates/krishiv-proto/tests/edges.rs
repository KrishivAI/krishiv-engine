// SPDX-License-Identifier: Apache-2.0
//! The exchanges of the TPC-H queries that PRE-9 may pipeline. `KRISHIV_PROTO_DATA` lists them for other data;
//! only the footers of the tables are read.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::path::{Path, PathBuf};

use krishiv_proto::edges::{Edge, Limits, Reason, edges};
use krishiv_proto::session::{Host, HostArgs};

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

async fn listed(host: &Host, query: u32, slots: u64, split: u64) -> Vec<Edge> {
    let sql = repo().join(format!("bench/queries/tpch/q{query:02}.sql"));
    let sql = std::fs::read_to_string(sql).unwrap();
    let plan = host.session.plan(&sql).await.unwrap();
    let (stages, tasks) = host.cut(&plan, 4, split).unwrap();
    let limits = Limits {
        slots,
        buffer_total: 64 << 20,
        pair_most: 1 << 20,
        pair_least: 64 << 10,
        last_reads_streams: false,
    };
    edges(&stages, &tasks, limits)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_edges_of_tpch_keep_the_rules() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = repo().join("crates/krishiv-exec/tests/fixtures/tpch-sf0.01-parquet");
    let data = std::env::var_os("KRISHIV_PROTO_DATA").map_or(fixture, PathBuf::from);
    let args = HostArgs {
        data,
        dir: dir.path().to_owned(),
        slots: 1,
        memory: None,
        net: krishiv_proto::net::NetArgs::default(),
    };
    let host = Host::open(&args).await.unwrap();
    let slots = setting("KRISHIV_PROTO_TEST_SLOTS", 8);
    let split = setting("KRISHIV_PROTO_MAX_PARTITION_BYTES", 128 << 20);
    for query in 1..=22 {
        let found = listed(&host, query, slots, split).await;
        assert!(!found.is_empty(), "q{query} has no exchange");
        for e in &found {
            println!(
                "q{query:02} stage {} -> {}: {} x {} tasks, late rows {}, {:?}",
                e.producer, e.reader, e.tasks.0, e.tasks.1, e.late_rows, e.blocking
            );
            assert!(!e.pipelined() || e.tasks.0 <= slots);
        }
        // Without a slot no producer can run beside its reader.
        for e in listed(&host, query, 0, split).await {
            assert!(!e.pipelined());
            assert!(e.blocking.iter().all(|r| *r != Reason::Buffers));
        }
    }
}
