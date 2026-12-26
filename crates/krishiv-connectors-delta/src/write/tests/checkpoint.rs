// SPDX-License-Identifier: Apache-2.0
//! What follows a commit (`write/checkpoint.rs`): the version checksum and, on a table with
//! `delta.checkpointPolicy` = `v2`, a checkpoint with sidecar files. delta-spark's shapes are
//! recorded in `CHECKPOINTS.json`.

use std::collections::BTreeMap;

use krishiv_exec::planner::WriteMode;
use serde_json::Value;

use super::super::NewDeltaTable;
use super::streaming::wide_rows;
use super::{Env, adds, fixtures, ids, modes_schema};

fn new_table(env: &Env, properties: &[(&str, &str)]) -> NewDeltaTable {
    NewDeltaTable::new(
        env.engine.clone(),
        &modes_schema(),
        vec!["p".to_owned()],
        properties
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect::<BTreeMap<_, _>>(),
        None,
    )
    .unwrap()
}

fn checksum(env: &Env, version: u64) -> Value {
    let path = env.dir.join(format!("_delta_log/{version:020}.crc"));
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The keys of delta-spark's checksum of its first append, less those delta_kernel does not
/// write (`allFiles`, and the optional `txnId` and `fileSizeHistogram`).
fn spark_keys() -> Vec<String> {
    let text = std::fs::read_to_string(fixtures().join("CHECKPOINTS.json")).unwrap();
    let goldens: Value = serde_json::from_str(&text).unwrap();
    goldens["checksum"][1]["crc"]
        .as_object()
        .unwrap()
        .keys()
        .filter(|k| !["allFiles", "txnId", "fileSizeHistogram"].contains(&k.as_str()))
        .cloned()
        .collect()
}

#[test]
fn every_commit_writes_a_version_checksum() {
    let env = Env::new();
    let table = new_table(&env, &[]);
    env.write(&table, WriteMode::Append, vec![wide_rows(0, 4)], &[])
        .unwrap();
    env.write(
        &env.open().unwrap(),
        WriteMode::Append,
        vec![wide_rows(10, 4)],
        &[],
    )
    .unwrap();

    let mut sizes = Vec::new();
    for version in 0..=env.latest() {
        sizes.extend(adds(&env.log(version)).iter().map(|a| a["size"].as_u64()));
        let crc = checksum(&env, version);
        let bytes: u64 = sizes.iter().map(|s| s.unwrap()).sum();
        assert_eq!(crc["numFiles"], sizes.len() as u64, "version {version}");
        assert_eq!(crc["tableSizeBytes"], bytes, "version {version}");
        assert_eq!(crc["numMetadata"], 1);
        assert_eq!(crc["numProtocol"], 1);
    }
    let crc = checksum(&env, env.latest());
    for key in spark_keys() {
        assert!(crc.get(&key).is_some(), "no `{key}` in {crc}");
    }

    env.write(
        &env.open().unwrap(),
        WriteMode::Truncate,
        vec![wide_rows(20, 4)],
        &[],
    )
    .unwrap();
    let crc = checksum(&env, env.latest());
    let added = adds(&env.log(env.latest()));
    assert_eq!(crc["numFiles"], added.len() as u64);
}

#[test]
fn a_v2_checkpoint_policy_writes_sidecars() {
    let env = Env::new();
    let table = new_table(
        &env,
        &[
            ("delta.checkpointInterval", "1"),
            ("delta.checkpointPolicy", "v2"),
        ],
    );
    env.write(&table, WriteMode::Append, vec![wide_rows(0, 4)], &[])
        .unwrap();
    // Version 0 creates the table; the interval counts the commits after it.
    env.write(
        &env.open().unwrap(),
        WriteMode::Append,
        vec![wide_rows(10, 4)],
        &[],
    )
    .unwrap();

    let log = env.dir.join("_delta_log");
    let last = log.join("_last_checkpoint");
    let table = env.dir.file_name().unwrap().to_str().unwrap();
    assert!(
        crate::write::checkpoint::wait_for_checkpoint(table),
        "the checkpoint did not finish"
    );
    assert!(last.exists(), "no checkpoint");
    let sidecars = std::fs::read_dir(log.join("_sidecars")).unwrap().count();
    assert!(sidecars > 0);
    assert_eq!(
        ids(&env.read(&env.open().unwrap())),
        vec![0, 1, 2, 3, 10, 11, 12, 13]
    );
}
