// SPDX-License-Identifier: Apache-2.0
//! Lance tables on `s3a://` and `abfss://` through the session (features `lance` and `cloud`): the save
//! modes and time travel, with the stores set up from the session's configuration.
//!
//! Each test needs an emulator (otherwise it returns at once): `KRISHIV_TEST_S3_ENDPOINT` (MinIO,
//! bucket `krishiv-test`) or `KRISHIV_TEST_AZURE_ENDPOINT` (Azurite, container `krishiv-test`).
//! `tests/scripts/object_store_emulators.sh` starts both. Commits, races and refusals are tested in
//! `krishiv-connectors-lance`.
#![cfg(test)]

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

/// Azurite's published development key (fixed by Microsoft, not a secret).
const AZURITE_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

fn endpoint(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn session(settings: &[(&str, &str)]) -> Session {
    let s = Session::new().unwrap();
    for (key, value) in settings {
        s.conf().set(key, value).unwrap();
    }
    s
}

fn save(s: &Session, id: i32, mode: &str, path: &str) -> Result<(), KrishivError> {
    let rows = block_on(s.sql(&format!("SELECT {id} AS id")))?;
    block_on(rows.write().format("lance").mode(mode).save(path))
}

/// The ids in the table, sorted.
fn ids(s: &Session, path: &str, version: Option<u64>) -> Vec<i32> {
    let mut reader = s.read().format("lance");
    if let Some(version) = version {
        reader = reader.option("version", version.to_string().as_str());
    }
    let batches = block_on(reader.load([path]).collect()).unwrap();
    let mut ids: Vec<i32> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect();
    ids.sort_unstable();
    ids
}

fn saves_and_reads(settings: &[(&str, &str)], bucket: &str) {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = format!("{bucket}/lance-session-{}-{nanos}/t", std::process::id());
    let s = session(settings);
    save(&s, 1, "errorifexists", &path).unwrap();
    let e = save(&s, 2, "errorifexists", &path).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewAlreadyExists);
    save(&s, 2, "append", &path).unwrap();
    assert_eq!(ids(&s, &path, None), [1, 2]);
    save(&s, 9, "overwrite", &path).unwrap();

    // Another session, which has read nothing of the table yet.
    let s = session(settings);
    assert_eq!(ids(&s, &path, None), [9]);
    assert_eq!(ids(&s, &path, Some(2)), [1, 2]);
    let read = block_on(s.sql(&format!("SELECT id FROM lance.`{path}` WHERE id > 5"))).unwrap();
    let rows: usize = block_on(read.collect())
        .unwrap()
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .sum();
    assert_eq!(rows, 1);
}

#[test]
fn lance_saves_and_reads_over_s3a() {
    let Some(endpoint) = endpoint("KRISHIV_TEST_S3_ENDPOINT") else {
        return;
    };
    let settings = [
        ("fs.s3a.endpoint", endpoint.as_str()),
        ("fs.s3a.access.key", "minioadmin"),
        ("fs.s3a.secret.key", "minioadmin"),
        ("fs.s3a.path.style.access", "true"),
        ("fs.s3a.endpoint.region", "us-east-1"),
    ];
    saves_and_reads(&settings, "s3a://krishiv-test");
}

#[test]
fn lance_saves_and_reads_over_abfss() {
    let Some(endpoint) = endpoint("KRISHIV_TEST_AZURE_ENDPOINT") else {
        return;
    };
    let settings = [
        ("fs.azure.endpoint", endpoint.as_str()),
        ("fs.azure.account.name", "devstoreaccount1"),
        ("fs.azure.account.key.devstoreaccount1", AZURITE_KEY),
    ];
    let bucket = "abfss://krishiv-test@devstoreaccount1.dfs.core.windows.net";
    saves_and_reads(&settings, bucket);
}
