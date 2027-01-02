// SPDX-License-Identifier: Apache-2.0
//! Encrypted tables we write, for Iceberg Java 1.12.0 to read.
//!
//! Step 1 of `tests/scripts/iceberg_encryption_readback.sh`, `#[ignore]`d because
//! step 2 needs Docker: [`krishiv_writes_encrypted_tables`] writes each table into
//! `$KRISHIV_ICEBERG_ENC_OUT/wh/<table>`, its last metadata as
//! `last.metadata.json`, and the rows of every snapshot into `KRISHIV.json`. In
//! step 2 Spark reads them with Iceberg's own encryption manager and compares.

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::super::super::provider_tests::env_in;
use super::maintained::merge_manifests;
use super::*;

const OUT_VAR: &str = "KRISHIV_ICEBERG_ENC_OUT";

/// An empty encrypted Avro table in `wh/<name>`, its Avro files written with `codec`.
fn create(wh: &Path, name: &str, master: &str, length: u8, codec: &str) -> Secret {
    let dir = tempfile::Builder::new()
        .prefix(name)
        .rand_bytes(0)
        .tempdir_in(wh)
        .unwrap();
    let store = Arc::new(object_store::local::LocalFileSystem::new());
    let env = env_in(dir, store, krishiv_io::IoConfig::default());
    Secret::over(
        env,
        &[
            ("encryption.key-id", master),
            ("encryption.data-key-length", &length.to_string()),
            ("write.format.default", "avro"),
            ("write.avro.compression-codec", codec),
        ],
    )
}

fn delete(t: &Secret, condition: &str) {
    Mor::over(&t.env, t.open(), RowLevelOperation::Delete)
        .delete(condition)
        .unwrap();
}

/// Writes the last metadata where step 2 looks for it, keeps the files, and gives
/// what we read of every snapshot, and `length`, the bytes of every data key.
fn finish(t: Secret, length: u8) -> Value {
    let m = t.catalog.metadata();
    let mut snapshots = serde_json::Map::new();
    for s in m.snapshots() {
        let id = s.snapshot_id();
        let p = t.env.provider(&t.table(), &VersionSpec::Id(id)).unwrap();
        let rows = provider_session(p)
            .rows("SELECT CAST(id AS STRING), CAST(x AS STRING), CAST(name AS STRING) FROM t");
        snapshots.insert(id.to_string(), json!(rows));
    }
    let (kek, _) = entries(&m).into_values().partition::<Vec<_>, _>(|k| {
        k.encrypted_by_id() == m.properties().get("encryption.key-id").map(String::as_str)
    });
    let out = json!({
        "current": m.current_snapshot_id().unwrap().to_string(),
        "data_key_length": length,
        "key_encryption_keys": kek.len(),
        "snapshots": snapshots,
    });
    let dir = t.env.dir.keep();
    let text = serde_json::to_vec(&m).unwrap();
    std::fs::write(dir.join("last.metadata.json"), text).unwrap();
    out
}

#[test]
#[ignore = "step 1 of tests/scripts/iceberg_encryption_readback.sh (needs Docker for step 2)"]
fn krishiv_writes_encrypted_tables() {
    let out = std::env::var(OUT_VAR).unwrap_or_else(|_| panic!("{OUT_VAR} names the output"));
    let out = PathBuf::from(out);
    let wh = out.join("wh");
    std::fs::create_dir_all(&wh).unwrap();
    let mut tables = serde_json::Map::new();

    // Each length of a data key, under a master key of 16 and of 32 bytes: two
    // appends and deletion vectors.
    for (name, master, length) in [
        ("aes128", "k16", 16),
        ("aes192", "k16", 24),
        ("aes256", "k32", 32),
    ] {
        let t = create(&wh, name, master, length, "gzip");
        t.append(0, 6);
        t.append(6, 9);
        delete(&t, "id IN (1, 7)");
        tables.insert(name.to_owned(), finish(t, length));
    }

    // Lists under a KEK of 731 days ago and under the one that replaced it.
    let t = create(&wh, "rotated", "k16", 16, "gzip");
    t.append(0, 2);
    age(&t);
    t.append(2, 5);
    tables.insert("rotated".to_owned(), finish(t, 16));

    // Files of more than one block of 1 MiB, and manifests written again.
    let t = create(&wh, "maintained", "k16", 16, "uncompressed");
    t.append(0, 200_000);
    for from in [200_000, 200_010, 200_020] {
        t.append(from, from + 10);
    }
    merge_manifests(&t);
    delete(&t, "id IN (3, 199999, 200005)");
    let largest = walk(&local_path(&t.env.at("secret")))
        .iter()
        .map(|f| std::fs::metadata(f).unwrap().len())
        .max();
    assert!(largest > Some(1 << 20), "one block only: {largest:?}");
    tables.insert("maintained".to_owned(), finish(t, 16));

    let text = serde_json::to_vec(&Value::Object(tables)).unwrap();
    std::fs::write(out.join("KRISHIV.json"), text).unwrap();
}
