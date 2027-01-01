// SPDX-License-Identifier: Apache-2.0
//! Plans over the encrypted tables Iceberg Java 1.12.0 wrote
//! (`tests/fixtures/iceberg-1.12.0/encryption/`), from the test master key
//! down to the deletion vectors, and mixes of plain and encrypted files, each
//! of which must fail.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array as _, ArrayRef};
use arrow_cast::display::array_value_to_string;
use iceberg::encryption::{AesGcmCipher, SecureKey};
use iceberg::io::FileIO;
use iceberg::spec::{ManifestFile, TableMetadata};
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_io::{FileRef, IoConfig, IoScheduler, StoreId, VersionToken};
use krishiv_memory::{ConsumerHandle, MemoryConfig, MemoryPool, TreePool};
use serde_json::Value;

use super::deletes::read_dv;
use super::manifest_cache::ManifestCache;
use super::manifest_read::tests::{EncryptedTable, assert_refused, manifest};
use super::metadata_tables::MetadataTableKind;
use super::read_format::kind_of;
use super::scan::{PlanEnv, check_all_encrypted, check_files_match, plan, table_snapshot};
use super::storage::StorageRegistration;
use super::table::{IcebergMetadata, IcebergTable};
use super::tests::local_on;
use crate::plan::tests::file;
use crate::plan::{
    ContentFile, ContentKind, KeyMetadata, ManifestFilter, PruneOptions, ScanPlan, TableSnapshot,
    VersionSpec, WriterMetrics,
};

/// The folder that holds the warehouse, whose paths start with `/wh`.
fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg-1.12.0/encryption")
}

pub(super) fn tables() -> serde_json::Map<String, Value> {
    let all = std::fs::read(fixtures().join("wh/EXPECTED.json")).unwrap();
    let all: Value = serde_json::from_slice(&all).unwrap();
    all["tables"].as_object().unwrap().clone()
}

pub(super) fn metadata(table: &Value) -> TableMetadata {
    let path = table["metadata"].as_str().unwrap().trim_start_matches('/');
    serde_json::from_slice(&std::fs::read(fixtures().join(path)).unwrap()).unwrap()
}

pub(super) fn warehouse() -> (Arc<IoScheduler>, StorageRegistration) {
    let store = object_store::local::LocalFileSystem::new_with_prefix(fixtures()).unwrap();
    local_on(Path::new("/wh"), Arc::new(store), IoConfig::default())
}

fn cipher(key: &[u8]) -> AesGcmCipher {
    AesGcmCipher::new(SecureKey::new(key).unwrap())
}

/// The key metadata of snapshot `id`'s manifest list: the master key opens the
/// KEK, the KEK opens the list's key.
fn list_key(m: &TableMetadata, id: i64) -> KeyMetadata {
    let snapshot = m.snapshot_by_id(id).unwrap();
    let list = m
        .encryption_key(snapshot.encryption_key_id().unwrap())
        .unwrap();
    let kek = m.encryption_key(list.encrypted_by_id().unwrap()).unwrap();
    let master = kek.encrypted_by_id().unwrap();
    // `k16` and `k32`: a test key is its name padded with zeros.
    let length = master[1..].parse::<usize>().unwrap();
    let opened = cipher(format!("{master:0<length$}").as_bytes())
        .decrypt(kek.encrypted_key_metadata(), Some(master.as_bytes()))
        .unwrap();
    let made = kek.properties()["KEY_TIMESTAMP"].as_bytes();
    let list = cipher(&opened)
        .decrypt(list.encrypted_key_metadata(), Some(made))
        .unwrap();
    KeyMetadata::from(list.as_slice())
}

pub(super) fn encrypted_snapshot(m: &TableMetadata, id: i64) -> TableSnapshot {
    TableSnapshot {
        manifest_list_key: Some(list_key(m, id)),
        ..table_snapshot(m, &VersionSpec::Id(id)).unwrap()
    }
}

/// The table of `fixture` with the keys of its manifest lists. Tables with an
/// encryption key do not open yet, so it is opened without its key's name.
pub(super) fn opened(reg: &StorageRegistration, fixture: &Value) -> IcebergTable {
    let m = metadata(fixture);
    let mut json = serde_json::to_value(&m).unwrap();
    let properties = json["properties"].as_object_mut().unwrap();
    properties.remove("encryption.key-id").unwrap();
    let mut table = IcebergTable::from_metadata(
        reg,
        &IcebergMetadata::from_json(json).unwrap(),
        fixture["metadata"].as_str().unwrap(),
        &["db".to_owned()],
        "t",
        &Config::new(),
    )
    .unwrap();
    let ids = m.snapshots().map(|s| s.snapshot_id());
    table.list_keys = Arc::new(ids.map(|id| (id, list_key(&m, id))).collect());
    table
}

pub(super) async fn plan_with(
    io: &FileIO,
    snapshot: &TableSnapshot,
    cache: Option<&ManifestCache>,
) -> Result<ScanPlan, KrishivError> {
    let metrics = WriterMetrics::default();
    let env = PlanEnv {
        max_metadata_bytes: 1 << 20,
        metrics: &metrics,
        cache: cache.map(|c| (c, 1 << 20)),
    };
    let all = ManifestFilter::All;
    plan(io, snapshot, None, all, PruneOptions::default(), env).await
}

fn assert_decryption_failed(e: &KrishivError, reason: &str) {
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergDecryptionFailed,
        "{e}"
    );
    assert!(e.to_string().contains(reason), "{e}");
}

/// Every snapshot of every table, with one and two KEKs and master keys of 16
/// and 32 bytes: the plan's rows less the vectors' positions are Java's rows,
/// each file has the key Java lists for it, and no data file is opened.
#[tokio::test]
async fn javas_encrypted_snapshots_are_planned() {
    let (sched, reg) = warehouse();
    let io = sched.context();
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let mem = Arc::new(ConsumerHandle::register(pool, "t", None));
    let locate = |path: &str| -> Result<FileRef, KrishivError> {
        let path = path.trim_start_matches("file:").trim_start_matches('/');
        Ok(FileRef {
            store: StoreId::new("file://"),
            path: path.into(),
            size: 0,
            version: VersionToken::Immutable,
            modified_micros: None,
        })
    };
    let (mut snapshots, mut vectors) = (0, 0);
    for (name, table) in tables() {
        let m = metadata(&table);
        for (id, rows) in table["snapshots"].as_object().unwrap() {
            let snapshot = encrypted_snapshot(&m, id.parse().unwrap());
            let p = plan_with(&reg.file_io(), &snapshot, None).await.unwrap();
            let mut left: u64 = p.tasks.iter().map(|t| t.file.file.record_count).sum();
            for d in &p.delete_files {
                if d.entry.file.content == ContentKind::PositionDeletes {
                    let (positions, held) =
                        read_dv(&io, &locate, &mem, &d.entry.file).await.unwrap();
                    assert_eq!(positions.len(), d.entry.file.record_count);
                    assert_eq!(held.size() as u64, positions.len() * 8);
                    vectors += 1;
                    left -= positions.len();
                } else {
                    left -= d.entry.file.record_count;
                }
            }
            assert_eq!(left, rows.as_array().unwrap().len() as u64, "{name} {id}");
            let files = p.tasks.iter().map(|t| &t.file.file);
            for f in files.chain(p.delete_files.iter().map(|d| &d.entry.file)) {
                let listed = &table["files"][f.path.trim_start_matches("file:")];
                let key = listed["key"].as_str().unwrap();
                let stored = f.key_metadata.as_ref().unwrap().expose();
                let stored: String = stored.iter().map(|b| format!("{b:02x}")).collect();
                assert!(stored.contains(key), "{name} {}", f.path);
                assert!(format!("{f:?}").contains("key_metadata: Some(KeyMetadata(..))"));
            }
            snapshots += 1;
        }
    }
    assert!(snapshots > 15 && vectors >= 3, "{snapshots} {vectors}");
}

/// Everybody with the storage registration shares the cache.
#[tokio::test]
async fn an_encrypted_manifest_is_not_cached() {
    let (sched, reg) = warehouse();
    let m = metadata(&tables()["append"]);
    let snapshot = encrypted_snapshot(&m, m.current_snapshot_id().unwrap());
    let cache = ManifestCache::default();
    let requests = || {
        let totals = sched.totals();
        totals.requests.load(std::sync::atomic::Ordering::Relaxed)
    };
    plan_with(&reg.file_io(), &snapshot, Some(&cache))
        .await
        .unwrap();
    let first = requests();
    plan_with(&reg.file_io(), &snapshot, Some(&cache))
        .await
        .unwrap();
    assert_eq!(requests(), 2 * first);
}

#[tokio::test]
async fn a_list_does_not_open_with_the_key_of_another_snapshot() {
    let (_sched, reg) = warehouse();
    let m = metadata(&tables()["append"]);
    let ids: BTreeSet<i64> = m.snapshots().map(|s| s.snapshot_id()).collect();
    let [a, b] = ids.into_iter().collect::<Vec<_>>()[..] else {
        panic!("two snapshots");
    };
    let snapshot = TableSnapshot {
        manifest_list_key: Some(list_key(&m, a)),
        ..table_snapshot(&m, &VersionSpec::Id(b)).unwrap()
    };
    let e = plan_with(&reg.file_io(), &snapshot, None)
        .await
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergDecryptionFailed,
        "{e}"
    );
}

/// Until Parquet files can be decrypted, they are refused by name.
#[tokio::test]
async fn an_encrypted_data_file_is_refused_by_name() {
    let (_sched, reg) = warehouse();
    let m = metadata(&tables()["append"]);
    let snapshot = encrypted_snapshot(&m, m.current_snapshot_id().unwrap());
    let p = plan_with(&reg.file_io(), &snapshot, None).await.unwrap();
    let file = &p.tasks[0].file.file;
    let e = kind_of(file, "data files").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    let text = format!(
        "reading encrypted Iceberg Parquet data files ({})",
        file.path
    );
    assert!(e.to_string().contains(&text), "{e}");
}

#[test]
fn a_mix_of_plain_and_encrypted_files_fails() {
    let key = || Some(KeyMetadata::from(&[1, 2, 3][..]));
    let named = |path: &str, key_metadata| ContentFile {
        path: path.to_owned(),
        key_metadata,
        ..file(1)
    };
    let mixed = [named("plain", None), named("secret", key())];
    let e = check_files_match(true, &mixed).unwrap_err();
    assert_decryption_failed(&e, "it is not encrypted, but the manifest naming it is");
    assert!(e.to_string().contains("plain"), "{e}");
    let e = check_files_match(false, &mixed).unwrap_err();
    assert_decryption_failed(&e, "it is encrypted, but the manifest naming it is not");
    assert!(e.to_string().contains("secret"), "{e}");
    check_files_match(false, &mixed[..1]).unwrap();
    check_files_match(true, &mixed[1..]).unwrap();

    let secret = manifest("m.avro", 1);
    let plain = ManifestFile {
        key_metadata: None,
        ..secret.clone()
    };
    check_all_encrypted(std::slice::from_ref(&secret)).unwrap();
    let e = check_all_encrypted(&[secret, plain]).unwrap_err();
    assert_decryption_failed(
        &e,
        "it is not encrypted, but the manifest list naming it is",
    );
}

/// The keys of an encrypted manifest are open in a plain list, so the list's
/// key decides, not the manifest's.
#[tokio::test]
async fn an_encrypted_manifest_of_a_plain_list_is_refused() {
    let t = EncryptedTable::new().await;
    let snapshot = table_snapshot(&t.metadata, &VersionSpec::Current).unwrap();
    let e = plan_with(&t.io, &snapshot, None).await.unwrap_err();
    assert_refused(&e, "encrypted Iceberg manifests");
}

/// A timestamp column without its zone, which arrow shows only with `chrono-tz`.
fn without_zone(c: &ArrayRef) -> ArrayRef {
    match c.as_primitive_opt::<TimestampMicrosecondType>() {
        Some(t) => Arc::new(t.clone().with_timezone_opt(None::<Arc<str>>)),
        None => Arc::clone(c),
    }
}

/// Every metadata table of every table Java wrote: the files are there, and no
/// file's key is.
#[tokio::test]
async fn metadata_tables_show_files_and_no_keys() {
    let (_sched, reg) = warehouse();
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    for (name, fixture) in tables() {
        if fixture["snapshots"].as_object().unwrap().is_empty() {
            continue;
        }
        let table = opened(&reg, &fixture);
        let show = async |kind| {
            let batch = table.metadata_table(kind, None, &pool).await;
            let batch = batch.unwrap_or_else(|e| panic!("{name} {kind:?}: {e}"));
            let cells =
                batch.columns().iter().map(without_zone).flat_map(|c| {
                    (0..c.len()).map(move |row| array_value_to_string(&c, row).unwrap())
                });
            // Binary values are shown in hexadecimal, as the keys are listed.
            cells.collect::<Vec<_>>().join("\n")
        };
        let files = fixture["files"].as_object().unwrap();
        for kind in MetadataTableKind::ALL {
            let text = show(kind).await;
            for (path, listed) in files {
                if let Some(key) = listed["key"].as_str() {
                    assert!(
                        !text.contains(key),
                        "{name} {kind:?} shows the key of {path}"
                    );
                }
            }
        }
        let (content, manifests) = (
            show(MetadataTableKind::AllFiles).await,
            show(MetadataTableKind::AllManifests).await,
        );
        for (path, listed) in files {
            match listed["kind"].as_str().unwrap() {
                "manifest" => assert!(manifests.contains(path), "{name} {path}"),
                "manifest-list" => {}
                _ => assert!(content.contains(path), "{name} {path}"),
            }
        }
    }
}

#[tokio::test]
async fn an_encrypted_snapshot_needs_its_key() {
    let (_sched, reg) = warehouse();
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let mut table = opened(&reg, &tables()["append"]);
    table.snapshot(&VersionSpec::Current).unwrap();
    table.list_keys = Arc::default();
    let reason = "the table was opened without its key";
    let e = table.snapshot(&VersionSpec::Current).unwrap_err();
    assert_decryption_failed(&e, reason);
    for kind in [MetadataTableKind::Manifests, MetadataTableKind::AllEntries] {
        let e = table.metadata_table(kind, None, &pool).await.unwrap_err();
        assert_decryption_failed(&e, reason);
    }
}
