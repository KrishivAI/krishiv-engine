// SPDX-License-Identifier: Apache-2.0
//! Tests of [`read_manifest`] and of the maintenance walks that refuse an
//! encrypted manifest through it.

use std::collections::HashMap;

use iceberg::io::FileIO;
use iceberg::spec::{ManifestContentType, ManifestFile, ManifestListWriter, TableMetadata};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_io::IoScheduler;

use super::super::maintenance::expire::{Charge, ManifestCache, reachable};
use super::super::scan::read_manifest_files;
use super::super::storage::StorageRegistration;
use super::super::tests::local;
use super::{MetadataReader, read_manifest};

/// A table whose one snapshot lists one manifest with key metadata. The
/// manifest itself does not exist: a refusal has to come before any read.
pub(crate) struct EncryptedTable {
    pub(crate) io: FileIO,
    pub(crate) metadata: TableMetadata,
    pub(crate) manifests: Vec<ManifestFile>,
    _keep: (
        tempfile::TempDir,
        std::sync::Arc<IoScheduler>,
        StorageRegistration,
    ),
}

impl EncryptedTable {
    pub(crate) async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (sched, reg) = local(dir.path());
        let io = reg.file_io();
        let root = krishiv_exec::files::file_url(dir.path());
        let list = format!("{root}/snap-1.avro");
        let mut w = ManifestListWriter::v2(
            io.new_output(&list).unwrap().writer().await.unwrap(),
            1,
            None,
            1,
        );
        w.add_manifests(std::iter::once(manifest(
            &format!("{root}/absent.avro"),
            10,
        )))
        .unwrap();
        w.close().await.unwrap();
        let metadata = serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": root,
            "last-sequence-number": 1,
            "last-updated-ms": 1_700_000_000_000_i64,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": false, "type": "long"}
            ]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
            "current-snapshot-id": 1,
            "snapshots": [{
                "snapshot-id": 1,
                "sequence-number": 1,
                "timestamp-ms": 1_700_000_000_000_i64,
                "manifest-list": list,
                "summary": {"operation": "append"},
                "schema-id": 0
            }],
            "refs": {"main": {"snapshot-id": 1, "type": "branch"}}
        }))
        .unwrap();
        let manifests = read_manifest_files(&io, &list, 2, u64::MAX).await.unwrap();
        assert!(manifests[0].key_metadata.is_some());
        Self {
            io,
            metadata,
            manifests,
            _keep: (dir, sched, reg),
        }
    }
}

pub(crate) fn manifest(path: &str, length: i64) -> ManifestFile {
    ManifestFile {
        manifest_path: path.to_owned(),
        manifest_length: length,
        partition_spec_id: 0,
        content: ManifestContentType::Data,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 1,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(1),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        partitions: None,
        key_metadata: Some(vec![1, 2, 3]),
        first_row_id: None,
    }
}

/// `e` is the refusal of `feature`.
pub(crate) fn assert_refused(e: &KrishivError, feature: &str) {
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(e.to_string().contains(feature), "{e}");
}

#[tokio::test]
async fn an_encrypted_manifest_is_refused_before_it_is_read() {
    let t = EncryptedTable::new().await;
    let e = read_manifest(&t.io, &t.manifests[0], "doing this", u64::MAX)
        .await
        .unwrap_err();
    assert_refused(&e, "doing this");
}

#[tokio::test]
async fn a_plain_manifest_is_read_at_its_listed_length() {
    let dir = tempfile::tempdir().unwrap();
    let (_sched, reg) = local(dir.path());
    let io = reg.file_io();
    let path = format!("{}/m.avro", krishiv_exec::files::file_url(dir.path()));
    std::fs::write(dir.path().join("m.avro"), b"0123456789").unwrap();
    let plain = |length| ManifestFile {
        key_metadata: None,
        ..manifest(&path, length)
    };
    // An entry without a length is read at the size the store lists.
    for length in [10, 0, -1] {
        let bytes = read_manifest(&io, &plain(length), "", 10).await.unwrap();
        assert_eq!(&bytes[..], b"0123456789", "length {length}");
    }
    for length in [9, 11] {
        assert!(
            read_manifest(&io, &plain(length), "", 100).await.is_err(),
            "length {length}"
        );
    }
    let e = read_manifest(&io, &plain(10), "", 9).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
}

/// `expire_snapshots`, `remove_orphan_files` and `register_table` walk a
/// snapshot's files with `reachable`.
#[tokio::test]
async fn an_encrypted_manifest_stops_the_walk_of_a_snapshots_files() {
    let t = EncryptedTable::new().await;
    // Also when the walk of another snapshot, which lists the manifest as
    // plain, has kept its entries.
    let mut kept = ManifestCache::new();
    let path = t.manifests[0].manifest_path.clone();
    kept.insert((path, false), Vec::new().into());
    for mut cache in [ManifestCache::new(), kept] {
        let e = reachable(
            MetadataReader::plain(&t.io, u64::MAX),
            &t.metadata,
            1,
            &mut cache,
            &mut HashMap::new(),
            &mut Charge::new(None, "test"),
        )
        .await
        .unwrap_err();
        assert_refused(
            &e,
            "finding the files of an Iceberg snapshot with encrypted manifests",
        );
    }
}
