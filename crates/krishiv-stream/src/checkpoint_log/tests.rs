// SPDX-License-Identifier: Apache-2.0
//! Tests of the typed checkpoint log (design D7) over an in-memory store: manifests listed and
//! read back, the generation files grouped, and the downgrade check (D5) run against the store.

use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use krishiv_types::stream::EpochId;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt as _, PutPayload};

use super::*;
use crate::generation::{EndReason, OnCorruptCheckpoint, VerifyDepth, VerifyOutcome};
use crate::manifest::tests::sample;

const W: WriterId = WriterId([5; 16]);
const N: u16 = 1;

fn log() -> (Arc<InMemory>, CheckpointLog) {
    let store = Arc::new(InMemory::new());
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    (store, CheckpointLog::new(root, W))
}

async fn put_raw(store: &InMemory, rel: &str, bytes: &'static [u8]) {
    let _ = store
        .put(
            &Path::from(format!("q/{rel}")),
            PutPayload::from_static(bytes),
        )
        .await;
}

fn start(state_format_version: u16) -> GenerationStart {
    GenerationStart {
        started_at_ms: 1_765_000_000_000,
        on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
        destructive_hold_back: false,
        verify: VerifyDepth::Structure,
        state_format_version,
        txn_ids: Vec::new(),
    }
}

fn end() -> GenerationEnd {
    GenerationEnd {
        reason: EndReason::Graceful,
        verify: VerifyOutcome::NotNeeded,
        state_removed: false,
        last_manifest: None,
    }
}

fn restore() -> GenerationRestore {
    GenerationRestore {
        restored_from: Some(3),
        fall_back: None,
        sources: Vec::new(),
        next_source_id: 0,
    }
}

fn manifest_at(epoch: u64) -> Manifest {
    let mut m = sample();
    m.epoch = EpochId(epoch);
    m
}

#[tokio::test]
async fn manifests_list_in_epoch_order_and_read_back() {
    let (store, log) = log();
    for e in [10, 2, 3] {
        assert!(log.create_manifest(&manifest_at(e)).await.is_ok());
    }
    put_raw(&store, "manifests/7.json.tmp", b"x").await;
    put_raw(&store, "manifests/notes.txt", b"x").await;
    assert_eq!(log.manifest_epochs().await.ok(), Some(vec![2, 3, 10]));
    let read = log.manifest(10).await.ok().flatten();
    assert_eq!(read, Some(Ok(manifest_at(10))));
    assert_eq!(log.manifest(4).await.ok(), Some(None));
}

#[tokio::test]
async fn a_damaged_manifest_is_a_decode_error_not_a_store_error() {
    let (store, log) = log();
    put_raw(&store, "manifests/5.json", b"not a checkpoint file").await;
    let read = log.manifest(5).await;
    let decoded = read.ok().flatten();
    assert!(
        matches!(&decoded, Some(Err(e)) if e.is_corrupt()),
        "{decoded:?}"
    );
}

#[tokio::test]
async fn another_writers_manifest_is_a_concurrent_update() {
    let (store, log) = log();
    assert!(log.create_manifest(&manifest_at(4)).await.is_ok());
    let other = CheckpointLog::new(
        CheckpointRoot::new(store, Path::from("q")),
        WriterId([6; 16]),
    );
    let r = other.create_manifest(&manifest_at(4)).await;
    assert_eq!(
        r.err().map(|e| e.error_class()),
        Some(ErrorClass::ConcurrentStreamLogUpdate)
    );
    // The writer's own retry is its own create.
    assert!(log.create_manifest(&manifest_at(4)).await.is_ok());
}

#[tokio::test]
async fn generations_group_their_three_files() {
    let (_, log) = log();
    assert!(log.create_start(1, &start(N)).await.is_ok());
    assert!(log.create_start(2, &start(N)).await.is_ok());
    assert!(log.create_restore(2, &restore()).await.is_ok());
    assert!(log.create_end(2, &end()).await.is_ok());
    assert!(log.create_start(3, &start(N)).await.is_ok());
    assert!(log.create_end(3, &end()).await.is_ok());
    let gens = log.generations(None).await.unwrap_or_default();
    let shape: Vec<_> = gens
        .iter()
        .map(|g| (g.generation, g.start.is_ok(), g.restored, g.ended()))
        .collect();
    assert_eq!(
        shape,
        vec![
            (1, true, false, false),
            (2, true, true, true),
            (3, true, false, true)
        ]
    );
    let after = log.generations(Some(2)).await.unwrap_or_default();
    assert_eq!(after.iter().map(|g| g.generation).collect::<Vec<_>>(), [3]);
}

#[tokio::test]
async fn the_downgrade_check_reads_the_store() {
    let (_, log) = log();
    assert!(log.create_start(1, &start(N)).await.is_ok());
    // A newer build's generation 2 restored, then died without an `.end`.
    assert!(log.create_start(2, &start(N + 1)).await.is_ok());
    assert!(log.create_restore(2, &restore()).await.is_ok());
    let r = log.check_downgrade(Some(1), N).await;
    assert_eq!(
        r.err().map(|e| e.error_class()),
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
    // Its manifest reads: nothing above it to check.
    assert!(log.check_downgrade(Some(2), N).await.is_ok());
}

#[tokio::test]
async fn a_damaged_old_record_does_not_stop_a_start() {
    let (store, log) = log();
    put_raw(&store, "generations/1", b"torn").await;
    assert!(log.create_start(2, &start(N)).await.is_ok());
    assert!(log.check_downgrade(Some(1), N).await.is_ok());
    let r = log.check_downgrade(None, N).await;
    let message = r.err().map(|e| e.to_string()).unwrap_or_default();
    assert!(message.contains("generations/1"), "{message}");
}

#[tokio::test]
async fn an_end_without_its_record_is_damaged_and_named() {
    let (_, log) = log();
    assert!(log.create_end(4, &end()).await.is_ok());
    let r = log.check_downgrade(None, N).await;
    let class = r.as_ref().err().map(KrishivError::error_class);
    let message = r.err().map(|e| e.to_string()).unwrap_or_default();
    assert_ne!(
        class,
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
    assert!(message.contains("generations/4"), "{message}");
}

/// A store whose directory listing misses every `.restore` (a local root lists in no defined
/// order, so a `.restore` written during the listing may be missed while the later `.end` is
/// seen). Reads go to the store as usual.
#[derive(Debug, Default)]
struct ListMissesRestore(InMemory);

impl std::fmt::Display for ListMissesRestore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ListMissesRestore")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for ListMissesRestore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
        self.0.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        let mut listed = self.0.list_with_delimiter(prefix).await?;
        listed
            .objects
            .retain(|m| !m.location.as_ref().ends_with(".restore"));
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

/// Fable r1 P3 3: a generation listed with its `.end` and without its `.restore` is read once
/// more, so a newer build's generation that restored is not skipped by the downgrade check.
#[tokio::test]
async fn an_ended_generation_listed_without_its_restore_is_read_again() {
    let store = Arc::new(ListMissesRestore::default());
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    let log = CheckpointLog::new(root, W);
    assert!(log.create_start(1, &start(N + 1)).await.is_ok());
    assert!(log.create_restore(1, &restore()).await.is_ok());
    assert!(log.create_end(1, &end()).await.is_ok());
    assert!(log.create_start(2, &start(N + 1)).await.is_ok());
    assert!(log.create_end(2, &end()).await.is_ok());
    let gens = log.generations(None).await.unwrap_or_default();
    let shape: Vec<_> = gens.iter().map(|g| (g.generation, g.restored)).collect();
    assert_eq!(shape, vec![(1, true), (2, false)]);
    let r = generation::check_downgrade(&gens, None, N);
    assert_eq!(
        r.map_err(|e| e.error_class()).err(),
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
}

/// Fable delta P3 2: an intact generation record that does not decode (one more body field, a
/// valid checksum) is a hard error that names the file and the generation, under both values.
#[tokio::test]
async fn an_intact_record_that_does_not_decode_is_named() {
    let (store, log) = log();
    let mut body = serde_json::to_value(start(N)).unwrap_or_default();
    if let Some(o) = body.as_object_mut() {
        o.insert("field_of_a_newer_build".to_owned(), serde_json::json!(1));
    }
    let bytes = crate::checkpoint_file::encode("generation", 1, W, &body).unwrap_or_default();
    let _ = store
        .put(&Path::from("q/generations/1"), PutPayload::from(bytes))
        .await;
    let r = log.check_downgrade(None, N).await;
    let class = r.as_ref().err().map(KrishivError::error_class);
    let message = r.err().map(|e| e.to_string()).unwrap_or_default();
    assert_eq!(class, Some(ErrorClass::InternalError));
    assert!(
        message.contains("generation 1 (`generations/1`)"),
        "{message}"
    );
    assert!(message.contains("field_of_a_newer_build"), "{message}");
}

fn metadata(id: u128) -> CheckpointMetadata {
    CheckpointMetadata {
        query_id: krishiv_types::stream::QueryId(id),
        created_at_ms: 7,
    }
}

#[tokio::test]
async fn metadata_is_created_once_and_kept() {
    let (_, log) = log();
    let first = log.open_metadata(metadata(1)).await.unwrap();
    assert_eq!(first, metadata(1));
    // A restart passes a fresh id and gets the stored one.
    let again = log.open_metadata(metadata(2)).await.unwrap();
    assert_eq!(again, metadata(1));
}

#[tokio::test]
async fn metadata_missing_beside_epochs_is_refused_and_not_made() {
    for file in ["epochs/0.json", "manifests/0.json"] {
        let (store, log) = log();
        put_raw(&store, file, b"x").await;
        let err = log.open_metadata(metadata(1)).await.unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::StreamingCheckpointMissingMetadataFile,
            "{file}: {err}"
        );
        assert!(!log.has_metadata().await.unwrap(), "{file}");
    }
}

#[tokio::test]
async fn the_newest_restore_is_read_and_a_damaged_one_is_not_skipped() {
    let (store, log) = log();
    assert!(log.newest_restore().await.unwrap().is_none());
    for g in [2, 10] {
        let r = GenerationRestore {
            next_source_id: g,
            ..restore()
        };
        assert!(log.create_restore(g, &r).await.is_ok());
    }
    put_raw(&store, "generations/11", b"no restore yet").await;
    let (g, r) = log.newest_restore().await.unwrap().unwrap();
    assert_eq!((g, r.map(|r| r.next_source_id)), (10, Ok(10)));
    put_raw(&store, "generations/12.restore", b"damaged").await;
    let (g, r) = log.newest_restore().await.unwrap().unwrap();
    assert_eq!(g, 12);
    assert!(r.is_err_and(|e| e.is_corrupt()));
}
