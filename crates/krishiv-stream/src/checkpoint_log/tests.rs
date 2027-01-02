// SPDX-License-Identifier: Apache-2.0
//! Tests of the typed checkpoint log (design D7) over an in-memory store: entries listed and
//! read back, the generation files grouped, and the downgrade check (D5) run against the store.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use krishiv_types::stream::{EpochContext, EpochId, EpochRecord, ProfileKind};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt as _, PutPayload};

use super::*;
use crate::checkpoint_level::CHECKPOINT_LEVEL;
use crate::coordinator::retention::Retention;
use crate::coordinator::watermark::{MultipleWatermarkPolicy, WatermarkTracker};
use crate::generation::{EndReason, OnCorruptCheckpoint, VerifyDepth, VerifyOutcome};
use crate::log_entry::{EntryBody, EntryHeader, StartBody, entry_path};
use crate::manifest::tests::sample_at;
use crate::marker::{encode_marker, marker_path};
use crate::record::encode_record;

const W: WriterId = WriterId([5; 16]);
const N: u16 = 1;

fn log() -> (Arc<InMemory>, CheckpointLog) {
    let store = Arc::new(InMemory::new());
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    (store, CheckpointLog::new(root, W))
}

async fn put(store: &InMemory, rel: &str, bytes: Vec<u8>) {
    let path = Path::from(format!("q/{rel}"));
    store.put(&path, bytes.into()).await.unwrap();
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
        state_store: Some("slatedb".to_owned()),
        checkpoint_level: CHECKPOINT_LEVEL,
    }
}

fn end() -> GenerationEnd {
    GenerationEnd {
        reason: EndReason::Graceful,
        verify: VerifyOutcome::NotNeeded,
        state_removed: false,
        last_manifest: None,
        closed_at: None,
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
    let mut m = sample_at(EpochId(epoch));
    m.generation = 0;
    m
}

/// Generation 0's start, then one checkpoint per epoch, at slots 0, 1, ...
async fn filled(log: &CheckpointLog, epochs: &[u64]) -> Vec<EntryHeader> {
    let first = EntryHeader::start(None, None, 0);
    let body = EntryBody::Start(StartBody {
        update_id: None,
        expected_checkpoint: None,
        checkpoint_level: CHECKPOINT_LEVEL,
    });
    assert!(log.create_entry(0, &first, &body).await.unwrap());
    let mut headers = vec![first];
    for (slot, epoch) in (1..).zip(epochs) {
        let header = EntryHeader::checkpoint(headers.last().unwrap(), None, 0, EpochId(*epoch));
        let body = EntryBody::Checkpoint(Box::new(manifest_at(*epoch)));
        assert!(log.create_entry(slot, &header, &body).await.unwrap());
        headers.push(header);
    }
    headers
}

#[tokio::test]
async fn entries_list_in_slot_order_and_read_back() {
    let (store, log) = log();
    filled(&log, &[2, 3, 10]).await;
    put_raw(&store, "log/7.json.tmp", b"x").await;
    put_raw(&store, "log/notes.txt", b"x").await;
    assert_eq!(log.slots(None).await.unwrap(), [0, 1, 2, 3]);
    assert_eq!(log.slots(Some(2)).await.unwrap(), [2, 3]);
    let view = log.view().await.unwrap();
    assert_eq!(view.head_slot(), Some(3));
    let newest = view.candidates().next().unwrap();
    assert_eq!(newest.slot, 3);
    assert_eq!(newest.manifest.ok(), Some(&manifest_at(10)));
}

#[tokio::test]
async fn a_damaged_entry_is_not_a_store_error() {
    let (store, log) = log();
    filled(&log, &[2, 3]).await;
    let path = Path::from(format!("q/{}", entry_path(2)));
    let mut bytes = store
        .get(&path)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    // The last bytes of the body; the header line stays whole.
    let at = bytes.len() - 3;
    bytes[at] ^= 1;
    store.put(&path, bytes.into()).await.unwrap();
    let view = log.view().await.unwrap();
    assert!(view.head().unwrap().is_some());
    let newest = view.candidates().next().unwrap();
    assert_eq!(newest.slot, 2);
    assert!(newest.manifest.as_ref().is_err_and(|e| e.is_corrupt()));
}

#[tokio::test]
async fn another_writers_entry_takes_the_slot() {
    let (store, log) = log();
    let headers = filled(&log, &[4]).await;
    let body = EntryBody::Checkpoint(Box::new(manifest_at(4)));
    let other = CheckpointLog::new(
        CheckpointRoot::new(store, Path::from("q")),
        WriterId([6; 16]),
    );
    assert!(!other.create_entry(1, &headers[1], &body).await.unwrap());
    // The writer's own retry is its own create.
    assert!(log.create_entry(1, &headers[1], &body).await.unwrap());
}

#[tokio::test]
async fn above_tells_a_checkpoint_from_a_newer_start() {
    let (_, log) = log();
    let headers = filled(&log, &[4, 5]).await;
    assert_eq!(log.above(2, None).await.unwrap(), None);
    assert_eq!(
        log.above(1, None).await.unwrap(),
        Some(Above::Other { slot: 2 })
    );
    let newer = EntryHeader::start(headers.last(), None, 1);
    let body = EntryBody::Start(StartBody {
        update_id: None,
        expected_checkpoint: None,
        checkpoint_level: CHECKPOINT_LEVEL,
    });
    assert!(log.create_entry(3, &newer, &body).await.unwrap());
    let replaced = Above::Replaced {
        slot: 3,
        token: None,
    };
    assert_eq!(log.above(1, None).await.unwrap(), Some(replaced));
    // A start with a token is not replaced by one without.
    assert_eq!(
        log.above(1, Some(1)).await.unwrap(),
        Some(Above::Other { slot: 3 })
    );
}

#[tokio::test]
async fn a_view_lists_from_the_newest_hint() {
    let (_, log) = log();
    filled(&log, &[4, 5, 6]).await;
    assert_eq!(log.hint().await.unwrap(), None);
    log.create_hint(1).await.unwrap();
    log.create_hint(2).await.unwrap();
    // A hint that is already there is no error.
    log.create_hint(2).await.unwrap();
    log.clear_hints(2).await.unwrap();
    assert_eq!(log.hint().await.unwrap(), Some(2));
    let view = log.view().await.unwrap();
    let slots: Vec<u64> = view.candidates().map(|c| c.slot).collect();
    assert_eq!((view.head_slot(), slots.first()), (Some(3), Some(&3)));
    assert!(!slots.contains(&1), "the list starts at the hint");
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
async fn only_a_generations_own_files_count_as_one() {
    let (_, log) = log();
    for name in ["4294967295.bak", "9.restore.old", "old", "8.END"] {
        let rel = format!("generations/{name}");
        log.root.create(&rel, b"x".to_vec()).await.unwrap();
    }
    assert_eq!(log.newest_generation().await.unwrap(), None);
    assert!(log.create_start(1, &start(N)).await.is_ok());
    assert!(log.create_restore(2, &restore()).await.is_ok());
    assert_eq!(log.newest_generation().await.unwrap(), Some(2));
    assert!(log.create_end(3, &end()).await.is_ok());
    assert_eq!(log.newest_generation().await.unwrap(), Some(3));
}

#[tokio::test]
async fn the_downgrade_check_reads_the_store() {
    let (_, log) = log();
    assert!(log.create_start(1, &start(N)).await.is_ok());
    // A newer build's generation 2 restored, then died without an `.end`.
    assert!(log.create_start(2, &start(N + 1)).await.is_ok());
    assert!(log.create_restore(2, &restore()).await.is_ok());
    let r = log.check_downgrade(Some(1), N, &[]).await;
    assert_eq!(
        r.err().map(|e| e.error_class()),
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
    // Its manifest reads: nothing above it to check.
    assert!(log.check_downgrade(Some(2), N, &[]).await.is_ok());
}

#[tokio::test]
async fn a_damaged_old_record_does_not_stop_a_start() {
    let (store, log) = log();
    put_raw(&store, "generations/1", b"torn").await;
    assert!(log.create_start(2, &start(N)).await.is_ok());
    assert!(log.check_downgrade(Some(1), N, &[]).await.is_ok());
    let r = log.check_downgrade(None, N, &[]).await;
    let message = r.err().map(|e| e.to_string()).unwrap_or_default();
    assert!(message.contains("generations/1"), "{message}");
}

#[tokio::test]
async fn an_end_without_its_record_is_damaged_and_named() {
    let (_, log) = log();
    assert!(log.create_end(4, &end()).await.is_ok());
    let r = log.check_downgrade(None, N, &[]).await;
    let class = r.as_ref().err().map(KrishivError::error_class);
    let message = r.err().map(|e| e.to_string()).unwrap_or_default();
    assert_ne!(
        class,
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
    assert!(message.contains("generations/4"), "{message}");
}

/// A store whose directory listing misses every file whose path has this end (a local root lists
/// in no defined order, so a `.restore` written during the listing may be missed while the later
/// `.end` is seen). Reads go to the store as usual.
#[derive(Debug)]
struct ListMisses(InMemory, Vec<String>);

impl std::fmt::Display for ListMisses {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ListMisses")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for ListMisses {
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
            .retain(|m| !self.1.iter().any(|end| m.location.as_ref().ends_with(end)));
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

/// The listing misses the oldest checkpoint that is left, whose slot the sweep must still read. The
/// one before it was removed.
#[tokio::test]
async fn the_retention_of_a_start_has_the_checkpoints_the_listing_missed() {
    let store = Arc::new(ListMisses(InMemory::new(), vec![entry_path(2)]));
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    let log = CheckpointLog::new(root, W);
    filled(&log, &[4, 5, 6, 7]).await;
    let removed = Path::from(format!("q/{}", entry_path(1)));
    store.0.delete(&removed).await.unwrap();
    assert_eq!(log.slots(None).await.unwrap(), [0, 3, 4]);
    let retention = Retention::read(&log, 100, 4).await.unwrap();
    assert_eq!(retention.oldest_held_slot(), Some(2));
    let kept: Vec<u64> = retention.retained().map(|e| e.0).collect();
    assert_eq!(kept, [5, 6, 7]);
}

/// One checkpoint is lost and the listing misses the one below it, which a start may still fall back
/// to: the newest one says so.
#[tokio::test]
async fn the_retention_of_a_start_looks_below_a_lost_checkpoint() {
    let store = Arc::new(ListMisses(InMemory::new(), vec![entry_path(1)]));
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    let log = CheckpointLog::new(root, W);
    filled(&log, &[4, 5, 6]).await;
    let lost = Path::from(format!("q/{}", entry_path(2)));
    store.0.delete(&lost).await.unwrap();
    assert_eq!(log.slots(None).await.unwrap(), [0, 3]);
    let retention = Retention::read(&log, 100, 3).await.unwrap();
    assert_eq!(retention.oldest_held_slot(), Some(1));
    let kept: Vec<u64> = retention.retained().map(|e| e.0).collect();
    assert_eq!(kept, [4, 6]);
}

/// A fence is lost, which took no epoch: the checkpoint below it is still asked for. So is one below
/// more lost entries than are asked for at once.
#[tokio::test]
async fn the_retention_of_a_start_looks_below_a_lost_fence() {
    for lost in [1, 200] {
        let store = Arc::new(ListMisses(InMemory::new(), vec![entry_path(1)]));
        let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
        let log = CheckpointLog::new(root, W);
        let mut last = filled(&log, &[1]).await.pop().unwrap();
        for token in 1..=lost {
            last = EntryHeader::operator(Some(&last), token);
        }
        let start = EntryHeader::start(Some(&last), Some(lost), 1);
        let body = EntryBody::Start(StartBody {
            update_id: None,
            expected_checkpoint: None,
            checkpoint_level: CHECKPOINT_LEVEL,
        });
        let slot = lost + 2;
        assert!(log.create_entry(slot, &start, &body).await.unwrap());
        let header = EntryHeader::checkpoint(&start, Some(lost), 1, EpochId(2));
        let mut manifest = manifest_at(2);
        manifest.generation = 1;
        manifest.kept_from = Some(EpochId(1));
        let body = EntryBody::Checkpoint(Box::new(manifest));
        assert!(log.create_entry(slot + 1, &header, &body).await.unwrap());
        assert_eq!(log.slots(None).await.unwrap(), [0, slot, slot + 1]);
        let retention = Retention::read(&log, 100, slot + 1).await.unwrap();
        assert_eq!(retention.oldest_held_slot(), Some(1));
        let kept: Vec<u64> = retention.retained().map(|e| e.0).collect();
        assert_eq!(kept, [1, 2]);
    }
}

/// The listing misses the run's own start, and then the checkpoint below it too.
#[tokio::test]
async fn the_retention_of_a_start_has_what_the_listing_missed_at_the_head() {
    for missed in [vec![entry_path(3)], vec![entry_path(2), entry_path(3)]] {
        let store = Arc::new(ListMisses(InMemory::new(), missed));
        let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
        let log = CheckpointLog::new(root, W);
        let last = filled(&log, &[4, 5]).await.pop().unwrap();
        let body = EntryBody::Start(StartBody {
            update_id: None,
            expected_checkpoint: None,
            checkpoint_level: CHECKPOINT_LEVEL,
        });
        let header = EntryHeader::start(Some(&last), None, 1);
        assert!(log.create_entry(3, &header, &body).await.unwrap());
        let retention = Retention::read(&log, 100, 3).await.unwrap();
        let kept: Vec<u64> = retention.retained().map(|e| e.0).collect();
        assert_eq!(kept, [4, 5]);
    }
}

/// Below the release limit no slot is asked for: the log of a long run has very many.
#[tokio::test]
async fn the_retention_of_a_start_stops_at_the_release_limit() {
    let store = Arc::new(ListMisses(InMemory::new(), vec![entry_path(1)]));
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    let log = CheckpointLog::new(root, W);
    let mut last = filled(&log, &[1, 2, 3]).await.pop().unwrap();
    for (slot, epoch) in [(4, 4), (5, 5)] {
        last = EntryHeader::checkpoint(&last, None, 0, EpochId(epoch));
        let mut manifest = manifest_at(epoch);
        manifest.kept_from = Some(EpochId(4));
        let body = EntryBody::Checkpoint(Box::new(manifest));
        assert!(log.create_entry(slot, &last, &body).await.unwrap());
    }
    // Slot 1 is still there, and nothing looks for it.
    for slot in 2..=3 {
        let path = Path::from(format!("q/{}", entry_path(slot)));
        store.0.delete(&path).await.unwrap();
    }
    let view = log.whole(5).await.unwrap();
    let slots: Vec<u64> = view.entries().map(|(slot, _)| slot).collect();
    assert_eq!(slots, [5, 4, 0]);
    let retention = Retention::from_log(100, &view);
    assert_eq!(retention.oldest_held_slot(), Some(4));
}

/// Fable r1 P3 3: a generation listed with its `.end` and without its `.restore` is read once
/// more, so a newer build's generation that restored is not skipped by the downgrade check.
#[tokio::test]
async fn an_ended_generation_listed_without_its_restore_is_read_again() {
    let store = Arc::new(ListMisses(InMemory::new(), vec![".restore".to_owned()]));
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
    let r = generation::check_downgrade(&gens, None, N, &[]);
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
    let r = log.check_downgrade(None, N, &[]).await;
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
    for file in ["epochs/0.json", &entry_path(0)] {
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

fn epoch_record(epoch: u64) -> EpochRecord {
    EpochRecord {
        profile: ProfileKind::EpochBatched,
        context: EpochContext {
            epoch: EpochId(epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkTracker::epoch_batched(
                MultipleWatermarkPolicy::Min,
                BTreeMap::new(),
            )
            .next_record_view(),
        },
        sources: Vec::new(),
        end_offsets: Some(BTreeMap::new()),
        start_offsets: BTreeMap::new(),
        static_versions: BTreeMap::new(),
        checkpoint: true,
        conf: BTreeMap::new(),
    }
}

/// The files a replay is planned from: only those above the restored checkpoint are read, a
/// damaged one is kept as its error, and every epoch's name counts for the first new epoch.
#[tokio::test]
async fn replay_files_holds_what_is_above_the_restored_checkpoint() {
    let (store, log) = log();
    for (epoch, prev) in [(4, 3), (5, 4)] {
        let header = RecordHeader::new(7, Some(EpochId(prev)));
        let bytes = encode_record(&epoch_record(epoch), &header, W).unwrap();
        put(&store, &record_path(EpochId(epoch)), bytes).await;
    }
    let cut = EpochCut {
        epoch: EpochId(4),
        positions: BTreeMap::new(),
        ended: BTreeSet::new(),
    };
    put(&store, &cut_path(EpochId(4)), cut.encode(7, W).unwrap()).await;
    for commit in [3, 4] {
        let marker = encode_marker(EpochId(commit), W).unwrap();
        put(&store, &marker_path(EpochId(commit)), marker).await;
    }
    put_raw(&store, &record_path(EpochId(2)), b"damaged").await;
    put_raw(&store, &cut_path(EpochId(5)), b"damaged").await;
    put_raw(&store, &record_path(EpochId(9)), b"damaged").await;
    put_raw(&store, "epochs/notes.txt", b"not an epoch").await;

    let restored = manifest_at(3);
    let files = log
        .replay_files(Some(&restored), Some(EpochId(5)), None)
        .await
        .unwrap();
    assert_eq!(files.restored, Some(EpochId(3)));
    assert_eq!(files.required, Some(EpochId(5)));
    assert_eq!(files.newest_name, Some(EpochId(9)));
    let readable = |ok: bool, epoch: &EpochId| (epoch.0, ok);
    let records: Vec<_> = files
        .records
        .iter()
        .map(|(e, r)| readable(r.is_ok(), e))
        .collect();
    assert_eq!(records, [(4, true), (5, true), (9, false)]);
    let cuts: Vec<_> = files
        .cuts
        .iter()
        .map(|(e, c)| readable(c.is_ok(), e))
        .collect();
    assert_eq!(cuts, [(4, true), (5, false)]);
    assert_eq!(files.markers, BTreeSet::from([EpochId(4)]));
    let prev = files
        .records
        .get(&EpochId(5))
        .and_then(|r| r.as_ref().ok())
        .and_then(|r| r.header.prev_epoch);
    assert_eq!(prev, Some(EpochId(4)));
    assert!(
        restored
            .source_offsets
            .keys()
            .all(|split| files.positioned.contains(split))
    );

    // Without a checkpoint every file counts.
    let files = log.replay_files(None, None, None).await.unwrap();
    assert_eq!(files.restored, None);
    assert_eq!(files.records.len(), 4);
    assert_eq!(files.markers.len(), 2);
    assert!(files.positioned.is_empty());
}

#[tokio::test]
async fn files_of_starts_below_the_rollback_are_left_out() {
    let (store, log) = log();
    let record = |epoch: u64, slot: u64| {
        let header = RecordHeader::new(slot, Some(EpochId(epoch - 1)));
        encode_record(&epoch_record(epoch), &header, W).unwrap()
    };
    let damaged = |mut bytes: Vec<u8>| {
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        bytes
    };
    put(&store, &record_path(EpochId(4)), record(4, 7)).await;
    // Its body is damaged, its header still says which start wrote it.
    put(&store, &record_path(EpochId(5)), damaged(record(5, 7))).await;
    put(&store, &record_path(EpochId(6)), record(6, 8)).await;
    put(&store, &record_path(EpochId(7)), damaged(record(7, 8))).await;
    // Nothing says whose this one is, so it counts.
    put_raw(&store, &record_path(EpochId(8)), b"damaged").await;
    for (epoch, slot) in [(4, 7), (6, 8)] {
        let cut = EpochCut {
            epoch: EpochId(epoch),
            positions: BTreeMap::new(),
            ended: BTreeSet::new(),
        };
        let bytes = cut.encode(slot, W).unwrap();
        put(&store, &cut_path(EpochId(epoch)), bytes).await;
        let marker = encode_marker(EpochId(epoch), W).unwrap();
        put(&store, &marker_path(EpochId(epoch)), marker).await;
    }

    let files = log
        .replay_files(Some(&manifest_at(3)), None, Some(8))
        .await
        .unwrap();
    let records: Vec<_> = files
        .records
        .iter()
        .map(|(e, r)| (e.0, r.is_ok()))
        .collect();
    assert_eq!(records, [(6, true), (7, false), (8, false)]);
    assert_eq!(files.cuts.keys().map(|e| e.0).collect::<Vec<_>>(), [6]);
    assert_eq!(files.markers, BTreeSet::from([EpochId(6)]));
    assert_eq!(files.newest_name, Some(EpochId(8)));
}
