// SPDX-License-Identifier: Apache-2.0
//! Fences and seals, and the fence over a newest entry whose header does not read.

use std::collections::VecDeque;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::future::BoxFuture;
use krishiv_types::stream::SinkId;
use object_store::{ObjectStore as _, PutMode};

use super::token::{checkpoint_after, naming, refused_as, with_token};
use super::*;
use crate::checkpoint_root::SyncFound;
use crate::log_entry::EntryKind;
use crate::recovery::{
    DamagedHead, NamedStart, RootSink, fence, fence_damaged, headers as read, seal,
};

const LOWER: &str = "KRISHIV_STREAM_WRITER_FENCED.LOWER_TOKEN";

fn over(slot: u64, token: u64, last_named: Option<NamedStart>) -> DamagedHead {
    DamagedHead {
        slot,
        token,
        update_id: Some("u-1".to_owned()),
        last_named,
        sinks: Vec::new(),
    }
}

fn named(epoch: u64, token: u64) -> Option<NamedStart> {
    Some(NamedStart { epoch, token })
}

fn previous(token: u64) -> StartConfig {
    let mut c = with_token(token);
    c.on_corrupt_checkpoint = OnCorruptCheckpoint::Previous;
    c
}

fn failing(token: u64) -> StartConfig {
    let mut c = with_token(token);
    c.on_corrupt_checkpoint = OnCorruptCheckpoint::Fail;
    c
}

/// `ran(&[1, 2])` with the header of the newest entry, slot 2, broken.
async fn ran_then_broken() -> (Arc<InMemory>, CheckpointLog) {
    let (store, log) = ran(&[1, 2]).await;
    break_header(&store, 2).await;
    (store, log)
}

/// Generation 0 with checkpoints 1 and 2, then a start with token 5 that named checkpoint 2.
async fn ran_then_named() -> (Arc<InMemory>, CheckpointLog) {
    let (store, log) = ran(&[1, 2]).await;
    let header = EntryHeader::start(Some(&headers(&[1, 2])[2]), Some(5), 1).with_rollback(3, 2, 5);
    append(&log, 3, &header, &start_body()).await;
    (store, log)
}

async fn unchanged(log: &CheckpointLog, slots: &[u64]) {
    assert_eq!(log.slots(None).await.unwrap(), slots);
}

#[tokio::test]
async fn a_fence_needs_a_higher_token_and_is_written_once() {
    let (_, log) = ran(&[1]).await;
    let f = fence(&log, 5, None).await.unwrap();
    assert_eq!((f.slot, f.written, f.header.max_token), (2, true, Some(5)));
    assert_eq!(f.header.max_epoch, Some(1));
    let again = fence(&log, 5, None).await.unwrap();
    assert_eq!((again.slot, again.written), (2, false));
    refused_as(fence(&log, 4, None).await, LOWER);
    unchanged(&log, &[0, 1, 2]).await;
    refused_as(start(&log, &with_token(4), &Fake::default()).await, LOWER);
    let s = start(&log, &with_token(5), &Fake::default()).await.unwrap();
    assert_eq!(s.start_slot, 3);
}

#[tokio::test]
async fn a_seal_takes_an_equal_token_and_ends_the_log() {
    let (_, log) = ran(&[1]).await;
    fence(&log, 5, None).await.unwrap();
    refused_as(seal(&log, 4, None).await, LOWER);
    let s = seal(&log, 5, None).await.unwrap();
    assert_eq!((s.slot, s.written), (3, true));
    for token in [5, 9] {
        let again = seal(&log, token, None).await.unwrap();
        assert_eq!((again.slot, again.written), (3, false));
        let r = fence(&log, token, None).await;
        refused_as(r, "KRISHIV_STREAM_WRITER_FENCED.SEALED");
    }
    unchanged(&log, &[0, 1, 2, 3]).await;
}

#[tokio::test]
async fn an_empty_log_can_be_fenced_and_a_broken_head_cannot() {
    let (_, empty) = log();
    let f = fence(&empty, 1, None).await.unwrap();
    assert_eq!((f.slot, f.written), (0, true));
    let (_, broken) = ran_then_broken().await;
    assert!(fence(&broken, 5, None).await.is_err());
    assert!(seal(&broken, 5, None).await.is_err());
    unchanged(&broken, &[0, 1, 2]).await;
}

#[tokio::test]
async fn a_fence_over_a_broken_head_rebuilds_its_bounds() {
    let (store, log) = ran_then_broken().await;
    put_raw(&store, "epochs/7.json", b"x".to_vec()).await;
    put_raw(&store, "epochs/9.cut.json", b"x".to_vec()).await;
    put_raw(&store, "generations/4", b"x".to_vec()).await;
    let f = fence_damaged(&log, &over(2, 5, None)).await.unwrap();
    assert_eq!((f.slot, f.written), (3, true));
    let h = &f.header;
    assert_eq!(
        (h.token, h.max_token, h.generation),
        (Some(5), Some(5), None)
    );
    assert_eq!((h.max_generation, h.max_epoch), (Some(4), Some(1)));
    assert_eq!((h.rebuilt_slot, h.rebuilt_epoch), (Some(3), Some(9)));
    assert_eq!(h.rollback_slot, None);
    // The answer was lost and the action is sent again.
    let again = fence_damaged(&log, &over(2, 5, None)).await.unwrap();
    assert_eq!((again.slot, again.written, &again.header), (3, false, h));
    unchanged(&log, &[0, 1, 2, 3]).await;
}

/// Syncing this many files, together or one by one, takes as long as a live run takes for a checkpoint.
const MANY: usize = 5;

/// A file another run writes.
pub(super) type Written = (Arc<InMemory>, String, Vec<u8>);

/// The files synced since the last look, and whether the next sync fails.
#[derive(Debug, Default)]
pub(super) struct Synced {
    files: Mutex<Vec<String>>,
    pub(super) fails: AtomicBool,
    /// The next sync of one file finds it deleted.
    pub(super) gone: AtomicBool,
    /// The checkpoints of a live run, each written when [`MANY`] files were synced since the last one.
    pub(super) live: Mutex<VecDeque<Vec<Written>>>,
    since: AtomicUsize,
    /// The store and the entry of a start, and the files synced when that entry was there.
    pub(super) entry: Mutex<Option<(Arc<InMemory>, String)>>,
    pub(super) after_entry: Mutex<Vec<String>>,
}

impl Synced {
    pub(super) fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.files.lock().unwrap())
    }
}

impl Synced {
    /// Lets the live run write its next checkpoint if it has had the time. It stops at a file that is
    /// there: the entry of the run that replaced it.
    async fn pass_time(&self, files: usize) {
        if self.since.fetch_add(files, Ordering::Relaxed) + files < MANY {
            return;
        }
        self.since.store(0, Ordering::Relaxed);
        let next = self.live.lock().ok().and_then(|mut l| l.pop_front());
        for (store, rel, bytes) in next.into_iter().flatten() {
            let (path, bytes) = (Path::from(format!("q/{rel}")), PutPayload::from(bytes));
            let put = store.put_opts(&path, bytes, PutMode::Create.into()).await;
            if put.is_err() {
                break;
            }
        }
    }

    /// Notes `files` in `after_entry` if the start's entry is there.
    async fn note_order(&self, files: &[Path]) {
        let entry = self.entry.lock().unwrap().clone();
        if let Some((store, rel)) = entry
            && store.head(&Path::from(rel)).await.is_ok()
        {
            let files = files.iter().map(Path::to_string);
            self.after_entry.lock().unwrap().extend(files);
        }
    }

    fn sync(&self, what: impl IntoIterator<Item = String>) -> object_store::Result<()> {
        if self.fails.swap(false, Ordering::Relaxed) {
            return Err(object_store::Error::Generic {
                store: "Synced",
                source: "injected".into(),
            });
        }
        let mut what: Vec<String> = what.into_iter().collect();
        what.sort_unstable();
        self.files
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .append(&mut what);
        Ok(())
    }
}

impl SyncFound for Synced {
    fn sync_found<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, object_store::Result<()>> {
        Box::pin(async move {
            if self.gone.swap(false, Ordering::Relaxed) {
                return Err(object_store::Error::NotFound {
                    path: path.to_string(),
                    source: "deleted".into(),
                });
            }
            self.note_order(std::slice::from_ref(path)).await;
            self.pass_time(1).await;
            self.sync([path.to_string()])
        })
    }

    /// A directory is noted with a slash at its end, after the files.
    fn sync_all(
        &self,
        files: Vec<Path>,
        dirs: Vec<Path>,
    ) -> BoxFuture<'_, object_store::Result<()>> {
        Box::pin(async move {
            self.note_order(&files).await;
            self.pass_time(files.len()).await;
            self.sync(files.iter().map(Path::to_string))?;
            self.sync(dirs.iter().map(|d| format!("{d}/")))
        })
    }
}

/// The log of `store` on a disk whose found files need a sync.
pub(super) fn on_disk(store: &Arc<InMemory>) -> (Arc<Synced>, CheckpointLog) {
    let synced = Arc::new(Synced::default());
    let root = CheckpointRoot::new(Arc::clone(store) as _, Path::from("q"))
        .with_sync(Arc::clone(&synced) as _);
    (synced, CheckpointLog::new(root, W))
}

pub(super) fn entry(slot: u64) -> String {
    format!("q/{}", entry_path(slot))
}

#[tokio::test]
async fn an_entry_that_was_found_is_synced_before_it_counts() {
    let (store, _) = ran(&[1]).await;
    let (synced, log) = on_disk(&store);
    // A failed sync writes nothing, and the action may be sent again.
    synced.fails.store(true, Ordering::Relaxed);
    refused_as(fence(&log, 5, None).await, "injected");
    unchanged(&log, &[0, 1]).await;
    assert!(fence(&log, 5, None).await.unwrap().written);
    assert_eq!(synced.take(), [entry(1)], "the one it is written on");
    // Already fenced, already sealed: the entry that answers.
    synced.fails.store(true, Ordering::Relaxed);
    refused_as(fence(&log, 5, None).await, "injected");
    assert!(!fence(&log, 5, None).await.unwrap().written);
    assert_eq!(synced.take(), [entry(2)]);
    assert!(seal(&log, 5, None).await.unwrap().written);
    synced.take();
    assert!(!seal(&log, 5, None).await.unwrap().written);
    assert_eq!(synced.take(), [entry(3)]);
}

#[tokio::test]
async fn the_first_entry_of_a_log_is_synced_before_it_counts() {
    for sealing in [false, true] {
        let act = async |log: &CheckpointLog| match sealing {
            true => seal(log, 5, None).await,
            false => fence(log, 5, None).await,
        };
        let (synced, log) = on_disk(&Arc::new(InMemory::new()));
        assert!(act(&log).await.unwrap().written);
        assert_eq!(synced.take(), [entry(0)]);
        // The entry stands although its sync failed; the action sent again finds and syncs it.
        let (synced, log) = on_disk(&Arc::new(InMemory::new()));
        synced.fails.store(true, Ordering::Relaxed);
        refused_as(act(&log).await, "injected");
        unchanged(&log, &[0]).await;
        assert!(!act(&log).await.unwrap().written);
        assert_eq!(synced.take(), [entry(0)]);
    }
}

#[tokio::test]
async fn a_fence_over_a_broken_head_syncs_that_head_and_its_own_earlier_entry() {
    let (store, _) = ran_then_broken().await;
    let (synced, log) = on_disk(&store);
    synced.fails.store(true, Ordering::Relaxed);
    refused_as(fence_damaged(&log, &over(2, 5, None)).await, "injected");
    unchanged(&log, &[0, 1, 2]).await;
    assert!(
        fence_damaged(&log, &over(2, 5, None))
            .await
            .unwrap()
            .written
    );
    assert_eq!(synced.take(), [entry(2)]);
    synced.fails.store(true, Ordering::Relaxed);
    refused_as(fence_damaged(&log, &over(2, 5, None)).await, "injected");
    let again = fence_damaged(&log, &over(2, 5, None)).await.unwrap();
    assert!(!again.written);
    assert_eq!(synced.take(), [entry(3)]);
}

#[tokio::test]
async fn a_commit_marker_counts_for_the_rebuilt_epoch() {
    let (store, log) = ran_then_broken().await;
    put_raw(&store, "commits/12", b"x".to_vec()).await;
    let f = fence_damaged(&log, &over(2, 5, None)).await.unwrap();
    assert_eq!(f.header.rebuilt_epoch, Some(12));
}

#[tokio::test]
async fn the_start_after_it_is_a_fall_back() {
    let (store, log) = ran_then_broken().await;
    fence_damaged(&log, &over(2, 5, None)).await.unwrap();
    assert!(start(&log, &failing(6), &Fake::default()).await.is_err());
    unchanged(&log, &[0, 1, 2, 3]).await;
    let s = start(&log, &previous(6), &Fake::default()).await.unwrap();
    assert_eq!((s.start_slot, s.start_header.rebuilt_slot), (4, Some(3)));
    // The first checkpoint above the fence ends that.
    put_record(&store, 3, Some(1)).await;
    checkpoint_after(&log, 3).await;
    assert!(start(&log, &failing(6), &Fake::default()).await.is_ok());
}

#[tokio::test]
async fn it_is_refused_on_a_head_that_reads_and_on_a_log_that_went_on() {
    let (_, log) = ran(&[1, 2]).await;
    let r = fence_damaged(&log, &over(2, 5, None)).await;
    refused_as(r, "can be read");
    let r = fence_damaged(&log, &over(1, 5, None)).await;
    refused_as(r, "CONCURRENT_STREAM_LOG_UPDATE");
    unchanged(&log, &[0, 1, 2]).await;
}

#[tokio::test]
async fn its_token_must_be_above_every_readable_one() {
    let (store, log) = ran(&[1]).await;
    fence(&log, 5, None).await.unwrap();
    fence(&log, 6, None).await.unwrap();
    break_header(&store, 3).await;
    for token in [4, 5] {
        refused_as(fence_damaged(&log, &over(3, token, None)).await, LOWER);
    }
    unchanged(&log, &[0, 1, 2, 3]).await;
    assert!(fence_damaged(&log, &over(3, 6, None)).await.is_ok());
}

#[tokio::test]
async fn an_answer_that_contradicts_the_log_is_refused_with_what_the_log_has() {
    let (store, log) = ran_then_named().await;
    checkpoint_after(&log, 3).await;
    break_header(&store, 4).await;
    for wrong in [None, named(2, 4), named(1, 5)] {
        let r = fence_damaged(&log, &over(4, 8, wrong)).await;
        refused_as(r, "checkpoint 2 with token 5");
    }
    unchanged(&log, &[0, 1, 2, 3, 4]).await;
    let f = fence_damaged(&log, &over(4, 8, named(2, 5))).await.unwrap();
    let h = &f.header;
    // The rollback stays where it was.
    assert_eq!((h.rollback_slot, h.rollback_epoch), (Some(3), Some(2)));
    assert_eq!(h.rollback_token, Some(5));
}

#[tokio::test]
async fn a_rollback_only_the_operator_knows_is_refused_while_a_sink_may_be_ahead() {
    // The broken entry was a start that named checkpoint 12.
    let (store, log) = ran(&[1, 12]).await;
    put_raw(&store, &entry_path(3), b"not an entry".to_vec()).await;
    let mut action = over(3, 8, named(12, 7));
    let sinks: Vec<SinkId> = manifest(12, 0).sinks.into_keys().collect();
    assert!(!sinks.is_empty());
    // Sinks that only the checkpoint knows.
    refused_as(fence_damaged(&log, &action).await, sinks[0].as_str());
    let sink = |id: &SinkId, stores_mark, accept_repeats| RootSink {
        id: id.clone(),
        stores_mark,
        accept_repeats,
    };
    for (stores_mark, accept) in [(true, true), (true, false), (false, false)] {
        action.sinks = sinks.iter().map(|s| sink(s, stores_mark, accept)).collect();
        refused_as(fence_damaged(&log, &action).await, sinks[0].as_str());
    }
    unchanged(&log, &[0, 1, 2, 3]).await;
    action.sinks = sinks.iter().map(|s| sink(s, false, true)).collect();
    let f = fence_damaged(&log, &action).await.unwrap();
    let h = &f.header;
    assert_eq!((h.rollback_slot, h.rollback_epoch), (Some(4), Some(12)));
    assert_eq!(h.rollback_token, Some(7));
}

#[tokio::test]
async fn a_rollback_only_the_operator_knows_must_name_the_newest_checkpoint() {
    let (store, log) = ran(&[1, 2]).await;
    put_raw(&store, &entry_path(3), b"not an entry".to_vec()).await;
    let r = fence_damaged(&log, &over(3, 8, named(1, 7))).await;
    refused_as(r, "the newest that can be read is 2");
    let r = fence_damaged(&log, &over(3, 8, named(2, 8))).await;
    refused_as(r, "is not above 8");
    unchanged(&log, &[0, 1, 2, 3]).await;
}

#[tokio::test]
async fn a_start_in_a_slot_that_retention_had_freed_does_not_count() {
    let (store, log) = ran(&[1]).await;
    let chain = headers(&[1, 2]);
    // The run went on to slot 3 and freed slot 2; a start that read the log before took it.
    let dead = EntryHeader::start(Some(&chain[1]), Some(9), 1).with_rollback(2, 1, 9);
    append(&log, 2, &dead, &start_body()).await;
    let body = EntryBody::Checkpoint(Box::new(manifest(2, 0)));
    append(&log, 3, &chain[2], &body).await;
    put_raw(&store, &entry_path(4), b"not an entry".to_vec()).await;
    let f = fence_damaged(&log, &over(4, 5, None)).await.unwrap();
    assert_eq!(
        (f.header.max_token, f.header.rollback_slot),
        (Some(5), None)
    );
}

#[tokio::test]
async fn a_named_start_after_it_is_refused_until_a_checkpoint() {
    let (_, log) = ran_then_broken().await;
    fence_damaged(&log, &over(2, 5, None)).await.unwrap();
    assert!(start(&log, &naming(5, 1), &Fake::default()).await.is_err());
    unchanged(&log, &[0, 1, 2, 3]).await;
}

#[tokio::test]
async fn the_headers_are_read_newest_first_with_the_broken_ones() {
    let (_, log) = ran_then_broken().await;
    fence_damaged(&log, &over(2, 5, None)).await.unwrap();
    let all = read(&log).await.unwrap();
    let slots: Vec<u64> = all.iter().map(|h| h.slot).collect();
    assert_eq!(slots, [3, 2, 1, 0]);
    let kinds: Vec<Option<EntryKind>> = all
        .iter()
        .map(|h| h.entry.as_ref().ok().map(|(kind, _)| *kind))
        .collect();
    assert_eq!(
        kinds,
        [
            Some(EntryKind::Fence),
            None,
            Some(EntryKind::Checkpoint),
            Some(EntryKind::Start)
        ]
    );
}
