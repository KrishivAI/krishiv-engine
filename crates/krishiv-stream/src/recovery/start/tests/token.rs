// SPDX-License-Identifier: Apache-2.0
//! Starts with a writer token, and starts that name their checkpoint.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutResult,
};

use super::*;
use crate::checkpoint_log::Above;
use crate::log_entry::OperatorBody;
use crate::recovery::{NamedOutcome, StateFormatUpgrade};

pub(super) fn with_token(token: u64) -> StartConfig {
    let mut c = config();
    c.claim.token = Some(token);
    c
}

pub(super) fn naming(token: u64, expected: u64) -> StartConfig {
    let mut c = with_token(token);
    c.claim.expected_checkpoint = Some(expected);
    c
}

pub(super) async fn head_of(log: &CheckpointLog) -> (u64, EntryHeader) {
    let view = log.view().await.unwrap();
    let (slot, entry) = view.head_entry().unwrap().unwrap();
    (slot, entry.header.clone())
}

/// An operator's entry with `token` in the next slot.
pub(super) async fn operator(log: &CheckpointLog, token: u64, sealed: bool) {
    let (slot, head) = head_of(log).await;
    let body = OperatorBody { update_id: None };
    let body = if sealed {
        EntryBody::Sealed(body)
    } else {
        EntryBody::Fence(body)
    };
    append(
        log,
        slot + 1,
        &EntryHeader::operator(Some(&head), token),
        &body,
    )
    .await;
}

/// Asserts the condition of a refused start.
pub(super) fn refused_as<T>(r: Result<T, KrishivError>, condition: &str) {
    match r {
        Ok(_) => panic!("the start was accepted, expected {condition}"),
        Err(e) => {
            let text = chain(&e);
            assert!(text.contains(condition), "{text}");
        }
    }
}

/// Checkpoint `epoch` of the run whose entry is the head.
pub(super) async fn checkpoint_after(log: &CheckpointLog, epoch: u64) {
    let (slot, head) = head_of(log).await;
    let generation = head.generation.unwrap();
    let header = EntryHeader::checkpoint(&head, head.token, generation, EpochId(epoch));
    let body = EntryBody::Checkpoint(Box::new(manifest(epoch, generation)));
    append(log, slot + 1, &header, &body).await;
}

#[tokio::test]
async fn a_lower_token_is_refused_and_an_equal_or_higher_one_starts() {
    let (_, log) = ran(&[1]).await;
    let s = start(&log, &with_token(5), &Fake::default()).await.unwrap();
    assert_eq!((s.start_slot, s.start_header.token), (2, Some(5)));
    let r = start(&log, &with_token(4), &Fake::default()).await;
    refused_as(r, "KRISHIV_STREAM_WRITER_FENCED.LOWER_TOKEN");
    wrote_nothing(&log, &[0, 1, 2], 1).await;
    let s = start(&log, &with_token(5), &Fake::default()).await.unwrap();
    assert_eq!((s.start_slot, s.generation), (3, 2));
    let s = start(&log, &with_token(6), &Fake::default()).await.unwrap();
    assert_eq!(s.start_header.max_token, Some(6));
}

#[tokio::test]
async fn a_start_without_a_token_is_refused_on_a_log_with_tokens() {
    let (_, log) = ran(&[1]).await;
    start(&log, &with_token(5), &Fake::default()).await.unwrap();
    let r = start(&log, &config(), &Fake::default()).await;
    refused_as(r, "KRISHIV_STREAM_WRITER_FENCED.TOKEN_REQUIRED");
    wrote_nothing(&log, &[0, 1, 2], 1).await;
}

#[tokio::test]
async fn a_sealed_log_refuses_every_start() {
    let (_, log) = ran(&[1]).await;
    operator(&log, 5, true).await;
    for token in [5, 9] {
        let r = start(&log, &with_token(token), &Fake::default()).await;
        refused_as(r, "KRISHIV_STREAM_WRITER_FENCED.SEALED");
    }
    wrote_nothing(&log, &[0, 1, 2], 0).await;
}

#[tokio::test]
async fn a_start_that_another_one_followed_was_replaced() {
    let (_, log) = ran(&[1]).await;
    let first = start(&log, &with_token(5), &Fake::default()).await.unwrap();
    start(&log, &with_token(6), &Fake::default()).await.unwrap();
    let e = with_token(5).claim.moved(&log, first.start_slot).await;
    assert!(
        e.to_string()
            .contains("KRISHIV_STREAM_WRITER_FENCED.REPLACED"),
        "{e}"
    );
    // Without tokens the error stays Spark's.
    let e = config().claim.replaced(3, None);
    assert!(
        e.to_string().contains("CONCURRENT_STREAM_LOG_UPDATE"),
        "{e}"
    );
}

#[tokio::test]
async fn a_taken_name_is_retried_only_while_the_runs_entry_is_the_newest() {
    let (_, log) = ran(&[1]).await;
    let claim = with_token(5).claim;
    let slot = start(&log, &with_token(5), &Fake::default())
        .await
        .unwrap()
        .start_slot;
    let taken = concurrent_update(&record_path(EpochId(2)));
    assert!(claim.name_taken(&log, slot, &taken).await.unwrap());
    let other = KrishivError::from(InternalError {
        message: "not a taken name".to_owned(),
    });
    assert!(!claim.name_taken(&log, slot, &other).await.unwrap());
    start(&log, &with_token(6), &Fake::default()).await.unwrap();
    assert!(!claim.name_taken(&log, slot, &taken).await.unwrap());
}

#[tokio::test]
async fn an_in_run_restart_takes_only_the_slot_after_its_own_entry() {
    let (_, log) = ran(&[1]).await;
    let first = start(&log, &with_token(5), &Fake::default()).await.unwrap();
    let mut again = with_token(5);
    again.claim.restart_after = Some(first.start_slot);
    let s = start(&log, &again, &Fake::default()).await.unwrap();
    assert_eq!(s.start_slot, first.start_slot + 1);
    // The same claim once more: the entry above is not this run's newest any longer.
    let r = start(&log, &again, &Fake::default()).await;
    refused_as(r, "KRISHIV_STREAM_WRITER_FENCED.REPLACED");
    wrote_nothing(&log, &[0, 1, 2, 3], 2).await;
}

#[tokio::test]
async fn a_start_with_a_token_raises_the_state_format_only_when_allowed() {
    let (_, log) = ran(&[1]).await;
    let mut c = with_token(5);
    c.state_format_version = 2;
    let r = start(&log, &c, &Fake::default()).await;
    refused_as(r, "krishiv.stream.stateFormatUpgrade");
    wrote_nothing(&log, &[0, 1], 0).await;
    c.claim.state_format_upgrade = Some(StateFormatUpgrade::Allow);
    let s = start(&log, &c, &Fake::default()).await.unwrap();
    assert_eq!((s.formats.build, s.formats.root), (2, Some(1)));
}

#[tokio::test]
async fn a_start_without_a_token_raises_the_state_format_unless_refused() {
    let (_, log) = ran(&[1]).await;
    let mut c = config();
    c.state_format_version = 2;
    c.claim.state_format_upgrade = Some(StateFormatUpgrade::Refuse);
    let r = start(&log, &c, &Fake::default()).await;
    refused_as(r, "krishiv.stream.stateFormatUpgrade");
    c.claim.state_format_upgrade = None;
    assert!(start(&log, &c, &Fake::default()).await.is_ok());
}

#[tokio::test]
async fn a_named_start_needs_a_token_a_fence_and_the_newest_checkpoint() {
    let (_, log) = ran(&[1, 2]).await;
    let mut unnamed = config();
    unnamed.claim.expected_checkpoint = Some(2);
    let refused = async |c: &StartConfig, text: &str| {
        let (outcome, r) = start_named(&log, c, &Fake::default()).await;
        assert_eq!(outcome, NamedOutcome::NotStarted);
        refused_as(r, text);
    };
    refused(&unnamed, "needs `krishiv.stream.writerToken`").await;
    refused(&naming(5, 2), "no fence with token 5").await;
    operator(&log, 5, false).await;
    refused(&naming(5, 1), "is another or cannot be read").await;
    // A fence of another token does not serve this start.
    refused(&naming(6, 2), "no fence with token 6").await;
    wrote_nothing(&log, &[0, 1, 2, 3], 0).await;
}

#[tokio::test]
async fn a_named_start_never_falls_back_from_a_damaged_checkpoint() {
    let (_, log) = ran_then_damaged().await;
    operator(&log, 5, false).await;
    for expected in [1, 2] {
        let (outcome, r) = start_named(&log, &naming(5, expected), &Fake::default()).await;
        assert_eq!(outcome, NamedOutcome::NotStarted);
        refused_as(r, "is another or cannot be read");
    }
    wrote_nothing(&log, &[0, 1, 2, 3], 0).await;
}

#[tokio::test]
async fn a_repeated_named_start_keeps_the_rollback_slot_until_a_checkpoint_follows() {
    let (_, log) = ran(&[1, 2]).await;
    operator(&log, 5, false).await;
    let c = naming(5, 2);
    for (slot, generation) in [(4, 1), (5, 2)] {
        let (outcome, r) = start_named(&log, &c, &Fake::default()).await;
        assert_eq!(outcome, NamedOutcome::Started);
        let s = r.unwrap().unwrap();
        assert_eq!((s.start_slot, s.generation), (slot, generation));
        let h = &s.start_header;
        assert_eq!(
            (h.rollback_slot, h.rollback_epoch, h.rollback_token),
            (Some(4), Some(2), Some(5))
        );
        assert_eq!(s.restored.unwrap().epoch, EpochId(2));
    }
    checkpoint_after(&log, 3).await;
    let (outcome, r) = start_named(&log, &c, &Fake::default()).await;
    assert_eq!(outcome, NamedOutcome::Started);
    assert!(
        r.unwrap().is_none(),
        "a repeat above a checkpoint writes nothing"
    );
    wrote_nothing(&log, &[0, 1, 2, 3, 4, 5, 6], 2).await;
    let r = start(&log, &c, &Fake::default()).await;
    refused_as(r, "has already started");
}

#[tokio::test]
async fn records_from_before_the_rollback_are_not_replayed() {
    let (store, log) = ran(&[1, 2]).await;
    // The stopped run got two records further than its checkpoint.
    put_record(&store, 3, Some(2)).await;
    put_record(&store, 4, Some(3)).await;
    operator(&log, 5, false).await;
    let (_, r) = start_named(&log, &naming(5, 2), &Fake::default()).await;
    let s = r.unwrap().unwrap();
    assert!(s.replay.chain.is_empty());
    assert_eq!(s.replay.first_new, EpochId(5));
}

#[tokio::test]
async fn no_later_start_falls_back_below_the_rollback() {
    let (store, log) = ran(&[1, 2]).await;
    operator(&log, 5, false).await;
    let (_, r) = start_named(&log, &naming(5, 2), &Fake::default()).await;
    assert!(r.is_ok());
    // Checkpoint 2 goes bad afterwards; checkpoint 1 reads, but lies below the rollback.
    let view = log.view().await.unwrap();
    let last = view.head_slot().unwrap();
    let body = EntryBody::Checkpoint(Box::new(manifest(2, 0)));
    let mut bytes = encode_entry(&headers(&[1, 2])[2], &body, W).unwrap();
    let at = bytes.len() - 2;
    bytes[at] ^= 1;
    put_raw(&store, &entry_path(2), bytes).await;
    assert!(start(&log, &with_token(5), &Fake::default()).await.is_err());
    wrote_nothing(&log, &(0..=last).collect::<Vec<_>>(), 1).await;
}

pub(super) fn requested(token: u64, request: &str) -> StartConfig {
    let mut c = with_token(token);
    c.claim.update_id = Some(request.to_owned());
    c
}

const IN_USE: &str = "KRISHIV_STREAM_WRITER_FENCED.TOKEN_IN_USE";

#[tokio::test]
async fn an_equal_token_starts_only_the_request_that_brought_it() {
    let (store, log) = ran(&[1]).await;
    let ok = Fake::default();
    let first = start(&log, &requested(5, "a"), &ok).await.unwrap();
    super::rollback::checkpoint_of(&store, &log, first.start_slot, 2, 1).await;
    refused_as(start(&log, &requested(5, "b"), &ok).await, IN_USE);
    wrote_nothing(&log, &[0, 1, 2, 3], 1).await;
    start(&log, &requested(5, "a"), &ok).await.unwrap();
    // A start without an id does not take the token over from the request.
    start(&log, &with_token(5), &ok).await.unwrap();
    refused_as(start(&log, &requested(5, "b"), &ok).await, IN_USE);
    start(&log, &requested(5, "a"), &ok).await.unwrap();
    // A higher token is a new request's.
    start(&log, &requested(6, "b"), &ok).await.unwrap();
}

#[tokio::test]
async fn a_claim_is_checked_without_a_write() {
    let (_, log) = ran(&[1]).await;
    let check = async |config: StartConfig| config.claim.check_start(&log).await;
    check(config()).await.unwrap();
    start(&log, &requested(5, "a"), &Fake::default())
        .await
        .unwrap();
    let before = head_of(&log).await;
    refused_as(check(requested(5, "b")).await, IN_USE);
    refused_as(check(requested(4, "a")).await, "LOWER_TOKEN");
    refused_as(check(config()).await, "TOKEN_REQUIRED");
    for allowed in [requested(5, "a"), requested(6, "b"), with_token(5)] {
        check(allowed).await.unwrap();
    }
    assert_eq!(head_of(&log).await, before);
}

/// The store of a query that writes its next checkpoint each time someone lists its log or reads an entry of it.
#[derive(Debug)]
pub(super) struct BusyQuery {
    inner: Arc<InMemory>,
    next: Mutex<VecDeque<(Path, Vec<u8>)>>,
    /// The checkpoint written last, when the query retains one only.
    retained: Option<Mutex<Option<Path>>>,
    /// What each listing of the whole log misses, as a local directory's can.
    pub(super) missed: Mutex<VecDeque<Vec<Path>>>,
    /// Whether the listings from a slot on show nothing.
    blind: AtomicBool,
}

impl BusyQuery {
    async fn write_next(&self) -> object_store::Result<()> {
        let next = self.next.lock().unwrap().pop_front();
        if let Some((path, bytes)) = next {
            self.inner.put(&path, PutPayload::from(bytes)).await?;
            let retired = self
                .retained
                .as_ref()
                .and_then(|last| last.lock().unwrap().replace(path));
            if let Some(retired) = retired {
                self.inner.delete(&retired).await?;
            }
        }
        Ok(())
    }
}

impl std::fmt::Display for BusyQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BusyQuery")
    }
}

#[async_trait::async_trait]
impl ObjectStore for BusyQuery {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.write_next().await?;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    /// The listings of `above`. They are synchronous, and the store in memory never waits.
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if self.retained.is_some() {
            futures::executor::block_on(self.write_next()).unwrap();
        }
        if self.blind.load(Ordering::Relaxed) {
            return Box::pin(futures::stream::empty());
        }
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.write_next().await?;
        let mut list = self.inner.list_with_delimiter(prefix).await?;
        if prefix == Some(&Path::from("q/log")) {
            let missed = self.missed.lock().unwrap().pop_front().unwrap_or_default();
            list.objects.retain(|o| !missed.contains(&o.location));
        }
        Ok(list)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// `count` checkpoints of the query with `head` in `slot`, whose epoch is 2, in the slots above it.
pub(super) fn checkpoints_above(
    slot: u64,
    mut head: EntryHeader,
    count: u64,
) -> VecDeque<(Path, Vec<u8>)> {
    let generation = head.generation.unwrap();
    let mut next = VecDeque::new();
    for more in 1..=count {
        let epoch = 2 + more;
        head = EntryHeader::checkpoint(&head, head.token, generation, EpochId(epoch));
        let body = EntryBody::Checkpoint(Box::new(manifest(epoch, generation)));
        let path = Path::from(format!("q/{}", entry_path(slot + more)));
        next.push_back((path, encode_entry(&head, &body, W).unwrap()));
    }
    next
}

/// A query that retains one checkpoint deletes the entry the first listing showed before the second, which shows a
/// later one only: the entry in the freed slot below them is still not the newest.
#[tokio::test]
async fn an_entry_deleted_between_two_listings_still_stands_above() {
    let (store, log) = ran(&[1]).await;
    start(&log, &requested(5, "a"), &Fake::default())
        .await
        .unwrap();
    checkpoint_after(&log, 2).await;
    let (slot, head) = head_of(&log).await;
    let busy = Arc::new(BusyQuery {
        inner: Arc::clone(&store),
        next: Mutex::new(checkpoints_above(slot, head, 2)),
        retained: Some(Mutex::new(None)),
        missed: Mutex::default(),
        blind: AtomicBool::default(),
    });
    let log = CheckpointLog::new(CheckpointRoot::new(busy as _, Path::from("q")), W);
    assert_eq!(
        log.above(slot, Some(5)).await.unwrap(),
        Some(Above::Other { slot: slot + 2 })
    );
    let left = Path::from(format!("q/{}", entry_path(slot + 1)));
    assert!(store.head(&left).await.is_err(), "the first one is gone");
}

/// A log whose query writes a checkpoint at each listing and deletes the one before it is listed twice, and the newest
/// entry of the second list ends it.
#[tokio::test]
async fn a_query_that_keeps_one_checkpoint_asks_for_no_further_listing() {
    let (store, log) = ran(&[1]).await;
    start(&log, &requested(5, "a"), &Fake::default())
        .await
        .unwrap();
    checkpoint_after(&log, 2).await;
    let (slot, head) = head_of(&log).await;
    let (busy, log) = busy(store, checkpoints_above(slot, head, 100), true, []);
    assert_eq!(log.slots(Some(slot)).await.unwrap(), [slot, slot + 2]);
    assert_eq!(busy.next.lock().unwrap().len(), 98);
}

/// The log of a [`BusyQuery`]; `missed` has the slots that each listing of the whole log does not show.
pub(super) fn busy(
    store: Arc<InMemory>,
    next: VecDeque<(Path, Vec<u8>)>,
    retains_one: bool,
    missed: impl IntoIterator<Item = Vec<u64>>,
) -> (Arc<BusyQuery>, CheckpointLog) {
    let path = |slot| Path::from(format!("q/{}", entry_path(slot)));
    let missed = missed
        .into_iter()
        .map(|slots| slots.into_iter().map(path).collect());
    let busy = Arc::new(BusyQuery {
        inner: store,
        next: Mutex::new(next),
        retained: retains_one.then(Mutex::default),
        missed: Mutex::new(missed.collect()),
        blind: AtomicBool::default(),
    });
    let root = CheckpointRoot::new(Arc::clone(&busy) as _, Path::from("q"));
    (busy, CheckpointLog::new(root, W))
}

/// A listing can miss the newest entry while retention deletes the one before it. It then ends below a slot an earlier
/// listing showed, and does not say where the log ends.
#[tokio::test]
async fn a_listing_that_ends_below_a_slot_seen_before_does_not_count() {
    let (store, log) = ran(&[1, 2]).await;
    let (slot, head) = head_of(&log).await;
    let next = checkpoints_above(slot, head, 2);
    let (_, log) = busy(store, next, true, [vec![], vec![slot + 2]]);
    assert_eq!(log.slots(None).await.unwrap().last(), Some(&(slot + 2)));
}

/// Listings that never show the newest entry end in an error, not in an endless loop or an older head.
#[tokio::test]
async fn listings_that_all_miss_the_newest_entry_are_refused() {
    let (store, log) = ran(&[1, 2]).await;
    let (slot, head) = head_of(&log).await;
    let mut missed = [const { Vec::new() }; 100];
    missed[1..].fill(vec![slot + 1]);
    let (busy, log) = busy(store, checkpoints_above(slot, head, 1), false, missed);
    let error = log.slots(None).await.unwrap_err();
    assert_eq!(error.error_class().name(), "CONCURRENT_STREAM_LOG_UPDATE");
    assert!(!busy.missed.lock().unwrap().is_empty());
}

/// An entry written since the first listing is kept, and one below it that the second listing missed is looked up.
#[tokio::test]
async fn an_entry_written_between_the_listings_is_kept_with_those_below_it() {
    let (store, log) = ran(&[1, 2]).await;
    let (slot, head) = head_of(&log).await;
    let next = checkpoints_above(slot, head, 2);
    let (_, log) = busy(store, next, false, [vec![slot + 1], vec![slot + 1]]);
    let slots = log.slots(None).await.unwrap();
    assert!(slots.ends_with(&[slot, slot + 1, slot + 2]), "{slots:?}");
}

/// A fence of the same token in a slot that retention had freed can look like the head. It fences nothing while the
/// running query's checkpoint is above it, so the next call does not take it for its own answer.
#[tokio::test]
async fn a_fence_with_a_checkpoint_above_it_is_not_already_fenced() {
    let (store, log) = ran(&[1]).await;
    start(&log, &requested(5, "a"), &Fake::default())
        .await
        .unwrap();
    checkpoint_after(&log, 2).await;
    let (_, head) = head_of(&log).await;
    operator(&log, 6, false).await;
    let (slot, _) = head_of(&log).await;
    // The first listing is that of the hints.
    let next = checkpoints_above(slot, head, 1);
    let (busy, log) = busy(store, next, false, [vec![slot + 1], vec![slot + 1]]);
    let fenced = crate::recovery::fence(&log, 6, None).await.unwrap();
    assert_eq!((fenced.slot, fenced.written), (slot + 2, true));
    // Both listings that miss the checkpoint were made, so the fence did look like the head.
    assert!(busy.missed.lock().unwrap().is_empty());
}

/// A started log at checkpoint 2, then a fence with token 6: the fence's slot and the run's last header.
async fn fenced_log() -> (Arc<InMemory>, CheckpointLog, u64, EntryHeader) {
    let (store, log) = ran(&[1]).await;
    start(&log, &requested(5, "a"), &Fake::default())
        .await
        .unwrap();
    checkpoint_after(&log, 2).await;
    let (_, head) = head_of(&log).await;
    operator(&log, 6, false).await;
    let (slot, _) = head_of(&log).await;
    (store, log, slot, head)
}

/// A query that retains one checkpoint can replace it during each listing of the log, so that none shows it. Its hint
/// still stands above the fence.
#[tokio::test]
async fn a_checkpoint_that_no_listing_shows_is_found_by_its_hint() {
    let (store, log, slot, head) = fenced_log().await;
    for (path, bytes) in checkpoints_above(slot, head, 1) {
        store.put(&path, bytes.into()).await.unwrap();
    }
    log.create_hint(slot + 1).await.unwrap();
    // How many listings the fence's look at the log takes, when it sees only the earlier fence.
    let blind = |listings| {
        let missed = vec![vec![slot + 1]; listings];
        let (busy, log) = busy(Arc::clone(&store), VecDeque::new(), false, missed);
        busy.blind.store(true, Ordering::Relaxed);
        (busy, log)
    };
    let (probe, log) = blind(100);
    let view = log.view().await.unwrap();
    assert_eq!(view.head_entry().unwrap().map(|(at, _)| at), Some(slot));
    let listings = 100 - probe.missed.lock().unwrap().len();

    let (busy, log) = blind(listings);
    let above = log.above(slot, None).await.unwrap();
    assert_eq!(above, Some(Above::Other { slot: slot + 1 }));
    let fenced = crate::recovery::fence(&log, 6, None).await.unwrap();
    assert_eq!((fenced.slot, fenced.written), (slot + 2, true));
    assert!(busy.missed.lock().unwrap().is_empty());
}

/// A query may fail to write its hints. One that writes its next checkpoint and deletes the last one during every
/// request is then found by the names of the slots.
#[tokio::test]
async fn a_checkpoint_that_moves_on_without_hints_is_found_by_name() {
    for hinted in [true, false] {
        let (store, log, slot, head) = fenced_log().await;
        if hinted {
            log.create_hint(slot + 1).await.unwrap();
        }
        let (busy, log) = busy(store, checkpoints_above(slot, head, 7), true, []);
        busy.blind.store(true, Ordering::Relaxed);
        let above = log.above(slot, None).await.unwrap();
        assert_eq!(above, Some(Above::Other { slot: slot + 7 }), "{hinted}");
        assert!(busy.next.lock().unwrap().is_empty());
    }
}

/// The look-ups start at the newest hint: a query can be further ahead than they reach from the slot.
#[tokio::test]
async fn a_checkpoint_far_above_is_found_from_its_hint() {
    let (store, log, slot, head) = fenced_log().await;
    for (path, bytes) in checkpoints_above(slot + 19, head, 1) {
        store.put(&path, bytes.into()).await.unwrap();
    }
    log.create_hint(slot + 20).await.unwrap();
    let missed = [vec![slot + 20], vec![slot + 20]];
    let (busy, log) = busy(store, VecDeque::new(), false, missed);
    busy.blind.store(true, Ordering::Relaxed);
    let above = log.above(slot, None).await.unwrap();
    assert_eq!(above, Some(Above::Other { slot: slot + 20 }));
}

/// A hint without its entry, as in a copied root, stands for nothing, unless a newer hint comes after it.
#[tokio::test]
async fn a_hint_left_without_its_entry_is_not_above() {
    let (store, log, slot, _) = fenced_log().await;
    log.create_hint(slot + 1).await.unwrap();
    assert_eq!(log.above(slot, None).await.unwrap(), None);
    let again = crate::recovery::fence(&log, 6, None).await.unwrap();
    assert_eq!((again.slot, again.written), (slot, false));
    // The listing of the hints shows the first, the newer one is written at the look at its entry.
    let hint = |slot| (Path::from(format!("q/log-hints/{slot:020}")), Vec::new());
    let next = [hint(slot + 1), hint(slot + 2)].into();
    let (_, log) = busy(store, next, false, []);
    let above = log.above(slot, None).await.unwrap();
    assert_eq!(above, Some(Above::Other { slot: slot + 2 }));
}

/// A higher hint that a copied root has without its entry does not hide the running query's own hints: neither the
/// checkpoint of one, nor a new one when that checkpoint is gone.
#[tokio::test]
async fn a_copied_hint_does_not_hide_the_running_querys_hints() {
    let (store, log, slot, head) = fenced_log().await;
    log.create_hint(slot + 100).await.unwrap();
    assert_eq!(log.above(slot, None).await.unwrap(), None);
    // Written at the listing of the hints and at the look at the first one's entry.
    let hint = |slot| (Path::from(format!("q/log-hints/{slot:020}")), Vec::new());
    let next = [hint(slot + 20), hint(slot + 21)].into();
    let (_, moving) = busy(Arc::clone(&store), next, false, []);
    let above = moving.above(slot, None).await.unwrap();
    assert_eq!(above, Some(Above::Other { slot: slot + 21 }));

    for (path, bytes) in checkpoints_above(slot + 20, head, 1) {
        store.put(&path, bytes.into()).await.unwrap();
    }
    let (busy, log) = busy(store, VecDeque::new(), false, []);
    busy.blind.store(true, Ordering::Relaxed);
    let above = log.above(slot, None).await.unwrap();
    assert_eq!(above, Some(Above::Other { slot: slot + 21 }));
}

/// A low hint whose clean-up failed does not draw the look-ups away from a query that moved on from its newest hint.
#[tokio::test]
async fn a_left_over_hint_does_not_hide_the_running_querys_next_checkpoint() {
    let (store, log, slot, head) = fenced_log().await;
    for hint in [1, 12, 13] {
        log.create_hint(slot + hint).await.unwrap();
    }
    assert_eq!(log.above(slot, None).await.unwrap(), None);
    // No listing shows this one, nor a hint to it.
    for (path, bytes) in checkpoints_above(slot + 13, head, 1) {
        store.put(&path, bytes.into()).await.unwrap();
    }
    let (busy, log) = busy(store, VecDeque::new(), false, []);
    busy.blind.store(true, Ordering::Relaxed);
    let above = log.above(slot, None).await.unwrap();
    assert_eq!(above, Some(Above::Other { slot: slot + 14 }));
}

/// A fence whose every look at the log misses the checkpoint above it ends in an error, not in an endless loop.
#[tokio::test]
async fn a_fence_that_never_sees_the_newest_checkpoint_gives_up() {
    let (store, _, slot, head) = fenced_log().await;
    for (path, bytes) in checkpoints_above(slot, head, 1) {
        store.put(&path, bytes.into()).await.unwrap();
    }
    let missed = vec![vec![slot + 1]; 2000];
    let (busy, log) = busy(store, VecDeque::new(), false, missed);
    refused_as(
        crate::recovery::fence(&log, 6, None).await,
        "CONCURRENT_STREAM_LOG_UPDATE",
    );
    assert!(!busy.missed.lock().unwrap().is_empty());
}

/// A start whose every look at the log misses the newest checkpoint ends in the same error, and wrote nothing.
#[tokio::test]
async fn a_start_that_never_sees_the_newest_checkpoint_gives_up() {
    let (store, log) = ran(&[1]).await;
    start(&log, &requested(5, "a"), &Fake::default())
        .await
        .unwrap();
    let (slot, head) = head_of(&log).await;
    for (path, bytes) in checkpoints_above(slot, head, 1) {
        store.put(&path, bytes.into()).await.unwrap();
    }
    let missed = vec![vec![slot + 1]; 2000];
    let (busy, log) = busy(Arc::clone(&store), VecDeque::new(), false, missed);
    refused_as(
        start(&log, &requested(7, "b"), &Fake::default()).await,
        "CONCURRENT_STREAM_LOG_UPDATE",
    );
    assert!(!busy.missed.lock().unwrap().is_empty());
    let after = Path::from(format!("q/{}", entry_path(slot + 2)));
    assert!(store.head(&after).await.is_err());
}

/// A wide gap below an entry written since the first listing is not looked up slot by slot.
#[tokio::test]
async fn a_wide_gap_is_listed_again() {
    let (store, log) = ran(&[1, 2]).await;
    let (slot, head) = head_of(&log).await;
    let far = slot + 1_000_000;
    for (path, bytes) in checkpoints_above(far - 1, head, 1) {
        store.put(&path, bytes.into()).await.unwrap();
    }
    // Each request writes one of these, so what is left tells how many requests there were.
    let next: VecDeque<_> = (0..100).map(|_| (Path::from("q/x"), Vec::new())).collect();
    let (busy, log) = busy(store, next, false, [vec![far]]);
    assert!(log.slots(None).await.unwrap().ends_with(&[slot, far]));
    assert_eq!(busy.next.lock().unwrap().len(), 97, "three listings");
}

/// A fence in a slot that retention had freed is written again above the running query's checkpoints, also when the
/// newest of them is deleted between the two listings of the second try: the first fence is not the newest entry.
#[tokio::test]
async fn a_fence_below_the_running_querys_checkpoints_is_never_the_head() {
    let (store, log) = ran(&[1]).await;
    start(&log, &requested(5, "a"), &Fake::default())
        .await
        .unwrap();
    checkpoint_after(&log, 2).await;
    let (_, head) = head_of(&log).await;
    operator(&log, 6, false).await;
    let (slot, _) = head_of(&log).await;
    // One is written at each listing: of the hints, then the two of the log.
    let busy = Arc::new(BusyQuery {
        inner: store,
        next: Mutex::new(checkpoints_above(slot, head, 3)),
        retained: Some(Mutex::new(None)),
        missed: Mutex::default(),
        blind: AtomicBool::default(),
    });
    let log = CheckpointLog::new(
        CheckpointRoot::new(Arc::clone(&busy) as _, Path::from("q")),
        W,
    );
    let fenced = crate::recovery::fence(&log, 6, None).await.unwrap();
    assert_eq!((fenced.slot, fenced.written), (slot + 4, true));
    assert!(busy.next.lock().unwrap().is_empty());
}

/// A listing from the hint does not hold the running query's `start` entry, and the head moves before the whole log is
/// listed.
#[tokio::test]
async fn a_claim_is_checked_while_the_running_query_keeps_writing() {
    let (store, log) = ran(&[1]).await;
    let ok = Fake::default();
    start(&log, &requested(5, "a"), &ok).await.unwrap();
    checkpoint_after(&log, 2).await;
    let (slot, head) = head_of(&log).await;
    log.create_hint(slot).await.unwrap();
    let busy = Arc::new(BusyQuery {
        inner: store,
        next: Mutex::new(checkpoints_above(slot, head, 100)),
        retained: None,
        missed: Mutex::default(),
        blind: AtomicBool::default(),
    });
    let log = CheckpointLog::new(
        CheckpointRoot::new(Arc::clone(&busy) as _, Path::from("q")),
        W,
    );
    requested(5, "a").claim.check_start(&log).await.unwrap();
    refused_as(requested(5, "b").claim.check_start(&log).await, IN_USE);
    assert!(
        !busy.next.lock().unwrap().is_empty(),
        "the checks ended while the query still wrote"
    );
}

#[test]
fn a_claim_is_behind_a_higher_token_and_another_request_with_its_own() {
    let claim = |token, id: Option<&str>| WriterClaim {
        token,
        update_id: id.map(str::to_owned),
        ..WriterClaim::default()
    };
    let active = claim(Some(5), Some("a"));
    for behind in [
        claim(None, None),
        claim(Some(4), Some("a")),
        claim(Some(5), Some("b")),
    ] {
        assert!(behind.is_behind(&active), "{behind:?}");
    }
    for level in [
        claim(Some(5), Some("a")),
        claim(Some(5), None),
        claim(Some(6), Some("b")),
    ] {
        assert!(!level.is_behind(&active), "{level:?}");
    }
    assert!(!claim(None, None).is_behind(&claim(None, None)));
}

#[tokio::test]
async fn a_token_brought_without_a_request_id_keeps_the_later_start() {
    let (_, log) = ran(&[1]).await;
    let ok = Fake::default();
    start(&log, &with_token(5), &ok).await.unwrap();
    start(&log, &requested(5, "a"), &ok).await.unwrap();
    refused_as(start(&log, &requested(5, "b"), &ok).await, IN_USE);
}

#[tokio::test]
async fn a_fences_token_goes_only_to_the_start_that_names_its_checkpoint() {
    let (_, log) = ran(&[1]).await;
    let ok = Fake::default();
    operator(&log, 5, false).await;
    refused_as(start(&log, &requested(5, "a"), &ok).await, IN_USE);
    wrote_nothing(&log, &[0, 1, 2], 0).await;
    let mut named = requested(5, "a");
    named.claim.expected_checkpoint = Some(1);
    start(&log, &named, &ok).await.unwrap();
    // Later starts of the same request need not name it again; another request stays out.
    start(&log, &requested(5, "a"), &ok).await.unwrap();
    let mut other = requested(5, "b");
    other.claim.expected_checkpoint = Some(1);
    refused_as(start(&log, &other, &ok).await, IN_USE);
}

#[tokio::test]
async fn an_in_run_restart_keeps_its_token_and_request() {
    let (_, log) = ran(&[1]).await;
    let ok = Fake::default();
    let first = start(&log, &requested(5, "a"), &ok).await.unwrap();
    let mut again = requested(5, "a");
    again.claim.restart_after = Some(first.start_slot);
    start(&log, &again, &ok).await.unwrap();
    refused_as(
        start(&log, &again, &ok).await,
        "KRISHIV_STREAM_WRITER_FENCED.REPLACED",
    );
}

#[tokio::test]
async fn an_in_run_restart_of_another_request_is_refused() {
    let (_, log) = ran(&[1]).await;
    let ok = Fake::default();
    let first = start(&log, &requested(5, "a"), &ok).await.unwrap();
    let mut other = requested(5, "b");
    other.claim.restart_after = Some(first.start_slot);
    refused_as(start(&log, &other, &ok).await, IN_USE);
    wrote_nothing(&log, &[0, 1, 2], 1).await;
}

/// The run of request "a" with token 5 at slot 2 went on to its checkpoint at slot 4. A start with
/// `token` for request "b" that read the log before took slot 3, which retention had freed.
async fn with_a_dead_start(token: u64) -> CheckpointLog {
    let (_, log) = ran(&[1]).await;
    start(&log, &requested(5, "a"), &Fake::default())
        .await
        .unwrap();
    let (_, run) = head_of(&log).await;
    let generation = run.generation.unwrap();
    let dead = EntryHeader::start(Some(&run), Some(token), generation + 1);
    // Accepted, its generation would be below that of every later start.
    let later = EntryHeader::start(Some(&run), Some(5), generation + 1);
    let body = |request: Option<&str>| {
        EntryBody::Start(StartBody {
            update_id: request.map(str::to_owned),
            expected_checkpoint: None,
        })
    };
    append(&log, 3, &dead, &body(Some("b"))).await;
    append(&log, 4, &later, &body(None)).await;
    log
}

#[tokio::test]
async fn a_start_that_was_never_accepted_does_not_decide_whose_token_it_is() {
    for token in [5, 6] {
        let log = with_a_dead_start(token).await;
        // The start at slot 4 names no request: only the one below the dead start says whose token it is.
        refused_as(
            start(&log, &requested(5, "b"), &Fake::default()).await,
            IN_USE,
        );
        start(&log, &requested(5, "a"), &Fake::default())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_listing_that_begins_at_a_hint_still_finds_the_request_that_brought_the_token() {
    let (store, log) = ran(&[1]).await;
    let ok = Fake::default();
    let first = start(&log, &requested(5, "a"), &ok).await.unwrap();
    super::rollback::checkpoint_of(&store, &log, first.start_slot, 2, 1).await;
    let checkpoint = first.start_slot + 1;
    log.create_hint(checkpoint).await.unwrap();
    // The start listed from here sees the checkpoint alone, not the start before it.
    let view = log.view().await.unwrap();
    assert_eq!(
        view.entries().map(|(s, _)| s).collect::<Vec<_>>(),
        [checkpoint]
    );
    refused_as(start(&log, &requested(5, "b"), &ok).await, IN_USE);
    start(&log, &requested(5, "a"), &ok).await.unwrap();
}
