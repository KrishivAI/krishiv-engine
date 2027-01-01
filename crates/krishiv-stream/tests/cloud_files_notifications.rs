// SPDX-License-Identifier: Apache-2.0
//! New files from a queue of messages (`cloudFiles.useNotifications`).
//!
//! There is no Spark golden: open source Spark has no such source. The expectations are those of
//! the design note `krishiv-internal/design/0.4-cloudfiles-parity.md`, sections 5 and 8, and of
//! its security review (`reviews/2026-12-25-sec-review-five-designs.md`, section 5).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::pin::pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use arrow_schema::Schema;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Result as ExecResult;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::sources::cloud_files::CloudFilesOptions;
use krishiv_stream::sources::file::{FileDecoder, FileEntry, FileSource, FileStore};
use krishiv_stream::sources::notifications::{
    Notice, NoticeBody, NotificationCounts, NotificationQueue, NotifiedFile,
};
use krishiv_stream::{ReadLimit, StreamSource, WriterId};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use object_store::memory::InMemory;
use object_store::path::Path;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Offsets = BTreeMap<SplitId, SourceOffset>;

const INPUT: &str = "s3://bucket/data";
const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;

fn now<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(out) = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return out;
        }
    }
}

fn failure<T>(message: &str) -> ExecResult<T> {
    let message = message.to_owned();
    Err(KrishivError::from(InternalError { message }))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug, Default)]
struct Content {
    /// Modification times by path.
    files: BTreeMap<String, i64>,
    lists: usize,
    stats: Vec<String>,
    broken: bool,
}

/// A bucket that counts the listings and the questions about single files.
#[derive(Debug, Default)]
struct Bucket(Mutex<Content>);

impl Bucket {
    fn put(&self, key: &str, modified_ms: i64) {
        let path = format!("s3://bucket/{key}");
        lock(&self.0).files.insert(path, modified_ms);
    }
    fn remove(&self, key: &str) {
        lock(&self.0).files.remove(&format!("s3://bucket/{key}"));
    }
    fn set_broken(&self, broken: bool) {
        lock(&self.0).broken = broken;
    }
    fn lists(&self) -> usize {
        lock(&self.0).lists
    }
    fn stats(&self) -> Vec<String> {
        lock(&self.0).stats.clone()
    }
}

fn entry(path: &str, modified_ms: i64) -> FileEntry {
    FileEntry {
        path: path.to_owned(),
        size: 10,
        modified_ms,
    }
}

impl FileStore for Bucket {
    fn is_dir<'a>(&'a self, _: &'a str) -> BoxFuture<'a, ExecResult<bool>> {
        ready(Ok(false)).boxed()
    }

    fn list(&self) -> BoxFuture<'_, ExecResult<Vec<FileEntry>>> {
        let mut content = lock(&self.0);
        content.lists += 1;
        let below = |p: &str| p.starts_with("s3://bucket/data/");
        let files = content.files.iter().filter(|(p, _)| below(p));
        ready(Ok(files.map(|(p, ms)| entry(p, *ms)).collect())).boxed()
    }
    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, ExecResult<Vec<u8>>> {
        ready(Ok(Vec::new())).boxed()
    }
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<Option<FileEntry>>> {
        let mut content = lock(&self.0);
        content.stats.push(path.to_owned());
        if content.broken {
            return ready(failure("the store is down")).boxed();
        }
        let found = content.files.get(path).map(|ms| entry(path, *ms));
        ready(Ok(found)).boxed()
    }
    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<()>> {
        lock(&self.0).files.remove(path);
        ready(Ok(())).boxed()
    }
    fn rename<'a>(&'a self, _: &'a str, _: &'a str) -> BoxFuture<'a, ExecResult<()>> {
        ready(failure("nothing is renamed here")).boxed()
    }
}

#[derive(Debug, Default)]
struct Messages {
    next: usize,
    waiting: VecDeque<Notice>,
    /// Received and not acknowledged.
    in_flight: Vec<Notice>,
    acknowledged: BTreeSet<String>,
    /// How often the source asked to remove messages, and the most it named at once.
    removals: usize,
    largest_removal: usize,
    refuses_receive: bool,
    refuses_acknowledge: bool,
    /// Removes only the first message of each call.
    removes_one: bool,
}

/// A queue that hands a message out again only when the test says its visibility timeout is over.
#[derive(Debug, Default)]
struct Queue(Mutex<Messages>);

impl Queue {
    /// Sends a message and gives its receipt.
    fn send(&self, body: NoticeBody) -> String {
        let mut messages = lock(&self.0);
        messages.next += 1;
        let receipt = format!("r{}", messages.next);
        messages.waiting.push_back(Notice {
            receipt: receipt.clone(),
            body,
        });
        receipt
    }
    /// Sends a message about files of the input's bucket.
    fn created(&self, keys: &[&str]) -> String {
        self.send(NoticeBody::Files(files("bucket", keys)))
    }
    fn end_visibility_timeout(&self) {
        let mut messages = lock(&self.0);
        let back = std::mem::take(&mut messages.in_flight);
        messages.waiting.extend(back);
    }
    fn refuse(&self, receive: bool, acknowledge: bool) {
        let mut messages = lock(&self.0);
        messages.refuses_receive = receive;
        messages.refuses_acknowledge = acknowledge;
    }
    fn acknowledged(&self) -> Vec<String> {
        lock(&self.0).acknowledged.iter().cloned().collect()
    }
    fn removals(&self) -> usize {
        lock(&self.0).removals
    }
    fn waiting(&self) -> usize {
        lock(&self.0).waiting.len()
    }
}

fn files(bucket: &str, keys: &[&str]) -> Vec<NotifiedFile> {
    let file = |key: &&str| NotifiedFile {
        bucket: bucket.to_owned(),
        key: (*key).to_owned(),
    };
    keys.iter().map(file).collect()
}

impl NotificationQueue for Queue {
    fn receive(&self, max: usize) -> BoxFuture<'_, ExecResult<Vec<Notice>>> {
        let mut messages = lock(&self.0);
        if messages.refuses_receive {
            return ready(failure("the queue is down")).boxed();
        }
        let n = max.min(messages.waiting.len());
        let out: Vec<Notice> = messages.waiting.drain(..n).collect();
        messages.in_flight.extend(out.iter().cloned());
        ready(Ok(out)).boxed()
    }
    fn acknowledge<'a>(&'a self, receipts: &'a [String]) -> BoxFuture<'a, ExecResult<usize>> {
        let mut messages = lock(&self.0);
        messages.removals += 1;
        messages.largest_removal = messages.largest_removal.max(receipts.len());
        if messages.refuses_acknowledge {
            return ready(Ok(receipts.len())).boxed();
        }
        let some = if messages.removes_one {
            1
        } else {
            receipts.len()
        };
        let (gone, stay) = receipts.split_at(some.min(receipts.len()));
        messages.in_flight.retain(|n| !gone.contains(&n.receipt));
        messages.acknowledged.extend(gone.iter().cloned());
        ready(Ok(stay.len())).boxed()
    }
}

/// The queue as a source owns it; the service behind it outlives the source.
#[derive(Debug)]
struct Connection(Arc<Queue>);

impl NotificationQueue for Connection {
    fn receive(&self, max: usize) -> BoxFuture<'_, ExecResult<Vec<Notice>>> {
        self.0.receive(max)
    }

    fn acknowledge<'a>(&'a self, receipts: &'a [String]) -> BoxFuture<'a, ExecResult<usize>> {
        self.0.acknowledge(receipts)
    }
}

/// One query's bucket, queue and checkpoint, which outlive its source.
#[derive(Default)]
struct Query {
    bucket: Arc<Bucket>,
    queue: Arc<Queue>,
    store: Arc<InMemory>,
    clock: Arc<AtomicI64>,
    /// The input path, when it is not [`INPUT`].
    input: Option<&'static str>,
}

struct Running {
    source: FileSource,
    at: Offsets,
}

impl Query {
    fn source(&self, extra: &[(&str, &str)]) -> ExecResult<FileSource> {
        let base = [
            ("cloudFiles.format", "json"),
            ("cloudFiles.useNotifications", "true"),
            ("cloudFiles.queueUrl", "https://queue.example/1/q"),
        ];
        let pairs = base.iter().chain(extra);
        let options = pairs.map(|(k, v)| ((*k).to_owned(), (*v).to_owned()));
        let input = self.input.unwrap_or(INPUT);
        let options = CloudFilesOptions::parse(input, &options.collect())?;
        let schema = Arc::new(Schema::empty());
        let empty = Arc::clone(&schema);
        let decoder: FileDecoder = Arc::new(move |_: &str, _: &[u8]| {
            let rows = arrow_array::RecordBatch::new_empty(Arc::clone(&empty));
            Ok(Batch::new(rows))
        });
        let store = Arc::clone(&self.bucket) as Arc<dyn FileStore>;
        let clock = Arc::clone(&self.clock);
        let source = FileSource::new(SourceId(3), schema, store, decoder, options.source, input)?
            .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)));
        let Some(notifications) = options.notifications else {
            return failure("the options have no notifications");
        };
        let queue = Box::new(Connection(Arc::clone(&self.queue)));
        source.with_notifications(queue, &notifications)
    }

    /// Starts the query after batch `position` of its log, or at its beginning with -1.
    fn start(&self, extra: &[(&str, &str)], position: i64) -> ExecResult<Running> {
        let root = CheckpointRoot::new(Arc::clone(&self.store) as _, Path::from("cp"));
        let source = self.source(extra)?.with_log(root, WriterId::random());
        now(source.open(position))?;
        let split = SplitId::new("0");
        let at = now(source.initial_offset(split.clone(), true))?;
        let at = Offsets::from([(split, at)]);
        Ok(Running { source, at })
    }

    /// A query that has made its first listing, of an empty bucket.
    fn started(&self, extra: &[(&str, &str)]) -> ExecResult<Running> {
        let mut running = self.start(extra, -1)?;
        running.cut()?;
        Ok(running)
    }

    fn wait(&self, ms: i64) {
        self.clock.fetch_add(ms, Ordering::SeqCst);
    }
}

impl Running {
    fn cut(&mut self) -> ExecResult<()> {
        self.cut_at_most(&ReadLimit::All)
    }
    fn cut_at_most(&mut self, limit: &ReadLimit) -> ExecResult<()> {
        self.at = now(self.source.latest_offset(&self.at, limit))?;
        Ok(())
    }
    /// The files loaded, by batch, without the bucket. The first entry of a `cloudFiles` log is
    /// written even when there is no file yet, so an empty first batch is left out; any other
    /// empty batch is a fault and shows.
    fn loaded(&self) -> Vec<Vec<String>> {
        let key = |f: &FileEntry| f.path.trim_start_matches("s3://bucket/").to_owned();
        let log = self.source.log();
        let batches = log.iter().map(|b| b.iter().map(key).collect());
        let empty_first = |(number, files): &(usize, Vec<String>)| *number == 0 && files.is_empty();
        batches
            .enumerate()
            .filter(|b| !empty_first(b))
            .map(|(_, files)| files)
            .collect()
    }
    fn at_head(&self) -> bool {
        self.source.head(&self.at).is_some()
    }
    fn counts(&self) -> NotificationCounts {
        self.source.notification_counts().unwrap_or_default()
    }
}

/// Section 5: the directory is listed at a start, and after that the queue names the files.
#[test]
fn a_start_lists_and_later_files_come_from_messages() -> TestResult {
    let query = Query::default();
    query.bucket.put("data/a", 1);
    let mut running = query.start(&[], -1)?;
    running.cut()?;
    assert_eq!(running.loaded(), [["data/a"]]);

    query.bucket.put("data/b", 2);
    query.bucket.put("data/d/c", 3);
    query.bucket.put("data/not-announced", 4);
    let receipt = query.queue.created(&["data/b", "data/d/c"]);
    running.cut()?;
    assert_eq!(running.loaded()[1..], [["data/b", "data/d/c"]]);
    assert_eq!(query.bucket.lists(), 1);
    assert_eq!(query.queue.acknowledged(), [receipt]);
    let counts = NotificationCounts {
        received: 1,
        ..NotificationCounts::default()
    };
    assert_eq!(running.counts(), counts);
    Ok(())
}

/// Section 8, "duplicate": a queue may deliver a message twice, and may name one file twice.
#[test]
fn a_duplicate_message_loads_a_file_once() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    query.bucket.put("data/a", 1);
    let first = query.queue.created(&["data/a"]);
    let second = query.queue.created(&["data/a"]);
    running.cut()?;
    let third = query.queue.created(&["data/a"]);
    running.cut()?;
    assert_eq!(running.loaded(), [["data/a"]]);
    assert_eq!(query.queue.acknowledged(), [first, second, third]);
    assert_eq!(running.counts().duplicate, 1);
    assert_eq!(query.bucket.stats(), ["s3://bucket/data/a"]);
    Ok(())
}

/// Section 8, "lost": the listing of the backfill interval finds a file that no message named.
#[test]
fn a_lost_message_is_found_by_the_backfill() -> TestResult {
    for (options, interval) in [
        (&[][..], DAY_MS),
        (&[("cloudFiles.backfillInterval", "1 hour")][..], HOUR_MS),
    ] {
        let query = Query::default();
        let mut running = query.started(options)?;
        query.bucket.put("data/a", 1);
        query.wait(interval - 1);
        running.cut()?;
        assert_eq!((running.loaded().len(), query.bucket.lists()), (0, 1));
        query.wait(1);
        running.cut()?;
        assert_eq!(running.loaded(), [["data/a"]]);
        assert_eq!(query.bucket.lists(), 2);
    }
    Ok(())
}

/// Section 8, "late": the message comes after the backfill loaded its file.
#[test]
fn a_late_message_for_a_loaded_file_is_dropped() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    query.bucket.put("data/a", 1);
    query.wait(DAY_MS);
    running.cut()?;
    let late = query.queue.created(&["data/a"]);
    running.cut()?;
    assert_eq!(running.loaded(), [["data/a"]]);
    assert_eq!(query.queue.acknowledged(), [late]);
    assert_eq!(running.counts().duplicate, 1);
    Ok(())
}

/// Section 8, "a late message for a path already pruned": older than `maxFileAge`, so the log may
/// have forgotten the file, and the message must not load it again.
#[test]
fn a_message_for_a_file_past_the_maximum_age_is_dropped() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[("cloudFiles.maxFileAge", "2 days")])?;
    query.bucket.put("data/new", 10 * DAY_MS);
    query.queue.created(&["data/new"]);
    running.cut()?;
    query.bucket.put("data/old", DAY_MS);
    let late = query.queue.created(&["data/old"]);
    running.cut()?;
    assert_eq!(running.loaded(), [["data/new"]]);
    assert!(query.queue.acknowledged().contains(&late));
    assert_eq!(running.counts().too_old, 1);
    Ok(())
}

/// Section 5: the file is gone, so the message is acknowledged and counted.
#[test]
fn a_message_for_a_deleted_file_is_dropped() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    let receipt = query.queue.created(&["data/gone"]);
    running.cut()?;
    assert_eq!(running.loaded().len(), 0);
    assert_eq!(query.queue.acknowledged(), [receipt]);
    assert_eq!(running.counts().missing, 1);
    Ok(())
}

/// Section 8, "forged", and points 2 and 6 of the security review: nothing outside the input path
/// is asked for, let alone loaded. Every message is counted; one that says nothing about this stream can
/// belong to another reader and stays in the queue.
#[test]
fn a_forged_message_reaches_nothing_outside_the_input_path() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    query.bucket.put("data-private/x", 1);
    query.bucket.put("secret/x", 1);
    query.bucket.put("data/../secret/x", 1);
    query.queue.created(&["data-private/x", "secret/x"]);
    query
        .queue
        .created(&["data/../secret/x", "/data/x", "data//x"]);
    query
        .queue
        .send(NoticeBody::Files(files("other", &["data/x"])));
    query.queue.send(NoticeBody::Malformed);
    query.queue.send(NoticeBody::Nothing);
    query
        .queue
        .created(&["data/_hidden", "data/.tmp", "data/dir/"]);
    query.queue.created(&["secret/x", "data/gone"]);
    running.cut()?;
    assert_eq!(running.loaded().len(), 0);
    assert_eq!(query.bucket.stats(), ["s3://bucket/data/gone"]);
    // None is about files of this stream alone.
    assert_eq!(query.queue.acknowledged().len(), 0);
    let counts = NotificationCounts {
        received: 7,
        malformed: 1,
        refused: 7,
        ignored: 3,
        missing: 1,
        ..NotificationCounts::default()
    };
    assert_eq!(running.counts(), counts);
    Ok(())
}

/// A message that names a file of this stream beside one of somebody else, or beside another event,
/// stays in the queue, and this stream's file is loaded once, however often the message comes back.
#[test]
fn a_message_shared_with_another_reader_stays_and_its_file_loads_once() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    query.bucket.put("data/a", 1);
    query.bucket.put("data/b", 2);
    query.queue.created(&["data/a", "other/x"]);
    query
        .queue
        .send(NoticeBody::Mixed(files("bucket", &["data/b"])));
    for _ in 0..3 {
        running.cut()?;
        query.queue.end_visibility_timeout();
    }
    assert_eq!(running.loaded(), [["data/a", "data/b"]]);
    assert_eq!(query.queue.acknowledged().len(), 0);
    assert_eq!(running.counts().duplicate, 4);
    Ok(())
}

/// A file that this stream does not read can be another stream's, so its message stays: one that the
/// pattern does not match, a hidden one, a directory marker, and an object named as the directory.
#[test]
fn a_message_for_a_file_that_is_no_input_stays() -> TestResult {
    let query = Query {
        input: Some("s3://bucket/data/*.json"),
        ..Query::default()
    };
    let mut running = query.started(&[])?;
    query.bucket.put("data/a.json", 1);
    query.queue.created(&["data/a.csv"]);
    query.queue.created(&["data/a.json", "data/b.csv"]);
    query.queue.created(&["data/dir/"]);
    query.queue.created(&["data/_b.json"]);
    query.queue.created(&["data/_private/a.json"]);
    query.queue.created(&["data"]);
    let own = query.queue.created(&["data/a.json"]);
    running.cut()?;
    assert_eq!(running.loaded(), [["data/a.json"]]);
    assert_eq!(query.queue.acknowledged(), [own]);
    assert_eq!(running.counts().ignored, 6);

    // The same for an input path without a pattern.
    let query = Query::default();
    let mut running = query.started(&[])?;
    query.bucket.put("data/_k=1/a", 1);
    query.queue.created(&["data"]);
    query.queue.created(&["data/_private/a"]);
    let own = query.queue.created(&["data/_k=1/a"]);
    running.cut()?;
    assert_eq!(running.loaded(), [["data/_k=1/a"]]);
    assert_eq!(query.queue.acknowledged(), [own]);
    assert_eq!(running.counts().ignored, 2);
    Ok(())
}

/// A queue that removes nothing is not asked again and again in one cut, and is asked in the next.
#[test]
fn a_cut_stops_removing_messages_that_stay() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    for i in 0..300 {
        query.queue.created(&[&format!("data/gone-{i}")]);
    }
    query.queue.refuse(false, true);
    running.cut()?;
    // Ten messages at a time: the second answer reaches the limit of 16.
    assert_eq!(query.queue.removals(), 2);
    assert_eq!(running.counts().received, 300);
    assert_eq!(running.counts().unacknowledged, 300);

    query.queue.refuse(false, false);
    query.queue.end_visibility_timeout();
    running.cut()?;
    assert_eq!(query.queue.acknowledged().len(), 300);
    assert_eq!(running.counts().unacknowledged, 300);
    Ok(())
}

/// The failures of a cut count together, whatever succeeded between them, and also in the one large
/// removal after the files are in the log.
#[test]
fn a_cut_counts_all_messages_that_stay() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[("cloudFiles.fetchParallelism", "2")])?;
    lock(&query.queue.0).removes_one = true;
    for i in 0..300 {
        query.queue.created(&[&format!("data/gone-{i}")]);
    }
    running.cut()?;
    assert_eq!(query.queue.removals(), 1);
    assert_eq!(running.counts().unacknowledged, 299);

    let query = Query::default();
    let mut running = query.started(&[])?;
    lock(&query.queue.0).removes_one = true;
    for i in 0..300 {
        let key = format!("data/{i}");
        query.bucket.put(&key, 1);
        query.queue.created(&[&key]);
    }
    running.cut()?;
    assert_eq!(query.queue.removals(), 1);
    assert_eq!(lock(&query.queue.0).largest_removal, 100);
    assert_eq!(running.counts().unacknowledged, 299);
    Ok(())
}

/// A file can wait for many cuts, behind older files that fill them, while messages about it keep
/// coming. The messages kept name at most 10,000 files, and the newest are kept; the others come
/// back, and are removed once the file is in the log.
#[test]
fn messages_about_a_file_that_keeps_waiting_do_not_pile_up() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    query.bucket.put("data/waits", 1_000);
    for older in 1..=3 {
        for _ in 0..4_000 {
            // Named twice, it still counts once.
            query.queue.created(&["data/waits", "data/waits"]);
        }
        let keys: Vec<String> = (0..12).map(|n| format!("data/{older}-{n}")).collect();
        for key in &keys {
            query.bucket.put(key, older);
        }
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        query.queue.created(&keys);
        running.cut_at_most(&ReadLimit::MaxFiles(12))?;
        assert_eq!(query.queue.acknowledged().len(), usize::try_from(older)?);
    }
    // The last message about 12 older files was kept with 9,988 about the one that waits.
    assert_eq!(running.counts().received, 12_003);
    assert_eq!(running.counts().unacknowledged, 2_012);

    running.cut()?;
    let acknowledged = query.queue.acknowledged();
    assert_eq!(acknowledged.len(), 9_991);
    assert!(!acknowledged.contains(&"r1".to_owned()));
    assert!(acknowledged.contains(&"r12002".to_owned()));
    query.queue.end_visibility_timeout();
    running.cut()?;
    assert_eq!(query.queue.acknowledged().len(), 12_003);
    let loaded = running.loaded();
    assert_eq!(
        loaded.iter().map(Vec::len).collect::<Vec<_>>(),
        [12, 12, 12, 1]
    );
    assert_eq!(loaded[3], ["data/waits"]);
    Ok(())
}

/// Messages that name many files cannot make one cut ask the store for more than 10,000 files. The
/// next cut goes on with the messages already received, before it asks the queue for new ones.
#[test]
fn a_cut_counts_the_files_that_messages_name() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    // The store is asked once for a file that several messages name, so each names its own.
    for message in 0..100 {
        let keys: Vec<String> = (0..3_000).map(|i| format!("data/{message}-{i}")).collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        query.queue.created(&keys);
    }
    running.cut()?;
    assert_eq!(running.counts().received, 3);
    assert_eq!(query.bucket.stats().len(), 9_000);
    assert_eq!(query.queue.acknowledged(), ["r1", "r2", "r3"]);
    let waiting = query.queue.waiting();
    assert!(waiting < 97, "{waiting}");

    running.cut()?;
    assert_eq!(running.counts().received, 6);
    assert_eq!(query.bucket.stats().len(), 18_000);
    assert_eq!(query.queue.acknowledged().len(), 6);
    assert_eq!(query.queue.waiting(), waiting);

    // Later answers are as small as such messages need: at most the one that a cut's last request
    // brings has to wait, when the cut has room for less than a whole message.
    while query.queue.waiting() == waiting {
        running.cut()?;
    }
    let taken = running.counts().received + query.queue.waiting() as u64;
    assert!((99..=100).contains(&taken), "{taken}");
    Ok(())
}

/// Files left from an earlier cut are asked for again, and that counts too.
#[test]
fn a_cut_counts_the_files_left_from_an_earlier_one() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    let send = |message: usize, n: usize| {
        let keys: Vec<String> = (0..n).map(|i| format!("data/{message}-{i}")).collect();
        for key in &keys {
            query.bucket.put(key, 1);
        }
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        query.queue.created(&keys);
    };
    send(0, 4_001);
    for message in 1..4 {
        send(message, 3_000);
    }
    let one = ReadLimit::MaxFiles(1);
    running.cut_at_most(&one)?;
    assert_eq!(query.bucket.stats().len(), 4_001);
    running.cut()?;
    // 4,000 again and two messages more, not three.
    assert_eq!(query.bucket.stats().len(), 4_001 + 4_000 + 6_000);
    assert!(!running.at_head());
    running.cut()?;
    assert_eq!(running.loaded().iter().map(Vec::len).sum::<usize>(), 13_001);
    assert!(running.at_head());
    Ok(())
}

/// The data time may advance at the head only, so a cut that leaves messages is not there, even
/// when it has no file of its own.
#[test]
fn a_cut_that_leaves_messages_is_not_at_the_head() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    assert!(running.at_head());
    let keys: Vec<String> = (0..6_000).map(|i| format!("data/gone-{i}")).collect();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    query.queue.created(&keys);
    query.bucket.put("data/new", 1);
    let mut last = vec!["data/new"];
    last.extend((0..6_000).map(|_| "data/other"));
    query.queue.created(&last);
    running.cut()?;
    assert!(running.loaded().is_empty());
    assert!(!running.at_head());
    running.cut()?;
    assert_eq!(running.loaded(), [["data/new"]]);
    assert!(running.at_head());

    // The same when the read limit, and not the budget, stops a cut before the queue is empty.
    query.bucket.put("data/x", 1);
    query.bucket.put("data/y", 1);
    query.queue.created(&["data/x"]);
    query.queue.created(&["data/y"]);
    running.cut_at_most(&ReadLimit::MaxFiles(1))?;
    assert!(!running.at_head());
    running.cut()?;
    assert!(running.at_head());
    Ok(())
}

/// A restart forgets the messages that a cut had no room for; they come back from the queue.
#[test]
fn messages_left_over_by_a_cut_survive_a_restart() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    let keys: Vec<String> = (0..6_000).map(|i| format!("data/{i}")).collect();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    query.queue.created(&keys);
    query.bucket.put("data/new", 1);
    let mut last = keys;
    last.push("data/new");
    let receipt = query.queue.created(&last);
    running.cut()?;
    assert!(running.loaded().is_empty());
    assert!(!query.queue.acknowledged().contains(&receipt));
    drop(running);

    query.queue.end_visibility_timeout();
    let mut running = query.start(&[], -1)?;
    for _ in 0..3 {
        running.cut()?;
    }
    assert_eq!(running.loaded(), [["data/new"]]);
    assert!(query.queue.acknowledged().contains(&receipt));
    Ok(())
}

/// Section 8, "a crash between the log write and the acknowledgement": the message comes back
/// after the restart and loads nothing.
#[test]
fn a_crash_before_the_acknowledgement_loads_a_file_once() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    query.bucket.put("data/a", 1);
    let receipt = query.queue.created(&["data/a"]);
    query.queue.refuse(false, true);
    running.cut()?;
    assert_eq!(running.loaded(), [["data/a"]]);
    assert_eq!(query.queue.acknowledged().len(), 0);
    assert_eq!(running.counts().unacknowledged, 1);
    drop(running);

    query.queue.refuse(false, false);
    query.queue.end_visibility_timeout();
    let mut running = query.start(&[], -1)?;
    // The batch of the log, then the listing of the start, then the queue.
    for _ in 0..3 {
        running.cut()?;
    }
    assert_eq!(running.loaded(), [["data/a"]]);
    assert_eq!(query.queue.acknowledged(), [receipt]);
    assert_eq!(running.counts().duplicate, 1);
    Ok(())
}

/// Section 5: no more messages are taken than the limit has room for, and a message is
/// acknowledged only when each of its files is in the log.
#[test]
fn a_message_waits_until_all_its_files_are_in_the_log() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    for key in ["data/a", "data/b", "data/c"] {
        query.bucket.put(key, 1);
    }
    let two = query.queue.created(&["data/a", "data/b"]);
    let one = query.queue.created(&["data/c"]);
    let limit = ReadLimit::MaxFiles(1);
    running.cut_at_most(&limit)?;
    assert_eq!(query.queue.acknowledged().len(), 0);
    assert_eq!(query.queue.waiting(), 1);
    running.cut_at_most(&limit)?;
    assert_eq!(query.queue.acknowledged(), std::slice::from_ref(&two));
    running.cut_at_most(&limit)?;
    assert_eq!(query.queue.acknowledged(), [two, one]);
    assert_eq!(running.loaded(), [["data/a"], ["data/b"], ["data/c"]]);
    assert_eq!(query.bucket.lists(), 1);
    Ok(())
}

/// A file that waits for its turn may be deleted meanwhile; its message must not wait for ever.
#[test]
fn a_waiting_file_that_is_deleted_lets_its_message_go() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    query.bucket.put("data/a", 1);
    query.bucket.put("data/b", 2);
    let receipt = query.queue.created(&["data/a", "data/b"]);
    running.cut_at_most(&ReadLimit::MaxFiles(1))?;
    query.bucket.remove("data/b");
    running.cut()?;
    assert_eq!(running.loaded(), [["data/a"]]);
    assert_eq!(query.queue.acknowledged(), [receipt]);
    assert_eq!(running.counts().missing, 1);
    Ok(())
}

/// A failure of the store or the queue fails the cut and loses nothing.
#[test]
fn a_failed_cut_acknowledges_nothing() -> TestResult {
    let query = Query::default();
    let mut running = query.started(&[])?;
    query.bucket.put("data/a", 1);
    let receipt = query.queue.created(&["data/a"]);
    query.bucket.set_broken(true);
    assert!(running.cut().is_err());
    query.bucket.set_broken(false);
    assert_eq!(query.queue.acknowledged().len(), 0);
    assert_eq!(running.counts(), NotificationCounts::default());

    query.queue.end_visibility_timeout();
    query.queue.refuse(true, false);
    assert!(running.cut().is_err());
    query.queue.refuse(false, false);
    running.cut()?;
    assert_eq!(running.loaded(), [["data/a"]]);
    assert_eq!(query.queue.acknowledged(), [receipt]);
    Ok(())
}

/// A listing that the limit cut short goes on before the queue is asked.
#[test]
fn a_listing_that_was_cut_short_goes_on_first() -> TestResult {
    let query = Query::default();
    for (key, ms) in [("data/a", 1), ("data/b", 2), ("data/c", 3)] {
        query.bucket.put(key, ms);
    }
    let receipt = query.queue.created(&["data/c"]);
    let mut running = query.start(&[], -1)?;
    let limit = ReadLimit::MaxFiles(2);
    running.cut_at_most(&limit)?;
    assert_eq!(query.queue.waiting(), 1);
    running.cut_at_most(&limit)?;
    running.cut_at_most(&limit)?;
    assert_eq!(query.bucket.lists(), 2);
    let expected = [vec!["data/a", "data/b"], vec!["data/c"]];
    assert_eq!(running.loaded(), expected);
    assert_eq!(query.queue.acknowledged(), [receipt]);
    Ok(())
}

/// A clock that goes back must not put the backfill off.
#[test]
fn a_clock_that_goes_back_lists_again() -> TestResult {
    let query = Query::default();
    query.wait(10 * DAY_MS);
    let mut running = query.started(&[])?;
    query.wait(-DAY_MS);
    running.cut()?;
    assert_eq!(query.bucket.lists(), 2);
    running.cut()?;
    assert_eq!(query.bucket.lists(), 2);
    Ok(())
}

/// The log is what makes a second message harmless, so there are no notifications without it.
#[test]
fn a_source_without_an_open_log_is_refused() -> TestResult {
    let query = Query::default();
    let source = query.source(&[])?;
    let split = SplitId::new("0");
    let at = now(source.initial_offset(split.clone(), true))?;
    let at = Offsets::from([(split, at)]);
    let error = now(source.latest_offset(&at, &ReadLimit::All));
    let error = error.err().ok_or("the cut was accepted")?.to_string();
    assert!(error.contains("cloudFiles.useNotifications"), "{error}");
    assert_eq!(query.bucket.lists(), 0);
    Ok(())
}
