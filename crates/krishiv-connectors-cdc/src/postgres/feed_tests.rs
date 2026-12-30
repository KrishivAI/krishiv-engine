// SPDX-License-Identifier: Apache-2.0
//! The slot reader against a server that is a few bytes in a pipe. The clock is paused: it moves to the next
//! timer when everything waits, so statuses can be counted.

use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::{BufMut, BytesMut};
use futures::FutureExt;
use krishiv_connector_sdk::{ConnectorError, LeaseGuard};
use krishiv_stream::connector::storage::ObjectSpool;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};

use super::*;

const BIGINT: u32 = 20;
pub(crate) const TEXT: u32 = 25;
/// The type of `point`, which has no mapping.
const POINT: u32 = 600;
pub(crate) const START: u64 = 100;

pub(crate) const LIMITS: FeedLimits = FeedLimits {
    segment_log_bytes: 1 << 30,
    batch_bytes: 1 << 20,
    spool_bytes: 1 << 30,
    linger: Duration::from_secs(1),
    status_every: Duration::from_secs(10),
};

/// A status of the client: `(received, durable)`.
pub(crate) type Status = (u64, u64);

pub(crate) struct Server {
    stream: DuplexStream,
    /// Log end told with every message; above zero only where a test sets it.
    log_end: u64,
}

impl Server {
    pub(crate) fn new(stream: DuplexStream) -> Self {
        Self { stream, log_end: 0 }
    }

    async fn frame(&mut self, body: &[u8]) {
        let mut out = BytesMut::new();
        out.put_u8(b'd');
        out.put_i32(i32::try_from(body.len() + 4).unwrap());
        out.put_slice(body);
        self.stream.write_all(&out).await.unwrap();
    }

    async fn data(&mut self, lsn: u64, message: &[u8]) {
        let mut body = BytesMut::new();
        body.put_u8(b'w');
        body.put_u64(lsn);
        body.put_u64(self.log_end);
        body.put_i64(0);
        body.put_slice(message);
        self.frame(&body).await;
    }

    pub(crate) async fn keepalive(&mut self, end: u64, reply: bool) {
        let mut body = BytesMut::new();
        body.put_u8(b'k');
        body.put_u64(end);
        body.put_i64(0);
        body.put_u8(u8::from(reply));
        self.frame(&body).await;
    }

    pub(crate) async fn begin(&mut self, commit: u64) {
        let mut m = BytesMut::new();
        m.put_u8(b'B');
        m.put_u64(commit);
        m.put_i64(7);
        m.put_u32(1);
        self.data(commit, &m).await;
    }

    /// The commit record is one byte long: the transaction ends right after it.
    pub(crate) async fn commit(&mut self, commit: u64) {
        self.commit_to(commit, commit + 1).await;
    }

    /// The commit record goes from `commit` to `end`.
    pub(crate) async fn commit_to(&mut self, commit: u64, end: u64) {
        let mut m = BytesMut::new();
        m.put_slice(b"C\0");
        m.put_u64(commit);
        m.put_u64(end);
        m.put_i64(7);
        self.data(commit, &m).await;
    }

    /// A table with a `bigint` key and a column `v` of this type.
    pub(crate) async fn relation(&mut self, table: u32, v: u32) {
        self.columns(table, &[("v", v)]).await;
    }

    /// A table with a `bigint` key `id` and these columns.
    pub(crate) async fn columns(&mut self, table: u32, others: &[(&str, u32)]) {
        self.describe(table, 1, others).await;
    }

    /// The same, where `id` is a key column only if `key` is 1.
    async fn describe(&mut self, table: u32, key: u8, others: &[(&str, u32)]) {
        let mut m = BytesMut::new();
        m.put_u8(b'R');
        m.put_u32(table);
        m.put_slice(format!("public\0t{table}\0d").as_bytes());
        m.put_i16(i16::try_from(others.len() + 1).unwrap());
        let others = others.iter().map(|(name, type_id)| (0, *name, *type_id));
        for (key, name, type_id) in std::iter::once((key, "id", BIGINT)).chain(others) {
            m.put_u8(key);
            m.put_slice(name.as_bytes());
            m.put_u8(0);
            m.put_u32(type_id);
            m.put_i32(-1);
        }
        self.data(0, &m).await;
    }

    pub(crate) async fn insert(&mut self, lsn: u64, table: u32, id: &str, v: &str) {
        self.row(lsn, table, &[id, v]).await;
    }

    pub(crate) async fn row(&mut self, lsn: u64, table: u32, values: &[&str]) {
        let mut m = BytesMut::new();
        m.put_u8(b'I');
        m.put_u32(table);
        m.put_u8(b'N');
        m.put_i16(i16::try_from(values.len()).unwrap());
        for value in values {
            m.put_u8(b't');
            m.put_i32(i32::try_from(value.len()).unwrap());
            m.put_slice(value.as_bytes());
        }
        self.data(lsn, &m).await;
    }

    pub(crate) async fn truncate(&mut self, lsn: u64, tables: &[u32]) {
        let mut m = BytesMut::new();
        m.put_u8(b'T');
        m.put_i32(i32::try_from(tables.len()).unwrap());
        m.put_u8(0);
        for table in tables {
            m.put_u32(*table);
        }
        self.data(lsn, &m).await;
    }

    /// A transaction with one row in each of these tables.
    pub(crate) async fn transaction(&mut self, commit: u64, tables: &[u32]) {
        self.begin(commit).await;
        for table in tables {
            self.insert(commit - 1, *table, "1", "x").await;
        }
        self.commit(commit).await;
    }

    /// The statuses that have arrived since the last call.
    pub(crate) fn statuses(&mut self) -> Vec<Status> {
        let mut out = Vec::new();
        let mut message = [0; 39];
        while let Some(read) = self.stream.read_exact(&mut message).now_or_never() {
            read.unwrap();
            assert_eq!((message[0], message[5]), (b'd', b'r'));
            let number = |at: usize| u64::from_be_bytes(message[at..at + 8].try_into().unwrap());
            assert_eq!(number(14), number(22), "durable and applied");
            out.push((number(6), number(14)));
        }
        out
    }
}

struct Setup {
    server: Server,
    feed: Feed<DuplexStream>,
    progress: watch::Sender<Progress>,
}

/// The memory a test gives the reader: it refuses more than `limit` bytes.
struct Limited {
    limit: usize,
    held: Arc<AtomicUsize>,
}

impl LeaseGuard for Limited {
    fn resize(&mut self, bytes: usize) -> Result<(), ConnectorError> {
        if bytes > self.limit {
            let message = format!("{bytes} bytes are more than {}", self.limit);
            return Err(ConnectorError::other("OUT_OF_MEMORY", "53200", message));
        }
        self.held.store(bytes, Ordering::Relaxed);
        Ok(())
    }
}

/// A lease of at most `limit` bytes, and how many it holds.
fn counted(limit: usize) -> (Lease, Arc<AtomicUsize>) {
    let held = Arc::new(AtomicUsize::new(0));
    let guard = Limited {
        limit,
        held: Arc::clone(&held),
    };
    (Lease::new(Box::new(guard)), held)
}

pub(crate) fn reservation(limit: usize) -> Lease {
    counted(limit).0
}

/// A feed of the tables 1 and 2.
fn setup_with(limits: FeedLimits, store: Arc<dyn ObjectStore>, memory: Lease) -> Setup {
    let (client, server) = duplex(1 << 20);
    let (progress, receiver) = watch::channel(Progress {
        confirmed: Lsn(START),
        freed: 0,
        wanted: Lsn(START),
        stopped: Default::default(),
    });
    let feed = Feed::new(
        ReplicationStream::started(client),
        Lsn(START),
        BTreeSet::from([1, 2]),
        limits,
        Spool::new(Arc::new(ObjectSpool::new(store, Path::from("slot/run")))),
        memory,
        receiver,
    );
    Setup {
        server: Server::new(server),
        feed,
        progress,
    }
}

fn setup(limits: FeedLimits) -> Setup {
    setup_with(limits, Arc::new(InMemory::new()), reservation(64 << 20))
}

/// Every put takes this long.
fn slow_store(put: Duration) -> Arc<dyn ObjectStore> {
    Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_put_per_call: put,
            ..ThrottleConfig::default()
        },
    ))
}

/// The segment's range and its files as `(table, rows)`.
fn shape(delivery: &Delivery) -> ((u64, u64), Vec<(u32, u64)>) {
    let s = &delivery.segment;
    let parts = s.parts.iter().map(|p| (p.table, p.file.rows));
    ((s.from.0, s.end.0), parts.collect())
}

#[tokio::test(start_paused = true)]
async fn transactions_become_segments_that_follow_each_other() {
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup(LIMITS);
    server.relation(1, TEXT).await;
    server.relation(2, TEXT).await;
    server.relation(3, TEXT).await;
    server.transaction(110, &[1, 2, 3]).await;
    server.transaction(120, &[1]).await;
    let began = Instant::now();
    let first = feed.next().await.unwrap().unwrap();
    assert_eq!(shape(&first), ((START, 121), vec![(1, 2), (2, 1)]));
    assert_eq!(began.elapsed(), LIMITS.linger);

    server.transaction(130, &[2]).await;
    let second = feed.next().await.unwrap().unwrap();
    assert_eq!(shape(&second), ((121, 131), vec![(2, 1)]));
    assert_eq!((first.segment.number, second.segment.number), (0, 1));
}

/// The rest of the transaction comes after the segment is due. It is not cut in two.
#[tokio::test(start_paused = true)]
async fn a_segment_does_not_end_inside_a_transaction() {
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup(LIMITS);
    server.relation(1, TEXT).await;
    server.transaction(110, &[1]).await;
    server.begin(120).await;
    server.insert(115, 1, "2", "x").await;
    let later = async {
        tokio::time::sleep(LIMITS.linger * 5).await;
        server.commit(120).await;
    };
    let (delivery, ()) = tokio::join!(feed.next(), later);
    let delivery = delivery.unwrap().unwrap();
    assert_eq!(shape(&delivery), ((START, 121), vec![(1, 2)]));
}

#[tokio::test(start_paused = true)]
async fn a_large_transaction_gets_its_own_segment() {
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup(FeedLimits {
        segment_log_bytes: 50,
        ..LIMITS
    });
    server.relation(1, TEXT).await;
    server.transaction(110, &[1]).await;
    server.transaction(1000, &[1, 1]).await;
    server.transaction(1010, &[1]).await;
    let mut got = Vec::new();
    for _ in 0..3 {
        got.push(shape(&feed.next().await.unwrap().unwrap()));
    }
    assert_eq!(
        got,
        [
            ((START, 111), vec![(1, 1)]),
            ((111, 1001), vec![(1, 2)]),
            ((1001, 1011), vec![(1, 1)]),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn statuses_go_out_while_a_file_is_written() {
    let store = slow_store(Duration::from_secs(35));
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup_with(LIMITS, store, reservation(64 << 20));
    server.log_end = 500;
    server.relation(1, TEXT).await;
    server.transaction(110, &[1]).await;
    let began = Instant::now();
    feed.next().await.unwrap().unwrap();
    assert!(began.elapsed() >= Duration::from_secs(35));
    let statuses = server.statuses();
    // One at the start and then one every ten seconds.
    let due = began.elapsed().as_secs() / LIMITS.status_every.as_secs();
    assert_eq!(statuses.len() as u64, 1 + due, "{statuses:?}");
    assert_eq!(statuses[0], (START, START));
    assert!(statuses[1..].iter().all(|s| *s == (500, START)));
}

#[tokio::test(start_paused = true)]
async fn a_full_spool_stops_the_reading_and_not_the_statuses() {
    let Setup {
        mut server,
        mut feed,
        progress,
    } = setup(FeedLimits {
        // Any file fills it.
        spool_bytes: 1,
        ..LIMITS
    });
    server.relation(1, TEXT).await;
    server.transaction(110, &[1]).await;
    let first = feed.next().await.unwrap().unwrap();
    server.transaction(120, &[1]).await;
    server.statuses();

    let minutes = Duration::from_secs(180);
    let tables = async {
        tokio::time::sleep(minutes).await;
        let while_full = server.statuses();
        progress.send_replace(Progress {
            confirmed: Lsn(111),
            freed: first.segment.bytes(),
            wanted: Lsn(START),
            stopped: Default::default(),
        });
        while_full
    };
    let began = Instant::now();
    let (second, while_full) = tokio::join!(feed.next(), tables);
    let second = second.unwrap().unwrap();
    assert_eq!(shape(&second), ((111, 121), vec![(1, 1)]));
    assert_eq!(began.elapsed(), minutes + LIMITS.linger);
    assert!((17..=18).contains(&while_full.len()), "{while_full:?}");
    // Nothing of the second transaction was read, and nothing was confirmed.
    assert!(while_full.iter().all(|s| *s == (110, START)));

    progress.send_modify(|p| p.freed += second.segment.bytes());
    server.keepalive(130, true).await;
    feed.next().await.unwrap().unwrap();
    assert_eq!(server.statuses().last(), Some(&(130, 111)));
}

/// A table replays an epoch that ends at 131, and nothing is deleted before it has all of it.
#[tokio::test(start_paused = true)]
async fn a_full_spool_does_not_stop_the_reading_before_the_wanted_position() {
    let Setup {
        mut server,
        mut feed,
        progress,
    } = setup(FeedLimits {
        spool_bytes: 1,
        ..LIMITS
    });
    server.relation(1, TEXT).await;
    server.transaction(110, &[1]).await;
    let mut ends = vec![feed.next().await.unwrap().unwrap().segment.end];
    // It is told while the feed waits for room.
    let tell = async {
        tokio::time::sleep(Duration::from_secs(60)).await;
        progress.send_modify(|p| p.wanted = Lsn(131));
    };
    server.transaction(120, &[1]).await;
    let (second, ()) = tokio::join!(feed.next(), tell);
    ends.push(second.unwrap().unwrap().segment.end);
    server.transaction(130, &[1]).await;
    ends.push(feed.next().await.unwrap().unwrap().segment.end);
    assert_eq!(ends, [Lsn(111), Lsn(121), Lsn(131)]);

    // After it the limit counts again.
    server.transaction(140, &[1]).await;
    let more = tokio::time::timeout(Duration::from_secs(60), feed.next()).await;
    assert!(more.is_err(), "{more:?}");
}

/// Waiting would not help: nothing else is in the spool.
#[tokio::test(start_paused = true)]
async fn a_transaction_larger_than_the_spool_is_an_error() {
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup(FeedLimits {
        spool_bytes: 1,
        batch_bytes: 1,
        ..LIMITS
    });
    server.relation(1, TEXT).await;
    server.begin(110).await;
    for lsn in 101..105 {
        server.insert(lsn, 1, "1", "x").await;
    }
    let error = feed.next().await.unwrap_err();
    assert!(
        matches!(error, FeedError::SpoolTooSmall { written, limit: 1 } if written > 0),
        "{error}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_table_whose_query_stopped_is_not_written() {
    let Setup {
        mut server,
        mut feed,
        progress,
    } = setup(LIMITS);
    progress.send_modify(|p| p.stopped = Arc::new(BTreeSet::from([2])));
    server.relation(1, TEXT).await;
    server.relation(2, TEXT).await;
    server.transaction(110, &[1, 2]).await;
    let first = feed.next().await.unwrap().unwrap();
    assert_eq!(shape(&first), ((START, 111), vec![(1, 1)]));
}

#[tokio::test(start_paused = true)]
async fn a_truncate_stops_each_table_it_names() {
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup(LIMITS);
    server.relation(1, TEXT).await;
    server.relation(2, TEXT).await;
    server.transaction(110, &[1, 2]).await;
    server.begin(120).await;
    server.truncate(115, &[2, 3]).await;
    server.insert(116, 2, "9", "x").await;
    server.insert(117, 1, "2", "x").await;
    server.commit(120).await;
    let first = feed.next().await.unwrap().unwrap();
    assert_eq!(shape(&first), ((START, 121), vec![(1, 2), (2, 1)]));
    assert_eq!(first.segment.stopped, BTreeMap::from([(2, Lsn(111))]));
    assert!(matches!(first.reasons[&2], StopReason::Truncated));
    assert_eq!(first.reasons.len(), 1);

    server.transaction(130, &[1, 2]).await;
    let second = feed.next().await.unwrap().unwrap();
    assert_eq!(shape(&second), ((121, 131), vec![(1, 1)]));
    assert!(second.segment.stopped.is_empty() && second.reasons.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_table_that_cannot_be_read_stops_alone() {
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup(LIMITS);
    server.relation(1, POINT).await;
    server.relation(2, TEXT).await;
    server.transaction(110, &[1, 2]).await;
    server.begin(120).await;
    server.insert(115, 2, "not a number", "x").await;
    server.commit(120).await;
    let delivery = feed.next().await.unwrap().unwrap();
    // The transaction before the broken one was in the same file, so it goes too and the position is before both.
    assert_eq!(shape(&delivery), ((START, 121), vec![]));
    assert_eq!(
        delivery.segment.stopped,
        BTreeMap::from([(1, Lsn(START)), (2, Lsn(START))])
    );
    assert!(matches!(
        delivery.reasons[&1],
        StopReason::Columns(RowError::UnsupportedType { type_id: POINT, .. })
    ));
    assert!(matches!(delivery.reasons[&2], StopReason::Change(_)));
}

#[tokio::test(start_paused = true)]
async fn a_lost_key_stops_its_table_and_a_renamed_column_does_not() {
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup(LIMITS);
    for table in 1..=3 {
        server.relation(table, TEXT).await;
    }
    server.transaction(110, &[1, 2, 3]).await;
    server.begin(120).await;
    server.describe(1, 0, &[("v", TEXT)]).await;
    server.insert(115, 1, "8", "x").await;
    server.columns(2, &[("w", TEXT)]).await;
    server.insert(116, 2, "9", "x").await;
    server.insert(117, 3, "2", "x").await;
    server.commit(120).await;
    let delivery = feed.next().await.unwrap().unwrap();
    assert_eq!(delivery.segment.stopped, BTreeMap::from([(1, Lsn(111))]));
    assert!(matches!(delivery.reasons[&1], StopReason::NoKey));
    assert_eq!(delivery.reasons.len(), 1);
    // The query of the table compares its columns with each file's.
    let parts = delivery.segment.parts.iter().filter(|p| p.table == 2);
    let parts: Vec<_> = parts.map(|p| (p.file.from, p.file.to)).collect();
    assert_eq!(parts, [(Lsn(100), Lsn(111)), (Lsn(111), Lsn(121))]);
}

#[tokio::test(start_paused = true)]
async fn keepalives_move_an_idle_stream_and_are_answered() {
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup(LIMITS);
    server.keepalive(300, false).await;
    server.keepalive(400, true).await;
    let delivery = feed.next().await.unwrap().unwrap();
    assert_eq!(shape(&delivery), ((START, 400), vec![]));
    // The timer's first, and the answer.
    assert_eq!(server.statuses(), [(START, START), (400, START)]);
}

#[tokio::test(start_paused = true)]
async fn a_change_of_a_table_without_columns_is_an_error() {
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup(LIMITS);
    server.transaction(110, &[2]).await;
    let error = feed.next().await.unwrap_err();
    assert!(
        matches!(error, FeedError::NoColumns { table: 2 }),
        "{error}"
    );
}

#[tokio::test(start_paused = true)]
async fn refused_memory_is_an_error() {
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup_with(LIMITS, Arc::new(InMemory::new()), reservation(1 << 10));
    server.relation(1, TEXT).await;
    server.begin(110).await;
    server.insert(105, 1, "1", &"x".repeat(100 << 10)).await;
    let error = feed.next().await.unwrap_err();
    assert!(matches!(error, FeedError::Memory(_)), "{error}");
}

#[tokio::test(start_paused = true)]
async fn memory_is_given_back_after_a_segment() {
    let (memory, held) = counted(64 << 20);
    let Setup {
        mut server,
        mut feed,
        progress: _progress,
    } = setup_with(LIMITS, Arc::new(InMemory::new()), memory);
    server.relation(1, TEXT).await;
    server.begin(110).await;
    server.insert(105, 1, "1", &"x".repeat(100 << 10)).await;
    let wait = timeout(LIMITS.linger, feed.next()).await;
    assert!(wait.is_err(), "the transaction is open");
    assert!(held.load(Ordering::Relaxed) >= 100 << 10);
    server.commit(110).await;
    feed.next().await.unwrap().unwrap();
    assert_eq!(held.load(Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn the_feed_ends_with_the_server_or_its_readers() {
    let Setup {
        mut server,
        mut feed,
        progress,
    } = setup(LIMITS);
    // CopyDone.
    server.stream.write_all(b"c\0\0\0\x04").await.unwrap();
    assert!(feed.next().await.unwrap().is_none());

    drop(progress);
    let error = feed.next().await.unwrap_err();
    assert!(matches!(error, FeedError::Abandoned), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_server_that_takes_no_status_is_an_error() {
    let Setup {
        mut feed,
        progress: _progress,
        server: _server,
    } = setup(LIMITS);
    // Less than one status fits in the pipe.
    let (client, _other) = duplex(20);
    feed.link.stream = ReplicationStream::started(client);
    let error = feed.next().await.unwrap_err();
    assert!(
        matches!(error, FeedError::Stuck(t) if t == LIMITS.status_every),
        "{error}"
    );
}

#[test]
fn statuses_are_sent_three_times_within_the_servers_timeout() {
    let of = |ms| status_interval(Some(Duration::from_millis(ms)));
    assert_eq!(status_interval(None), Duration::from_secs(10));
    assert_eq!(of(60_000), Duration::from_secs(10));
    assert_eq!(of(3_000), Duration::from_secs(1));
    assert_eq!(of(1), Duration::from_millis(1));
}
