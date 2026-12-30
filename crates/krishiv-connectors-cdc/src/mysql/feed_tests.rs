// SPDX-License-Identifier: Apache-2.0
//! Tests of the reader's loop, over a server written by hand.

use std::sync::Arc;

use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_stream::connector::storage::ObjectSpool;
use object_store::{memory::InMemory, path::Path};
use tokio::io::{AsyncWriteExt, DuplexStream, duplex};

use super::super::event::Action;
use super::super::event::written::{self, TIME, field, names};
use super::super::position::FILE_START;
use super::*;

/// Limits no test reaches unless it changes one.
pub(in crate::mysql) const LIMITS: FeedLimits = FeedLimits {
    segment_log_bytes: 1 << 30,
    batch_bytes: 1 << 20,
    spool_bytes: 1 << 30,
    transaction_bytes: 1 << 30,
    linger: Duration::from_secs(1),
    silence: Duration::from_secs(60),
};

/// Memory of `limit` bytes.
pub(in crate::mysql) fn reservation(limit: usize) -> Reservation {
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        quantum: 1,
        ..MemoryConfig::default()
    });
    let id = pool.register("mysql-cdc", None);
    Reservation::new(pool, id)
}

/// The body of a table map: `id` (key), `name`, `big`.
pub(in crate::mysql) fn map(id: u8, name: &str, columns: [&str; 3]) -> Vec<u8> {
    let optional = [
        field(1, &[0b0100_0000]),
        field(2, &[45]),
        names(&columns),
        field(8, &[0]),
    ]
    .concat();
    written::table(id, "shop", name, &[3, 15, 8], &[80, 0], &optional)
}

/// The kind and body of a row event that inserts `ids`.
pub(in crate::mysql) fn inserted(id: u8, ids: &[i32]) -> (u8, Vec<u8>) {
    let mut data = Vec::new();
    for value in ids {
        data.push(0);
        data.extend(value.to_le_bytes());
        data.extend([1, b'n']);
        data.extend(7_u64.to_le_bytes());
    }
    written::rows(id, Action::Insert, 3, &data)
}

/// The sending end of a server's log.
pub(in crate::mysql) struct Log {
    stream: DuplexStream,
    number: u8,
    pub(in crate::mysql) file: u32,
    pub(in crate::mysql) at: u64,
}

impl Log {
    pub(in crate::mysql) fn new(stream: DuplexStream, from: Place) -> Self {
        Self {
            stream,
            number: 0,
            file: from.file(),
            at: from.offset(),
        }
    }

    /// Sends one packet.
    pub(in crate::mysql) async fn raw(&mut self, body: &[u8]) {
        let size = u32::try_from(body.len()).unwrap().to_le_bytes();
        let head = [size[0], size[1], size[2], self.number];
        self.number = self.number.wrapping_add(1);
        self.stream.write_all(&head).await.unwrap();
        self.stream.write_all(body).await.unwrap();
    }

    async fn send(&mut self, event: Vec<u8>) {
        self.raw(&[vec![0], event].concat()).await;
    }

    /// Sends an event of the file and gives its end.
    pub(in crate::mysql) async fn event(&mut self, kind: u8, body: &[u8]) -> u64 {
        self.at += 19 + body.len() as u64 + 4;
        let end = u32::try_from(self.at).unwrap();
        self.send(written::event(kind, end, 0, body, true)).await;
        self.position()
    }

    /// Sends what a server sends first, and again after a file's end.
    pub(in crate::mysql) async fn start(&mut self) {
        let name = format!("binlog.{:06}", self.file);
        let body = [&self.at.to_le_bytes()[..], name.as_bytes()].concat();
        self.send(written::event(4, 0, 0x20, &body, true)).await;
        if self.at == FILE_START {
            self.event(15, &written::format()).await;
        } else {
            self.send(written::event(15, 0, 0, &written::format(), true))
                .await;
        }
    }

    pub(in crate::mysql) async fn statement(&mut self, database: &str, text: &str) -> u64 {
        self.event(2, &written::query(database, text)).await
    }

    pub(in crate::mysql) async fn begin(&mut self) {
        self.statement("shop", "BEGIN").await;
    }

    pub(in crate::mysql) async fn map(&mut self, id: u8, name: &str) {
        self.event(0x13, &map(id, name, ["id", "name", "big"]))
            .await;
    }

    pub(in crate::mysql) async fn insert(&mut self, id: u8, ids: &[i32]) {
        let (kind, body) = inserted(id, ids);
        self.event(kind, &body).await;
    }

    pub(in crate::mysql) async fn commit(&mut self) -> u64 {
        self.event(0x10, &[0; 8]).await
    }

    /// Sends one transaction that inserts `ids` into a table.
    pub(in crate::mysql) async fn write(&mut self, id: u8, name: &str, ids: &[i32]) -> u64 {
        self.begin().await;
        self.map(id, name).await;
        self.insert(id, ids).await;
        self.commit().await
    }

    /// Ends the file and starts the next one.
    pub(in crate::mysql) async fn rotate(&mut self) -> u64 {
        let name = format!("binlog.{:06}", self.file + 1);
        let body = [&FILE_START.to_le_bytes()[..], name.as_bytes()].concat();
        self.event(4, &body).await;
        self.file += 1;
        self.at = FILE_START;
        self.start().await;
        self.position()
    }

    /// Ends the stream the way a server does.
    pub(in crate::mysql) async fn end(&mut self) {
        self.raw(&[0xFE, 0, 0, 2, 0]).await;
    }

    pub(in crate::mysql) fn position(&self) -> u64 {
        Place::new(self.file.into(), self.at).unwrap().position().0
    }
}

struct Setup {
    server: Log,
    feed: Feed<DuplexStream>,
    progress: watch::Sender<Progress>,
}

fn setup_with(limits: FeedLimits, files: BTreeMap<u32, u32>) -> Setup {
    let (near, far) = duplex(1 << 20);
    let place = Place::new(1, FILE_START).unwrap();
    let (progress, seen) = watch::channel(Progress {
        freed: 0,
        wanted: place.position(),
    });
    let start = Start {
        names: FileNames::split("binlog.000001").unwrap().0,
        place,
        files,
    };
    let watched = Watched::new(
        false,
        [
            ("shop".to_owned(), "t1".to_owned(), 1),
            ("shop".to_owned(), "t2".to_owned(), 2),
        ],
    );
    let feed = Feed::new(
        BinlogStream::over(near, 1 << 20),
        start,
        watched,
        limits,
        Spool::new(Arc::new(ObjectSpool::new(
            Arc::new(InMemory::new()),
            Path::from("spool"),
        ))),
        reservation(64 << 20),
        seen,
    );
    Setup {
        server: Log::new(far, place),
        feed,
        progress,
    }
}

fn setup() -> Setup {
    setup_with(LIMITS, BTreeMap::new())
}

/// A segment's bounds, and the rows of each table in it.
fn shape(delivery: &Delivery) -> ((u64, u64), Vec<(u32, u64)>) {
    let segment = &delivery.segment;
    let parts = segment.parts.iter();
    (
        (segment.from.0, segment.end.0),
        parts.map(|part| (part.table, part.file.rows)).collect(),
    )
}

#[tokio::test(start_paused = true)]
async fn rows_of_watched_tables_are_spooled_up_to_the_last_whole_transaction() {
    let mut s = setup();
    let from = s.server.position();
    s.server.start().await;
    s.server.write(9, "other", &[1]).await;
    s.server.write(3, "t1", &[1, 2]).await;
    let end = s.server.write(4, "t2", &[3]).await;
    let delivery = s.feed.next().await.unwrap().unwrap();
    assert_eq!(shape(&delivery), ((from, end), vec![(1, 2), (2, 1)]));
    assert!(delivery.segment.stopped.is_empty());
    assert_eq!(s.feed.files(), &BTreeMap::from([(1, TIME)]));

    // A transaction that is still open waits for its end.
    s.server.begin().await;
    s.server.map(3, "t1").await;
    s.server.insert(3, &[4]).await;
    let waited = tokio::time::timeout(Duration::from_secs(5), s.feed.next()).await;
    assert!(waited.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_full_segment_is_cut_without_waiting() {
    let limits = FeedLimits {
        segment_log_bytes: 1,
        linger: Duration::from_secs(50),
        ..LIMITS
    };
    let mut s = setup_with(limits, BTreeMap::new());
    s.server.start().await;
    let first = s.server.write(3, "t1", &[1]).await;
    let second = s.server.write(3, "t1", &[2]).await;
    let began = tokio::time::Instant::now();
    let mut ends = Vec::new();
    while ends.last() != Some(&second) {
        let delivery = s.feed.next().await.unwrap().unwrap();
        ends.push(delivery.segment.end.0);
    }
    assert!(ends.contains(&first));
    assert!(began.elapsed() < Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn a_statement_stops_the_tables_it_harms_and_no_other() {
    for (text, stopped) in [
        ("TRUNCATE TABLE t1", vec![1]),
        ("DROP TABLE `shop`.`t1`", vec![1]),
        ("RENAME TABLE t1 TO t3", vec![1]),
        ("DROP TABLE elsewhere.t1", vec![]),
        ("CREATE TABLE t9 (id INT)", vec![]),
        ("DROP DATABASE shop", vec![1, 2]),
        ("DROP DATABASE elsewhere", vec![]),
        ("UPDATE t1 SET id = 2", vec![1, 2]),
    ] {
        let mut s = setup();
        s.server.start().await;
        let before = s.server.write(3, "t1", &[1]).await;
        s.server.statement("shop", text).await;
        let end = s.server.write(4, "t2", &[2]).await;
        let delivery = s.feed.next().await.unwrap().unwrap();
        assert_eq!(delivery.segment.end.0, end, "{text}");
        let at: Vec<_> = delivery.segment.stopped.keys().copied().collect();
        assert_eq!(at, stopped, "{text}");
        // The position before the statement, where the rows are still whole.
        assert!(
            delivery.segment.stopped.values().all(|at| at.0 == before),
            "{text}"
        );
        assert_eq!(delivery.reasons.len(), stopped.len(), "{text}");
        let rows = if stopped.contains(&2) {
            vec![(1, 1)]
        } else {
            vec![(1, 1), (2, 1)]
        };
        assert_eq!(shape(&delivery).1, rows, "{text}");
    }
}

#[tokio::test(start_paused = true)]
async fn rows_that_may_not_count_stop_the_tables_they_touch() {
    /// How the transaction ends.
    enum End {
        Rollback,
        Savepoint,
        Prepared,
        Partial,
    }
    for (name, end) in [
        ("rollback", End::Rollback),
        ("savepoint", End::Savepoint),
        ("prepared", End::Prepared),
        ("partial", End::Partial),
    ] {
        let mut s = setup();
        s.server.start().await;
        s.server.begin().await;
        s.server.map(3, "t1").await;
        s.server.insert(3, &[1]).await;
        match end {
            End::Rollback => {
                s.server.statement("shop", "ROLLBACK").await;
            }
            End::Savepoint => {
                s.server.statement("shop", "ROLLBACK TO `s`").await;
                s.server.commit().await;
            }
            End::Prepared => {
                s.server.event(0x26, &[0; 20]).await;
            }
            End::Partial => {
                s.server.event(0x27, &[3, 0, 0, 0, 0, 0, 0, 0]).await;
                s.server.commit().await;
            }
        }
        let last = s.server.write(4, "t2", &[2]).await;
        let delivery = s.feed.next().await.unwrap().unwrap();
        assert_eq!(delivery.segment.end.0, last, "{name}");
        let reason = delivery.reasons.get(&1);
        let right = match end {
            End::Rollback | End::Savepoint => matches!(reason, Some(StopReason::RolledBack)),
            End::Prepared => matches!(reason, Some(StopReason::Prepared)),
            End::Partial => matches!(reason, Some(StopReason::Partial)),
        };
        assert!(right, "{name}: {reason:?}");
        assert_eq!(delivery.reasons.len(), 1, "{name}");
        assert!(shape(&delivery).1.contains(&(2, 1)), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_loaded_file_stops_every_table() {
    let mut s = setup();
    s.server.start().await;
    s.server.begin().await;
    s.server.event(0x11, &[0; 8]).await;
    s.server.commit().await;
    let delivery = s.feed.next().await.unwrap().unwrap();
    assert_eq!(delivery.reasons.len(), 2);
    assert!(matches!(delivery.reasons[&1], StopReason::Load(_)));
}

#[tokio::test(start_paused = true)]
async fn a_table_with_a_type_it_cannot_read_stops_alone() {
    let mut s = setup();
    s.server.start().await;
    s.server.begin().await;
    // GEOMETRY.
    let optional = [names(&["shape"]), field(8, &[0])].concat();
    let body = written::table(3, "shop", "t1", &[255], &[4], &optional);
    s.server.event(0x13, &body).await;
    let (kind, body) = written::rows(3, Action::Insert, 1, &[0, 0, 0, 0, 0]);
    s.server.event(kind, &body).await;
    s.server.commit().await;
    s.server.write(4, "t2", &[2]).await;
    let delivery = s.feed.next().await.unwrap().unwrap();
    assert!(matches!(delivery.reasons[&1], StopReason::Columns(_)));
    assert_eq!(delivery.reasons.len(), 1);
    assert_eq!(shape(&delivery).1, [(2, 1)]);
}

#[tokio::test(start_paused = true)]
async fn a_packed_transaction_reads_like_any_other() {
    let mut s = setup();
    s.server.start().await;
    let (kind, rows) = inserted(3, &[1, 2]);
    let events = [
        written::event(2, 0, 0, &written::query("shop", "BEGIN"), false),
        written::event(0x13, 0, 0, &map(3, "t1", ["id", "name", "big"]), false),
        written::event(kind, 0, 0, &rows, false),
        written::event(0x10, 0, 0, &[0; 8], false),
    ]
    .concat();
    for compression in [255, 0] {
        let packed = if compression == 0 {
            zstd_of(&events)
        } else {
            events.clone()
        };
        let body = written::packed(&packed, events.len(), compression);
        let end = s.server.event(0x28, &body).await;
        let delivery = s.feed.next().await.unwrap().unwrap();
        let (bounds, parts) = shape(&delivery);
        assert_eq!((bounds.1, parts), (end, vec![(1, 2)]), "{compression}");
    }
}

/// `data` as one zstd frame of a single raw block (RFC 8878).
fn zstd_of(data: &[u8]) -> Vec<u8> {
    let size = u32::try_from(data.len()).unwrap();
    // Single segment, a content size of four bytes.
    let mut frame = vec![0x28, 0xB5, 0x2F, 0xFD, 0b1010_0000];
    frame.extend(size.to_le_bytes());
    frame.extend(&((size << 3) | 1).to_le_bytes()[..3]);
    frame.extend(data);
    frame
}

#[tokio::test(start_paused = true)]
async fn a_damaged_event_ends_the_reader() {
    let mut s = setup();
    s.server.start().await;
    let mut event = written::event(2, 0, 0, &written::query("shop", "BEGIN"), true);
    event[25] ^= 1;
    s.server.send(event).await;
    let mut result = s.feed.next().await;
    if matches!(result, Ok(Some(_))) {
        result = s.feed.next().await;
    }
    assert!(
        matches!(result, Err(FeedError::Event { .. })),
        "{:?}",
        result.err()
    );
}

#[tokio::test(start_paused = true)]
async fn a_file_made_at_another_time_is_another_log() {
    let mut s = setup_with(LIMITS, BTreeMap::from([(1, TIME + 1)]));
    s.server.start().await;
    let result = s.feed.next().await;
    assert!(matches!(result, Err(FeedError::OtherLog { .. })));
}

#[tokio::test(start_paused = true)]
async fn a_silent_server_is_a_lost_one() {
    let mut s = setup();
    s.server.start().await;
    // The file's own first events are a boundary.
    s.feed.next().await.unwrap().unwrap();
    let result = s.feed.next().await;
    assert!(matches!(result, Err(FeedError::Silent(_))));
}

#[tokio::test(start_paused = true)]
async fn progress_of_readers_does_not_hide_a_silent_server() {
    let mut s = setup();
    s.server.start().await;
    s.feed.next().await.unwrap().unwrap();
    let ticks = async {
        for _ in 0..5 {
            tokio::time::sleep(Duration::from_secs(40)).await;
            s.progress.send_modify(|_| {});
        }
    };
    tokio::select! {
        result = s.feed.next() => assert!(matches!(result, Err(FeedError::Silent(_)))),
        () = ticks => panic!("the server was silent for 200 s and not found so"),
    }
}

#[tokio::test(start_paused = true)]
async fn the_end_of_the_stream_ends_the_reader() {
    let mut s = setup();
    s.server.start().await;
    let end = s.server.write(3, "t1", &[1]).await;
    s.server.end().await;
    let mut last = 0;
    while let Some(delivery) = s.feed.next().await.unwrap() {
        last = delivery.segment.end.0;
    }
    // Rows not handed on yet are read again by the next reader.
    assert!(last <= end);
}

#[tokio::test(start_paused = true)]
async fn the_next_file_goes_on_where_the_last_one_ended() {
    let mut s = setup();
    s.server.start().await;
    s.server.write(3, "t1", &[1]).await;
    s.server.rotate().await;
    let end = s.server.write(3, "t1", &[2]).await;
    let delivery = s.feed.next().await.unwrap().unwrap();
    assert_eq!(shape(&delivery).0.1, end);
    assert_eq!(Place::of(delivery.segment.end).unwrap().file(), 2);
    assert_eq!(s.feed.files(), &BTreeMap::from([(1, TIME), (2, TIME)]));
}

#[tokio::test(start_paused = true)]
async fn a_full_spool_waits_for_readers() {
    let limits = FeedLimits {
        spool_bytes: 1,
        silence: Duration::from_secs(3600),
        ..LIMITS
    };
    let mut s = setup_with(limits, BTreeMap::new());
    s.server.start().await;
    let end = s.server.write(3, "t1", &[1]).await;
    let mut held = 0;
    let mut last = 0;
    while last != end {
        let delivery = s.feed.next().await.unwrap().unwrap();
        held += delivery.segment.bytes();
        last = delivery.segment.end.0;
    }
    assert!(held > 0);
    let next = s.server.write(3, "t1", &[2]).await;
    let waited = tokio::time::timeout(Duration::from_secs(30), s.feed.next()).await;
    assert!(waited.is_err(), "read on with a full spool");
    s.progress.send_modify(|p| p.freed = held);
    let delivery = s.feed.next().await.unwrap().unwrap();
    assert_eq!(delivery.segment.end.0, next);
}

#[tokio::test(start_paused = true)]
async fn a_transaction_larger_than_the_spool_is_an_error() {
    let limits = FeedLimits {
        spool_bytes: 1,
        batch_bytes: 1,
        ..LIMITS
    };
    let mut s = setup_with(limits, BTreeMap::new());
    s.server.start().await;
    s.server.begin().await;
    s.server.map(3, "t1").await;
    for id in 0..50 {
        s.server.insert(3, &[id]).await;
    }
    s.server.commit().await;
    let result = loop {
        match s.feed.next().await {
            Ok(Some(_)) => {}
            other => break other,
        }
    };
    assert!(
        matches!(result, Err(FeedError::SpoolTooSmall { .. })),
        "{:?}",
        result.err()
    );
}
