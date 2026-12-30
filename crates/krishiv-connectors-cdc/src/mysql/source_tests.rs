// SPDX-License-Identifier: Apache-2.0
//! Two tables of one log as sources, against a server that is a few bytes in a pipe. The clock is paused.

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use futures::StreamExt;
use krishiv_common::error::ErrorClass;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::connector::storage::ObjectSpool;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::io::duplex;
use tokio::task::JoinHandle;

use super::super::event::{Decoder, Event, written};
use super::super::feed::tests::{LIMITS, Log as Server, inserted, map, reservation};
use super::super::position::{FILE_START, FileNames};
use super::super::record::Server as Identity;
use super::super::rows::TableSchema;
use super::*;

const COLUMNS: [&str; 3] = ["id", "name", "big"];
const UUID: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

/// The schema of a query on a table with these columns.
fn schema(columns: [&str; 3]) -> SchemaRef {
    let mut decoder = Decoder::default();
    let format = written::event(15, 0, 0, &written::format(), true);
    decoder.read(&format.into()).unwrap();
    let event = written::event(0x13, 0, 0, &map(1, "t1", columns), true);
    let (_, Event::Table(table)) = decoder.read(&event.into()).unwrap() else {
        panic!("not a table map");
    };
    Arc::clone(TableSchema::new(&table).unwrap().rows())
}

fn place(offset: u64) -> Place {
    Place::new(1, offset).unwrap()
}

fn start() -> u64 {
    place(FILE_START).position().0
}

fn at(position: u64) -> SourceOffset {
    encode(Lsn(position))
}

fn offsets(position: u64) -> BTreeMap<SplitId, SourceOffset> {
    BTreeMap::from([(SplitId::new(SPLIT), at(position))])
}

/// The files that outlive a reader: the record and each run's spool.
struct Disk {
    store: Arc<dyn ObjectStore>,
    runs: u32,
}

struct Run {
    server: Server,
    reader: MysqlReader,
    one: MysqlSource,
    two: MysqlSource,
    driver: JoinHandle<()>,
}

impl Disk {
    fn new() -> Self {
        Self {
            store: Arc::new(InMemory::new()),
            runs: 0,
        }
    }

    /// A reader from the start of the log. The server has already written everything up to `end`.
    async fn run(&mut self, end: u64, limits: FeedLimits) -> Run {
        let from = place(FILE_START);
        let root = CheckpointRoot::new(Arc::clone(&self.store), Path::from("record"));
        let record = if self.runs == 0 {
            let names = FileNames::split("binlog.000001").unwrap().0;
            let server = Identity::new(UUID.to_owned(), names, 77);
            let mut record = Record::create(root, server).await.unwrap();
            for table in ["shop.t1", "shop.t2"] {
                record.attach(table, from, "").await.unwrap();
            }
            record
        } else {
            Record::open(root).await.unwrap()
        };
        self.runs += 1;
        let (near, far) = duplex(1 << 20);
        let table = |name: &str| TableName {
            database: "shop".to_owned(),
            table: name.to_owned(),
        };
        let (reader, driver) = MysqlReader::new(
            record,
            BinlogStream::over(near, 1 << 20),
            from,
            ServerLog::new(from, Place::of(Lsn(end)).unwrap()),
            BTreeMap::from([(1, table("t1")), (2, table("t2"))]),
            false,
            limits,
            Spool::new(Arc::new(ObjectSpool::new(
                Arc::clone(&self.store),
                Path::from(format!("spool/{}", self.runs)),
            ))),
            reservation(64 << 20),
        );
        let driver = tokio::spawn(driver);
        let one = reader.source(SourceId(0), 1, schema(COLUMNS)).await;
        let two = reader.source(SourceId(1), 2, schema(COLUMNS)).await;
        let mut server = Server::new(far, from);
        server.start().await;
        Run {
            server,
            one: one.unwrap(),
            two: two.unwrap(),
            reader,
            driver,
        }
    }

    /// The number of files in the spool of the latest run.
    async fn files(&self) -> usize {
        let run = Path::from(format!("spool/{}", self.runs));
        self.store.list(Some(&run)).count().await
    }
}

impl Run {
    /// One transaction that writes both tables, in a segment of its own.
    async fn both(&mut self, one: &[i32], two: &[i32]) -> u64 {
        self.server.begin().await;
        self.server.map(3, "t1").await;
        self.server.insert(3, one).await;
        self.server.map(4, "t2").await;
        self.server.insert(4, two).await;
        let end = self.server.commit().await;
        self.until(end).await;
        end
    }

    async fn until(&self, end: u64) {
        self.reader.0.log.covers(Lsn(end)).await.unwrap();
    }
}

async fn latest(source: &MysqlSource, from: u64, limit: &ReadLimit) -> Result<u64> {
    let ends = source.latest_offset(&offsets(from), limit).await?;
    assert_eq!(ends.len(), 1);
    Ok(decode(&ends[&SplitId::new(SPLIT)]).unwrap().0)
}

async fn units(source: &MysqlSource, from: u64, to: u64) -> Result<Vec<ReadUnit>> {
    source
        .read_units(SplitId::new(SPLIT), at(from), Some(at(to)))
        .await
}

async fn batches(source: &MysqlSource, from: u64, to: u64) -> Result<Vec<RecordBatch>> {
    let mut all = Vec::new();
    for (unit, index) in units(source, from, to).await?.into_iter().zip(0..) {
        assert_eq!(unit.index, index);
        let Unit { from, to, .. } = serde_json::from_slice(&unit.descriptor).unwrap();
        let mut reader = source.reader(unit).await?;
        assert_eq!(reader.position(), encode(from));
        loop {
            match reader.next().await? {
                SplitEvent::Data(batch) => all.push(batch.data().clone()),
                SplitEvent::End => break,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(reader.position(), encode(to));
    }
    Ok(all)
}

/// The keys of the rows in the range.
async fn ids(source: &MysqlSource, from: u64, to: u64) -> Vec<i32> {
    let batches = batches(source, from, to).await.unwrap();
    let ids = batches
        .iter()
        .map(|b| b.column(0).as_primitive::<Int32Type>());
    ids.flat_map(|ids| ids.values().to_vec()).collect()
}

/// Checks the class, its state and which parameters it has.
fn check(error: &KrishivError, class: ErrorClass, state: &str, parameters: &[(&str, &str)]) {
    assert_eq!(error.error_class(), class, "{error}");
    assert_eq!(error.sql_state(), Some(state));
    let found = error.message_parameters().iter();
    let found: BTreeMap<_, _> = found.map(|(name, value)| (*name, value.as_str())).collect();
    assert_eq!(found, parameters.iter().copied().collect());
}

#[tokio::test(start_paused = true)]
async fn an_epoch_s_files_go_when_every_table_has_committed_it() {
    let mut disk = Disk::new();
    let mut run = disk.run(start(), LIMITS).await;
    assert!(!run.one.committed_is_destructive());
    assert_eq!(run.one.splits().await.unwrap(), [SplitId::new(SPLIT)]);
    let initial = run.one.initial_offset(SplitId::new(SPLIT), true).await;
    assert_eq!(initial.unwrap(), at(start()));

    let first = run.both(&[1, 2], &[5]).await;
    let second = run.server.write(3, "t1", &[3]).await;
    run.until(second).await;
    for source in [&run.one, &run.two] {
        let end = latest(source, start(), &ReadLimit::All).await.unwrap();
        assert_eq!(end, second);
    }
    assert_eq!(ids(&run.one, start(), second).await, [1, 2, 3]);
    assert_eq!(ids(&run.one, first, second).await, [3]);
    assert_eq!(ids(&run.two, start(), second).await, [5]);
    assert_eq!(disk.files().await, 3);

    run.one.committed(&offsets(second)).await.unwrap();
    assert_eq!(disk.files().await, 3);
    run.two.committed(&offsets(second)).await.unwrap();
    let status = run.reader.status().await;
    assert_eq!((status.read, status.segments), (Lsn(second), 0));
    assert_eq!((status.spool_bytes, status.ended), (0, None));
    assert_eq!(disk.files().await, 0);
}

#[tokio::test(start_paused = true)]
async fn a_row_limit_cuts_at_a_segment() {
    let mut disk = Disk::new();
    let mut run = disk.run(start(), LIMITS).await;
    let first = run.both(&[1, 2], &[3]).await;
    let second = run.both(&[4], &[5]).await;
    let limit = ReadLimit::MaxRows(1);
    assert_eq!(latest(&run.one, start(), &limit).await.unwrap(), first);
    assert_eq!(latest(&run.one, first, &limit).await.unwrap(), second);
    assert_eq!(latest(&run.one, second, &limit).await.unwrap(), second);
}

/// The sink of table 1 was ahead of that of table 2 when the process died.
#[tokio::test(start_paused = true)]
async fn a_new_reader_gives_the_same_rows_again() {
    let mut disk = Disk::new();
    let mut run = disk.run(start(), LIMITS).await;
    let first = run.both(&[1], &[2]).await;
    let second = run.both(&[3], &[4]).await;
    run.one.committed(&offsets(second)).await.unwrap();
    run.two.committed(&offsets(first)).await.unwrap();
    let before = batches(&run.two, first, second).await.unwrap();
    run.driver.abort();
    drop(run);

    let mut run = disk.run(second, LIMITS).await;
    let two = run.two;
    // The epoch is in the query's log, and the server has not sent it again.
    let replay = tokio::spawn(async move { batches(&two, first, second).await });
    tokio::task::yield_now().await;
    assert!(!replay.is_finished());
    // This time all of it is one segment.
    for (one, two) in [(1, 2), (3, 4)] {
        run.server.begin().await;
        run.server.map(3, "t1").await;
        run.server.insert(3, &[one]).await;
        run.server.map(4, "t2").await;
        run.server.insert(4, &[two]).await;
        run.server.commit().await;
    }
    assert_eq!(run.server.position(), second);
    assert_eq!(replay.await.unwrap().unwrap(), before);
}

#[tokio::test(start_paused = true)]
async fn a_position_the_server_does_not_have_is_refused() {
    let mut disk = Disk::new();
    let run = disk.run(start(), LIMITS).await;
    let beyond = place(9_000).position().0;
    let error = units(&run.one, start(), beyond).await;
    // The server's log ends before it: it is another log, or it was cut.
    let class = ErrorClass::KrishivMysqlCdcFailed;
    assert_eq!(error.unwrap_err().error_class(), class);
}

#[tokio::test(start_paused = true)]
async fn a_stopped_table_leaves_the_other_running() {
    let mut disk = Disk::new();
    let mut run = disk.run(start(), LIMITS).await;
    let first = run.both(&[1], &[2]).await;
    run.server.statement("shop", "TRUNCATE TABLE t1").await;
    let second = run.server.write(4, "t2", &[3]).await;
    run.until(second).await;
    // What was before it still loads.
    let end = latest(&run.one, start(), &ReadLimit::All).await.unwrap();
    assert_eq!(end, first);
    assert_eq!(ids(&run.one, start(), first).await, [1]);
    let error = latest(&run.one, first, &ReadLimit::All).await.unwrap_err();
    check(
        &error,
        ErrorClass::KrishivMysqlCdcTableStopped,
        error.sql_state().unwrap(),
        &[
            ("table", "shop.t1"),
            ("position", &shown(Lsn(first))),
            (
                "reason",
                "the table was truncated, and the binary log does not show the rows this changed",
            ),
        ],
    );
    assert_eq!(ids(&run.two, start(), second).await, [2, 3]);
}

#[tokio::test(start_paused = true)]
async fn a_table_that_was_taken_out_is_not_read() {
    let mut disk = Disk::new();
    let mut run = disk.run(start(), LIMITS).await;
    let first = run.both(&[1], &[2]).await;
    latest(&run.one, start(), &ReadLimit::All).await.unwrap();
    run.reader.stop(1, Lsn(start())).await.unwrap();
    assert!(latest(&run.one, start(), &ReadLimit::All).await.is_err());
    assert!(units(&run.one, start(), first).await.is_err());
}

/// Table 1 gets another set of columns after its first row.
async fn altered(run: &mut Run, columns: [&str; 3]) -> (u64, u64) {
    let first = run.both(&[1], &[2]).await;
    run.server.begin().await;
    run.server.event(0x13, &map(5, "t1", columns)).await;
    let (kind, body) = inserted(5, &[3]);
    run.server.event(kind, &body).await;
    let second = run.server.commit().await;
    run.until(second).await;
    (first, second)
}

#[tokio::test(start_paused = true)]
async fn a_renamed_column_stops_its_table_until_it_is_mapped() {
    let mut disk = Disk::new();
    let mut run = disk.run(start(), LIMITS).await;
    let (first, second) = altered(&mut run, ["id", "title", "big"]).await;
    let end = latest(&run.one, start(), &ReadLimit::All).await.unwrap();
    assert_eq!(end, first);
    let error = latest(&run.one, first, &ReadLimit::All).await.unwrap_err();
    check(
        &error,
        ErrorClass::KrishivMysqlCdcSchemaChanged,
        error.sql_state().unwrap(),
        &[
            ("table", "shop.t1"),
            ("position", &shown(Lsn(first))),
            (
                "columns",
                "name dropped or renamed (new columns: title Utf8View)",
            ),
        ],
    );
    let end = latest(&run.two, start(), &ReadLimit::All).await.unwrap();
    assert_eq!(end, second);

    let source = run.reader.source(SourceId(2), 1, schema(COLUMNS)).await;
    let renamed = BTreeMap::from([("name".to_owned(), Some("title".to_owned()))]);
    let source = source.unwrap().with_columns(renamed).unwrap();
    let end = latest(&source, first, &ReadLimit::All).await.unwrap();
    assert_eq!(end, second);
    assert_eq!(ids(&source, first, second).await, [3]);
}

#[tokio::test(start_paused = true)]
async fn a_mapping_of_no_column_is_an_option_error() {
    let mut disk = Disk::new();
    let run = disk.run(start(), LIMITS).await;
    let unknown = BTreeMap::from([("nothing".to_owned(), None)]);
    let error: KrishivError = run.one.with_columns(unknown).unwrap_err().into();
    let class = ErrorClass::KrishivInvalidFormatOptionValue;
    assert_eq!(error.error_class(), class);
}

#[tokio::test(start_paused = true)]
async fn the_end_of_the_reader_is_the_error_of_every_table() {
    let mut disk = Disk::new();
    let mut run = disk.run(start(), LIMITS).await;
    let end = run.both(&[1], &[2]).await;
    run.server.end().await;
    run.driver.await.unwrap();
    for source in [&run.one, &run.two] {
        let error = latest(source, end, &ReadLimit::All).await.unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::KrishivMysqlCdcFailed);
    }
    assert!(run.reader.status().await.ended.is_some());
}

#[test]
fn a_reader_that_started_after_a_table_is_a_gap() {
    let error: KrishivError = SourceError::Gap {
        table: "db.t1".to_owned(),
        position: Lsn(start()),
        start: Lsn(start() + 1),
    }
    .into();
    assert_eq!(error.error_class(), ErrorClass::KrishivMysqlCdcGap);
}
