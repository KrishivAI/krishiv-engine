// SPDX-License-Identifier: Apache-2.0
//! Two tables of one slot as sources, against a server that is a few bytes in a pipe. The clock is paused.

use std::ops::Range;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::StreamExt;
use krishiv_common::error::ErrorClass;
use krishiv_connector_sdk::{ConnectorError, SpoolFile, SpoolStore};
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::connector::storage::{CheckpointState, ObjectSpool};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::io::duplex;
use tokio::task::JoinHandle;

use super::super::feed::tests::{LIMITS, START, Server, TEXT, reservation};
use super::super::pgoutput::{Column, Relation, ReplicaIdentity};
use super::super::rows::TableSchema;
use super::super::slot::{ServerId, SlotKey};
use super::*;
use crate::testing::engine_error;

#[path = "source_faults_tests.rs"]
mod faults;

const BIGINT: u32 = 20;

/// The schema of a query on a table with a key `id` and these columns.
pub(crate) fn schema(columns: &[(&str, u32)]) -> SchemaRef {
    let column = |name: &str, type_id, key| Column {
        name: name.to_owned(),
        key,
        type_id,
        type_modifier: -1,
    };
    let mut all = vec![column("id", BIGINT, true)];
    all.extend(
        columns
            .iter()
            .map(|(name, type_id)| column(name, *type_id, false)),
    );
    let relation = Relation {
        id: 1,
        schema: "public".to_owned(),
        name: "t".to_owned(),
        replica_identity: ReplicaIdentity::Default,
        columns: all,
    };
    Arc::clone(TableSchema::new(&relation).unwrap().rows())
}

fn at(position: u64) -> SourceOffset {
    encode(Lsn(position))
}

fn offsets(position: u64) -> BTreeMap<SplitId, SourceOffset> {
    BTreeMap::from([(SplitId::new(SPLIT), at(position))])
}

/// The files that outlive a reader: the slot's record and each run's spool.
pub(crate) struct Place {
    store: Arc<dyn ObjectStore>,
    runs: u32,
}

struct Run {
    server: Server,
    reader: PostgresReader,
    one: PostgresSource,
    two: PostgresSource,
    driver: JoinHandle<()>,
}

impl Place {
    pub(crate) fn new() -> Self {
        Self {
            store: Arc::new(InMemory::new()),
            runs: 0,
        }
    }

    async fn run(&mut self, confirmed: u64, limits: FeedLimits) -> Run {
        self.run_after(confirmed, confirmed, limits).await
    }

    /// The server has already written everything up to `flushed`.
    async fn run_after(&mut self, confirmed: u64, flushed: u64, limits: FeedLimits) -> Run {
        let (server, reader, driver) = self.reader(2, confirmed, flushed, limits).await;
        let v = schema(&[("v", TEXT)]);
        let one = reader.source(1, Arc::clone(&v)).await;
        let two = reader.source(2, v).await;
        Run {
            server,
            one: one.unwrap(),
            two: two.unwrap(),
            reader,
            driver,
        }
    }

    /// A reader of the tables from 1 to `tables`. The first one creates the slot with all of them copied at
    /// [`START`]; later ones open its record.
    pub(crate) async fn reader(
        &mut self,
        tables: u32,
        confirmed: u64,
        flushed: u64,
        limits: FeedLimits,
    ) -> (Server, PostgresReader, JoinHandle<()>) {
        let tables: BTreeMap<_, _> = (1..=tables).map(|t| (t, format!("t{t}"))).collect();
        let root = CheckpointRoot::new(Arc::clone(&self.store), Path::from("slot"));
        let root = Arc::new(CheckpointState::new(root));
        let key = SlotKey {
            name: "krishiv".to_owned(),
            id: "one".to_owned(),
        };
        let id = ServerId {
            system: "7431".to_owned(),
            timeline: 1,
        };
        let slot = if self.runs == 0 {
            let mut slot = Slot::create(root, key, id, Lsn(confirmed)).await.unwrap();
            for table in tables.values() {
                slot.join(table).await.unwrap();
                slot.copy_from(table, Lsn(START)).await.unwrap();
                slot.attach(table).await.unwrap();
            }
            slot
        } else {
            Slot::open(root, &key, &id, Lsn(confirmed)).await.unwrap()
        };
        self.runs += 1;
        let (client, server) = duplex(1 << 20);
        let (reader, driver) = PostgresReader::new(
            slot,
            ReplicationStream::started(client),
            Lsn(flushed),
            tables,
            limits,
            Spool::new(self.spool()),
            reservation(64 << 20),
        );
        (Server::new(server), reader, tokio::spawn(driver))
    }

    /// The spool of the latest run, as the engine makes it for any worker.
    fn spool(&self) -> Arc<dyn SpoolStore> {
        let run = Path::from(format!("spool/{}", self.runs));
        Arc::new(Sticky(ObjectSpool::new(Arc::clone(&self.store), run)))
    }

    /// The number of files in the spool of the latest run.
    async fn files(&self) -> usize {
        let run = Path::from(format!("spool/{}", self.runs));
        self.store.list(Some(&run)).count().await
    }
}

impl Run {
    /// A transaction with these ids as rows, `(table, id)`, in a segment of its own.
    async fn transaction(&mut self, commit: u64, rows: &[(u32, &str)]) {
        self.server.begin(commit).await;
        for (table, id) in rows {
            self.server.insert(commit - 1, *table, id, "x").await;
        }
        self.server.commit(commit).await;
        self.until(commit + 1).await;
    }

    async fn until(&self, end: u64) {
        self.reader.0.log.covers(Lsn(end)).await.unwrap();
    }

    async fn relations(&mut self) {
        self.server.relation(1, TEXT).await;
        self.server.relation(2, TEXT).await;
    }
}

/// A file of this name cannot be deleted.
const STUCK: &str = "stuck";

#[derive(Debug)]
struct Sticky(ObjectSpool);

impl SpoolStore for Sticky {
    fn create(&self, name: &str) -> Result<Box<dyn SpoolFile>, ConnectorError> {
        self.0.create(name)
    }

    fn read<'a>(
        &'a self,
        name: &'a str,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Vec<u8>, ConnectorError>> {
        self.0.read(name, range)
    }

    fn delete(&self, names: Vec<String>) -> BoxFuture<'_, Result<(), ConnectorError>> {
        if names.iter().any(|name| name == STUCK) {
            let refused = Err(ConnectorError::io("the file is stuck"));
            return Box::pin(std::future::ready(refused));
        }
        self.0.delete(names)
    }

    fn clear(&self) -> BoxFuture<'_, Result<(), ConnectorError>> {
        self.0.clear()
    }
}

async fn latest(source: &PostgresSource, from: u64, limit: &ReadLimit) -> Result<u64> {
    let ends = source.latest_offset(&offsets(from), limit).await?;
    assert_eq!(ends.len(), 1);
    Ok(decode(&ends[&SplitId::new(SPLIT)]).unwrap().0)
}

async fn units(source: &PostgresSource, from: u64, to: u64) -> Result<Vec<ReadUnit>> {
    source
        .read_units(SplitId::new(SPLIT), at(from), Some(at(to)))
        .await
}

async fn batches(source: &PostgresSource, from: u64, to: u64) -> Result<Vec<RecordBatch>> {
    let mut all = Vec::new();
    for (unit, index) in units(source, from, to).await?.into_iter().zip(0..) {
        assert_eq!(unit.index, index);
        let Unit { from, to, .. } = serde_json::from_slice(&unit.descriptor).unwrap();
        let mut reader = source.reader(unit).await?;
        assert_eq!(reader.position(), encode(from));
        loop {
            match reader.next().await? {
                SplitEvent::Data(batch) => all.push(batch),
                SplitEvent::End => break,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(reader.position(), encode(to));
    }
    Ok(all)
}

/// The keys of the rows in the range.
async fn ids(source: &PostgresSource, from: u64, to: u64) -> Vec<i64> {
    let batches = batches(source, from, to).await.unwrap();
    let ids = batches
        .iter()
        .map(|b| b.column(0).as_primitive::<Int64Type>());
    ids.flat_map(|ids| ids.values().to_vec()).collect()
}

/// What the user sees of a connector error.
fn check(error: &ConnectorError, class: ErrorClass, state: &str, parameters: &[(&str, &str)]) {
    let error = engine_error(error);
    assert_eq!(error.error_class(), class, "{error}");
    assert_eq!(error.sql_state(), Some(state));
    let found = error.message_parameters().iter();
    let found: BTreeMap<_, _> = found.map(|(name, value)| (*name, value.as_str())).collect();
    assert_eq!(found, parameters.iter().copied().collect());
}

/// The connector failed, and the message has `part`.
fn check_failed(error: &ConnectorError, part: &str) {
    let error = engine_error(error);
    assert_eq!(error.error_class(), ErrorClass::KrishivPostgresCdcFailed);
    assert!(error.message().contains(part), "{error}");
}

fn check_internal(error: &ConnectorError) {
    let error = engine_error(error);
    assert_eq!(error.error_class(), ErrorClass::InternalError, "{error}");
}

#[tokio::test(start_paused = true)]
async fn an_epoch_is_confirmed_when_every_table_has_it_and_its_files_go() {
    let mut place = Place::new();
    let mut run = place.run(START, LIMITS).await;
    assert_eq!(run.one.splits().await.unwrap(), [SplitId::new("0")]);
    let start = run.one.initial_offset(SplitId::new("0"), true).await;
    assert_eq!(start.unwrap(), at(START));
    // Nothing yet: it does not wait.
    assert_eq!(
        latest(&run.one, START, &ReadLimit::All).await.unwrap(),
        START
    );
    assert!(ids(&run.one, START, START).await.is_empty());

    run.relations().await;
    run.transaction(110, &[(1, "1"), (2, "5"), (1, "2")]).await;
    run.transaction(120, &[(1, "3")]).await;
    for source in [&run.one, &run.two] {
        assert_eq!(latest(source, START, &ReadLimit::All).await.unwrap(), 121);
    }
    assert_eq!(ids(&run.one, START, 121).await, [1, 2, 3]);
    assert_eq!(ids(&run.one, 111, 121).await, [3]);
    assert_eq!(ids(&run.two, START, 121).await, [5]);
    assert_eq!(place.files().await, 3);

    run.one.committed(&offsets(121)).await.unwrap();
    let status = run.reader.status().await;
    assert_eq!((status.read, status.confirmed), (Lsn(121), Lsn(START)));
    assert_eq!((status.segments, place.files().await), (2, 3));
    assert!(status.spool_bytes > 0);

    run.two.committed(&offsets(111)).await.unwrap();
    assert_eq!(run.reader.status().await.confirmed, Lsn(111));
    assert_eq!(place.files().await, 1);
    run.two.committed(&offsets(121)).await.unwrap();
    let status = run.reader.status().await;
    let done = ReaderStatus {
        read: Lsn(121),
        confirmed: Lsn(121),
        confirmed_age: status.confirmed_age,
        segments: 0,
        spool_bytes: 0,
        delete_error: None,
        ended: None,
    };
    assert_eq!(status, done);
    assert_eq!(place.files().await, 0);

    // The runtime may tell it again after a restart.
    run.one.committed(&offsets(121)).await.unwrap();
    assert_eq!(run.reader.status().await.confirmed, Lsn(121));
}

#[tokio::test(start_paused = true)]
async fn a_limit_cuts_epochs_and_a_range_cuts_a_file() {
    let mut place = Place::new();
    let mut run = place.run(START, LIMITS).await;
    run.relations().await;
    // Two transactions in one segment.
    run.server.transaction(110, &[1]).await;
    run.server.transaction(115, &[1, 1]).await;
    run.until(116).await;
    run.transaction(120, &[(1, "7")]).await;
    let one = ReadLimit::MaxRows(1);
    assert_eq!(latest(&run.one, START, &one).await.unwrap(), 116);
    assert_eq!(latest(&run.one, 116, &one).await.unwrap(), 121);
    assert_eq!(latest(&run.one, 121, &one).await.unwrap(), 121);
    assert_eq!(ids(&run.one, START, 111).await.len(), 1);
    assert_eq!(ids(&run.one, 111, 116).await.len(), 2);
    assert_eq!(ids(&run.one, 111, 121).await, [1, 1, 7]);
    assert_eq!(units(&run.one, 111, 121).await.unwrap().len(), 2);
}

/// The sink of table 1 was ahead of that of table 2 when the process died.
#[tokio::test(start_paused = true)]
async fn a_new_reader_gives_the_same_rows_again() {
    let mut place = Place::new();
    let mut run = place.run(START, LIMITS).await;
    run.relations().await;
    run.transaction(110, &[(1, "1"), (2, "2")]).await;
    run.transaction(120, &[(1, "3"), (2, "4")]).await;
    run.one.committed(&offsets(121)).await.unwrap();
    run.two.committed(&offsets(111)).await.unwrap();
    let before = ids(&run.two, 111, 121).await;
    run.driver.abort();
    drop(run);

    let mut run = place.run_after(111, 121, LIMITS).await;
    // The epoch is in the query's log, and the server has not sent it again.
    let two = run.two;
    let replay = tokio::spawn(async move { (ids(&two, 111, 121).await, two) });
    tokio::task::yield_now().await;
    assert!(!replay.is_finished());
    run.server.relation(1, TEXT).await;
    run.server.relation(2, TEXT).await;
    // This time all of it is one segment.
    for (commit, one, two) in [(120, "3", "4"), (130, "5", "6")] {
        run.server.begin(commit).await;
        run.server.insert(commit - 1, 1, one, "x").await;
        run.server.insert(commit - 1, 2, two, "x").await;
        run.server.commit(commit).await;
    }
    let (after, two) = replay.await.unwrap();
    assert_eq!((before, after), (vec![4], vec![4]));

    // Table 1 goes on where it was, and gets no row twice.
    assert_eq!(run.reader.0.log.end(), Lsn(131));
    assert_eq!(latest(&run.one, 121, &ReadLimit::All).await.unwrap(), 131);
    assert_eq!(ids(&run.one, 121, 131).await, [5]);
    run.one.committed(&offsets(131)).await.unwrap();
    assert_eq!(
        run.reader.status().await.confirmed,
        Lsn(111),
        "table 2 has not reported"
    );
    two.committed(&offsets(131)).await.unwrap();
    assert_eq!(run.reader.status().await.confirmed, Lsn(131));
    assert_eq!(place.files().await, 0);
}

#[tokio::test(start_paused = true)]
async fn positions_the_slot_cannot_serve_are_named_errors() {
    let mut place = Place::new();
    let mut run = place.run(START, LIMITS).await;
    run.relations().await;
    run.transaction(110, &[(1, "1"), (2, "2")]).await;
    run.one.committed(&offsets(111)).await.unwrap();
    run.two.committed(&offsets(111)).await.unwrap();
    run.driver.abort();
    drop(run);

    let run = place.run(111, LIMITS).await;
    let error = latest(&run.one, 105, &ReadLimit::All).await.unwrap_err();
    let gap = [("table", "t1"), ("position", "0/69"), ("start", "0/6F")];
    check(&error, ErrorClass::KrishivPostgresCdcGap, "55000", &gap);
    let error = units(&run.one, 105, 111).await.unwrap_err();
    check(&error, ErrorClass::KrishivPostgresCdcGap, "55000", &gap);
    // The server was restored from a backup: it has not written what the table has.
    let error = latest(&run.one, 500, &ReadLimit::All).await.unwrap_err();
    check_failed(&error, "0/1F4");
    let error = run.one.committed(&offsets(500)).await.unwrap_err();
    check_failed(&error, "0/1F4");
    // Nor has it the end of an epoch to replay, which would never come.
    let error = units(&run.two, 111, 500).await.unwrap_err();
    check_failed(&error, "0/1F4");
    // Neither moved the table.
    assert!(run.reader.0.log.is_new(1));
    assert_eq!(latest(&run.one, 111, &ReadLimit::All).await.unwrap(), 111);
}

#[tokio::test(start_paused = true)]
async fn what_is_not_from_this_source_is_refused() {
    let mut place = Place::new();
    let mut run = place.run(START, LIMITS).await;
    run.relations().await;
    run.transaction(110, &[(1, "1")]).await;
    let split = SplitId::new(SPLIT);
    for offset in [
        SourceOffset::new(OFFSET_VERSION + 1, &START.to_le_bytes()),
        SourceOffset::new(OFFSET_VERSION, &[1, 2, 3]),
    ] {
        let start = BTreeMap::from([(split.clone(), offset.clone())]);
        let all = ReadLimit::All;
        check_internal(&run.one.latest_offset(&start, &all).await.unwrap_err());
        check_internal(&run.one.committed(&start).await.unwrap_err());
        check_internal(&run.one.next_schema(&offset).unwrap_err());
    }
    let other = SplitId::new("1");
    let error = run.one.initial_offset(other.clone(), false).await;
    check_internal(&error.unwrap_err());
    let error = run.one.read_units(other, at(START), Some(at(111))).await;
    check_internal(&error.unwrap_err());
    let error = run.one.read_units(split, at(START), None).await;
    check_internal(&error.unwrap_err());

    let unit = units(&run.one, START, 111).await.unwrap().remove(0);
    let version = ReadUnit::new(
        unit.split.clone(),
        unit.index,
        UNIT_VERSION + 1,
        &unit.descriptor,
    );
    let descriptor = ReadUnit::new(unit.split, unit.index, UNIT_VERSION, b"{}");
    for unit in [version, descriptor] {
        check_internal(&run.one.reader(unit).await.err().unwrap());
    }

    let v = schema(&[("v", TEXT)]);
    let unknown = run.reader.source(3, Arc::clone(&v)).await;
    assert!(matches!(unknown, Err(SourceError::Invalid(_))));
    run.reader.stop(1).await.unwrap();
    let stopped = run.reader.source(1, v).await;
    assert!(matches!(stopped, Err(SourceError::Invalid(_))));
}

#[tokio::test(start_paused = true)]
async fn a_new_column_ends_the_query_and_the_next_one_goes_on_with_it() {
    let mut place = Place::new();
    let mut run = place.run(START, LIMITS).await;
    run.relations().await;
    run.transaction(110, &[(1, "1")]).await;
    run.server.columns(1, &[("v", TEXT), ("w", BIGINT)]).await;
    run.server.begin(120).await;
    run.server.row(119, 1, &["2", "y", "9"]).await;
    run.server.commit(120).await;
    run.until(121).await;

    let old = &run.one;
    let end = latest(old, START, &ReadLimit::All).await.unwrap();
    assert_eq!(end, 111, "it never reads past the change");
    assert_eq!(old.next_schema(&at(START)).unwrap(), old.schema());
    assert_eq!(ids(old, START, 111).await, [1]);
    let error = latest(old, 111, &ReadLimit::All).await.unwrap_err();
    let changed = [
        ("table", "t1"),
        ("position", "0/6F"),
        ("columns", "w Int64"),
    ];
    let class = ErrorClass::KrishivPostgresCdcSchemaChanged;
    check(&error, class, "55000", &changed);

    let schema = old.next_schema(&at(111)).unwrap();
    let new = run.reader.source(1, Arc::clone(&schema)).await;
    let new = new.unwrap();
    assert_eq!(latest(&new, 111, &ReadLimit::All).await.unwrap(), 121);
    let rows = batches(&new, 111, 121).await.unwrap();
    assert!(rows.iter().all(|b| b.schema() == schema));
    let w = rows.iter().map(|b| b.column_by_name("w").unwrap());
    let w: Vec<_> = w
        .flat_map(|w| w.as_primitive::<Int64Type>().iter().collect::<Vec<_>>())
        .collect();
    assert_eq!(w, [Some(9)]);
    assert_eq!(latest(&run.two, START, &ReadLimit::All).await.unwrap(), 121);
}

/// The query of table 1 after its column `v` made way for `columns`, with the transaction of the change up to 121.
async fn without_v(place: &mut Place, columns: &[(&str, u32)], row: &[&str]) -> Run {
    let mut run = place.run(START, LIMITS).await;
    run.relations().await;
    run.transaction(110, &[(1, "1")]).await;
    run.server.columns(1, columns).await;
    run.server.begin(120).await;
    run.server.row(119, 1, row).await;
    run.server.commit(120).await;
    run.until(121).await;
    run
}

fn mapping(columns: &[(&str, Option<&str>)]) -> BTreeMap<String, Option<String>> {
    let columns = columns.iter();
    let columns = columns.map(|(c, to)| ((*c).to_owned(), to.map(str::to_owned)));
    columns.collect()
}

#[tokio::test(start_paused = true)]
async fn a_renamed_column_stops_its_table_until_the_user_maps_it() {
    let mut place = Place::new();
    let run = without_v(&mut place, &[("w", TEXT)], &["2", "y"]).await;
    let old = &run.one;
    let end = latest(old, START, &ReadLimit::All).await.unwrap();
    assert_eq!(end, 111, "everything before the change is read");
    let error = latest(old, 111, &ReadLimit::All).await.unwrap_err();
    let columns = "v dropped or renamed (new columns: w Utf8View)";
    let changed = [("table", "t1"), ("position", "0/6F"), ("columns", columns)];
    let class = ErrorClass::KrishivPostgresCdcSchemaChanged;
    check(&error, class, "55000", &changed);
    assert_eq!(latest(&run.two, START, &ReadLimit::All).await.unwrap(), 121);

    let schema = old.schema();
    let source = run.reader.source(1, schema).await.unwrap();
    let new = source.with_columns(mapping(&[("v", Some("w"))])).unwrap();
    // The files from before the change have the column's old name.
    assert_eq!(latest(&new, START, &ReadLimit::All).await.unwrap(), 121);
    let rows = batches(&new, START, 121).await.unwrap();
    let v = rows.iter().map(|b| b.column_by_name("v").unwrap());
    let v: Vec<_> = v
        .flat_map(|v| v.as_string_view().iter().map(|v| v.map(str::to_owned)))
        .collect();
    assert_eq!(v.last().unwrap().as_deref(), Some("y"));
    assert_eq!(v.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_dropped_column_stops_its_table_until_the_user_says_so() {
    let mut place = Place::new();
    let run = without_v(&mut place, &[], &["2"]).await;
    let error = latest(&run.one, 111, &ReadLimit::All).await.unwrap_err();
    let columns = "v dropped or renamed (new columns: none)";
    let changed = [("table", "t1"), ("position", "0/6F"), ("columns", columns)];
    let class = ErrorClass::KrishivPostgresCdcSchemaChanged;
    check(&error, class, "55000", &changed);
    assert_eq!(latest(&run.two, START, &ReadLimit::All).await.unwrap(), 121);

    let schema = run.one.schema();
    let source = run.reader.source(1, schema).await.unwrap();
    let new = source.with_columns(mapping(&[("v", None)])).unwrap();
    let rows = batches(&new, 111, 121).await.unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let v = |b: &RecordBatch| b.column_by_name("v").unwrap().null_count();
    assert_eq!(rows.iter().map(v).sum::<usize>(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_mapping_is_checked_at_the_start_and_against_the_table() {
    let mut place = Place::new();
    let both = [("v", TEXT), ("w", TEXT)];
    let run = without_v(&mut place, &both, &["2", "x", "y"]).await;
    let source = async || {
        let schema = run.one.schema();
        run.reader.source(1, schema).await.unwrap()
    };
    let refused = source().await.with_columns(mapping(&[("x", None)]));
    let error = ConnectorError::from(refused.unwrap_err());
    let option = [
        ("value", r#"'{"x":null}'"#),
        ("option", "\"columnMapping\""),
        ("format", "\"postgres-cdc\""),
        ("reason", "table `t1`: the query does not read a column `x`"),
    ];
    let class = ErrorClass::KrishivInvalidFormatOptionValue;
    check(&error, class, "22023", &option);

    let mapped = source().await.with_columns(mapping(&[("v", Some("w"))]));
    let error = latest(&mapped.unwrap(), 111, &ReadLimit::All).await;
    let columns = "v is there again and is mapped to w";
    let changed = [("table", "t1"), ("position", "0/6F"), ("columns", columns)];
    let class = ErrorClass::KrishivPostgresCdcSchemaChanged;
    check(&error.unwrap_err(), class, "55000", &changed);
}

#[tokio::test(start_paused = true)]
async fn a_table_that_cannot_go_on_does_not_stop_the_other() {
    let mut place = Place::new();
    let mut run = place.run(START, LIMITS).await;
    run.relations().await;
    run.transaction(110, &[(1, "1"), (2, "2")]).await;
    run.server.begin(120).await;
    run.server.truncate(119, &[2]).await;
    run.server.commit(120).await;
    run.transaction(130, &[(1, "3")]).await;

    let end = latest(&run.two, START, &ReadLimit::All).await.unwrap();
    assert_eq!(ids(&run.two, START, end).await, [2]);
    let error = latest(&run.two, end, &ReadLimit::All).await.unwrap_err();
    let error = engine_error(&error);
    let class = ErrorClass::KrishivPostgresCdcTableStopped;
    assert_eq!(error.error_class(), class);
    assert_eq!(error.sql_state(), Some("55000"));
    assert!(error.message().contains("t2"), "{error}");
    assert_eq!(latest(&run.one, START, &ReadLimit::All).await.unwrap(), 131);
    assert_eq!(ids(&run.one, START, 131).await, [1, 3]);

    // Its files go when nobody reads it any more, and its last durable position holds the slot.
    run.one.committed(&offsets(131)).await.unwrap();
    run.two.committed(&offsets(111)).await.unwrap();
    run.reader.stop(2).await.unwrap();
    assert_eq!(place.files().await, 0);
    run.transaction(140, &[(1, "4")]).await;
    run.one.committed(&offsets(141)).await.unwrap();
    assert_eq!(run.reader.status().await.confirmed, Lsn(111));
}

#[tokio::test(start_paused = true)]
async fn a_commit_makes_room_in_a_full_spool() {
    let mut place = Place::new();
    // Any file fills it.
    let limits = FeedLimits {
        spool_bytes: 1,
        ..LIMITS
    };
    let mut run = place.run(START, limits).await;
    run.relations().await;
    run.transaction(110, &[(1, "1")]).await;
    run.server.transaction(120, &[1]).await;
    tokio::time::sleep(LIMITS.linger * 100).await;
    let status = run.reader.status().await;
    assert_eq!((status.read, status.ended), (Lsn(111), None));

    run.one.committed(&offsets(111)).await.unwrap();
    run.two.committed(&offsets(111)).await.unwrap();
    run.until(121).await;
    assert_eq!(latest(&run.one, 111, &ReadLimit::All).await.unwrap(), 121);
}

/// The files of an epoch are deleted after its commit, so a limit below their size must not stop its replay.
#[tokio::test(start_paused = true)]
async fn an_epoch_larger_than_the_spool_is_replayed() {
    let mut place = Place::new();
    let run = place.run(START, LIMITS).await;
    run.driver.abort();
    drop(run);

    // The query planned an epoch up to 131 in the first run, and the limit is lower in this one.
    let limits = FeedLimits {
        spool_bytes: 1,
        ..LIMITS
    };
    let mut run = place.run_after(START, 141, limits).await;
    run.relations().await;
    let two = run.two;
    let replay = tokio::spawn(async move { (ids(&two, START, 131).await, two) });
    for (commit, id) in [(110, "1"), (120, "2"), (130, "3"), (140, "4")] {
        run.server.begin(commit).await;
        run.server.insert(commit - 1, 2, id, "x").await;
        run.server.commit(commit).await;
        tokio::time::sleep(LIMITS.linger * 2).await;
    }
    let (rows, two) = replay.await.unwrap();
    assert_eq!(rows, [1, 2, 3]);
    // What comes after the epoch waits for room.
    assert_eq!(run.reader.status().await.read, Lsn(131));
    run.one.committed(&offsets(131)).await.unwrap();
    two.committed(&offsets(131)).await.unwrap();
    run.reader.0.log.covers(Lsn(141)).await.unwrap();
    assert_eq!(ids(&two, 131, 141).await, [4]);
}

/// The slot can be behind every table: what is read again for nobody must not keep the room of new changes.
#[tokio::test(start_paused = true)]
async fn segments_that_every_table_has_committed_do_not_fill_the_spool() {
    let mut place = Place::new();
    let run = place.run(START, LIMITS).await;
    run.driver.abort();
    drop(run);

    let limits = FeedLimits {
        spool_bytes: 1,
        ..LIMITS
    };
    let mut run = place.run_after(START, 141, limits).await;
    for source in [&run.one, &run.two] {
        assert_eq!(latest(source, 131, &ReadLimit::All).await.unwrap(), 131);
    }
    run.relations().await;
    for (commit, id) in [(110, "1"), (120, "2"), (130, "3"), (140, "4")] {
        run.server.begin(commit).await;
        run.server.insert(commit - 1, 2, id, "x").await;
        run.server.commit(commit).await;
    }
    // The queries only ask what is new; they have nothing to commit.
    let mut end = 131;
    for _ in 0..20 {
        tokio::time::sleep(LIMITS.linger * 2).await;
        end = latest(&run.two, 131, &ReadLimit::All).await.unwrap();
    }
    assert_eq!(end, 141);
    assert_eq!(ids(&run.two, 131, 141).await, [4]);
}

#[tokio::test(start_paused = true)]
async fn what_was_read_is_given_before_the_end_of_the_stream() {
    for shutdown in [true, false] {
        let mut place = Place::new();
        let mut run = place.run(START, LIMITS).await;
        run.relations().await;
        run.transaction(110, &[(1, "1")]).await;
        if shutdown {
            drop(run.server);
        } else {
            run.driver.abort();
        }
        let _ = run.driver.await;
        assert_eq!(latest(&run.one, START, &ReadLimit::All).await.unwrap(), 111);
        assert_eq!(ids(&run.one, START, 111).await, [1]);
        run.one.committed(&offsets(111)).await.unwrap();
        for error in [
            latest(&run.one, 111, &ReadLimit::All).await.unwrap_err(),
            units(&run.one, 111, 112).await.unwrap_err(),
        ] {
            let error = engine_error(&error);
            let class = ErrorClass::KrishivPostgresCdcFailed;
            assert_eq!(error.error_class(), class, "{error}");
            assert_eq!(error.sql_state(), Some("58000"));
        }
        assert!(run.reader.status().await.ended.is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn a_file_that_cannot_be_deleted_is_tried_again() {
    let mut place = Place::new();
    let mut run = place.run(START, LIMITS).await;
    run.relations().await;
    let broken = PartFile {
        path: STUCK.to_owned(),
        size: 50,
        rows: 1,
        from: Lsn(0),
        to: Lsn(1),
    };
    run.reader.0.owned.lock().await.doomed.push(broken);
    run.transaction(110, &[(1, "1")]).await;
    run.one.committed(&offsets(111)).await.unwrap();
    // The data is durable, so the commit is good.
    run.two.committed(&offsets(111)).await.unwrap();
    let status = run.reader.status().await;
    assert_eq!(status.confirmed, Lsn(111));
    assert!(status.delete_error.is_some());
    assert!(status.spool_bytes >= 50);

    let mut owned = run.reader.0.owned.lock().await;
    owned.doomed.retain(|file| file.path != STUCK);
    drop(owned);
    run.transaction(120, &[(1, "2")]).await;
    run.one.committed(&offsets(121)).await.unwrap();
    run.two.committed(&offsets(121)).await.unwrap();
    let status = run.reader.status().await;
    assert_eq!((status.delete_error, status.spool_bytes), (None, 0));
    assert_eq!(place.files().await, 0);
}

#[tokio::test(start_paused = true)]
async fn a_table_that_joins_holds_the_log() {
    let mut place = Place::new();
    let mut run = place.run(START, LIMITS).await;
    run.relations().await;
    assert!(run.reader.join("t1").await.is_err(), "it is attached");
    run.reader.join("t3").await.unwrap();
    assert!(run.reader.attach("t3").await.is_err(), "it has no copy");
    run.transaction(110, &[(1, "1")]).await;
    run.one.committed(&offsets(111)).await.unwrap();
    run.two.committed(&offsets(111)).await.unwrap();
    // The others go on; the server keeps what the new table may need.
    assert_eq!(run.reader.status().await.confirmed, Lsn(START));

    assert!(run.reader.copy_from("t3", Lsn(START - 1)).await.is_err());
    run.reader.copy_from("t3", Lsn(105)).await.unwrap();
    run.reader.attach("t3").await.unwrap();
    run.transaction(120, &[(1, "2")]).await;
    run.one.committed(&offsets(121)).await.unwrap();
    run.two.committed(&offsets(121)).await.unwrap();
    assert!(run.reader.status().await.confirmed <= Lsn(105));
}
