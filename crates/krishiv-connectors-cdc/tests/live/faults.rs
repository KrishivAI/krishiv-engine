// SPDX-License-Identifier: Apache-2.0
//! Queries on one slot of a real server that never stops writing. The reader's process dies at any step, the server
//! ends the connection, or the server itself crashes. Tables are added, stopped and copied again in between. The model
//! without a server is `source_faults_tests.rs`.

use std::collections::BTreeMap;

use krishiv_connector_sdk::{
    ConnectorError, Lease, LeaseGuard, ReadLimit, SourceOffset, SplitEvent, SplitId, StreamSource,
};
use krishiv_connectors_cdc::postgres::feed::FeedLimits;
use krishiv_connectors_cdc::postgres::pgoutput::{Column, Relation, ReplicaIdentity};
use krishiv_connectors_cdc::postgres::rows::TableSchema;
use krishiv_connectors_cdc::postgres::segment::Spool;
use krishiv_connectors_cdc::postgres::server::Identity;
use krishiv_connectors_cdc::postgres::slot::TableState;
use krishiv_connectors_cdc::postgres::source::{PostgresReader, PostgresSource};
use krishiv_stream::connector::storage::ObjectSpool;
use object_store::ObjectStore;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};

use super::*;

/// All are written to from the start. The last one is not in the slot or the publication until a test adds it.
const TABLES: [&str; 4] = ["a", "b", "c", "d"];
const ADDED: usize = 3;
const PAUSE: Duration = Duration::from_millis(2);
/// How long the server may take for anything.
const PATIENCE: Duration = Duration::from_secs(60);

/// One transaction after another: rows in one to four tables, some of them many, and one in seven rolled back. It
/// goes on after the last row, so it can start again after a crash.
fn writes(pause: Duration) -> String {
    let pause = pause.as_secs_f64();
    format!(
        "DO $$ DECLARE i int; BEGIN SELECT coalesce(max(id), 0) INTO i FROM a; \
    WHILE NOT EXISTS (SELECT FROM stop) LOOP i := i + 1; \
    INSERT INTO a VALUES (i, 'x'); \
    IF i % 2 = 0 THEN INSERT INTO b VALUES (i, 'x'); END IF; \
    IF i % 3 = 0 THEN INSERT INTO d VALUES (i, 'x'); END IF; \
    IF i % 5 = 0 THEN INSERT INTO c SELECT i * 100 + g, repeat('x', 100) FROM generate_series(1, 50) g; END IF; \
    IF i % 7 = 0 THEN ROLLBACK; ELSE COMMIT; END IF; \
    PERFORM pg_sleep({pause}); COMMIT; END LOOP; END $$"
    )
}

/// What a query keeps: the end of the epoch in its log, and the sink.
struct Query {
    planned: Option<Lsn>,
    sunk: Lsn,
    rows: Vec<i32>,
    /// The source has not been told of the last commit. Lost with the process.
    tell: bool,
    /// It runs: its table is attached to the slot.
    on: bool,
    /// The slot waits for its table, also while the query is stopped or copies.
    held: bool,
}

/// All that outlives a process.
struct World {
    server: Arc<Server>,
    /// The test's own connection, to look at the slot.
    control: Client<TcpStream>,
    writer: JoinHandle<()>,
    store: Arc<dyn ObjectStore>,
    key: SlotKey,
    runs: u32,
    /// The tables by their number in the server.
    tables: BTreeMap<u32, String>,
    /// In the order of `tables`.
    queries: Vec<Query>,
}

/// One process and its connection.
struct Live {
    reader: PostgresReader,
    /// In the order of `World::tables`; `None` for a table that is not attached.
    sources: Vec<Option<PostgresSource>>,
    driver: JoinHandle<()>,
}

pub(super) fn offset(position: Lsn) -> SourceOffset {
    SourceOffset::new(1, &position.0.to_le_bytes())
}

pub(super) fn position(offset: &SourceOffset) -> Lsn {
    assert_eq!(offset.version, 1);
    Lsn(u64::from_le_bytes(
        offset.bytes.as_ref().try_into().unwrap(),
    ))
}

pub(super) fn split() -> SplitId {
    SplitId::new("0")
}

/// Every table is `(id int primary key, v text)`.
fn schema(id: u32, name: &str) -> TableSchema {
    let column = |name: &str, type_id, key| Column {
        name: name.to_owned(),
        key,
        type_id,
        type_modifier: -1,
    };
    TableSchema::new(&Relation {
        id,
        schema: "public".to_owned(),
        name: name.to_owned(),
        replica_identity: ReplicaIdentity::Default,
        columns: vec![column("id", 23, true), column("v", 25, false)],
    })
    .unwrap()
}

/// Memory without a limit.
struct Unlimited;

impl LeaseGuard for Unlimited {
    fn resize(&mut self, _bytes: usize) -> Result<(), ConnectorError> {
        Ok(())
    }
}

pub(super) fn reservation() -> Lease {
    Lease::new(Box::new(Unlimited))
}

/// The ids of the rows between two positions.
pub(super) async fn ids(source: &PostgresSource, from: Lsn, to: Lsn) -> Vec<i32> {
    let units = source.read_units(split(), offset(from), Some(offset(to)));
    let mut ids = Vec::new();
    for unit in units.await.unwrap() {
        let mut reader = source.reader(unit).await.unwrap();
        loop {
            match reader.next().await.unwrap() {
                SplitEvent::Data(batch) => {
                    let column = batch.column(0).as_primitive::<Int32Type>();
                    ids.extend(column.values());
                }
                SplitEvent::End => break,
                _ => {}
            }
        }
    }
    ids
}

/// There is one writer and its ids grow, so their order is the order of the commits too.
fn same(name: &str, read: &[i32], rows: &[Row]) {
    let all = rows.iter().map(|row| text(row, 0).parse().unwrap());
    let all: Vec<i32> = all.collect();
    assert!(
        read == all,
        "{name}: {} rows, not {}; first difference at {:?}",
        read.len(),
        all.len(),
        read.iter().zip(&all).position(|(l, r)| l != r)
    );
}

impl World {
    /// With this pause between two transactions.
    async fn new(pause: Duration) -> Self {
        let server = Arc::new(Server::start().await);
        server.sql(
            "create table a (id int primary key, v text); create table b (id int primary key, v text); \
             create table c (id int primary key, v text); create table d (id int primary key, v text); \
             create table stop (x int); \
             create publication p for table a, b, c with (publish_via_partition_root)",
        );
        let mut control = server.sign_in(&server.password).await.unwrap();
        let made = "SELECT lsn FROM pg_create_logical_replication_slot('s', 'pgoutput')";
        let from: Lsn = text(&control.query(made).await.unwrap()[0], 0)
            .parse()
            .unwrap();
        let mut tables = BTreeMap::new();
        for name in TABLES {
            let sql = format!("SELECT 'public.{name}'::regclass::oid");
            let rows = control.query(&sql).await.unwrap();
            tables.insert(text(&rows[0], 0).parse().unwrap(), name.to_owned());
        }

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = SlotKey {
            name: "s".to_owned(),
            id: "one".to_owned(),
        };
        let root = CheckpointRoot::new(Arc::clone(&store), Path::from("slot"));
        let root = Arc::new(CheckpointState::new(root));
        let id = identify(&mut control).await.unwrap().server;
        let mut slot = Slot::create(root, key.clone(), id, from).await.unwrap();
        // The tables are empty where the slot starts, so there is nothing to copy.
        for name in &TABLES[..ADDED] {
            slot.join(name).await.unwrap();
            slot.copy_from(name, from).await.unwrap();
            slot.attach(name).await.unwrap();
        }

        let writing = Arc::clone(&server);
        let writes = writes(pause);
        let writer = tokio::spawn(async move {
            loop {
                if let Ok(mut client) = writing.sign_in(&writing.password).await
                    && client.query(&writes).await.is_ok()
                {
                    return;
                }
                // The server crashed.
                sleep(Duration::from_millis(50)).await;
            }
        });
        let query = |name| Query {
            planned: None,
            sunk: from,
            rows: Vec::new(),
            tell: false,
            on: name != TABLES[ADDED],
            held: name != TABLES[ADDED],
        };
        Self {
            server,
            control,
            writer,
            store,
            key,
            runs: 0,
            queries: TABLES.map(query).into(),
            tables,
        }
    }

    /// The slot's record, after the checks of the server and the slot that a start does.
    async fn open(&mut self) -> (Slot, Identity) {
        let since = Instant::now();
        let status = loop {
            let status = slot_status(&mut self.control, "s").await.unwrap();
            match status.check() {
                Ok(()) => break status,
                // The server has not noticed yet that the last reader is gone.
                Err(ServerError::InUse { .. }) if since.elapsed() < PATIENCE => {
                    sleep(Duration::from_millis(20)).await;
                }
                Err(e) => panic!("{e}"),
            }
        };
        let identity = identify(&mut self.control).await.unwrap();
        let root = CheckpointRoot::new(Arc::clone(&self.store), Path::from("slot"));
        let root = Arc::new(CheckpointState::new(root));
        let slot = Slot::open(root, &self.key, &identity.server, status.confirmed)
            .await
            .unwrap();
        (slot, identity)
    }

    /// A new process: it reads the tables that are attached.
    async fn start(&mut self, limits: FeedLimits) -> Live {
        let (slot, identity) = self.open().await;
        let mut attached = BTreeMap::new();
        for ((oid, name), query) in self.tables.iter().zip(&self.queries) {
            let state = slot.record().tables.get(name);
            assert_eq!(
                matches!(state, Some(TableState::Attached { .. })),
                query.on,
                "{name}: {state:?}"
            );
            if query.on {
                slot.check_resume(name, query.sunk, identity.flushed)
                    .unwrap();
                attached.insert(*oid, name.clone());
            }
        }
        let stream = stream(&self.server, "s", slot.record().confirmed).await;
        self.runs += 1;
        let (reader, driver) = PostgresReader::new(
            slot,
            stream,
            identity.flushed,
            attached.clone(),
            limits,
            Spool::new(Arc::new(ObjectSpool::new(
                Arc::clone(&self.store),
                self.spool(),
            ))),
            reservation(),
        );
        let mut sources = Vec::new();
        for (oid, name) in &self.tables {
            if !attached.contains_key(oid) {
                sources.push(None);
                continue;
            }
            let rows = Arc::clone(schema(*oid, name).rows());
            let source = reader.source(*oid, rows).await;
            sources.push(Some(source.unwrap()));
        }
        Live {
            reader,
            sources,
            driver: tokio::spawn(driver),
        }
    }

    fn spool(&self) -> Path {
        Path::from(format!("spool/{}", self.runs))
    }

    /// The process dies.
    async fn kill(&mut self, live: Live) {
        live.driver.abort();
        let _ = live.driver.await;
        for query in &mut self.queries {
            query.tell = false;
        }
    }

    /// The server ends the reader's connection, and the reader says so.
    async fn hang_up(&mut self, live: &Live) {
        let sql = "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = 's'";
        self.control.query(sql).await.unwrap();
        let since = Instant::now();
        while live.reader.status().await.ended.is_none() {
            assert!(since.elapsed() < PATIENCE, "the reader did not notice");
            sleep(Duration::from_millis(20)).await;
        }
    }

    /// One of the server's processes dies, so all of them do, and the server recovers from its log. The slot can
    /// come back with an older confirmed position.
    async fn crash(&mut self) {
        let checkpointer = "SELECT pid FROM pg_stat_activity WHERE backend_type = 'checkpointer'";
        let rows = self.control.query(checkpointer).await.unwrap();
        let pid = text(&rows[0], 0).to_owned();
        let kill = format!("kill -9 {pid}");
        docker(&["exec", &self.server.name, "sh", "-c", &kill]).unwrap();
        let since = Instant::now();
        while self.control.query("SELECT 1").await.is_ok() {
            assert!(since.elapsed() < PATIENCE, "the server did not crash");
            sleep(Duration::from_millis(20)).await;
        }
        self.control = loop {
            if let Ok(client) = self.server.sign_in(&self.server.password).await {
                break client;
            }
            assert!(since.elapsed() < PATIENCE, "the server did not recover");
            sleep(Duration::from_millis(100)).await;
        };
    }

    /// The server's confirmed position, which is never past what every sink has, nor past the hold of a copy.
    async fn confirmed(&mut self) -> Lsn {
        let confirmed = slot_status(&mut self.control, "s").await.unwrap().confirmed;
        let held = self.queries.iter().filter(|q| q.held);
        let sunk = held.map(|q| q.sunk).min().unwrap();
        assert!(
            confirmed <= sunk,
            "{confirmed} is confirmed, {sunk} is durable"
        );
        confirmed
    }

    /// The next step of a query: tell the source of a commit, plan an epoch, or run it and commit it to the sink.
    /// Whether it did anything: the server may have sent nothing new, or not all of a replayed epoch yet.
    async fn step(&mut self, live: &Live, query: usize, limit: &ReadLimit) -> bool {
        let Some(source) = &live.sources[query] else {
            return false;
        };
        let query = &mut self.queries[query];
        if !query.on {
            return false;
        }
        let sunk = BTreeMap::from([(split(), offset(query.sunk))]);
        if query.tell {
            source.committed(&sunk).await.unwrap();
            query.tell = false;
        } else if let Some(end) = query.planned {
            let rows = ids(source, query.sunk, end);
            let Ok(rows) = timeout(Duration::from_millis(200), rows).await else {
                return false;
            };
            query.rows.extend(rows);
            query.sunk = end;
            query.planned = None;
            query.tell = true;
        } else {
            let end = position(&source.latest_offset(&sunk, limit).await.unwrap()[&split()]);
            query.planned = (end > query.sunk).then_some(end);
            return query.planned.is_some();
        }
        true
    }

    /// One step of every query that runs.
    async fn step_all(&mut self, live: &Live) {
        for query in 0..self.queries.len() {
            self.step(live, query, &ReadLimit::All).await;
        }
        self.confirmed().await;
    }

    async fn until_step(&mut self, live: &Live, query: usize) {
        let since = Instant::now();
        while !self.step(live, query, &ReadLimit::All).await {
            assert!(since.elapsed() < PATIENCE, "query {query} is stuck");
            sleep(Duration::from_millis(5)).await;
        }
    }

    /// A process with random limits takes up to sixty random steps and dies. Of seven, one dies after the server ended
    /// its connection and one after the server crashed.
    async fn fault(&mut self, dice: &mut Dice, number: u32) {
        let live = self.start(dice.limits()).await;
        for _ in 0..dice.roll(60) {
            let (query, limit) = (dice.roll(TABLES.len()), dice.limit());
            if !self.step(&live, query, &limit).await {
                sleep(Duration::from_millis(5)).await;
            }
            self.confirmed().await;
        }
        match number % 7 {
            3 => self.hang_up(&live).await,
            6 => self.crash().await,
            _ => {}
        }
        self.kill(live).await;
    }

    /// A process that copies the table of `query` and dies after step `last` of seven. The other queries go on in
    /// between. A query that runs is stopped first, and what its sink has is replaced in the sixth step. Only the
    /// seventh attaches the table: a process that died before it has to start the copy again.
    async fn copy(&mut self, query: usize, limits: FeedLimits, last: u32) {
        let mut live = self.start(limits).await;
        self.copy_steps(&mut live, query, last).await;
        self.step_all(&live).await;
        self.kill(live).await;
    }

    async fn copy_steps(&mut self, live: &mut Live, query: usize, last: u32) {
        let (oid, name) = self.tables.iter().nth(query).unwrap();
        let (oid, name) = (*oid, name.clone());
        let server = Arc::clone(&self.server);
        if self.queries[query].on {
            live.reader.stop(oid).await.unwrap();
            // Also after the seventh step, this process does not read the table; the next one does.
            live.sources[query] = None;
            self.queries[query].on = false;
        }
        live.reader.join(&name).await.unwrap();
        // From here on the slot stays where it is, whatever the old copy had.
        self.queries[query].sunk = live.reader.status().await.confirmed;
        self.queries[query].held = true;
        if last == 1 {
            return;
        }
        self.step_all(live).await;
        let mut client = server.sign_in(&server.password).await.unwrap();
        let table = publish(&mut client, "p", "public", &name).await.unwrap();
        if last == 2 {
            return;
        }
        self.step_all(live).await;
        let temporary = format!("copy_{}", self.runs);
        let exported = export(&mut client, &temporary).await.unwrap();
        if last == 3 {
            return;
        }
        self.step_all(live).await;
        let point = exported.point;
        live.reader.copy_from(&name, point).await.unwrap();
        if last == 4 {
            return;
        }
        self.step_all(live).await;
        let other = server.sign_in(&server.password).await.unwrap();
        let copy = TableCopy::begin(other, &exported, "p", &table).await;
        let mut copy = copy.unwrap();
        release(&mut client, &exported).await.unwrap();
        // The table may have had no row at the snapshot.
        let first = copy.next(1).await.unwrap();
        if last == 5 {
            return;
        }
        self.step_all(live).await;
        let mut rows: Vec<i32> = first
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        rows.extend(copied(&mut copy).await);
        // The server may put new rows in the place of rows that were rolled back.
        rows.sort_unstable();
        self.queries[query] = Query {
            planned: None,
            sunk: point,
            rows,
            tell: false,
            on: false,
            held: true,
        };
        if last == 6 {
            return;
        }
        self.step_all(live).await;
        live.reader.attach(&name).await.unwrap();
        self.queries[query].on = true;
    }

    /// A query stops on an error, and its process goes on for a while and dies.
    async fn stop(&mut self, query: usize) {
        let live = self.start(LIMITS).await;
        self.step_all(&live).await;
        let oid = *self.tables.keys().nth(query).unwrap();
        live.reader.stop(oid).await.unwrap();
        self.queries[query].on = false;
        self.step_all(&live).await;
        self.kill(live).await;
    }

    /// A change of the slot's tables, in turn: a new copy whose first try is killed, a stop that ends in time to go
    /// on, and a stop so long that the table left the slot and needs a new copy.
    async fn change(&mut self, dice: &mut Dice, number: u32, query: usize) {
        let name = self.tables.values().nth(query).unwrap().clone();
        match number % 3 {
            0 => {}
            1 => {
                self.stop(query).await;
                self.fault(dice, 0).await;
                self.fault(dice, 3).await;
                self.open().await.0.restart(&name).await.unwrap();
                self.queries[query].on = true;
                return;
            }
            _ => {
                self.stop(query).await;
                self.open().await.0.detach(&name).await.unwrap();
                self.queries[query].held = false;
                // The log that the table still needed is given up.
                let live = self.start(LIMITS).await;
                let since = Instant::now();
                while self.confirmed().await <= self.queries[query].sunk {
                    self.step_all(&live).await;
                    assert!(since.elapsed() < PATIENCE, "{name} still holds the slot");
                    sleep(Duration::from_millis(10)).await;
                }
                self.kill(live).await;
            }
        }
        let last = u32::try_from(dice.roll(6)).unwrap() + 1;
        self.copy(query, dice.limits(), last).await;
        self.copy(query, dice.limits(), 7).await;
    }

    /// While the writer goes on: every query gets past the server's present position, that is confirmed, and each
    /// has exactly the rows of its table up to its last one. The bytes of log that the slot still keeps.
    async fn catch_up(&mut self, live: &Live) -> u64 {
        let now = identify(&mut self.control).await.unwrap().flushed;
        let since = Instant::now();
        while self.confirmed().await < now {
            for query in 0..self.queries.len() {
                self.step(live, query, &ReadLimit::All).await;
            }
            assert!(since.elapsed() < PATIENCE, "{now} is not confirmed");
            sleep(Duration::from_millis(10)).await;
        }
        for (name, query) in self.tables.values().zip(&self.queries) {
            if !query.on {
                continue;
            }
            let last = query.rows.last().copied().unwrap_or(0);
            let sql = format!("SELECT id FROM {name} WHERE id <= {last} ORDER BY id");
            let rows = self.control.query(&sql).await.unwrap();
            same(name, &query.rows, &rows);
        }
        let status = slot_status(&mut self.control, "s").await.unwrap();
        let now = identify(&mut self.control).await.unwrap().flushed;
        status.kept_bytes(now)
    }

    /// The writer stops. Without another fault every query gets each of its rows once and in order, all of it is
    /// confirmed, and nothing is left.
    async fn finish(mut self, live: Live) {
        self.server.sql("insert into stop values (1)");
        timeout(PATIENCE, &mut self.writer).await.unwrap().unwrap();
        let rows = self
            .control
            .query("SELECT pg_current_wal_insert_lsn()")
            .await
            .unwrap();
        let end: Lsn = text(&rows[0], 0).parse().unwrap();
        // One more commit after `end`, with a row for each table.
        self.server.sql(
            "with n as (select max(id) + 1000 id from c), a as (insert into a select id from n), \
             d as (insert into d select id from n), \
             b as (insert into b select id from n) insert into c select id from n",
        );
        let since = Instant::now();
        loop {
            for query in 0..self.queries.len() {
                self.step(&live, query, &ReadLimit::All).await;
            }
            let confirmed = self.confirmed().await;
            let status = live.reader.status().await;
            assert_eq!(status.ended, None);
            if confirmed > end && status.segments == 0 && status.spool_bytes == 0 {
                break;
            }
            assert!(
                since.elapsed() < PATIENCE,
                "{confirmed} of {end}, {status:?}"
            );
            sleep(Duration::from_millis(10)).await;
        }
        for (name, query) in self.tables.values().zip(&self.queries) {
            if !query.on {
                continue;
            }
            let sql = format!("SELECT id FROM {name} ORDER BY id");
            let rows = self.control.query(&sql).await.unwrap();
            assert!(rows.len() > 10, "{name} has only {} rows", rows.len());
            same(name, &query.rows, &rows);
        }
        let files = self.store.list_with_delimiter(Some(&self.spool())).await;
        assert!(files.unwrap().objects.is_empty());
        live.driver.abort();
    }
}

pub(super) const LIMITS: FeedLimits = FeedLimits {
    segment_log_bytes: 1 << 30,
    batch_bytes: 1 << 20,
    spool_bytes: 1 << 30,
    linger: Duration::from_millis(20),
    status_every: Duration::from_millis(50),
};

/// Numbers that look random (splitmix64). The timing of a real server differs from run to run all the same.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::try_from((z ^ (z >> 31)) % u64::try_from(sides).unwrap()).unwrap()
    }

    fn limits(&mut self) -> FeedLimits {
        FeedLimits {
            segment_log_bytes: [1, 10_000, 1 << 30][self.roll(3)],
            spool_bytes: [1, 1 << 30][self.roll(2)],
            ..LIMITS
        }
    }

    fn limit(&mut self) -> ReadLimit {
        let n = u64::try_from(self.roll(5000)).unwrap() + 1;
        match self.roll(3) {
            0 => ReadLimit::All,
            1 => ReadLimit::MaxRows(n),
            _ => ReadLimit::MaxBytes(n),
        }
    }
}

/// An epoch of each query, and the confirm: a kill after every step.
#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn a_kill_after_any_step_loses_and_repeats_nothing() {
    let mut world = World::new(PAUSE).await;
    for steps in 0..=10 {
        let live = world.start(LIMITS).await;
        let before = world.confirmed().await;
        for step in 0..steps {
            if step < 9 {
                // Plan, sink and tell, of one query after the other.
                world.until_step(&live, step / 3).await;
            } else {
                let since = Instant::now();
                while world.confirmed().await <= before {
                    assert!(since.elapsed() < PATIENCE, "nothing is confirmed");
                    sleep(Duration::from_millis(10)).await;
                }
            }
        }
        world.kill(live).await;
    }
    let live = world.start(LIMITS).await;
    world.finish(live).await;
}

#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn random_kills_hang_ups_and_crashes_lose_and_repeat_nothing() {
    let mut dice = Dice(1);
    let mut world = World::new(PAUSE).await;
    // Twenty kills, four connections that the server ends and four crashes of the server.
    for fault in 0..28 {
        world.fault(&mut dice, fault).await;
    }
    let live = world.start(dice.limits()).await;
    world.finish(live).await;
}

/// One table is added while the others are read, and its copy is killed after every step. Then one table is stopped
/// for a short time, one for a long time, and one is copied again.
#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn tables_that_join_stop_and_are_copied_again_lose_and_repeat_nothing() {
    let mut dice = Dice(2);
    let mut world = World::new(PAUSE).await;
    // So that the new table has rows, and the slot is past its start.
    let live = world.start(LIMITS).await;
    world.catch_up(&live).await;
    world.kill(live).await;
    for last in 1..=7 {
        world.copy(ADDED, dice.limits(), last).await;
        // With an ended connection after the third step, and a crash of the server after the sixth.
        world.fault(&mut dice, last).await;
    }
    for (number, query) in [(1, 0), (2, 1), (3, 2)] {
        world.change(&mut dice, number, query).await;
        let live = world.start(LIMITS).await;
        world.catch_up(&live).await;
        world.kill(live).await;
    }
    let live = world.start(LIMITS).await;
    assert!(live.sources.iter().all(Option::is_some));
    world.finish(live).await;
}

/// The same for `KRISHIV_CDC_SOAK_MINUTES` (one without it), with a change of the slot's tables and a compare after
/// every seven faults. This is the source alone, to find bugs early; it is not the soak of a whole pipeline that the
/// 0.4 gate asks for.
#[tokio::test]
#[ignore = "needs Docker and, on a cold cache, the network (the postgres image): --run-ignored only"]
async fn a_soak_loses_and_repeats_nothing_and_keeps_little_log() {
    let minutes = std::env::var("KRISHIV_CDC_SOAK_MINUTES");
    let minutes: u64 = minutes.map_or(1, |minutes| minutes.parse().unwrap());
    let mut dice = Dice(RandomState::new().hash_one(minutes));
    println!("seed {}", dice.0);
    let mut world = World::new(Duration::from_millis(50)).await;
    let mut faults = 0;
    let since = Instant::now();
    while since.elapsed() < Duration::from_secs(60 * minutes) {
        world.fault(&mut dice, faults).await;
        faults += 1;
        if faults % 7 == 0 {
            // First the new table joins, then any table changes.
            let number = faults / 7 - 1;
            let query = if number == 0 {
                ADDED
            } else {
                dice.roll(TABLES.len())
            };
            world.change(&mut dice, number, query).await;
            let live = world.start(LIMITS).await;
            let kept = world.catch_up(&live).await;
            println!("{faults} faults, {kept} bytes of log kept");
            assert!(kept < 256 << 20, "the slot keeps {kept} bytes of log");
            world.kill(live).await;
        }
    }
    let live = world.start(LIMITS).await;
    world.finish(live).await;
}
