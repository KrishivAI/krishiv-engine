// SPDX-License-Identifier: Apache-2.0
//! Queries on the tables of one slot that die at any step, with a server that keeps what `PostgreSQL` keeps: after
//! a restart it sends only the transactions whose commit record starts at the confirmed position or later.

use tokio::time::{sleep, timeout};

use super::*;

/// The size of a commit record. A position inside one loses the transaction when it is confirmed.
const RECORD: u64 = 8;

/// A transaction of the server's log: where its commit record starts, and its rows `(table, id)`.
type Transaction = (u64, Vec<(u32, i64)>);

/// What a query keeps: the end of the epoch in its log, and the sink.
#[derive(Default)]
struct Query {
    planned: Option<u64>,
    sunk: u64,
    rows: Vec<i64>,
    /// The source has not been told of the last commit. Lost with the process.
    tell: bool,
}

/// All that outlives a process.
struct World {
    place: Place,
    history: Vec<Transaction>,
    /// The confirmed position in the server.
    confirmed: u64,
    queries: Vec<Query>,
}

/// One process and its connection.
struct Live {
    server: Server,
    reader: PostgresReader,
    sources: Vec<PostgresSource>,
    driver: JoinHandle<()>,
    /// The next transaction to send.
    next: usize,
}

impl World {
    /// Every table has rows in most transactions, and some transactions have none for a table.
    fn new(tables: u32, transactions: u64) -> Self {
        let mut ids = 0..;
        let history = (0..transactions).map(|n| {
            let tables = (1..=tables).filter(|t| (n + u64::from(*t)) % 4 != 0);
            let rows = tables.flat_map(|t| [t, t]).zip(&mut ids).collect();
            (START + 10 + n * 20, rows)
        });
        let query = |_| Query {
            sunk: START,
            ..Query::default()
        };
        Self {
            place: Place::new(),
            history: history.collect(),
            confirmed: START,
            queries: (0..tables).map(query).collect(),
        }
    }

    fn end(&self) -> u64 {
        self.history.last().unwrap().0 + RECORD
    }

    async fn start(&mut self, limits: FeedLimits) -> Live {
        let tables = u32::try_from(self.queries.len()).unwrap();
        // The server has written all of it before the reader starts.
        let place = self
            .place
            .reader(tables, self.confirmed, self.end() + 5, limits);
        let (mut server, reader, driver) = place.await;
        let mut sources = Vec::new();
        for table in 1..=tables {
            server.relation(table, TEXT).await;
            let v = schema(&[("v", TEXT)]);
            let source = reader.source(SourceId(table), table, v).await;
            sources.push(source.unwrap());
        }
        Live {
            server,
            reader,
            sources,
            driver,
            next: self.history.partition_point(|(c, _)| *c < self.confirmed),
        }
    }

    /// The process dies. The statuses it has written may have come to the server.
    fn kill(&mut self, mut live: Live, heard: bool) {
        if heard {
            self.hear(&mut live);
        }
        live.driver.abort();
        for query in &mut self.queries {
            query.tell = false;
        }
    }

    /// The server takes the statuses. None is past what a sink has.
    fn hear(&mut self, live: &mut Live) {
        let sunk = self.queries.iter().map(|q| q.sunk).min().unwrap();
        for (_, durable) in live.server.statuses() {
            assert!(durable <= sunk, "{durable} is confirmed, {sunk} is durable");
            self.confirmed = self.confirmed.max(durable);
        }
    }

    /// The next transaction, and a keepalive from a little after it.
    async fn send(&self, live: &mut Live) {
        let Some((commit, rows)) = self.history.get(live.next) else {
            return;
        };
        live.next += 1;
        live.server.begin(*commit).await;
        for (table, id) in rows {
            let id = id.to_string();
            live.server.insert(commit - 1, *table, &id, "x").await;
        }
        let end = commit + RECORD;
        live.server.commit_to(*commit, end).await;
        live.server.keepalive(end + 5, false).await;
    }

    /// The next step of a query: tell the source of a commit, plan an epoch, or run it and commit it to the sink.
    async fn step(&mut self, live: &Live, query: usize, limit: &ReadLimit) {
        let source = &live.sources[query];
        let query = &mut self.queries[query];
        if query.tell {
            source.committed(&offsets(query.sunk)).await.unwrap();
            query.tell = false;
        } else if let Some(end) = query.planned {
            // The server may not have sent all of a replayed epoch yet.
            let rows = timeout(Duration::from_millis(10), ids(source, query.sunk, end)).await;
            let Ok(rows) = rows else { return };
            query.rows.extend(rows);
            query.sunk = end;
            query.planned = None;
            query.tell = true;
        } else {
            let end = latest(source, query.sunk, limit).await.unwrap();
            let inside = |(commit, _): &Transaction| *commit < end && end < commit + RECORD;
            assert!(!self.history.iter().any(inside), "{end} is in a record");
            query.planned = (end > query.sunk).then_some(end);
        }
    }

    /// Without another fault every query gets each of its rows once, and nothing is left.
    async fn finish(&mut self, mut live: Live, case: &str) {
        for _ in 0..self.history.len() * 20 {
            self.send(&mut live).await;
            sleep(LIMITS.linger).await;
            for query in 0..self.queries.len() {
                self.step(&live, query, &ReadLimit::All).await;
            }
            self.hear(&mut live);
        }
        for (query, table) in self.queries.iter().zip(1..) {
            let rows = self.history.iter().flat_map(|(_, rows)| rows);
            let rows = rows.filter(|(t, _)| *t == table).map(|(_, id)| *id);
            assert_eq!(query.rows, rows.collect::<Vec<_>>(), "t{table}, {case}");
        }
        assert!(self.confirmed >= self.end(), "{case}");
        let status = live.reader.status().await;
        assert_eq!((status.segments, status.ended), (0, None), "{case}");
        assert_eq!(self.place.files().await, 0, "{case}");
        live.driver.abort();
    }
}

/// Numbers that look random and are the same in every run (splitmix64).
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % sides
    }

    fn limits(&mut self) -> FeedLimits {
        FeedLimits {
            segment_log_bytes: [1, 50, 1 << 30][usize::try_from(self.roll(3)).unwrap()],
            spool_bytes: [1, 1 << 30][usize::try_from(self.roll(2)).unwrap()],
            ..LIMITS
        }
    }

    fn limit(&mut self) -> ReadLimit {
        let n = self.roll(60) + 1;
        match self.roll(3) {
            0 => ReadLimit::All,
            1 => ReadLimit::MaxRows(n),
            _ => ReadLimit::MaxBytes(n),
        }
    }
}

/// Two epochs of two queries: a kill after every step, with and without the last statuses.
#[tokio::test(start_paused = true)]
async fn a_kill_after_any_step_loses_and_repeats_nothing() {
    for (steps, heard) in (0..=20).flat_map(|n| [(n, true), (n, false)]) {
        let mut world = World::new(2, 6);
        let mut live = world.start(LIMITS).await;
        for step in 0..steps {
            match step % 10 {
                0 => {
                    world.send(&mut live).await;
                    world.send(&mut live).await;
                }
                // The segment is written.
                1 => sleep(LIMITS.linger * 2).await,
                // A status with the commits so far is sent.
                9 => sleep(LIMITS.status_every).await,
                n @ 2..=4 => {
                    // One byte: the end of the first transaction, and not a position in its commit record.
                    let limit = ReadLimit::MaxBytes(1);
                    world.step(&live, 0, &limit).await;
                    assert_eq!(world.queries[0].tell, n == 3);
                }
                5..=7 => world.step(&live, 1, &ReadLimit::All).await,
                _ => world.hear(&mut live),
            }
        }
        if steps == 20 {
            assert!(world.confirmed > START, "the case has confirmed something");
        }
        world.kill(live, heard);
        let live = world.start(LIMITS).await;
        let case = format!("killed after {steps} steps, heard: {heard}");
        world.finish(live, &case).await;
    }
}

#[tokio::test(start_paused = true)]
async fn random_kills_lose_and_repeat_nothing() {
    let mut kills = 0;
    for seed in 0..20 {
        let mut dice = Dice(seed);
        let mut world = World::new(3, 30);
        let mut live = world.start(dice.limits()).await;
        for _ in 0..400 {
            match dice.roll(24) {
                0 => {
                    world.kill(live, dice.roll(2) == 0);
                    live = world.start(dice.limits()).await;
                    kills += 1;
                }
                1..=5 => world.send(&mut live).await,
                6..=9 => sleep(Duration::from_millis(dice.roll(2000))).await,
                10 => world.hear(&mut live),
                n => {
                    let query = usize::try_from(n % 3).unwrap();
                    world.step(&live, query, &dice.limit()).await;
                }
            }
        }
        world.finish(live, &format!("seed {seed}")).await;
    }
    assert!(kills >= 20, "{kills}");
}

/// The files of the failing epoch stay, and the slot stays at the last commit of its table.
#[tokio::test(start_paused = true)]
async fn a_task_can_fail_ten_times_while_others_commit() {
    let mut world = World::new(3, 12);
    let mut live = world.start(LIMITS).await;
    world.send(&mut live).await;
    sleep(LIMITS.linger * 2).await;
    world.step(&live, 0, &ReadLimit::All).await;
    let end = world.queries[0].planned.unwrap();
    for _ in 0..10 {
        world.send(&mut live).await;
        sleep(LIMITS.linger * 2).await;
        let source = &live.sources[0];
        let unit = units(source, START, end).await.unwrap().remove(0);
        let mut reader = source.reader(unit).await.unwrap();
        let first = reader.next().await.unwrap();
        assert!(matches!(first, SplitEvent::Data(_)));
        drop(reader);
        for _ in 0..3 {
            world.step(&live, 1, &ReadLimit::All).await;
            world.step(&live, 2, &ReadLimit::All).await;
        }
        world.hear(&mut live);
        assert_eq!(world.confirmed, START);
    }
    assert!(world.queries[1].sunk > end && world.queries[2].sunk > end);
    world.finish(live, "after ten failures").await;
}

/// The server's default timeout is a minute.
#[tokio::test(start_paused = true)]
async fn a_sink_blocked_for_three_minutes_keeps_the_connection() {
    let mut world = World::new(2, 6);
    let limits = FeedLimits {
        spool_bytes: 1,
        ..LIMITS
    };
    let mut live = world.start(limits).await;
    for _ in 0..3 {
        world.send(&mut live).await;
        sleep(LIMITS.linger * 2).await;
    }
    world.step(&live, 0, &ReadLimit::All).await;
    world.step(&live, 1, &ReadLimit::All).await;
    world.hear(&mut live);
    for _ in 0..9 {
        sleep(LIMITS.status_every * 2).await;
        let statuses = live.server.statuses();
        assert!(!statuses.is_empty());
        assert!(statuses.iter().all(|(_, durable)| *durable == START));
    }
    assert_eq!(live.reader.status().await.ended, None);
    world.finish(live, "after three minutes").await;
}

#[tokio::test(start_paused = true)]
async fn three_workers_read_what_one_reads() {
    let mut world = World::new(1, 12);
    let limits = FeedLimits {
        segment_log_bytes: 1,
        ..LIMITS
    };
    let mut live = world.start(limits).await;
    for _ in 0..12 {
        world.send(&mut live).await;
    }
    sleep(LIMITS.linger * 2).await;
    let source = &live.sources[0];
    let end = latest(source, START, &ReadLimit::All).await.unwrap();
    let one = ids(source, START, end).await;
    assert_eq!(one.len(), 18, "three of four transactions have two rows");

    let units = units(source, START, end).await.unwrap();
    assert!(units.len() >= 3);
    let workers = (0..3).map(|worker| {
        let mine = units.iter().filter(|unit| unit.index % 3 == worker);
        let mine: Vec<_> = mine.cloned().collect();
        let (store, schema) = (Arc::clone(&world.place.store), source.schema());
        tokio::spawn(async move {
            let mut out = Vec::new();
            // The last one first: the order of the reads has no meaning.
            for unit in mine.into_iter().rev() {
                let mut reader = open_unit(Arc::clone(&store), Arc::clone(&schema), &unit).unwrap();
                while let SplitEvent::Data(batch) = reader.next().await.unwrap() {
                    let ids = batch.data().column(0).as_primitive::<Int64Type>();
                    out.push((unit.index, ids.values().to_vec()));
                }
            }
            out
        })
    });
    let mut three = Vec::new();
    for worker in workers.collect::<Vec<_>>() {
        three.extend(worker.await.unwrap());
    }
    three.sort_by_key(|(index, _)| *index);
    let three: Vec<_> = three.into_iter().flat_map(|(_, ids)| ids).collect();
    assert_eq!(three, one);
}
