// SPDX-License-Identifier: Apache-2.0
//! Incremental refresh against full refresh (design `0.4-M1-incrementalization` §6.1): two materialized
//! views of one random query over the same Delta tables, one refreshed from the changes and one recomputed.
//! After every epoch both hold the same rows, and `system.mv_refreshes` proves which way each was refreshed.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use arrow_cast::display::{ArrayFormatter, FormatOptions};
use futures::executor::block_on;
use futures::future::BoxFuture;
use krishiv_exec::{Executor, ExecutorConfig, TaskHandle, TokioExecutor, WorkloadClass};
use krishiv_session::{EngineRuntime, Session};

use crate::changes::{Bag, Changes, Epoch, Rng, apply, fixed_seeds, seeds};
use crate::random_queries::{T, U, promised_keys, query};
use crate::reference::Col;

const QUERIES_PER_SEED: usize = 3;
const EPOCHS: usize = 4;

/// A Delta table the views read, and the rows it must hold.
struct Source {
    name: &'static str,
    cols: &'static [Col],
    bag: Bag,
}

/// An executor whose task count the test changes between refreshes, as a restart on another machine would.
#[derive(Debug)]
struct Resized {
    inner: Arc<TokioExecutor>,
    tasks: AtomicUsize,
}

impl Executor for Resized {
    fn spawn(&self, class: WorkloadClass, fut: BoxFuture<'static, ()>) -> TaskHandle {
        self.inner.spawn(class, fut)
    }

    fn spawn_blocking(
        &self,
        f: Box<dyn FnOnce() + Send + 'static>,
    ) -> BoxFuture<'static, krishiv_exec::Result<()>> {
        self.inner.spawn_blocking(f)
    }

    fn io_handle(&self) -> &tokio::runtime::Handle {
        self.inner.io_handle()
    }

    fn compute_handle(&self) -> &tokio::runtime::Handle {
        self.inner.compute_handle()
    }

    fn parallelism(&self) -> usize {
        self.tasks.load(Ordering::Relaxed)
    }

    fn now(&self) -> Instant {
        self.inner.now()
    }
}

struct World {
    session: Session,
    executor: Arc<Resized>,
    _warehouse: tempfile::TempDir,
}

impl World {
    fn new(tasks: usize) -> Self {
        let warehouse = tempfile::tempdir().expect("a folder");
        let config = ExecutorConfig {
            compute_threads: 2,
            ..ExecutorConfig::default()
        };
        let executor = Arc::new(Resized {
            inner: TokioExecutor::new(&config).expect("an executor"),
            tasks: AtomicUsize::new(tasks),
        });
        let runtime = EngineRuntime::builder()
            .config(
                "spark.sql.warehouse.dir",
                warehouse.path().to_str().expect("a UTF-8 path"),
            )
            .executor(Arc::clone(&executor) as Arc<dyn Executor>)
            .build()
            .expect("a runtime");
        let session = Session::builder().runtime(runtime).build();
        let mut world = Self {
            session: session.expect("a session"),
            executor,
            _warehouse: warehouse,
        };
        // The tables are tiny: without this nearly every change makes a recompute the cheaper way.
        world.run("SET spark.sql.join.asofJoin.enabled = true");
        world.run("SET krishiv.ivm.recomputeThreshold.mixedPercent = 100");
        world.run("SET krishiv.ivm.recomputeThreshold.dimensionPercent = 100");
        world
    }

    fn run(&mut self, sql: &str) -> Vec<Vec<String>> {
        let batches = block_on(async { self.session.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let options = FormatOptions::new().with_null("NULL");
        let mut rows = Vec::new();
        for batch in &batches {
            let columns: Vec<_> = batch
                .columns()
                .iter()
                .map(|column| ArrayFormatter::try_new(column, &options).expect("a printable type"))
                .collect();
            for row in 0..batch.num_rows() {
                rows.push(columns.iter().map(|c| c.value(row).to_string()).collect());
            }
        }
        rows
    }

    fn sorted(&mut self, sql: &str) -> Vec<Vec<String>> {
        let mut rows = self.run(sql);
        rows.sort();
        rows
    }

    /// The reason of the newest refresh of `view`; empty when it was refreshed from the changes.
    fn reason(&mut self, view: &str) -> String {
        let rows = self.run(&format!(
            "SELECT reason FROM system.mv_refreshes WHERE mv_name LIKE '%{view}%' \
             ORDER BY started_at DESC LIMIT 1"
        ));
        rows.into_iter().flatten().next().expect("a refresh record")
    }

    /// Commits `epoch` to `source`. Krishiv removes only whole partitions of a table with a change feed, so
    /// a key that loses a row is deleted and its remaining rows are written again.
    fn commit(&mut self, source: &mut Source, epoch: &Epoch) {
        let mut before = source.bag.clone();
        for (row, w) in epoch {
            apply(&mut source.bag, row, *w);
        }
        let touched: BTreeSet<Option<i128>> = epoch
            .iter()
            .filter(|(_, w)| *w < 0)
            .map(|(row, _)| row[0])
            .collect();
        for key in &touched {
            if before.keys().any(|row| row[0] == *key) {
                let is = key.map_or("IS NULL".to_owned(), |k| format!("= {k}"));
                self.run(&format!("DELETE FROM {} WHERE k {is}", source.name));
            }
            before.retain(|row, _| row[0] != *key);
        }
        let mut values = Vec::new();
        for (row, &have) in &source.bag {
            let literals: Vec<String> = source
                .cols
                .iter()
                .zip(row)
                .map(|(col, value)| col.ty.literal(*value))
                .collect();
            for _ in before.get(row).copied().unwrap_or(0)..have {
                values.push(format!("({})", literals.join(", ")));
            }
        }
        if !values.is_empty() {
            self.run(&format!(
                "INSERT INTO {} VALUES {}",
                source.name,
                values.join(", ")
            ));
        }
    }
}

#[test]
fn a_refresh_from_the_changes_equals_a_full_refresh() {
    compare([1; EPOCHS]);
}

/// Every refresh reads the state the last one saved. The state keeps the partitions it was made with, so
/// the later epochs run the state of 3 tasks where a new view would get 8, then 1.
#[test]
fn state_made_by_three_tasks_goes_on_with_other_task_counts() {
    compare([3, 8, 8, 1]);
}

/// The operators the random queries do not reach, one view each. The empty key of the aggregate without
/// groups has key group 579, which another task owns with 8 tasks than with 3.
#[test]
fn a_view_of_every_incremental_operator_equals_a_full_refresh() {
    let mut seen = Seen::default();
    for (n, sql) in SHAPES.iter().enumerate() {
        for seed in seeds().into_iter().take(2) {
            follow(sql, seed.wrapping_add(n as u64), [3, 8, 8, 1], &mut seen);
        }
    }
    seen.check();
}

/// Rows equal in every ordered column are equal in all, so a cut at a limit or a rank has one answer.
const SHAPES: [&str; 26] = [
    "SELECT count(*) AS n, sum(v) AS s, min(v) AS lo, max(k) AS hi FROM t",
    "SELECT count(DISTINCT v) AS d, count(v) AS n FROM t",
    "SELECT k, count(DISTINCT v) AS d, sum(v) AS s FROM t GROUP BY k",
    "SELECT k, v, count(*) AS n FROM t GROUP BY ROLLUP (k, v)",
    "SELECT k, sort_array(collect_list(v)) AS l FROM t GROUP BY k",
    "SELECT t.k, t.v, u.x FROM t RIGHT JOIN u ON t.k = u.k",
    "SELECT t.k, t.v, u.x FROM t FULL JOIN u ON t.k = u.k AND t.v < u.x",
    "SELECT t.k, t.v, u.x FROM t JOIN u ON t.k <=> u.k",
    "SELECT t.k, t.v, u.x FROM t JOIN u ON t.v < u.x",
    "SELECT t.k, u.x FROM t CROSS JOIN u",
    "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
    "SELECT * FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
    "SELECT k, v FROM t WHERE v > (SELECT avg(x) FROM u)",
    "SELECT k, v FROM t INTERSECT SELECT k, x FROM u",
    "SELECT k, v FROM t EXCEPT SELECT k, x FROM u",
    "SELECT k, v FROM t ORDER BY v DESC, k LIMIT 3",
    "SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS n FROM t",
    "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY v) AS s, lag(v) OVER (PARTITION BY k ORDER BY v) AS p FROM t",
    "SELECT k, v FROM (SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v DESC) AS n FROM t) r WHERE n <= 2",
    "SELECT k FROM t UNION ALL VALUES (1), (7)",
    "SELECT t.k, c.x FROM t CROSS JOIN (VALUES (1), (2)) c (x)",
    "SELECT t.k, t.v FROM t JOIN range(0, 3) r ON t.v = r.id",
    "SELECT t.k, t.v, u.x FROM t ASOF JOIN u MATCH_CONDITION (t.v >= u.x) ON t.k = u.k",
    "SELECT t.k, t.v, u.k AS uk, u.x FROM t LEFT ASOF JOIN u MATCH_CONDITION (t.v > u.x) ON t.k < u.k",
    "SELECT t.k, l.s, u.x FROM t JOIN (SELECT k, CAST(v AS STRING) AS s FROM t) l ON t.k = l.k ASOF JOIN u MATCH_CONDITION (l.s <= CAST(u.x AS STRING)) ON l.k = u.k",
    "WITH RECURSIVE r (k, n) AS (SELECT k, 0 FROM t UNION ALL SELECT u.x, n + 1 FROM r JOIN u ON r.k = u.k WHERE n < 2) SELECT * FROM r",
];

/// Refreshes random views, epoch `n` with `tasks[n]` tasks; the views are created with `tasks[0]`.
fn compare(tasks: [usize; EPOCHS]) {
    let mut seen = Seen::default();
    for seed in seeds() {
        let mut rng = Rng(seed);
        for _ in 0..QUERIES_PER_SEED {
            let sql = query(&mut rng);
            if promised_keys(&sql).is_some() {
                follow(&sql, rng.next(), tasks, &mut seen);
            }
        }
    }
    seen.check();
}

/// How the views were refreshed.
#[derive(Default)]
struct Seen {
    refreshes: usize,
    incremental: usize,
    /// The reasons for a recompute, each with its view.
    recomputed: BTreeSet<String>,
}

impl Seen {
    /// An epoch may change nothing the query reads; any other reason means the changes were not used.
    fn check(mut self) {
        self.recomputed
            .retain(|line| !line.starts_with("no_source_change"));
        assert!(
            self.recomputed.is_empty(),
            "recomputed: {:#?}",
            self.recomputed
        );
        if fixed_seeds() {
            let (some, all) = (self.incremental, self.refreshes);
            assert!(some * 2 > all, "{some} of {all}");
        }
    }
}

/// Two views of `sql` over random changes, one refreshed from them and one in full: equal after each epoch.
fn follow(sql: &str, seed: u64, tasks: [usize; EPOCHS], seen: &mut Seen) {
    let domain = vec![None, Some(0), Some(1), Some(2), Some(-3)];
    let domains = vec![domain.clone(), domain];
    let mut rng = Rng(seed);
    let mut world = World::new(tasks[0]);
    let mut sources = [("t", &T), ("u", &U)].map(|(name, cols)| Source {
        name,
        cols,
        bag: Bag::new(),
    });
    let mut changes = [6, 4].map(|size| (Changes::new(rng.next(), &domains), size));
    for source in &sources {
        let [k, v] = [source.cols[0].name, source.cols[1].name];
        world.run(&format!(
            "CREATE TABLE {} ({k} INT, {v} INT) USING delta PARTITIONED BY ({k}) \
             TBLPROPERTIES (delta.enableChangeDataFeed = true)",
            source.name
        ));
    }
    for (source, (changes, size)) in sources.iter_mut().zip(&mut changes) {
        let epoch = changes.epoch(*size);
        world.commit(source, &epoch);
    }
    for view in ["by_changes", "in_full"] {
        world.run(&format!(
            "CREATE MATERIALIZED VIEW {view} INCREMENTAL AUTO AS {sql}"
        ));
    }
    for (epoch, &count) in tasks.iter().enumerate() {
        let at = format!("seed {seed} epoch {epoch}, {count} tasks: {sql}");
        world.executor.tasks.store(count, Ordering::Relaxed);
        for (source, (changes, size)) in sources.iter_mut().zip(&mut changes) {
            let epoch = changes.epoch(*size);
            world.commit(source, &epoch);
        }
        world.run("REFRESH MATERIALIZED VIEW by_changes");
        world.run("REFRESH MATERIALIZED VIEW in_full FULL");
        let expected = world.sorted(sql);
        assert_eq!(world.sorted("SELECT * FROM in_full"), expected, "{at}");
        assert_eq!(world.sorted("SELECT * FROM by_changes"), expected, "{at}");
        assert_ne!(world.reason("in_full"), "", "not a full refresh: {at}");
        seen.refreshes += 1;
        match world.reason("by_changes").as_str() {
            "" => seen.incremental += 1,
            reason => {
                seen.recomputed.insert(format!("{reason}: {at}"));
            }
        }
    }
}
