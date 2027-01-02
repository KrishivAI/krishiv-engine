// SPDX-License-Identifier: Apache-2.0
//! `Session::register_batch_source`: a table whose rows are asked for again for every plan
//! (the Python Data Source's reader, design P3-T040 §3.3), also through a view over it.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{BatchSource, PythonSourceIdentity, Session, SourceLoad};

fn count(session: &Session, sql: &str) -> i64 {
    let rows = block_on(async { session.sql(sql).await?.collect().await }).unwrap();
    let batch = &rows[0];
    arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(batch.column(0))
        .value(0)
}

#[test]
fn rows_are_asked_for_again_on_every_plan() {
    let session = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let calls = Arc::new(AtomicI32::new(0));
    let (s, c) = (Arc::clone(&schema), Arc::clone(&calls));
    let source: BatchSource = Arc::new(move || {
        let n = c.fetch_add(1, Ordering::SeqCst) + 1;
        let batch = RecordBatch::try_new(
            Arc::clone(&s),
            vec![Arc::new(Int32Array::from((0..n).collect::<Vec<_>>()))],
        )
        .map_err(|e| {
            KrishivError::from(krishiv_common::error::InternalError {
                message: e.to_string(),
            })
        })?;
        Ok(vec![batch])
    });
    session
        .register_batch_source("grows", "grows", schema, source)
        .unwrap();
    let first = count(&session, "SELECT count(*) FROM grows");
    let second = count(&session, "SELECT count(*) FROM grows");
    assert!(
        second > first,
        "a second action saw {second} rows after {first}"
    );
    // a view over it keeps reading it
    block_on(async {
        session
            .sql("CREATE TEMPORARY VIEW v AS SELECT * FROM grows")
            .await?
            .collect()
            .await
    })
    .unwrap();
    assert!(count(&session, "SELECT count(*) FROM v") > 0);
}

#[test]
fn a_failing_source_fails_the_query() {
    let session = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let source: BatchSource = Arc::new(|| {
        Err(krishiv_common::error::InternalError {
            message: "no rows today".to_owned(),
        }
        .into())
    });
    session
        .register_batch_source("boom", "boom", schema, source)
        .unwrap();
    let err =
        block_on(async { session.sql("SELECT * FROM boom").await?.collect().await }).unwrap_err();
    assert!(err.to_string().contains("no rows today"), "{err}");
}

#[test]
fn a_batch_of_another_schema_is_refused() {
    let session = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let other = Arc::new(Schema::new(vec![Field::new("z", DataType::Int32, true)]));
    let source: BatchSource = Arc::new(move || {
        Ok(vec![
            RecordBatch::try_new(
                Arc::clone(&other),
                vec![Arc::new(Int32Array::from(vec![1]))],
            )
            .unwrap(),
        ])
    });
    session
        .register_batch_source("odd", "odd", schema, source)
        .unwrap();
    assert!(block_on(async { session.sql("SELECT * FROM odd").await?.collect().await }).is_err());
}

#[test]
fn a_reserved_name_is_refused() {
    let session = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let source: BatchSource = Arc::new(|| Ok(Vec::new()));
    assert!(
        session
            .register_batch_source(
                "__krishiv_snapshot_x",
                "__krishiv_snapshot_x",
                schema,
                source
            )
            .is_err()
    );
}

#[test]
fn the_batches_of_a_plan_count_against_the_memory_limit() {
    let session = Session::builder()
        .config("krishiv.memory.limit", "1m")
        .build()
        .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let s = Arc::clone(&schema);
    // 1,500,000 ints: about 6 MB, over the 1 MiB limit
    let source: BatchSource = Arc::new(move || {
        Ok(vec![
            RecordBatch::try_new(
                Arc::clone(&s),
                vec![Arc::new(Int32Array::from(vec![7; 1_500_000]))],
            )
            .unwrap(),
        ])
    });
    session
        .register_batch_source("big", "big", schema, source)
        .unwrap();
    let error = block_on(async {
        session
            .sql("SELECT count(*) FROM big")
            .await?
            .collect()
            .await
    })
    .unwrap_err();
    assert_ne!(
        error.error_class().name(),
        "KRISHIV_PYTHON_DATA_SOURCE_LIMIT",
        "the pool, not the cap, refused it: {error}"
    );
    assert!(
        error.to_string().to_lowercase().contains("memory"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_second_plan_of_the_table_needs_one_copy_not_two() {
    // 600,000 ints (about 2.4 MB) against a 4 MiB limit: one copy fits, two do not
    let session = Session::builder()
        .config("krishiv.memory.limit", "4m")
        .build()
        .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let s = Arc::clone(&schema);
    let source: BatchSource = Arc::new(move || {
        Ok(vec![
            RecordBatch::try_new(
                Arc::clone(&s),
                vec![Arc::new(Int32Array::from(vec![7; 600_000]))],
            )
            .unwrap(),
        ])
    });
    session
        .register_batch_source("twice", "twice", schema, source)
        .unwrap();
    assert_eq!(count(&session, "SELECT count(*) FROM twice"), 600_000);
    assert_eq!(count(&session, "SELECT count(*) FROM twice"), 600_000);
    assert_eq!(count(&session, "SELECT count(*) FROM twice"), 600_000);
}

#[test]
fn a_narrow_decimal_source_and_a_self_join_read() {
    let session = Session::new().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Decimal128(10, 2),
        true,
    )]));
    let s = Arc::clone(&schema);
    let source: BatchSource = Arc::new(move || {
        let values = arrow_array::Decimal128Array::from(vec![125, 250])
            .with_precision_and_scale(10, 2)
            .unwrap();
        Ok(vec![
            RecordBatch::try_new(Arc::clone(&s), vec![Arc::new(values)]).unwrap(),
        ])
    });
    session
        .register_batch_source("dec", "dec", schema, source)
        .unwrap();
    assert_eq!(count(&session, "SELECT count(*) FROM dec"), 2);
    // two scans of one source are alive together
    assert_eq!(
        count(
            &session,
            "SELECT count(*) FROM dec a JOIN dec b ON a.d = b.d"
        ),
        2
    );
}

mod planned {
    use std::sync::Mutex;

    use krishiv_exec::SourceFilter;
    use krishiv_session::{PlannedRead, SourcePlanner, SourceRead};

    use super::*;

    /// Claims every filter it is offered and returns all three rows regardless.
    struct Claims {
        seen: Arc<Mutex<Vec<Vec<SourceFilter>>>>,
        schema: Arc<Schema>,
    }

    impl SourcePlanner for Claims {
        #[expect(
            clippy::unwrap_in_result,
            reason = "a test fake; a poisoned lock is a test failure"
        )]
        fn plan(&self, filters: &[SourceFilter]) -> Result<PlannedRead, KrishivError> {
            self.seen.lock().unwrap().push(filters.to_vec());
            let schema = Arc::clone(&self.schema);
            Ok(PlannedRead {
                pushed: vec![true; filters.len()],
                read: SourceRead::Whole(Arc::new(move || {
                    Ok(vec![
                        RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
                        )
                        .unwrap(),
                    ])
                })),
            })
        }
    }

    fn register(session: &Session) -> Arc<Mutex<Vec<Vec<SourceFilter>>>> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let plain_schema = Arc::clone(&schema);
        let plain: BatchSource = Arc::new(move || {
            Ok(vec![
                RecordBatch::try_new(
                    Arc::clone(&plain_schema),
                    vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
                )
                .unwrap(),
            ])
        });
        session
            .register_planned_source(
                "p",
                "p",
                Arc::clone(&schema),
                plain,
                Some(Arc::new(Claims {
                    seen: Arc::clone(&seen),
                    schema,
                })),
            )
            .unwrap();
        seen
    }

    #[test]
    fn a_claimed_filter_is_trusted_and_planned_once() {
        let session = Session::new().unwrap();
        let seen = register(&session);
        // The source claims k > 1 and returns every row: the engine does not apply it again.
        assert_eq!(count(&session, "SELECT count(*) FROM p WHERE k > 1"), 3);
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(
            seen[0]
                .iter()
                .any(|f| matches!(f, SourceFilter::GreaterThan(..))),
            "{seen:?}"
        );
    }

    #[test]
    fn a_scan_with_no_filter_does_not_plan() {
        let session = Session::new().unwrap();
        let seen = register(&session);
        assert_eq!(count(&session, "SELECT count(*) FROM p"), 3);
        assert!(
            seen.lock().unwrap().is_empty(),
            "no filter: nothing planned"
        );
        // `k + 1 > 2` does not serialize, but Spark infers `IsNotNull(k)` from it and offers that alone.
        assert_eq!(count(&session, "SELECT count(*) FROM p WHERE k + 1 > 2"), 2);
        assert_eq!(
            *seen.lock().unwrap(),
            vec![vec![SourceFilter::IsNotNull(krishiv_io::ColumnPath::new(
                "k"
            ))]]
        );
    }

    #[test]
    fn plans_that_are_only_looked_at_run_no_user_code() {
        let session = Session::new().unwrap();
        let seen = register(&session);
        block_on(async {
            let df = session.sql("SELECT k FROM p WHERE k > 1").await?;
            df.warnings().await?;
            df.estimate().await?;
            Ok::<(), KrishivError>(())
        })
        .unwrap();
        assert!(seen.lock().unwrap().is_empty());
        // EXPLAIN is the planning call Spark runs: it asks the source once.
        block_on(async {
            session
                .sql("SELECT k FROM p WHERE k > 1")
                .await?
                .explain(krishiv_session::ExplainMode::Simple)
                .await
        })
        .unwrap();
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[test]
    fn round_trip_mode_refuses_a_decided_plan_with_the_named_class() {
        let session = Session::new().unwrap();
        let _seen = register(&session);
        session
            .conf()
            .set("krishiv.exec.debug.planRoundTrip", "true")
            .unwrap();
        let err = block_on(async {
            session
                .sql("SELECT k FROM p WHERE k > 1")
                .await?
                .collect()
                .await
        })
        .unwrap_err();
        assert!(
            err.to_string().contains("KRISHIV_UNSUPPORTED_FEATURE"),
            "{err}"
        );
    }

    /// A planner whose user code blocks does not hold the executor: with one compute thread, another
    /// query of the session finishes while the first is still waiting for the source's `plan`.
    struct Blocks {
        started: std::sync::mpsc::Sender<()>,
        release: Arc<Mutex<()>>,
        schema: Arc<Schema>,
    }

    impl SourcePlanner for Blocks {
        fn plan(&self, filters: &[SourceFilter]) -> Result<PlannedRead, KrishivError> {
            let started = self.started.clone();
            let release = Arc::clone(&self.release);
            krishiv_session::run_python_source_call(move || {
                let _ = started.send(());
                drop(release.lock());
                Ok(())
            })?;
            let schema = Arc::clone(&self.schema);
            Ok(PlannedRead {
                pushed: vec![false; filters.len()],
                read: SourceRead::Whole(Arc::new(move || {
                    Ok(vec![
                        RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
                        )
                        .unwrap(),
                    ])
                })),
            })
        }
    }

    #[test]
    fn deciding_plan_leaves_the_executor_free() {
        use krishiv_exec::{ExecutorConfig, TokioExecutor};
        let executor = TokioExecutor::new(&ExecutorConfig {
            compute_threads: 1,
            io_threads: 1,
            blocking_threads: 2,
            io_blocking_threads: 2,
            release_when_idle: true,
        })
        .unwrap();
        let session = Session::builder().executor(executor).build().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let plain_schema = Arc::clone(&schema);
        let plain: BatchSource = Arc::new(move || {
            Ok(vec![
                RecordBatch::try_new(
                    Arc::clone(&plain_schema),
                    vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
                )
                .unwrap(),
            ])
        });
        let release = Arc::new(Mutex::new(()));
        let held = release.lock().unwrap();
        let (started, started_rx) = std::sync::mpsc::channel();
        session
            .register_planned_source(
                "p",
                "p",
                Arc::clone(&schema),
                plain,
                Some(Arc::new(Blocks {
                    started,
                    release: Arc::clone(&release),
                    schema,
                })),
            )
            .unwrap();
        let blocked = {
            let session = session.clone_session().unwrap();
            std::thread::spawn(move || count(&session, "SELECT count(*) FROM p WHERE k > 1"))
        };
        started_rx
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("the planner's user code started");
        // The first query is parked in user code; a second one still gets the one compute thread.
        assert_eq!(count(&session, "SELECT count(*) FROM range(3)"), 3);
        drop(held);
        assert_eq!(blocked.join().unwrap(), 2);
    }
}

/// A source read partition by partition (`SourceRead::Partitions`).
mod partitioned {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, mpsc};
    use std::task::{Context, Waker};

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use krishiv_common::error::InternalError;
    use krishiv_session::{
        PartitionBatches, PartitionedSource, PlannedPartitions, ReadStop, SourceRead,
    };

    use super::*;

    /// `partitions` partitions of two one-row batches each: `10 * partition` and the next number.
    struct Numbers {
        schema: Arc<Schema>,
        partitions: usize,
        /// The partition whose second batch fails.
        fails: Option<usize>,
        plans: Arc<AtomicUsize>,
    }

    impl PartitionedSource for Numbers {
        fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError> {
            self.plans.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::new(Planned {
                schema: Arc::clone(&self.schema),
                partitions: self.partitions,
                fails: self.fails,
            }))
        }
    }

    struct Planned {
        schema: Arc<Schema>,
        partitions: usize,
        fails: Option<usize>,
    }

    impl PlannedPartitions for Planned {
        fn count(&self) -> usize {
            self.partitions
        }

        fn open(&self, partition: usize) -> Result<PartitionBatches, KrishivError> {
            let schema = Arc::clone(&self.schema);
            let fails = self.fails == Some(partition);
            Ok(Box::new((0..2).map(move |i| {
                if fails && i == 1 {
                    return Err(InternalError {
                        message: format!("partition {partition} broke"),
                    }
                    .into());
                }
                let value = i32::try_from(partition).unwrap() * 10 + i;
                Ok(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from(vec![value]))],
                )
                .unwrap())
            })))
        }
    }

    fn session(partitions: usize, fails: Option<usize>) -> (Session, Arc<AtomicUsize>) {
        let session = Session::new().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let plans = Arc::new(AtomicUsize::new(0));
        let source = Numbers {
            schema: Arc::clone(&schema),
            partitions,
            fails,
            plans: Arc::clone(&plans),
        };
        session
            .register_planned_source(
                "numbers",
                "numbers",
                schema,
                SourceRead::Partitions(Arc::new(source)),
                None,
            )
            .unwrap();
        (session, plans)
    }

    fn values(session: &Session, sql: &str) -> Result<Vec<i32>, KrishivError> {
        let batches = block_on(async { session.sql(sql).await?.collect().await })?;
        Ok(batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
            .collect())
    }

    #[test]
    fn rows_come_in_partition_order_and_a_filter_applies() {
        let (session, plans) = session(3, None);
        assert_eq!(
            values(&session, "SELECT k FROM numbers").unwrap(),
            [0, 1, 10, 11, 20, 21]
        );
        assert_eq!(plans.load(Ordering::SeqCst), 1, "one scan plans once");
        assert_eq!(
            values(&session, "SELECT k FROM numbers WHERE k > 10").unwrap(),
            [11, 20, 21]
        );
        assert_eq!(count(&session, "SELECT count(*) FROM numbers"), 6);
        assert_eq!(
            plans.load(Ordering::SeqCst),
            1,
            "every query of one source shares its plan"
        );
    }

    #[test]
    fn no_partitions_are_no_rows() {
        let (session, _) = session(0, None);
        assert_eq!(count(&session, "SELECT count(*) FROM numbers"), 0);
    }

    #[test]
    fn a_partition_that_fails_midway_fails_the_query() {
        let (session, _) = session(3, Some(1));
        let err = values(&session, "SELECT k FROM numbers").unwrap_err();
        assert!(err.to_string().contains("partition 1 broke"), "{err}");
    }

    /// A source whose listed partitions read its own table when another host takes them.
    #[derive(Clone)]
    struct ReadsItself {
        numbers: Arc<Numbers>,
        session: Arc<std::sync::Mutex<Option<Session>>>,
        reads: Arc<AtomicUsize>,
    }

    impl PartitionedSource for ReadsItself {
        fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError> {
            Ok(Arc::new(ListedReadsItself(
                self.clone(),
                self.numbers.plan()?,
            )))
        }

        fn for_host(&self, _: &dyn std::any::Any) -> Option<Arc<dyn PartitionedSource>> {
            Some(Arc::new(self.clone()))
        }
    }

    struct ListedReadsItself(ReadsItself, Arc<dyn PlannedPartitions>);

    impl PlannedPartitions for ListedReadsItself {
        fn count(&self) -> usize {
            self.1.count()
        }

        fn open(&self, partition: usize) -> Result<PartitionBatches, KrishivError> {
            self.1.open(partition)
        }

        fn for_host(&self, _: &dyn std::any::Any) -> Option<Arc<dyn PlannedPartitions>> {
            let session = self.0.session.lock().unwrap().clone()?;
            let rows = values(&session, "SELECT k FROM numbers").ok()?;
            self.0.reads.fetch_add(rows.len(), Ordering::SeqCst);
            Some(Arc::new(Self(self.0.clone(), Arc::clone(&self.1))))
        }
    }

    /// Handing a table to another host runs the source's code with none of the table's locks held.
    #[test]
    fn a_source_may_read_its_table_while_it_is_rebound() {
        let session = Session::new().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let source = ReadsItself {
            numbers: Arc::new(Numbers {
                schema: Arc::clone(&schema),
                partitions: 2,
                fails: None,
                plans: Arc::default(),
            }),
            session: Arc::default(),
            reads: Arc::default(),
        };
        let reads = Arc::clone(&source.reads);
        let own = Arc::clone(&source.session);
        session
            .register_planned_source(
                "numbers",
                "numbers",
                schema,
                SourceRead::Partitions(Arc::new(source)),
                None,
            )
            .unwrap();
        *own.lock().unwrap() = Some(session.clone());
        assert_eq!(values(&session, "SELECT k FROM numbers").unwrap().len(), 4);
        let (done, is_done) = mpsc::channel();
        let rebound = session.clone();
        std::thread::spawn(move || {
            rebound.rebind_sources(&());
            done.send(()).ok();
        });
        is_done
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the source waits for its own table");
        assert_eq!(reads.load(Ordering::SeqCst), 4);
        assert_eq!(values(&session, "SELECT k FROM numbers").unwrap().len(), 4);
        // The session's catalog holds the source, so the source must not keep the session.
        own.lock().unwrap().take();
    }

    type Steps = Arc<std::sync::Mutex<Vec<std::thread::ThreadId>>>;

    fn note_thread(steps: &Steps) {
        steps.lock().unwrap().push(std::thread::current().id());
    }

    /// Endless rows; notes the thread of every step, and its own drop.
    struct Endless {
        steps: Steps,
        dropped: Arc<AtomicUsize>,
    }

    impl Iterator for Endless {
        type Item = Result<RecordBatch, KrishivError>;

        fn next(&mut self) -> Option<Self::Item> {
            note_thread(&self.steps);
            let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
            let column = Arc::new(Int32Array::from(vec![7]));
            Some(Ok(
                RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap()
            ))
        }
    }

    impl Drop for Endless {
        fn drop(&mut self) {
            note_thread(&self.steps);
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[derive(Clone)]
    struct EndlessSource {
        steps: Steps,
        dropped: Arc<AtomicUsize>,
    }

    impl PartitionedSource for EndlessSource {
        fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError> {
            Ok(Arc::new(self.clone()))
        }
    }

    impl PlannedPartitions for EndlessSource {
        fn count(&self) -> usize {
            1
        }

        fn open(&self, _partition: usize) -> Result<PartitionBatches, KrishivError> {
            note_thread(&self.steps);
            Ok(Box::new(Endless {
                steps: Arc::clone(&self.steps),
                dropped: Arc::clone(&self.dropped),
            }))
        }
    }

    /// A read that waits for a batch until its stop guard is dropped.
    struct Waiting {
        waiting: mpsc::Sender<()>,
        stopped: mpsc::Receiver<()>,
        ended: mpsc::Sender<()>,
    }

    impl Iterator for Waiting {
        type Item = Result<RecordBatch, KrishivError>;

        fn next(&mut self) -> Option<Self::Item> {
            self.waiting.send(()).ok()?;
            // The guard is the only sender: its drop ends the wait.
            assert!(self.stopped.recv().is_err());
            self.ended.send(()).ok();
            None
        }
    }

    struct WaitingSource(std::sync::Mutex<Option<(Waiting, mpsc::Sender<()>)>>);

    struct Waits(Arc<WaitingSource>);

    impl PartitionedSource for Waits {
        fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError> {
            Ok(Arc::clone(&self.0) as Arc<dyn PlannedPartitions>)
        }
    }

    impl PlannedPartitions for WaitingSource {
        fn count(&self) -> usize {
            1
        }

        fn open(&self, _partition: usize) -> Result<PartitionBatches, KrishivError> {
            unreachable!("the scan asks for a stoppable read")
        }

        fn open_stoppable(
            &self,
            _partition: usize,
        ) -> Result<(PartitionBatches, Option<ReadStop>), KrishivError> {
            let taken = self.0.lock().ok().and_then(|mut slot| slot.take());
            let Some((read, stop)) = taken else {
                unreachable!("the one partition is opened once")
            };
            Ok((Box::new(read), Some(Box::new(stop))))
        }
    }

    /// A dropped query stops a read that is waiting for its next batch.
    #[test]
    fn a_dropped_query_stops_a_read_that_waits() {
        let (waiting, is_waiting) = mpsc::channel();
        let (stop, stopped) = mpsc::channel();
        let (ended, has_ended) = mpsc::channel();
        let read = Waiting {
            waiting,
            stopped,
            ended,
        };
        let source = Arc::new(WaitingSource(std::sync::Mutex::new(Some((read, stop)))));
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let session = Session::new().unwrap();
        session
            .register_planned_source(
                "numbers",
                "numbers",
                schema,
                SourceRead::Partitions(Arc::new(Waits(source))),
                None,
            )
            .unwrap();
        let limit = std::time::Duration::from_secs(10);
        let df = block_on(session.sql("SELECT k FROM numbers")).unwrap();
        let mut query = Box::pin(df.collect());
        let mut context = Context::from_waker(Waker::noop());
        let end = std::time::Instant::now() + limit;
        while is_waiting.try_recv().is_err() {
            assert!(std::time::Instant::now() < end, "the read never started");
            assert!(query.as_mut().poll(&mut context).is_pending());
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        drop(query);
        has_ended.recv_timeout(limit).expect("the read went on");
    }

    /// A reader may hold things tied to its thread (a `sqlite3` connection): it is opened, read
    /// and dropped on one, also when a limit ends the read early.
    #[test]
    fn a_partition_is_opened_read_and_dropped_on_one_thread() {
        let steps = Steps::default();
        let dropped = Arc::new(AtomicUsize::new(0));
        let source = EndlessSource {
            steps: Arc::clone(&steps),
            dropped: Arc::clone(&dropped),
        };
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let session = Session::new().unwrap();
        session
            .register_planned_source(
                "numbers",
                "numbers",
                schema,
                SourceRead::Partitions(Arc::new(source)),
                None,
            )
            .unwrap();
        assert_eq!(
            values(&session, "SELECT k FROM numbers LIMIT 2").unwrap(),
            [7, 7]
        );
        let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while dropped.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < end {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            1,
            "the reader was not dropped"
        );
        let steps = steps.lock().unwrap();
        assert!(
            steps.len() >= 4,
            "opened, read twice, dropped: {}",
            steps.len()
        );
        assert!(steps.iter().all(|t| *t == steps[0]), "{steps:?}");
    }
}

/// Allows everything but, once revoked, `USAGE` on `System("udf")`: the right to run client code.
#[derive(Debug, Default)]
struct Revocable(std::sync::atomic::AtomicBool);

impl krishiv_session::AccessPolicy for Revocable {
    fn version(&self) -> krishiv_session::PolicyVersion {
        krishiv_session::PolicyVersion(u64::from(self.0.load(Ordering::SeqCst)))
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        securable: &'a krishiv_session::Securable,
        privilege: krishiv_session::Privilege,
    ) -> krishiv_session::BoxFuture<'a, Result<krishiv_session::AccessDecision, KrishivError>> {
        let client_code = *securable == krishiv_session::Securable::System("udf".to_owned())
            && privilege == krishiv_session::Privilege::Usage;
        let decision = if client_code && self.0.load(Ordering::SeqCst) {
            krishiv_session::AccessDecision::Deny {
                reason: "revoked".to_owned(),
            }
        } else {
            krishiv_session::AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// A source of two rows that counts its runs, with its schema.
fn counted() -> (Arc<Schema>, BatchSource, Arc<AtomicI32>) {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let runs = Arc::new(AtomicI32::new(0));
    let (s, c) = (Arc::clone(&schema), Arc::clone(&runs));
    let source: BatchSource = Arc::new(move || {
        c.fetch_add(1, Ordering::SeqCst);
        let ks = Arc::new(Int32Array::from(vec![1, 2]));
        Ok(vec![
            RecordBatch::try_new(Arc::clone(&s), vec![ks]).unwrap(),
        ])
    });
    (schema, source, runs)
}

/// The name a client's data source is held under.
fn client_source() -> String {
    PythonSourceIdentity {
        registration: "demo",
        class_digest: b"v1",
        options: &[],
        user_schema: None,
    }
    .table_name(SourceLoad::Counter(1))
}

fn revocable() -> (Arc<Revocable>, Session) {
    let policy = Arc::new(Revocable::default());
    let session = Session::builder()
        .access_policy(Arc::clone(&policy) as Arc<dyn krishiv_session::AccessPolicy>)
        .build()
        .unwrap();
    (policy, session)
}

fn run(session: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { session.sql(sql).await?.collect().await }).map(drop)
}

/// A view keeps its source after the load that made it: each read of it asks for the right to run client
/// code again, before the source or its planner runs.
#[test]
fn a_view_over_a_source_is_refused_once_the_right_is_revoked() {
    let (policy, session) = revocable();
    let (schema, source, runs) = counted();
    let src = client_source();
    let _guard = session
        .put_source_provider(&src, "demo", schema, source, None)
        .unwrap();
    let run = |sql: &str| run(&session, sql);
    run(&format!("CREATE TEMPORARY VIEW v AS SELECT k FROM {src}")).unwrap();
    run("CREATE GLOBAL TEMPORARY VIEW gv AS SELECT k FROM v").unwrap();
    let frame = block_on(session.sql(&format!("SELECT k FROM {src}"))).unwrap();
    block_on(frame.create_temp_view("of_frame")).unwrap();
    run("CREATE TABLE plain (k INT) USING parquet").unwrap();
    let held = block_on(session.sql("SELECT k FROM v")).unwrap();
    block_on(held.collect()).unwrap();
    assert_eq!(count(&session, "SELECT count(*) FROM v"), 2);
    // The use is in the analysis: no check of its privileges takes the query for a plain read.
    let analysis = block_on(session.analyze("SELECT k FROM v")).unwrap();
    assert!(analysis.info.securables.iter().any(|used| {
        used.securable == krishiv_session::Securable::System("udf".to_owned())
            && used.privilege == krishiv_session::Privilege::Usage
    }));
    assert!(analysis.check_read_only().is_err());
    let before = runs.load(Ordering::SeqCst);
    assert!(before > 0);

    policy.0.store(true, Ordering::SeqCst);
    let by_name = format!("SELECT * FROM {src}");
    for sql in [
        by_name.as_str(),
        "SELECT * FROM v",
        "SELECT * FROM of_frame",
        "SELECT * FROM global_temp.gv WHERE k = 1",
        "SELECT 1 WHERE EXISTS (SELECT * FROM v)",
        "INSERT INTO plain SELECT * FROM v",
        "CREATE TABLE copied USING parquet AS SELECT * FROM v",
        "CACHE TABLE cached AS SELECT * FROM v",
    ] {
        let e = run(sql).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{sql}: {e}"
        );
    }
    let _ = run("EXPLAIN SELECT * FROM v WHERE k = 1");
    let e = block_on(held.collect()).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_INSUFFICIENT_PERMISSIONS");
    assert_eq!(
        runs.load(Ordering::SeqCst),
        before,
        "no refused read ran the source"
    );
    // Reads without client code go on.
    assert_eq!(count(&session, "SELECT count(*) FROM plain"), 0);

    policy.0.store(false, Ordering::SeqCst);
    assert_eq!(count(&session, "SELECT count(*) FROM v"), 2);
}

/// User code does not come along into a read-only copy. A view made from a DataFrame keeps its source in the
/// copy, and is refused there though the session itself may run it; one of SQL text does not find its source.
#[test]
fn a_read_only_copy_never_runs_a_clients_source() {
    let (_policy, session) = revocable();
    let (schema, source, runs) = counted();
    let src = client_source();
    let _guard = session
        .put_source_provider(&src, "demo", schema, source, None)
        .unwrap();
    let select = format!("SELECT k FROM {src}");
    run(
        &session,
        &format!("CREATE TEMPORARY VIEW of_text AS {select}"),
    )
    .unwrap();
    let frame = block_on(session.sql(&select)).unwrap();
    block_on(frame.create_temp_view("v")).unwrap();
    block_on(frame.create_global_temp_view("gv")).unwrap();
    for view in ["of_text", "v", "global_temp.gv"] {
        assert_eq!(count(&session, &format!("SELECT count(*) FROM {view}")), 2);
    }
    let before = runs.load(Ordering::SeqCst);
    let copy = session.clone_read_only().unwrap();
    for (sql, class) in [
        // What a read-only session answers for a privilege that is no read.
        ("SELECT * FROM v", "KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
        (
            "SELECT * FROM global_temp.gv",
            "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
        ),
        (
            "SELECT 1 WHERE EXISTS (SELECT * FROM v)",
            "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
        ),
        ("SELECT * FROM of_text", "TABLE_OR_VIEW_NOT_FOUND"),
    ] {
        let e = run(&copy, sql).unwrap_err();
        assert_eq!(e.error_class().name(), class, "{sql}: {e}");
    }
    assert_eq!(runs.load(Ordering::SeqCst), before);
}

/// The embedder's own source is no client code: it needs no right, and a read-only copy reads it by name
/// and through a view.
#[test]
fn an_embedders_source_needs_no_right_to_run_client_code() {
    let (policy, session) = revocable();
    policy.0.store(true, Ordering::SeqCst);
    let (schema, source, _) = counted();
    session
        .register_batch_source("src", "src", schema, source)
        .unwrap();
    run(&session, "CREATE TEMPORARY VIEW v AS SELECT k FROM src").unwrap();
    let copy = session.clone_read_only().unwrap();
    for session in [&session, &copy] {
        for sql in ["SELECT count(*) FROM src", "SELECT count(*) FROM v"] {
            assert_eq!(count(session, sql), 2, "{sql}");
            block_on(session.analyze(sql))
                .unwrap()
                .check_read_only()
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }
}
