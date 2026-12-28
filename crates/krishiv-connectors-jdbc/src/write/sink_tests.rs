// SPDX-License-Identifier: Apache-2.0
//! The sink against the scripted server: when it connects, commits, rolls back and stops.

use std::sync::atomic::AtomicUsize;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use krishiv_common::error::ErrorClass;
use krishiv_exec::testing::standalone_task_context;
use krishiv_kernels::datetime::resolve_zone;

use super::*;
use crate::dialect::ColumnType;
use crate::write::scripted::{Answer, Log, Script, session};

/// Answers each dial with a new scripted server.
struct Scripts {
    script: Script,
    logs: Mutex<Vec<Log>>,
    dials: AtomicUsize,
    cancels: Arc<AtomicUsize>,
    refuse: bool,
}

impl Dial for Scripts {
    fn dial(
        &self,
        _memory: Reservation,
    ) -> BoxFuture<'_, std::result::Result<Dialled, ConnectError>> {
        Box::pin(async move {
            self.dials.fetch_add(1, Ordering::AcqRel);
            if self.refuse {
                return Err(ConnectError::NoTls);
            }
            let (client, connection, log) = session(self.script).await;
            self.logs.lock().unwrap().push(log);
            let cancels = Arc::clone(&self.cancels);
            Ok(Dialled {
                client,
                link: Box::pin(connection),
                cancel: Arc::new(move || {
                    cancels.fetch_add(1, Ordering::AcqRel);
                    Box::pin(async {})
                }),
            })
        })
    }
}

impl Scripts {
    fn new(script: Script, refuse: bool) -> Arc<Self> {
        Arc::new(Self {
            script,
            logs: Mutex::default(),
            dials: AtomicUsize::new(0),
            cancels: Arc::default(),
            refuse,
        })
    }

    /// The last statement each connection ran.
    fn last(&self) -> Vec<String> {
        let logs = self.logs.lock().unwrap();
        logs.iter()
            .filter_map(|log| log.lock().unwrap().last().cloned())
            .collect()
    }
}

fn sink_of(dial: &Arc<Scripts>) -> JdbcSink {
    JdbcSink::new(Job {
        dial: Arc::clone(dial) as Arc<dyn Dial>,
        insert: Arc::new(Insert {
            dialect: crate::dialect::of("jdbc:postgresql:").unwrap(),
            table: "t".to_owned(),
            names: vec!["a".to_owned()],
            types: vec![Some(ColumnType::Int)],
            batch_size: 10,
        }),
        isolation: Isolation::ReadCommitted,
        zone: resolve_zone("UTC").unwrap(),
        zone_name: "UTC".to_owned(),
        line: SparkLine::V4,
        timeout: None,
        patience: Duration::from_secs(1),
        place: "postgresql://db:5432/shop".to_owned(),
        write_id: "w1".to_owned(),
    })
}

fn rows(values: &[i32]) -> Batch {
    let array: ArrayRef = Arc::new(Int32Array::from(values.to_vec()));
    Batch::new(RecordBatch::try_from_iter([("a", array)]).unwrap())
}

/// Runs the sink as the drivers do, one driver per element of `drivers`.
async fn run(sink: &JdbcSink, drivers: Vec<Vec<Batch>>) -> Result<()> {
    let ctx = standalone_task_context()?;
    let global = sink.global_state(&ctx)?;
    for batches in drivers {
        let mut local = sink.local_state(&ctx, &global)?;
        for batch in batches {
            match sink.sink(batch, &mut local, &global)? {
                SinkStatus::Blocked(work) => work.await,
                SinkStatus::NeedMoreInput => {}
                other => panic!("unexpected status {other:?}"),
            }
        }
        sink.combine(local, &global)?;
    }
    sink.finalize(&global, &ctx).await
}

#[tokio::test]
async fn each_driver_commits_its_own_transaction() {
    let dial = Scripts::new(&[], false);
    let sink = sink_of(&dial);
    run(&sink, vec![vec![rows(&[1]), rows(&[2])], vec![rows(&[3])]])
        .await
        .unwrap();
    assert_eq!(dial.last(), ["COMMIT", "COMMIT"]);
    assert_eq!(sink.committed(), 3);
    assert_eq!(dial.cancels.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn a_driver_without_rows_opens_no_connection() {
    let dial = Scripts::new(&[], false);
    let sink = sink_of(&dial);
    run(&sink, vec![vec![], vec![rows(&[])]]).await.unwrap();
    assert_eq!(dial.dials.load(Ordering::Acquire), 0);
    assert_eq!(sink.committed(), 0);
}

#[tokio::test]
async fn a_refused_insert_rolls_back_and_fails_the_query() {
    let dial = Scripts::new(&[("INSERT", Answer::Refuse("23505"))], false);
    let sink = sink_of(&dial);
    let error = run(&sink, vec![vec![rows(&[1])]]).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::FailedJdbcUnclassified);
    assert_eq!(dial.last(), ["ROLLBACK"]);
    assert_eq!(sink.committed(), 0);
}

#[tokio::test]
async fn a_failed_connection_names_the_server_and_why() {
    let dial = Scripts::new(&[], true);
    let sink = sink_of(&dial);
    let error = run(&sink, vec![vec![rows(&[1])]]).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::FailedJdbcConnection);
    assert!(error.to_string().contains("postgresql://db:5432/shop"));
    let cause = error.cause().unwrap().to_string();
    assert!(cause.contains("does not offer TLS"), "{cause}");
}

#[tokio::test]
async fn a_lost_commit_is_unknown() {
    let dial = Scripts::new(&[("COMMIT", Answer::HangUp)], false);
    let sink = sink_of(&dial);
    let error = run(&sink, vec![vec![rows(&[1])]]).await.unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivWriteCommitStateUnknown
    );
    let text = error.to_string();
    assert!(text.contains("w1") && text.contains('t'), "{text}");
    assert_eq!(sink.committed(), 0);
}

/// Another writer may wait for a lock this one holds, so its commit cannot wait for that writer.
#[tokio::test]
async fn a_partition_commits_when_its_input_ends() {
    let dial = Scripts::new(&[], false);
    let sink = sink_of(&dial);
    let ctx = standalone_task_context().unwrap();
    let global = sink.global_state(&ctx).unwrap();
    let mut first = sink.local_state(&ctx, &global).unwrap();
    let mut second = sink.local_state(&ctx, &global).unwrap();
    for (local, value) in [(&mut first, 1), (&mut second, 2)] {
        let SinkStatus::Blocked(work) = sink.sink(rows(&[value]), local, &global).unwrap() else {
            panic!("the first batch waits for the server");
        };
        work.await;
    }
    sink.combine(first, &global).unwrap();
    until(|| sink.committed() == 1).await;
    sink.combine(second, &global).unwrap();
    sink.finalize(&global, &ctx).await.unwrap();
    assert_eq!(sink.committed(), 2);
}

#[tokio::test]
async fn a_query_cancelled_before_the_end_of_input_commits_nothing() {
    let dial = Scripts::new(&[], false);
    let sink = sink_of(&dial);
    let ctx = standalone_task_context().unwrap();
    let global = sink.global_state(&ctx).unwrap();
    let mut local = sink.local_state(&ctx, &global).unwrap();
    let SinkStatus::Blocked(work) = sink.sink(rows(&[1]), &mut local, &global).unwrap() else {
        panic!("the first batch waits for the server");
    };
    work.await;
    ctx.query().cancel();
    sink.combine(local, &global).unwrap_err();
    assert!(!dial.last().contains(&"COMMIT".to_owned()));
    assert_eq!(sink.committed(), 0);
}

/// Waits for `ready`, which another task makes true.
async fn until(ready: impl Fn() -> bool) {
    let wait = async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), wait)
        .await
        .unwrap();
}

#[tokio::test]
async fn cancelling_during_a_statement_asks_the_server_to_stop_it() {
    let dial = Scripts::new(&[("INSERT", Answer::Stall)], false);
    let sink = sink_of(&dial);
    let ctx = standalone_task_context().unwrap();
    let global = sink.global_state(&ctx).unwrap();
    let mut local = sink.local_state(&ctx, &global).unwrap();
    let SinkStatus::Blocked(work) = sink.sink(rows(&[1]), &mut local, &global).unwrap() else {
        panic!("the first batch waits for the server");
    };
    let sent = || dial.last().iter().any(|last| last.contains("INSERT"));
    tokio::select! {
        () = work => panic!("the server never answers"),
        () = until(sent) => {}
    }
    until(|| dial.cancels.load(Ordering::Acquire) == 1).await;
}
