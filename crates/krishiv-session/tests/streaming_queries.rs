// SPDX-License-Identifier: Apache-2.0
//! Streaming queries started through `writeStream` (feature `streaming`, DS-2b), from the source to
//! the rows a batch query then reads.
#![cfg(test)]

use std::time::Duration;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{DataFrame, ForeachWriter, Session};

/// Five rows an epoch: `value` 0, 1, 2 and so on, one timestamp for each epoch.
fn ticks(s: &Session) -> DataFrame {
    s.read_stream()
        .format("rate-micro-batch")
        .option("rowsPerBatch", "5")
        .load()
        .unwrap()
}

/// The table `name` once it has at least `rows` rows.
async fn filled(s: &Session, name: &str, rows: u64) -> Result<(), KrishivError> {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while s
        .sql(&format!("SELECT * FROM {name}"))
        .await?
        .count()
        .await?
        < rows
    {
        assert!(std::time::Instant::now() < deadline, "no {rows} rows");
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

#[test]
fn a_memory_query_filters_projects_and_can_be_read_while_it_runs() {
    let s = Session::new().unwrap();
    block_on(async {
        let query = ticks(&s)
            .select_expr(["value", "value * 10 AS ten"])?
            .filter_expr("value % 2 = 0")?
            .write_stream()
            .format("memory")
            .query_name("evens")
            .start()
            .await?;
        assert_eq!(query.name(), Some("evens"));
        assert_eq!(s.streams().active().len(), 1);
        filled(&s, "evens", 6).await?;
        query.stop().await?;
        assert!(!query.is_active());
        assert!(query.exception().is_none());
        // Every even value once and in no gap: nothing is lost or written twice.
        let wrong = s
            .sql(
                "SELECT count(*) = count(DISTINCT value) AND max(value) = 2 * (count(*) - 1) \
                  AND min(value) = 0 AND bool_and(ten = value * 10) AS good FROM evens",
            )
            .await?
            .filter_expr("NOT good")?
            .count()
            .await?;
        assert_eq!(wrong, 0);
        Ok::<_, KrishivError>(())
    })
    .unwrap();
}

#[test]
fn a_query_without_filter_or_projection_runs() {
    let s = Session::new().unwrap();
    block_on(async {
        let writer = ticks(&s).write_stream().format("memory");
        let query = writer.query_name("all_ticks").start().await?;
        filled(&s, "all_ticks", 5).await?;
        query.stop().await
    })
    .unwrap();
}

#[test]
fn a_filter_that_is_always_false_runs_as_a_stream_without_rows() {
    let s = Session::new().unwrap();
    block_on(async {
        let writer = ticks(&s).filter_expr("false")?.write_stream();
        let query = writer
            .format("memory")
            .query_name("no_rows")
            .start()
            .await?;
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while query.last_progress().is_none_or(|p| p.batch_id < 2) {
            assert!(query.is_active(), "{:?}", query.exception());
            assert!(std::time::Instant::now() < deadline, "no third epoch");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(s.sql("SELECT * FROM no_rows").await?.count().await?, 0);
        query.stop().await
    })
    .unwrap();
}

#[test]
fn two_queries_of_a_session_run_at_once_and_stop_alone() {
    let s = Session::new().unwrap();
    block_on(async {
        let start = |name: &str| {
            let writer = ticks(&s).write_stream().format("memory");
            writer.query_name(name).start()
        };
        let (first, second) = (start("one").await?, start("two").await?);
        assert_eq!(s.streams().active().len(), 2);
        filled(&s, "one", 5).await?;
        filled(&s, "two", 5).await?;
        first.stop().await?;
        assert!(second.is_active());
        // The other query still writes.
        let rows = s.sql("SELECT * FROM two").await?.count().await?;
        filled(&s, "two", rows + 5).await?;
        second.stop().await
    })
    .unwrap();
}

#[test]
fn a_name_in_use_is_refused_and_the_first_query_goes_on() {
    let s = Session::new().unwrap();
    block_on(async {
        let start = || {
            let writer = ticks(&s).write_stream().format("memory");
            writer.query_name("twice").start()
        };
        let first = start().await?;
        let e = start().await.unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_STREAM_QUERY_NAME_ACTIVE");
        assert!(first.is_active());
        filled(&s, "twice", 5).await?;
        first.stop().await
    })
    .unwrap();
}

#[test]
fn a_checkpoint_location_is_refused_and_starts_nothing() {
    let s = Session::new().unwrap();
    block_on(async {
        let writer = ticks(&s).write_stream().format("noop");
        let started = writer
            .option("checkpointLocation", "/nonexistent/c")
            .start();
        let e = started.await.unwrap_err();
        assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
        assert!(s.streams().active().is_empty());
    });
}

#[test]
fn foreach_batch_gets_each_batch_once_as_a_frame_of_the_session() {
    let s = Session::new().unwrap();
    let (tell, told) = std::sync::mpsc::channel();
    block_on(async {
        let query = ticks(&s)
            .write_stream()
            .foreach_batch(move |batch, id| {
                // A batch query on the engine's executor, from inside the function.
                let rows = block_on(batch.filter_expr("value % 5 = 0")?.count())?;
                let _ = tell.send((id, rows, block_on(batch.count())?));
                Ok(())
            })
            .start()
            .await?;
        for id in 0..3 {
            let got = told.recv_timeout(Duration::from_secs(60)).unwrap();
            assert_eq!(got, (id, 1, 5));
        }
        query.stop().await
    })
    .unwrap();
}

#[test]
fn an_error_of_the_batch_function_ends_the_query() {
    let s = Session::new().unwrap();
    block_on(async {
        let writer = ticks(&s).write_stream().foreach_batch(|batch, _| {
            batch.filter_expr("no_such_column = 1").map(drop)?;
            block_on(batch.select_expr(["no_such_column"])?.collect()).map(drop)
        });
        let query = writer.start().await?;
        let e = query.await_termination().await.unwrap_err();
        assert_eq!(e.error_class().name(), "STREAM_FAILED");
        assert!(e.to_string().contains("no_such_column"), "{e}");
        assert!(!query.is_active());
        Ok::<_, KrishivError>(())
    })
    .unwrap();
}

#[test]
fn a_foreach_batch_query_does_not_keep_its_session() {
    let s = Session::new().unwrap();
    let query = block_on(
        ticks(&s)
            .write_stream()
            .foreach_batch(|_, _| Ok(()))
            .start(),
    )
    .unwrap();
    assert!(query.is_active());
    drop(s);
    assert!(!query.is_active());
}

struct Rows(std::sync::mpsc::Sender<u64>);

impl ForeachWriter for Rows {
    fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
        Ok(true)
    }

    fn process(&mut self, _batch: &arrow_array::RecordBatch, row: usize) -> Result<(), String> {
        self.0.send(row as u64).map_err(|e| e.to_string())
    }

    fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
        Ok(())
    }
}

#[test]
fn foreach_gets_every_row() {
    let s = Session::new().unwrap();
    let (tell, told) = std::sync::mpsc::channel();
    block_on(async {
        let writer = ticks(&s).write_stream();
        let query = writer.foreach(move || Rows(tell.clone())).start().await?;
        for row in 0..5 {
            assert_eq!(told.recv_timeout(Duration::from_secs(60)).unwrap(), row);
        }
        query.stop().await
    })
    .unwrap();
}
