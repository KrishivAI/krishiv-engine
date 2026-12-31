// SPDX-License-Identifier: Apache-2.0
//! Streaming queries started through `writeStream` (feature `streaming`, DS-2b), from the source to
//! the rows a batch query then reads.
#![cfg(test)]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_connector_sdk::{
    BoxFuture, Connector, ConnectorError, ConnectorVersion, OpenRequest, ReadLimit, ReadUnit,
    SourceOffset, SplitEvent, SplitId, SplitReader, StreamContext, StreamSource, Table,
};
use krishiv_session::auth::{Role, RolePolicy};
use krishiv_session::stream::StreamingQuery;
use krishiv_session::{
    AccessDecision, AccessPolicy, DataFrame, EngineRuntime, ForeachWriter, PathPrefixPolicy,
    PolicyVersion, Principal, PrincipalKind, Privilege, Securable, Session,
};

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

/// A started query over [`ticks`] with its checkpoint in `at`, telling of each batch its id, whether
/// it holds its epoch's first value, and its row count.
async fn told(
    s: &Session,
    at: &str,
) -> Result<(StreamingQuery, Receiver<(u64, bool, u64)>), KrishivError> {
    let (tell, told) = std::sync::mpsc::channel();
    let query = ticks(s)
        .write_stream()
        .option("checkpointLocation", at)
        .foreach_batch(move |batch, id| {
            let rows = block_on(batch.count())?;
            let first = format!("value = {}", id * 5);
            let found = block_on(batch.filter_expr(&first)?.count())?;
            let _ = tell.send((id, found == 1, rows));
            Ok(())
        })
        .start()
        .await?;
    Ok((query, told))
}

/// The ids of the next `n` batches; each must hold the five rows of its epoch.
fn batches(told: &Receiver<(u64, bool, u64)>, n: usize) -> Vec<u64> {
    (0..n)
        .map(|_| {
            let (id, own, rows) = told.recv_timeout(Duration::from_secs(60)).unwrap();
            assert_eq!((own, rows), (true, 5), "batch {id}");
            id
        })
        .collect()
}

/// The session a server makes for an administrator who may touch the files below `root` only.
fn confined(root: &Path) -> Session {
    let pairs = [("krishiv.io.local.allowedRoots", root.to_str().unwrap())];
    let config = Config::from_pairs(pairs).unwrap().0;
    let roles = RolePolicy::new(Some(Role::Admin), Role::Admin, PolicyVersion(1));
    let policy = PathPrefixPolicy::from_config(&config, Arc::new(roles)).unwrap();
    Session::builder()
        .principal(Principal::new("p", PrincipalKind::User))
        .access_policy(Arc::new(policy))
        .build()
        .unwrap()
}

#[test]
fn a_restart_from_a_checkpoint_location_goes_on_as_the_same_query() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().join("checkpoint");
    let at = at.to_str().unwrap();
    block_on(async {
        let s = Session::new()?;
        let (first, batches_of_first) = told(&s, at).await?;
        assert_eq!(batches(&batches_of_first, 3), [0, 1, 2]);
        first.stop().await?;
        let last = batches_of_first.try_iter().last().map_or(2, |b| b.0);
        drop(s);

        let s = Session::new()?;
        let (second, batches_of_second) = told(&s, at).await?;
        assert_eq!(second.id(), first.id());
        assert_ne!(second.run_id(), first.run_id());
        let ids = batches(&batches_of_second, 3);
        // A batch written but not committed before the stop comes again, with its own id and rows.
        assert!(ids[0] == last || ids[0] == last + 1, "{last} then {ids:?}");
        assert_eq!(ids, [ids[0], ids[0] + 1, ids[0] + 2]);
        second.stop().await
    })
    .unwrap();
}

#[test]
fn a_second_start_of_a_location_stops_the_run_of_another_session() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().to_str().unwrap();
    block_on(async {
        let (one, two) = (Session::new()?, Session::new()?);
        let (first, batches_of_first) = told(&one, at).await?;
        batches(&batches_of_first, 1);
        two.conf()
            .set("spark.sql.streaming.stopActiveRunOnRestart", "false")?;
        let e = told(&two, at).await.err().unwrap();
        assert_eq!(e.error_class().name(), "KRISHIV_STREAM_QUERY_ID_ACTIVE");
        assert!(first.is_active());

        two.conf()
            .set("spark.sql.streaming.stopActiveRunOnRestart", "true")?;
        let (second, batches_of_second) = told(&two, at).await?;
        assert!(!first.is_active());
        assert_eq!(second.id(), first.id());
        batches(&batches_of_second, 1);
        second.stop().await
    })
    .unwrap();
}

#[test]
fn a_configured_location_has_a_folder_for_each_query() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let folders = || std::fs::read_dir(dir.path()).unwrap().count();
    block_on(async {
        s.conf().set(
            "spark.sql.streaming.checkpointLocation",
            dir.path().to_str().unwrap(),
        )?;
        let writer = || ticks(&s).write_stream().format("noop");
        let named = writer().query_name("mine").start().await?;
        assert!(dir.path().join("mine/metadata").is_file());
        assert_eq!(folders(), 1);
        // A random folder for a query without a name, so two of them are two queries.
        let (a, b) = (writer().start().await?, writer().start().await?);
        assert_eq!(folders(), 3);
        assert_ne!(a.id(), b.id());
        for query in [named, a, b] {
            query.stop().await?;
        }
        Ok::<_, KrishivError>(())
    })
    .unwrap();
}

/// Spark's rule: the rows of an append were in the memory of the earlier run.
#[test]
fn a_memory_query_does_not_go_on_from_a_location() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().to_str().unwrap();
    let s = Session::new().unwrap();
    block_on(async {
        let writer = |name| {
            let writer = ticks(&s).write_stream().format("memory");
            writer.query_name(name).option("checkpointLocation", at)
        };
        let first = writer("one").start().await?;
        filled(&s, "one", 5).await?;
        let e = writer("two").start().await.err().unwrap();
        assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_1299");
        assert!(e.to_string().contains(&format!("{at}/offsets")), "{e}");
        // The refused start leaves the running query of the same checkpoint alone.
        assert!(first.is_active());
        first.stop().await
    })
    .unwrap();
}

#[test]
fn a_location_outside_the_allowed_roots_is_refused_and_not_created() {
    let dir = tempfile::tempdir().unwrap();
    let (allowed, other) = (dir.path().join("allowed"), dir.path().join("other"));
    std::fs::create_dir(&allowed).unwrap();
    let s = confined(&allowed);
    block_on(async {
        let start = |at: std::path::PathBuf| {
            let writer = ticks(&s).write_stream().format("noop");
            writer
                .option("checkpointLocation", at.to_str().unwrap())
                .start()
        };
        for at in [other.clone(), allowed.join("../other")] {
            let e = start(at).await.err().unwrap();
            assert_eq!(e.error_class().name(), "KRISHIV_INSUFFICIENT_PERMISSIONS");
            assert_eq!(e.sql_state(), Some("42501"));
        }
        assert!(!other.exists());
        assert!(s.streams().active().is_empty());
        let query = start(allowed.join("c")).await?;
        assert!(allowed.join("c/metadata").is_file());
        query.stop().await
    })
    .unwrap();
}

#[test]
fn a_location_with_credentials_is_refused_without_showing_them() {
    let s = Session::new().unwrap();
    block_on(async {
        let writer = ticks(&s).write_stream().format("noop");
        let writer = writer.option("checkpointLocation", "s3://someone:hunter2@bucket/c");
        let e = writer.start().await.err().unwrap();
        assert!(!format!("{e} {e:?}").contains("hunter2"), "{e}");
        assert!(s.streams().active().is_empty());
    });
}

/// Allows everything until `closed`, then no path.
#[derive(Debug, Default)]
struct Paths {
    closed: AtomicBool,
}

impl AccessPolicy for Paths {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1 + u64::from(self.closed.load(Ordering::SeqCst)))
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let closed = self.closed.load(Ordering::SeqCst);
        let decision = if closed && matches!(securable, Securable::Path(_)) {
            AccessDecision::Deny {
                reason: "closed".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

#[test]
fn a_query_that_loses_its_checkpoint_folder_ends_with_the_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let policy = Arc::new(Paths::default());
    let s = Session::builder()
        .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
        .build()
        .unwrap();
    block_on(async {
        let (query, batches_of_query) = told(&s, dir.path().to_str().unwrap()).await?;
        batches(&batches_of_query, 1);
        policy.closed.store(true, Ordering::SeqCst);
        let e = query.await_termination().await.unwrap_err();
        // The denial names the privilege and the folder, never the policy's reason.
        let text = e.to_string();
        assert!(text.contains("lacks the MODIFY privilege on path"), "{e}");
        assert!(!text.contains("closed"), "{e}");
        assert!(!query.is_active());
        Ok::<_, KrishivError>(())
    })
    .unwrap();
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

/// Stops and waits for its own query from inside `process`.
struct StopsItself {
    query: Arc<OnceLock<StreamingQuery>>,
    tell: std::sync::mpsc::Sender<(String, bool)>,
}

impl ForeachWriter for StopsItself {
    fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
        Ok(true)
    }

    fn process(&mut self, _batch: &arrow_array::RecordBatch, _row: usize) -> Result<(), String> {
        let query = self.query.wait();
        let refused = block_on(query.await_termination()).unwrap_err();
        let stopped = block_on(query.stop()).is_ok();
        let _ = self.tell.send((refused.to_string(), stopped));
        Ok(())
    }

    fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
        Ok(())
    }
}

/// The end of the query waits for the writer, so the writer must not wait for the end.
#[test]
fn a_foreach_writer_can_stop_its_own_query() {
    let s = Session::new().unwrap();
    let (tell, told) = std::sync::mpsc::channel();
    let own = Arc::new(OnceLock::new());
    let query = {
        let own = Arc::clone(&own);
        let writer = ticks(&s).write_stream().foreach(move || StopsItself {
            query: Arc::clone(&own),
            tell: tell.clone(),
        });
        block_on(writer.start()).unwrap()
    };
    assert!(own.set(query.clone()).is_ok());
    let (refused, stopped) = told.recv_timeout(Duration::from_secs(60)).unwrap();
    assert!(
        refused.contains("KRISHIV_STREAM_WAIT_ON_OWN_THREAD"),
        "{refused}"
    );
    assert!(stopped);
    block_on(query.await_termination()).unwrap();
}

/// Stops and waits for its own query when it is dropped.
struct StopsOnDrop {
    query: Arc<OnceLock<StreamingQuery>>,
    row: std::sync::mpsc::Sender<()>,
    tell: std::sync::mpsc::Sender<(String, bool)>,
}

impl ForeachWriter for StopsOnDrop {
    fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
        Ok(true)
    }

    fn process(&mut self, _batch: &arrow_array::RecordBatch, _row: usize) -> Result<(), String> {
        let _ = self.row.send(());
        Ok(())
    }

    fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
        Ok(())
    }
}

impl Drop for StopsOnDrop {
    fn drop(&mut self) {
        let query = self.query.wait();
        let stopped = block_on(query.stop()).is_ok();
        let waited = block_on(query.await_termination());
        let refused = waited.err().map(|e| e.to_string()).unwrap_or_default();
        let _ = self.tell.send((refused, stopped));
    }
}

/// The end of the query waits for the writer to be dropped too. A writer lives as long as its query, so the query is
/// stopped from outside.
#[test]
fn a_foreach_writer_can_stop_its_own_query_when_it_is_dropped() {
    let s = Session::new().unwrap();
    let (tell, told) = std::sync::mpsc::channel();
    let (row, rows) = std::sync::mpsc::channel();
    let own = Arc::new(OnceLock::new());
    let query = {
        let own = Arc::clone(&own);
        let writer = ticks(&s).write_stream().foreach(move || StopsOnDrop {
            query: Arc::clone(&own),
            row: row.clone(),
            tell: tell.clone(),
        });
        block_on(writer.start()).unwrap()
    };
    assert!(own.set(query.clone()).is_ok());
    rows.recv_timeout(Duration::from_secs(60)).unwrap();
    let stop = {
        let query = query.clone();
        std::thread::spawn(move || block_on(query.stop()))
    };
    let (refused, stopped) = told.recv_timeout(Duration::from_secs(60)).unwrap();
    assert!(
        refused.contains("KRISHIV_STREAM_WAIT_ON_OWN_THREAD"),
        "{refused}"
    );
    assert!(stopped);
    stop.join().unwrap().unwrap();
    block_on(query.await_termination()).unwrap();
}

#[test]
fn a_rate_query_runs() {
    let s = Session::new().unwrap();
    block_on(async {
        let ticks = s.read_stream().format("rate").option("rowsPerSecond", "50");
        let writer = ticks.load()?.write_stream().format("memory");
        let query = writer.query_name("rated").start().await?;
        filled(&s, "rated", 5).await?;
        query.stop().await
    })
    .unwrap();
}

/// A socket stream of `port` on this machine.
fn lines(s: &Session, port: u16) -> DataFrame {
    s.read_stream()
        .format("socket")
        .option("host", "127.0.0.1")
        .option("port", &port.to_string())
        .load()
        .unwrap()
}

#[test]
fn a_socket_query_reads_the_lines_of_a_server() {
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = server.local_addr().unwrap().port();
    // The connection stays open until the test ends: a closed one is the end of the source.
    let (done, wait) = std::sync::mpsc::channel::<()>();
    let served = std::thread::spawn(move || {
        let (mut client, _) = server.accept().unwrap();
        std::io::Write::write_all(&mut client, b"a\nb\nc\n").unwrap();
        let _ = wait.recv();
    });
    let s = Session::new().unwrap();
    block_on(async {
        let writer = lines(&s, port).write_stream().format("memory");
        let query = writer.query_name("heard").start().await?;
        filled(&s, "heard", 3).await?;
        let abc = "SELECT * FROM heard WHERE value IN ('a', 'b', 'c')";
        assert_eq!(s.sql(abc).await?.count().await?, 3);
        query.stop().await
    })
    .unwrap();
    drop(done);
    served.join().unwrap();
}

#[test]
fn a_socket_query_is_refused_where_an_egress_policy_is_enforced() {
    let runtime = EngineRuntime::builder()
        .config("krishiv.io.egress.privateAddresses", "deny")
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    let writer = lines(&s, 1).write_stream().format("noop");
    let refused = block_on(writer.start()).unwrap_err();
    assert_eq!(refused.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(
        refused.to_string().contains("krishiv.io.egress"),
        "{refused}"
    );
    assert!(s.streams().active().is_empty());
}

#[test]
fn a_socket_stream_checks_its_options_and_schema_at_load() {
    let s = Session::new().unwrap();
    let class = |reader: krishiv_session::DataStreamReader| {
        reader.load().unwrap_err().error_class().name().to_owned()
    };
    let socket = || s.read_stream().format("socket");
    assert_eq!(class(socket()), "_LEGACY_ERROR_TEMP_1295");
    let hosted = || socket().option("host", "localhost");
    assert_eq!(class(hosted()), "_LEGACY_ERROR_TEMP_1296");
    let full = || hosted().option("port", "9999");
    let bad = full().option("includeTimestamp", "maybe");
    assert_eq!(class(bad), "_LEGACY_ERROR_TEMP_1297");
    // The schema is refused before the options are looked at.
    let schema = socket().schema_ddl("a INT").unwrap();
    assert_eq!(class(schema), "_LEGACY_ERROR_TEMP_2242");
    let stamped = full().option("includeTimestamp", "true").load().unwrap();
    let schema = block_on(stamped.schema()).unwrap();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name()).collect();
    assert_eq!(names, ["value", "timestamp"]);
}

/// Whether each `open_stream` of [`Three`] was handed a user schema.
static THREE_OPENED_WITH_SCHEMA: Mutex<Vec<bool>> = Mutex::new(Vec::new());

/// An outside connector that streams `id = 0, 1, 2` from one split.
#[derive(Debug)]
struct Three;

#[derive(Debug)]
struct ThreeReader(Option<RecordBatch>, SourceOffset);

fn id_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn at(rows: u8) -> SourceOffset {
    SourceOffset::new(1, &[rows])
}

impl Connector for Three {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("three")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        _: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        Box::pin(async { Err(ConnectorError::unsupported("batch reads")) })
    }
    fn open_stream<'a>(
        &'a self,
        req: &'a OpenRequest,
        cx: StreamContext,
    ) -> BoxFuture<'a, Result<Arc<dyn StreamSource>, ConnectorError>> {
        if let Ok(mut opened) = THREE_OPENED_WITH_SCHEMA.lock() {
            opened.push(req.user_schema.is_some());
        }
        Box::pin(async { Ok(Arc::new(ThreeSource(cx, None)) as Arc<dyn StreamSource>) })
    }
}

/// Keeps the context it was opened with and uses it on each read, as a connector that connects
/// on its first read does.
#[derive(Debug)]
struct ThreeSource(StreamContext, Option<Arc<SlowJob>>);

impl StreamSource for ThreeSource {
    fn schema(&self) -> SchemaRef {
        id_schema()
    }
    fn replayable(&self) -> bool {
        true
    }
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>, ConnectorError>> {
        Box::pin(async { Ok(vec![SplitId::new("s")]) })
    }
    fn initial_offset(
        &self,
        _: SplitId,
        _: bool,
    ) -> BoxFuture<'_, Result<SourceOffset, ConnectorError>> {
        Box::pin(async { Ok(at(0)) })
    }
    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        _: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>, ConnectorError>> {
        Box::pin(async { Ok(start.keys().map(|s| (s.clone(), at(3))).collect()) })
    }
    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        _: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>, ConnectorError>> {
        Box::pin(async move { Ok(vec![ReadUnit::new(split, 0, 1, &from.bytes)]) })
    }
    fn reader(
        &self,
        unit: ReadUnit,
    ) -> BoxFuture<'_, Result<Box<dyn SplitReader>, ConnectorError>> {
        Box::pin(async move {
            let job = self.1.clone();
            self.0
                .spawn_blocking(move || {
                    if let Some(job) = job {
                        job.started.store(true, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(500));
                        job.ended.store(true, Ordering::SeqCst);
                    }
                })
                .await?;
            let _lease = self.0.reserve(1)?;
            let from = i64::from(unit.descriptor.first().copied().unwrap_or(0));
            let ids = Int64Array::from_iter_values(from..3);
            let rows = RecordBatch::try_new(id_schema(), vec![Arc::new(ids)])
                .map_err(|e| ConnectorError::unsupported(e.to_string()))?;
            let rows = (rows.num_rows() > 0).then_some(rows);
            Ok(Box::new(ThreeReader(rows, at(3))) as Box<dyn SplitReader>)
        })
    }
    fn combine_positions(
        &self,
        _: &SplitId,
        positions: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, ConnectorError> {
        Ok(positions.last().map_or_else(|| at(0), |(_, p)| p.clone()))
    }
    fn committed<'a>(
        &'a self,
        _: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<(), ConnectorError>> {
        Box::pin(async { Ok(()) })
    }
    fn committed_is_destructive(&self) -> bool {
        false
    }
}

impl SplitReader for ThreeReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent, ConnectorError>> {
        let event = self.0.take().map_or(SplitEvent::End, SplitEvent::Data);
        Box::pin(async { Ok(event) })
    }
    fn position(&self) -> SourceOffset {
        self.1.clone()
    }
}

#[test]
fn an_sdk_connector_is_a_stream_source_behind_the_sdk_key() {
    let s = Session::new().unwrap();
    s.with_connector(Three).unwrap();
    block_on(async {
        let off = s.read_stream().format("three").load().unwrap_err();
        assert!(off.to_string().contains("connectorSdk"), "{off}");
        s.conf().set("krishiv.experimental.connectorSdk", "true")?;
        let query = s
            .read_stream()
            .format("three")
            .schema_ddl("id BIGINT")?
            .load()?
            .write_stream()
            .format("memory")
            .query_name("three")
            .start()
            .await?;
        filled(&s, "three", 3).await?;
        query.stop().await?;
        let rows = s
            .sql("SELECT id FROM three ORDER BY id")
            .await?
            .collect()
            .await?;
        let ids: Vec<i64> = rows
            .iter()
            .filter_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>())
            .flat_map(|ids| ids.values().iter().copied())
            .collect();
        assert_eq!(ids, [0, 1, 2]);
        Ok::<_, KrishivError>(())
    })
    .unwrap();
    // At load and again at start.
    let opened = THREE_OPENED_WITH_SCHEMA.lock().unwrap();
    assert!(opened.len() >= 2 && opened.iter().all(|s| *s), "{opened:?}");
}

/// A blocking job of a connector that is still running when its query is stopped.
#[derive(Debug, Default)]
struct SlowJob {
    started: AtomicBool,
    ended: AtomicBool,
}

/// [`Three`] whose readers run a [`SlowJob`].
#[derive(Debug)]
struct Held(Arc<SlowJob>);

impl Connector for Held {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed("held")
    }
    fn version(&self) -> ConnectorVersion {
        ConnectorVersion::new(0, 1)
    }
    fn open<'a>(
        &'a self,
        _: &'a OpenRequest,
    ) -> BoxFuture<'a, Result<Arc<dyn Table>, ConnectorError>> {
        Box::pin(async { Err(ConnectorError::unsupported("batch reads")) })
    }
    fn open_stream<'a>(
        &'a self,
        _: &'a OpenRequest,
        cx: StreamContext,
    ) -> BoxFuture<'a, Result<Arc<dyn StreamSource>, ConnectorError>> {
        let job = Arc::clone(&self.0);
        Box::pin(async { Ok(Arc::new(ThreeSource(cx, Some(job))) as Arc<dyn StreamSource>) })
    }
}

#[test]
fn a_stop_waits_for_a_connectors_blocking_job() {
    let s = Session::new().unwrap();
    let job = Arc::new(SlowJob::default());
    s.with_connector(Held(Arc::clone(&job))).unwrap();
    s.conf()
        .set("krishiv.experimental.connectorSdk", "true")
        .unwrap();
    block_on(async {
        let query = s
            .read_stream()
            .format("held")
            .load()?
            .write_stream()
            .format("noop")
            .start()
            .await?;
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while !job.started.load(Ordering::SeqCst) {
            assert!(std::time::Instant::now() < deadline, "no job");
            std::thread::sleep(Duration::from_millis(5));
        }
        query.stop().await
    })
    .unwrap();
    assert!(
        job.ended.load(Ordering::SeqCst),
        "stop returned under the job"
    );
}

#[test]
fn an_sdk_stream_source_is_refused_where_an_egress_policy_is_enforced() {
    let runtime = EngineRuntime::builder()
        .config("krishiv.io.egress.privateAddresses", "deny")
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    s.with_connector(Three).unwrap();
    s.conf()
        .set("krishiv.experimental.connectorSdk", "true")
        .unwrap();
    let refused = s.read_stream().format("three").load().unwrap_err();
    assert_eq!(
        refused.error_class().name(),
        "KRISHIV_CONNECTOR_UNAVAILABLE"
    );
    assert!(refused.to_string().contains("egress policy"), "{refused}");
}
