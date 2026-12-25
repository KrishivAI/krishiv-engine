// SPDX-License-Identifier: Apache-2.0
//! Lance tables read as a stream through the session (features `lance` and `streaming`): the rows a query
//! starts with, the versions it follows, and what `load` and `start` refuse.
#![cfg(test)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::stream::StreamingQuery;
use krishiv_session::{
    AccessDecision, AccessPolicy, DataFrame, Principal, PrincipalKind, Privilege, Securable,
    Session,
};

/// Runs `query` and saves its rows to `path`.
fn save(s: &Session, query: &str, mode: &str, path: &str) {
    let writer = block_on(s.sql(query)).unwrap().write();
    block_on(writer.format("lance").mode(mode).save(path)).unwrap();
}

/// A session and a table of the ids 1 and 2, in two versions.
fn two_versions(folder: &tempfile::TempDir) -> (Session, String) {
    let s = Session::new().unwrap();
    let path = folder.path().join("t.lance").to_string_lossy().into_owned();
    save(&s, "SELECT 1 AS id, 'a' AS name", "errorifexists", &path);
    save(&s, "SELECT 2 AS id, 'b' AS name", "append", &path);
    (s, path)
}

fn stream(s: &Session, path: &str, options: &[(&str, &str)]) -> Result<DataFrame, KrishivError> {
    let mut reader = s.read_stream().format("lance").option("path", path);
    for (key, value) in options {
        reader = reader.option(key, value);
    }
    reader.load()
}

fn to_memory(frame: &DataFrame, name: &str) -> StreamingQuery {
    let writer = frame.write_stream().format("memory").query_name(name);
    block_on(writer.start()).unwrap()
}

/// The first column of the memory table `name`, sorted.
fn ids(s: &Session, name: &str) -> Vec<i32> {
    let frame = block_on(s.sql(&format!("SELECT * FROM {name}"))).unwrap();
    let mut out: Vec<i32> = block_on(frame.collect())
        .unwrap()
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect();
    out.sort_unstable();
    out
}

/// Waits until the memory table `name` holds exactly `expected`.
fn holds(s: &Session, query: &StreamingQuery, name: &str, expected: &[i32]) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let now = ids(s, name);
        if now == expected {
            return;
        }
        assert!(
            query.is_active() && Instant::now() < deadline,
            "{name}: {now:?}, not {expected:?}: {:?}",
            query.exception()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The message of the error that ended `query`.
fn failure(query: &StreamingQuery) -> String {
    let e = block_on(query.await_termination()).unwrap_err();
    assert_eq!(e.error_class().name(), "STREAM_FAILED", "{e}");
    e.to_string()
}

#[test]
fn a_stream_starts_with_the_table_and_follows_its_appends() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = two_versions(&folder);
    let query = to_memory(&stream(&s, &path, &[]).unwrap(), "all_rows");
    holds(&s, &query, "all_rows", &[1, 2]);
    save(&s, "SELECT 3 AS id, 'c' AS name", "append", &path);
    holds(&s, &query, "all_rows", &[1, 2, 3]);
    block_on(query.stop()).unwrap();
}

#[test]
fn a_starting_version_leaves_out_the_rows_before_it() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = two_versions(&folder);
    let second = to_memory(
        &stream(&s, &path, &[("startingVersion", "2")]).unwrap(),
        "second",
    );
    let latest = to_memory(
        &stream(&s, &path, &[("startingVersion", "latest")]).unwrap(),
        "latest",
    );
    holds(&s, &second, "second", &[2]);
    save(&s, "SELECT 3 AS id, 'c' AS name", "append", &path);
    holds(&s, &second, "second", &[2, 3]);
    holds(&s, &latest, "latest", &[3]);
    block_on(second.stop()).unwrap();
    block_on(latest.stop()).unwrap();
}

#[test]
fn a_replaced_table_ends_the_query_unless_such_versions_are_skipped() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = two_versions(&folder);
    let strict = to_memory(&stream(&s, &path, &[]).unwrap(), "strict");
    let skipping = to_memory(
        &stream(&s, &path, &[("skipChangeCommits", "true")]).unwrap(),
        "skipping",
    );
    holds(&s, &strict, "strict", &[1, 2]);
    holds(&s, &skipping, "skipping", &[1, 2]);
    save(&s, "SELECT 9 AS id, 'z' AS name", "overwrite", &path);
    let e = failure(&strict);
    assert!(e.contains("does not support streaming version"), "{e}");
    assert!(e.contains("skipChangeCommits"), "{e}");
    save(&s, "SELECT 4 AS id, 'd' AS name", "append", &path);
    holds(&s, &skipping, "skipping", &[1, 2, 4]);
    block_on(skipping.stop()).unwrap();
}

#[test]
fn a_stream_is_filtered_and_projected() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = two_versions(&folder);
    let frame = stream(&s, &path, &[])
        .unwrap()
        .filter_expr("name = 'b'")
        .unwrap()
        .select_expr(["id * 10 AS ten"])
        .unwrap();
    let query = to_memory(&frame, "tens");
    holds(&s, &query, "tens", &[20]);
    block_on(query.stop()).unwrap();
}

#[test]
fn each_batch_is_given_to_a_function() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = two_versions(&folder);
    let rows = Arc::new(Mutex::new(0));
    let seen = Arc::clone(&rows);
    let writer = stream(&s, &path, &[])
        .unwrap()
        .write_stream()
        .foreach_batch(move |batch, _| {
            *seen.lock().unwrap() += block_on(batch.count())?;
            Ok(())
        });
    let query = block_on(writer.start()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while *rows.lock().unwrap() < 2 {
        assert!(Instant::now() < deadline, "{:?}", query.exception());
        std::thread::sleep(Duration::from_millis(20));
    }
    block_on(query.stop()).unwrap();
    assert_eq!(*rows.lock().unwrap(), 2);
}

#[test]
fn load_can_be_called_while_a_future_is_polled() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = two_versions(&folder);
    let columns = block_on(async { stream(&s, &path, &[])?.columns().await }).unwrap();
    assert_eq!(columns, ["id", "name"]);
}

#[test]
fn load_refuses_what_a_stream_of_a_table_does_not_take() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = two_versions(&folder);
    let message = |options: &[(&str, &str)]| stream(&s, &path, options).unwrap_err().to_string();
    for key in ["version", "TAG", "branch", "versionAsOf", "timestampAsOf"] {
        let e = message(&[(key, "1")]);
        assert!(e.contains("startingVersion"), "{key}: {e}");
    }
    for option in [
        ("startingVersion", "0"),
        ("startingVersion", "first"),
        ("skipChangeCommits", "maybe"),
    ] {
        let e = stream(&s, &path, &[option]).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
            "{option:?}"
        );
    }
    let reader = s.read_stream().format("lance");
    let e = reader.clone().load().unwrap_err();
    assert!(e.to_string().contains("path"), "{e}");
    let e = reader
        .schema_ddl("id INT")
        .unwrap()
        .load_path(&path)
        .unwrap_err();
    assert!(e.to_string().contains("user schema"), "{e}");
    let missing = folder.path().join("none.lance");
    let e = stream(&s, &missing.to_string_lossy(), &[]).unwrap_err();
    assert_eq!(e.error_class().name(), "PATH_NOT_FOUND", "{e}");
}

#[test]
fn a_starting_version_above_the_newest_is_refused() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = two_versions(&folder);
    let frame = stream(&s, &path, &[("startingVersion", "7")]).unwrap();
    let writer = frame.write_stream().format("memory").query_name("above");
    let started = block_on(writer.start());
    let e = match started {
        Err(e) => e.to_string(),
        Ok(query) => failure(&query),
    };
    assert!(e.contains("startingVersion"), "{e}");
}

#[test]
fn a_column_that_changed_after_load_is_refused_at_start() {
    let folder = tempfile::tempdir().unwrap();
    let (s, path) = two_versions(&folder);
    let frame = stream(&s, &path, &[]).unwrap();
    std::fs::remove_dir_all(&path).unwrap();
    save(&s, "SELECT 1 AS other", "errorifexists", &path);
    let writer = frame.write_stream().format("memory").query_name("changed");
    let e = block_on(writer.start()).unwrap_err().to_string();
    assert!(e.contains("changed after `load`"), "{e}");
}

/// The ids of the Lance table at `path`, sorted.
fn table_ids(s: &Session, path: &str) -> Vec<i32> {
    let frame = block_on(s.sql(&format!("SELECT id FROM lance.`{path}`"))).unwrap();
    let mut out: Vec<i32> = block_on(frame.collect())
        .unwrap()
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect();
    out.sort_unstable();
    out
}

fn into_lance(
    frame: &DataFrame,
    checkpoint: &str,
    path: &str,
) -> Result<StreamingQuery, KrishivError> {
    let writer = frame.write_stream().format("lance");
    let writer = writer.option("checkpointLocation", checkpoint);
    block_on(writer.start_path(path))
}

/// Waits until the Lance table at `path` holds exactly `expected`.
fn written(s: &Session, query: &StreamingQuery, path: &str, expected: &[i32]) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let now = table_ids(s, path);
        if now == expected {
            return;
        }
        assert!(
            query.is_active() && Instant::now() < deadline,
            "{now:?}, not {expected:?}: {:?}",
            query.exception()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A source of the ids 1 and 2, an empty-handed target holding id 0, and a checkpoint folder.
fn pipeline(folder: &tempfile::TempDir) -> (Session, String, String, String) {
    let (s, source) = two_versions(folder);
    let target = folder
        .path()
        .join("out.lance")
        .to_string_lossy()
        .into_owned();
    save(&s, "SELECT 0 AS id, 'z' AS name", "errorifexists", &target);
    let checkpoint = folder.path().join("cp").to_string_lossy().into_owned();
    (s, source, target, checkpoint)
}

#[test]
#[ignore = "the local run does not yet checkpoint a sink's staged transactions"]
fn a_restarted_stream_appends_only_what_is_new() {
    let folder = tempfile::tempdir().unwrap();
    let (s, source, target, checkpoint) = pipeline(&folder);
    let frame = stream(&s, &source, &[]).unwrap();
    let query = into_lance(&frame, &checkpoint, &target).unwrap();
    written(&s, &query, &target, &[0, 1, 2]);
    block_on(query.stop()).unwrap();

    save(&s, "SELECT 3 AS id, 'c' AS name", "append", &source);
    let query = into_lance(&frame, &checkpoint, &target).unwrap();
    written(&s, &query, &target, &[0, 1, 2, 3]);
    block_on(query.stop()).unwrap();
}

#[test]
#[ignore = "the local run does not yet checkpoint a sink's staged transactions"]
fn columns_are_taken_by_name_and_cast_to_the_tables_types() {
    let folder = tempfile::tempdir().unwrap();
    let (s, source, target, checkpoint) = pipeline(&folder);
    let frame = stream(&s, &source, &[])
        .unwrap()
        .select_expr(["name", "CAST(id AS BIGINT) AS id"])
        .unwrap();
    let query = into_lance(&frame, &checkpoint, &target).unwrap();
    written(&s, &query, &target, &[0, 1, 2]);
    block_on(query.stop()).unwrap();
}

#[test]
fn only_an_existing_table_is_appended_to_without_partitions() {
    let folder = tempfile::tempdir().unwrap();
    let (s, source, target, checkpoint) = pipeline(&folder);
    let frame = stream(&s, &source, &[]).unwrap();

    let missing = folder.path().join("none.lance");
    assert!(into_lance(&frame, &checkpoint, &missing.to_string_lossy()).is_err());
    assert!(!missing.exists());

    let writer = frame.write_stream().format("lance").output_mode("update");
    let writer = writer.option("checkpointLocation", &checkpoint);
    let e = block_on(writer.start_path(&target)).unwrap_err();
    assert!(e.to_string().contains("lance"), "{e}");

    let writer = frame.write_stream().format("lance").partition_by(["name"]);
    let writer = writer.option("checkpointLocation", &checkpoint);
    assert!(block_on(writer.start_path(&target)).is_err());

    let writer = frame
        .write_stream()
        .option("checkpointLocation", &checkpoint);
    let e = block_on(writer.to_table("nope")).unwrap_err();
    assert!(e.to_string().contains("into the table"), "{e}");
    assert_eq!(table_ids(&s, &target), [0]);
}

/// Allows everything, except `Modify` while `read_only` is set.
struct Grants {
    read_only: AtomicBool,
}

impl AccessPolicy for Grants {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(u64::from(self.read_only.load(Ordering::SeqCst)))
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let refused = privilege == Privilege::Modify && self.read_only.load(Ordering::SeqCst);
        let decision = if refused {
            AccessDecision::Deny {
                reason: "read only".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

#[test]
#[ignore = "the local run does not yet checkpoint a sink's staged transactions"]
fn a_stream_needs_the_write_right_each_time_it_starts() {
    let folder = tempfile::tempdir().unwrap();
    let (_, source, target, checkpoint) = pipeline(&folder);
    let grants = Arc::new(Grants {
        read_only: AtomicBool::new(false),
    });
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(grants.clone())
        .build()
        .unwrap();
    let frame = stream(&s, &source, &[]).unwrap();
    let query = into_lance(&frame, &checkpoint, &target).unwrap();
    written(&s, &query, &target, &[0, 1, 2]);
    block_on(query.stop()).unwrap();

    grants.read_only.store(true, Ordering::SeqCst);
    let e = into_lance(&frame, &checkpoint, &target).unwrap_err();
    assert!(!e.to_string().contains("read only"), "{e}");
    assert_eq!(table_ids(&s, &target), [0, 1, 2]);
}
