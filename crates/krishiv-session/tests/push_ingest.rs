// SPDX-License-Identifier: Apache-2.0
//! Push ingest streams into a Delta table: the commits they share, and what each stream is told.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::PolicyVersion;
use krishiv_session::auth::{Role, RolePolicy};
use krishiv_session::{
    AllowAll, Principal, PrincipalKind, PushIngest, PushStart, PushTarget, Session,
};
use serde_json::{Value, json};

const LONG: Duration = Duration::from_secs(3600);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]))
}

fn table() -> (Session, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (server(dir.path(), "(id INT)"), dir)
}

/// A session of a runtime of its own, as another server has, on the table in `dir`.
fn server(dir: &Path, columns: &str) -> Session {
    let s = Session::new().unwrap();
    let sql = format!(
        "CREATE TABLE t {columns} USING delta LOCATION '{}'",
        dir.join("t").display()
    );
    block_on(async { s.sql(&sql).await.unwrap().collect().await.unwrap() });
    s
}

async fn open(s: &Session, stream: &str) -> PushIngest {
    let target = PushTarget {
        catalog: None,
        schema: None,
        table: "t".to_owned(),
        stream: stream.to_owned(),
    };
    s.open_push(target, schema(), PushStart::New).await.unwrap()
}

/// Appends `ids` as one batch whose last offset is `offset`.
async fn append(p: &mut PushIngest, ids: Vec<i64>, offset: i64) -> Result<u64, KrishivError> {
    let batch = RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids))]).unwrap();
    p.append(futures::stream::iter([Ok((batch, offset))])).await
}

fn ids(s: &Session) -> Vec<i32> {
    use arrow_array::cast::AsArray as _;
    let sql = "SELECT id FROM t ORDER BY id";
    let batches = block_on(async { s.sql(sql).await.unwrap().collect().await.unwrap() });
    batches
        .iter()
        .flat_map(|b| {
            let ids = b.column(0).as_primitive::<arrow_array::types::Int32Type>();
            ids.values().to_vec()
        })
        .collect()
}

/// The streams whose marks each commit after the `CREATE TABLE` moved, sorted, with the offset.
fn commits(dir: &Path) -> Vec<Vec<(String, i64)>> {
    let log = dir.join("t/_delta_log");
    (1..)
        .map_while(|v| std::fs::read_to_string(log.join(format!("{v:020}.json"))).ok())
        .map(|text| {
            let mut marks: Vec<_> = text
                .lines()
                .map(|l| serde_json::from_str::<Value>(l).unwrap())
                .filter_map(|a| {
                    let txn = a.get("txn")?;
                    let stream = txn["appId"].as_str()?.strip_prefix("krishiv.ingest/")?;
                    Some((stream.to_owned(), txn["version"].as_i64()?))
                })
                .collect();
            marks.sort();
            marks
        })
        .collect()
}

/// Commits the table's metadata with `configuration`, as another engine's `ALTER TABLE` does:
/// Krishiv itself does not change a Delta table's properties.
fn set_properties(dir: &Path, configuration: &Value) {
    let log = dir.join("t/_delta_log");
    let at = |v: u64| log.join(format!("{v:020}.json"));
    let next = (0..).find(|v| !at(*v).exists()).unwrap();
    let mut metadata = std::fs::read_to_string(at(0))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .find(|a| a.get("metaData").is_some())
        .unwrap();
    metadata["metaData"]["configuration"] = configuration.clone();
    let info = json!({"commitInfo": {"timestamp": 0, "operation": "SET TBLPROPERTIES"}});
    std::fs::write(at(next), format!("{info}\n{metadata}\n")).unwrap();
}

/// `system.ingest_streams` as `s` sees it, one text line per call.
async fn listed(s: &Session) -> Vec<String> {
    use arrow_array::cast::AsArray as _;
    let sql = "SELECT concat_ws(' ', stream_id, state, coalesce(CAST(committed_offset AS STRING), '-'), rows, commits, \
               isnotnull(oldest_uncommitted_at), isnotnull(ended_at), coalesce(error_class, '-')) AS line \
               FROM system.ingest_streams ORDER BY opened_at, line";
    let batches = s.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| {
            let text = arrow_cast::cast(b.column(0), &DataType::Utf8).unwrap();
            let text = text.as_string::<i32>();
            (0..text.len())
                .map(|i| text.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn mark(stream: &str, offset: i64) -> (String, i64) {
    (stream.to_owned(), offset)
}

#[test]
fn streams_open_together_share_a_commit() {
    let (s, dir) = table();
    block_on(async {
        let (mut a, mut b) = (open(&s, "a").await, open(&s, "b").await);
        let _clocks = (a.join(LONG, u64::MAX), b.join(LONG, u64::MAX));
        let (x, y) = futures::join!(append(&mut a, vec![1, 2], 7), append(&mut b, vec![3], 4));
        assert_eq!((x.unwrap(), y.unwrap()), (2, 1));
        assert_eq!((a.committed(), b.committed()), (Some(7), Some(4)));
        // The next groups, without `join`: a commit each.
        append(&mut a, vec![4], 8).await.unwrap();
        append(&mut b, vec![5], 5).await.unwrap();
        assert_eq!(open(&s, "a").await.committed(), Some(8));
    });
    assert_eq!(
        commits(dir.path()),
        [
            vec![mark("a", 7), mark("b", 4)],
            vec![mark("a", 8)],
            vec![mark("b", 5)]
        ]
    );
    assert_eq!(ids(&s), [1, 2, 3, 4, 5]);
}

#[test]
fn different_users_never_share_a_commit() {
    let (s, dir) = table();
    let user = |name: &str| {
        s.new_session_as(
            Principal::new(name, PrincipalKind::User),
            Arc::new(AllowAll),
        )
    };
    let (ann, bob) = (user("ann"), user("bob"));
    block_on(async {
        let (mut a, mut b) = (open(&ann, "a").await, open(&bob, "b").await);
        let _clocks = (a.join(LONG, u64::MAX), b.join(LONG, u64::MAX));
        let (x, y) = futures::join!(append(&mut a, vec![1], 1), append(&mut b, vec![2], 1));
        assert_eq!((x.unwrap(), y.unwrap()), (1, 1));
    });
    let mut commits = commits(dir.path());
    commits.sort();
    assert_eq!(commits, [vec![mark("a", 1)], vec![mark("b", 1)]]);
    assert_eq!(ids(&s), [1, 2]);
}

#[test]
fn a_bad_row_fails_only_its_own_stream() {
    let (s, dir) = table();
    block_on(async {
        let (mut a, mut b) = (open(&s, "a").await, open(&s, "b").await);
        let mut c = open(&s, "c").await;
        let _clocks = [&mut a, &mut b, &mut c].map(|p| p.join(LONG, u64::MAX));
        let (x, y, z) = futures::join!(
            append(&mut a, vec![1], 1),
            append(&mut b, vec![2, 1 << 40], 1),
            append(&mut c, vec![3], 1),
        );
        assert_eq!((x.unwrap(), z.unwrap()), (1, 1));
        let error = y.unwrap_err();
        assert_eq!(
            error.error_class().name(),
            "CAST_OVERFLOW_IN_TABLE_INSERT",
            "{error}"
        );
        assert_eq!(b.committed(), None);
        assert_eq!(open(&s, "b").await.committed(), None);
    });
    let mut commits = commits(dir.path());
    commits.sort();
    assert_eq!(commits, [vec![mark("a", 1)], vec![mark("c", 1)]]);
    assert_eq!(ids(&s), [1, 3]);
}

#[test]
fn a_stream_whose_mark_moved_leaves_the_commit_to_the_others() {
    let (s, dir) = table();
    let other = server(dir.path(), "");
    block_on(async {
        let (mut old, mut b) = (open(&s, "a").await, open(&s, "b").await);
        append(&mut open(&other, "a").await, vec![1], 1)
            .await
            .unwrap();
        let _clocks = (old.join(LONG, u64::MAX), b.join(LONG, u64::MAX));
        let (x, y) = futures::join!(append(&mut old, vec![2], 2), append(&mut b, vec![3], 1));
        assert_eq!(
            x.unwrap_err().error_class(),
            ErrorClass::KrishivIngestFenced
        );
        assert_eq!(y.unwrap(), 1);
    });
    assert_eq!(
        commits(dir.path()),
        [vec![mark("a", 1)], vec![mark("b", 1)]]
    );
    assert_eq!(ids(&s), [1, 3]);
}

#[test]
fn a_new_call_ends_the_older_one_at_once() {
    let (s, dir) = table();
    block_on(async {
        let (mut old, mut b) = (open(&s, "a").await, open(&s, "b").await);
        let _clocks = (old.join(LONG, u64::MAX), b.join(LONG, u64::MAX));
        let idle = old.taken_over();
        // The older call waits for rows that never come.
        let waiting = old.append(futures::stream::pending());
        let (waited, idle, mut new) = futures::join!(waiting, idle, open(&s, "a"));
        for e in [waited.unwrap_err(), idle] {
            assert_eq!(e.error_class(), ErrorClass::KrishivIngestFenced);
        }
        // It has left the commit it had joined, and the end of the old call is not the new one's.
        append(&mut b, vec![2], 1).await.unwrap();
        drop(old);
        append(&mut new, vec![1], 1).await.unwrap();
    });
    assert_eq!(
        commits(dir.path()),
        [vec![mark("b", 1)], vec![mark("a", 1)]]
    );
    assert_eq!(ids(&s), [1, 2]);
}

#[test]
fn two_calls_with_one_stream_id_never_both_commit() {
    let (s, dir) = table();
    let other = server(dir.path(), "");
    block_on(async {
        let (mut one, mut two) = (open(&s, "a").await, open(&other, "a").await);
        let _clocks = (one.join(LONG, u64::MAX), two.join(LONG, u64::MAX));
        // The same rows and offset, as a client that sends again after a broken connection.
        let (x, y) = futures::join!(append(&mut one, vec![1], 1), append(&mut two, vec![1], 1));
        let (won, lost) = if x.is_ok() { (x, y) } else { (y, x) };
        assert_eq!(won.unwrap(), 1);
        assert_eq!(
            lost.unwrap_err().error_class(),
            ErrorClass::KrishivIngestFenced
        );
    });
    assert_eq!(commits(dir.path()), [vec![mark("a", 1)]]);
    assert_eq!(ids(&s), [1]);
}

#[test]
fn a_stream_without_rows_or_gone_does_not_hold_the_others() {
    let (s, dir) = table();
    block_on(async {
        let (mut a, mut b) = (open(&s, "a").await, open(&s, "b").await);
        let mut c = open(&s, "c").await;
        let _clocks = [&mut a, &mut b, &mut c].map(|p| p.join(LONG, u64::MAX));
        drop(c);
        let empty = b.append(futures::stream::empty());
        let (x, y) = futures::join!(append(&mut a, vec![1], 1), empty);
        assert_eq!((x.unwrap(), y.unwrap()), (1, 0));
        // An empty group ends nothing.
        append(&mut b, vec![2], 1).await.unwrap();
    });
    assert_eq!(
        commits(dir.path()),
        [vec![mark("a", 1)], vec![mark("b", 1)]]
    );
    assert_eq!(ids(&s), [1, 2]);
}

#[test]
fn a_call_is_listed_from_its_open_to_its_end() {
    let (s, _dir) = table();
    block_on(async {
        let mut a = open(&s, "a").await;
        append(&mut a, vec![1, 2], 7).await.unwrap();
        append(&mut a, vec![3], 8).await.unwrap();
        assert_eq!(listed(&s).await, ["a open 8 3 2 false false -"]);
        drop(a);
        assert_eq!(listed(&s).await, ["a closed 8 3 2 false true -"]);
        // A refused row ends the call, with the reason; the group's rows are not counted.
        let mut b = open(&s, "b").await;
        append(&mut b, vec![1 << 40], 1).await.unwrap_err();
        drop(b);
    });
    let lines = block_on(listed(&s));
    let failed = lines.iter().find(|l| l.starts_with("b ")).unwrap();
    assert_eq!(
        failed,
        "b failed - 0 0 false true CAST_OVERFLOW_IN_TABLE_INSERT"
    );
}

#[test]
fn a_call_ended_by_a_newer_one_and_a_refused_open_are_listed_as_failed() {
    let (s, _dir) = table();
    block_on(async {
        let old = open(&s, "a").await;
        let new = open(&s, "a").await;
        drop(old);
        let target = PushTarget {
            catalog: None,
            schema: None,
            table: "t".to_owned(),
            stream: "lost".to_owned(),
        };
        let refused = s.open_push(target, schema(), PushStart::Resume).await;
        assert!(refused.is_err());
        let mut lines = listed(&s).await;
        lines.sort();
        assert_eq!(
            lines,
            [
                "a failed - 0 0 false true KRISHIV_INGEST_FENCED",
                "a open - 0 0 false false -",
                "lost failed - 0 0 false true KRISHIV_INGEST_MARK_LOST",
            ]
        );
        drop(new);
    });
}

#[test]
fn only_monitor_sees_the_calls_of_others() {
    let (s, _dir) = table();
    let user = |name: &str, role: Role| {
        s.new_session_as(
            Principal::new(name, PrincipalKind::User),
            Arc::new(RolePolicy::new(Some(role), Role::Admin, PolicyVersion(1))),
        )
    };
    let _a = block_on(open(&user("ann", Role::Admin), "a"));
    let _b = block_on(open(&user("bob", Role::Admin), "b"));
    // `ann` again, as a viewer.
    assert_eq!(
        block_on(listed(&user("ann", Role::Viewer))),
        ["a open - 0 0 false false -"]
    );
    assert!(block_on(listed(&user("eve", Role::Viewer))).is_empty());
    assert_eq!(block_on(listed(&user("root", Role::Admin))).len(), 2);
}

#[test]
fn a_stream_keeps_the_table_it_was_opened_on() {
    let (s, dir) = table();
    let sql = async |sql: &str| s.sql(sql).await.unwrap().collect().await.unwrap();
    block_on(async {
        sql("CREATE DATABASE other").await;
        let elsewhere = dir.path().join("other");
        sql(&format!(
            "CREATE TABLE other.t (id INT) USING delta LOCATION '{}'",
            elsewhere.display()
        ))
        .await;
        let mut a = open(&s, "a").await;
        let _clock = a.join(LONG, u64::MAX);
        sql("USE other").await;
        append(&mut a, vec![1], 1).await.unwrap();
        sql("USE default").await;
    });
    assert_eq!(commits(dir.path()), [vec![mark("a", 1)]]);
    assert_eq!(ids(&s), [1]);
}

#[test]
fn a_changed_table_ends_the_open_stream_and_a_new_one_goes_on() {
    let (s, _dir) = table();
    block_on(async {
        let mut old = open(&s, "a").await;
        append(&mut old, vec![1], 1).await.unwrap();
        let sql = "ALTER TABLE t ADD COLUMNS (name STRING)";
        s.sql(sql).await.unwrap().collect().await.unwrap();
        let error = append(&mut old, vec![2], 2).await.unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivIngestTableChanged,
            "{error}"
        );
        // It names the column that is new and the offset to go on after.
        let text = error.to_string();
        assert!(text.contains("name"), "{text}");
        assert!(
            text.contains("after the offset 1 were not written"),
            "{text}"
        );
        assert_eq!(old.committed(), Some(1));
        drop(old);
        let mut new = open(&s, "a").await;
        assert_eq!(new.committed(), Some(1));
        append(&mut new, vec![3], 2).await.unwrap();
        assert_eq!(new.committed(), Some(2));
    });
    // The refused row 2 is in no commit.
    assert_eq!(ids(&s), [1, 3]);
}

/// A checkpoint can drop the offset of such a table and keep the rows, so a client that lost the
/// first answer would send them again.
#[test]
fn a_table_whose_offsets_expire_takes_no_stream_until_the_property_is_gone() {
    let (s, dir) = table();
    let target = |stream: &str| PushTarget {
        catalog: None,
        schema: None,
        table: "t".to_owned(),
        stream: stream.to_owned(),
    };
    block_on(async {
        let mut old = open(&s, "a").await;
        append(&mut old, vec![1], 1).await.unwrap();
        let expires = json!({"delta.setTransactionRetentionDuration": "interval 7 days"});
        set_properties(dir.path(), &expires);
        // Named as the table, never by where it is stored.
        let root = dir.path().file_name().unwrap().to_str().unwrap();
        let named = |error: &KrishivError| {
            let text = error.to_string();
            assert!(text.contains("default.t") && !text.contains(root), "{text}");
        };
        named(&append(&mut old, vec![2], 2).await.unwrap_err());
        drop(old);
        for (stream, start) in [
            ("a", PushStart::New),
            ("a", PushStart::Resume),
            ("b", PushStart::New),
        ] {
            let refused = s.open_push(target(stream), schema(), start).await;
            let error = refused.err().unwrap();
            let class = error.error_class();
            assert_eq!(class, ErrorClass::KrishivIngestMarkExpires, "{error}");
            named(&error);
        }
        set_properties(dir.path(), &json!({}));
        let again = s.open_push(target("a"), schema(), PushStart::Resume).await;
        let mut again = again.unwrap();
        assert_eq!(again.committed(), Some(1));
        append(&mut again, vec![3], 2).await.unwrap();
    });
    assert_eq!(ids(&s), [1, 3]);
}

#[test]
fn an_offset_below_zero_is_refused() {
    let (s, _dir) = table();
    block_on(async {
        let mut a = open(&s, "a").await;
        let refused = append(&mut a, vec![1], -1).await.unwrap_err();
        assert_eq!(refused.error_class(), ErrorClass::KrishivIngestOffset);
    });
    assert_eq!(ids(&s), Vec::<i32>::new());
}

#[test]
fn an_idempotency_key_is_refused_and_the_refused_open_is_listed() {
    let (s, _dir) = table();
    block_on(async {
        s.sql("SET krishiv.write.idempotencyKey=k")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let target = PushTarget {
            catalog: None,
            schema: None,
            table: "t".to_owned(),
            stream: "a".to_owned(),
        };
        let refused = s.open_push(target, schema(), PushStart::New).await;
        assert_eq!(
            refused.unwrap_err().error_class(),
            ErrorClass::KrishivUnsupportedFeature
        );
        assert_eq!(listed(&s).await.len(), 1);
    });
}

#[test]
fn a_write_refused_at_the_commit_leaves_no_data_file() {
    let (s, dir) = table();
    block_on(async {
        // The table holds no offset 5 of the stream.
        let refused = s
            .sql("SELECT CAST(1 AS INT) AS id")
            .await
            .unwrap()
            .write_to_table("t")
            .option("krishiv.write.ingestMark", "a:5:6")
            .append()
            .await;
        assert_eq!(
            refused.unwrap_err().error_class(),
            ErrorClass::KrishivIngestFenced
        );
    });
    let files = std::fs::read_dir(dir.path().join("t")).unwrap();
    let left: Vec<_> = files
        .map(|f| f.unwrap().file_name().into_string().unwrap())
        .filter(|f| f.ends_with(".parquet"))
        .collect();
    assert_eq!(left, Vec::<String>::new());
}

#[test]
fn a_write_with_a_mark_and_an_idempotency_key_is_refused() {
    let (s, _dir) = table();
    block_on(async {
        let refused = s
            .sql("SELECT CAST(1 AS INT) AS id")
            .await
            .unwrap()
            .write_to_table("t")
            .option("krishiv.write.ingestMark", "a::1")
            .option("krishiv.write.idempotencyKey", "k")
            .append()
            .await;
        assert_eq!(
            refused.unwrap_err().error_class(),
            ErrorClass::KrishivUnsupportedFeature
        );
    });
    assert_eq!(ids(&s), Vec::<i32>::new());
}
