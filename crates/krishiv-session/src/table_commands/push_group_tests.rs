// SPDX-License-Identifier: Apache-2.0
//! Who shares a push ingest commit, and when its window ends. The commits themselves are in
//! `tests/push_ingest.rs`.

use arrow_schema::{DataType, Field, Schema};

use super::*;

const LONG: Duration = Duration::from_secs(3600);

fn schema(name: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(name, DataType::Int32, true)]))
}

fn setup() -> (Session, Arc<Lane>) {
    let session = Session::new().unwrap();
    let lane = session.state.runtime.pushes.lane(vec!["t".to_owned()]);
    (session, lane)
}

fn shared(a: &Member, b: &Member) -> bool {
    Arc::ptr_eq(&a.window, &b.window)
}

#[test]
fn a_table_has_one_lane_while_a_stream_holds_it() {
    let groups = PushGroups::default();
    let name = || vec!["c".to_owned(), "t".to_owned()];
    let lane = groups.lane(name());
    assert!(Arc::ptr_eq(&lane, &groups.lane(name())));
    assert!(!Arc::ptr_eq(&lane, &groups.lane(vec!["other".to_owned()])));
    drop(lane);
    // The next new lane sweeps the ones without a stream.
    let _other = groups.lane(vec!["other".to_owned()]);
    assert_eq!(locked(&groups.lanes).len(), 1);
}

#[test]
fn a_shorter_wait_brings_the_end_forward_for_every_stream() {
    let (session, lane) = setup();
    let first = Member::join(&lane, &session, &schema("a"), LONG);
    let clock = first.clock(u64::MAX);
    let before = clock.until();
    let second = Member::join(&lane, &session, &schema("a"), LONG / 2);
    assert!(shared(&first, &second));
    let brought = clock.until();
    assert!(brought < before);
    let third = Member::join(&lane, &session, &schema("a"), LONG);
    assert!(shared(&first, &third));
    assert_eq!(clock.until(), brought, "a longer wait changes nothing");
}

#[test]
fn the_bytes_of_all_streams_fill_the_window() {
    let (session, lane) = setup();
    let first = Member::join(&lane, &session, &schema("a"), LONG);
    let second = Member::join(&lane, &session, &schema("a"), LONG);
    let (one, two) = (first.clock(100), second.clock(100));
    one.add(60);
    assert!(!one.is_closed());
    two.add(40);
    assert!(one.is_closed() && two.is_closed());
    let next = Member::join(&lane, &session, &schema("a"), LONG);
    assert!(!shared(&first, &next), "a full window takes no stream");
}

#[test]
fn a_window_past_its_end_takes_no_stream() {
    let (session, lane) = setup();
    let first = Member::join(&lane, &session, &schema("a"), Duration::ZERO);
    let second = Member::join(&lane, &session, &schema("a"), LONG);
    assert!(!shared(&first, &second));
    // The first one leaving takes only its own window away.
    drop(first);
    let third = Member::join(&lane, &session, &schema("a"), LONG);
    assert!(shared(&second, &third));
}

#[test]
fn other_columns_or_settings_have_a_window_of_their_own() {
    let (session, lane) = setup();
    let first = Member::join(&lane, &session, &schema("a"), LONG);
    let columns = Member::join(&lane, &session, &schema("b"), LONG);
    assert!(!shared(&first, &columns));
    let other = session.new_session();
    let same = Member::join(&lane, &other, &schema("a"), LONG);
    assert!(shared(&first, &same), "another session with equal settings");
    other.conf().set("spark.sql.ansi.enabled", "false").unwrap();
    let settings = Member::join(&lane, &other, &schema("a"), LONG);
    assert!(!shared(&first, &settings));
}

#[test]
fn the_last_stream_to_leave_ends_the_window() {
    let (session, lane) = setup();
    let first = Member::join(&lane, &session, &schema("a"), LONG);
    let second = Member::join(&lane, &session, &schema("a"), LONG);
    let clock = first.clock(u64::MAX);
    drop(first);
    assert!(!clock.is_closed());
    drop(second);
    assert!(clock.is_closed());
    assert!(locked(&lane.windows).is_empty());
}

#[test]
fn only_a_newer_call_takes_a_stream_id_over() {
    let (_session, lane) = setup();
    let (first, took) = Call::open(&lane, "a");
    assert!(!took);
    let (_other, took) = Call::open(&lane, "b");
    assert!(!took);
    assert!(!*first.watch().borrow());
    let (second, took) = Call::open(&lane, "a");
    assert!(took);
    let watch = first.watch();
    assert!(*watch.borrow() && !*second.watch().borrow());
    // The older call going away leaves the newer one's hold in place.
    drop(first);
    assert_eq!(locked(&lane.calls).len(), 2);
    drop(second);
    assert_eq!(locked(&lane.calls).len(), 1);
    assert!(!Call::open(&lane, "a").1);
}

/// Commits that stop between the hand-in of a group and its write, where a test outside this
/// module cannot see them.
#[cfg(feature = "delta")]
mod handed_in {
    use arrow_array::{Array, Int32Array, Int64Array, RecordBatch};
    use futures::executor::block_on;

    use super::*;
    use crate::{PushIngest, PushStart, PushTarget};

    async fn sql(s: &Session, text: &str) -> Vec<RecordBatch> {
        s.sql(text).await.unwrap().collect().await.unwrap()
    }

    async fn table() -> (Session, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let session = Session::new().unwrap();
        let path = dir.path().join("t");
        let create = format!(
            "CREATE TABLE t (id INT) USING delta LOCATION '{}'",
            path.display()
        );
        sql(&session, &create).await;
        (session, dir)
    }

    fn rows() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]))
    }

    async fn open(s: &Session, stream: &str) -> PushIngest {
        let target = PushTarget {
            catalog: None,
            schema: None,
            table: "t".to_owned(),
            stream: stream.to_owned(),
        };
        s.open_push(target, rows(), PushStart::New).await.unwrap()
    }

    /// Appends one row whose value and offset are `id`.
    async fn append(p: &mut PushIngest, id: i64) -> Result<u64, KrishivError> {
        let ids = Arc::new(Int64Array::from(vec![id]));
        let batch = RecordBatch::try_new(rows(), vec![ids]).unwrap();
        p.append(futures::stream::iter([Ok((batch, id))])).await
    }

    async fn ids(s: &Session) -> Vec<i32> {
        let batches = sql(s, "SELECT id FROM t ORDER BY id").await;
        let columns = batches.iter().map(|b| b.column(0).as_any());
        columns
            .flat_map(|c| c.downcast_ref::<Int32Array>().unwrap().iter().flatten())
            .collect()
    }

    /// The one open window, once a stream has handed its group in to it.
    async fn window_with_a_group(s: &Session) -> Arc<Window> {
        let lanes: Vec<_> = locked(&s.state.runtime.pushes.lanes)
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        let [lane] = <[Arc<Lane>; 1]>::try_from(lanes).unwrap();
        let window = Arc::clone(&locked(&lane.windows).first().unwrap().1);
        let (tell, told) = oneshot::channel();
        let seen = Arc::clone(&window);
        std::thread::spawn(move || {
            let end = Instant::now() + Duration::from_secs(60);
            while locked(&seen.inner).submitted.is_empty() {
                // Without an answer, the test fails at the `unwrap` below.
                if Instant::now() > end {
                    return;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            let _ = tell.send(());
        });
        told.await.unwrap();
        window
    }

    #[test]
    fn a_new_call_ends_one_that_waits_for_its_commit() {
        block_on(async {
            let (s, _dir) = table().await;
            let (mut old, mut b) = (open(&s, "a").await, open(&s, "b").await);
            let _clocks = (old.join(LONG, u64::MAX), b.join(LONG, u64::MAX));
            // The older call's group is handed in and waits for `b`, which sends none.
            let (waited, (mut new, window)) = futures::join!(append(&mut old, 9), async {
                let window = window_with_a_group(&s).await;
                (open(&s, "a").await, window)
            });
            assert_eq!(
                waited.unwrap_err().error_class(),
                ErrorClass::KrishivIngestFenced
            );
            // It ended while its group was still waiting, not in the commit.
            assert_eq!(locked(&window.inner).submitted.len(), 1);
            drop(b);
            append(&mut new, 1).await.unwrap();
            assert_eq!(ids(&s).await, [1]);
        });
    }

    #[test]
    fn a_drain_takes_no_new_stream_or_group_and_commits_the_one_it_has() {
        // The clock of the timeouts below: `block_on` here has none.
        let clock = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .unwrap();
        let _entered = clock.enter();
        block_on(async {
            let (s, _dir) = table().await;
            let (mut a, mut b) = (open(&s, "a").await, open(&s, "b").await);
            let _clocks = (a.join(LONG, u64::MAX), b.join(LONG, u64::MAX));
            let draining = ErrorClass::KrishivServerDraining;
            let both = futures::future::join(append(&mut a, 1), async {
                window_with_a_group(&s).await;
                s.state.runtime.set_draining(true);
                let refused = append(&mut b, 2).await.unwrap_err();
                assert_eq!(refused.error_class(), draining);
                let target = PushTarget {
                    catalog: None,
                    schema: None,
                    table: "t".to_owned(),
                    stream: "c".to_owned(),
                };
                let refused = s.open_push(target, rows(), PushStart::New).await;
                assert_eq!(refused.unwrap_err().error_class(), draining);
            });
            // The commit waits for `b` no longer, though its caller still holds the stream.
            let (landed, ()) = tokio::time::timeout(Duration::from_secs(60), both)
                .await
                .unwrap();
            assert_eq!(landed.unwrap(), 1);
            s.state.runtime.set_draining(false);
            // Nor for a stream that has ended and joins again.
            let _clocks = (a.join(LONG, u64::MAX), b.join(LONG, u64::MAX));
            let both = futures::future::join(append(&mut a, 2), async {
                window_with_a_group(&s).await;
                append(&mut b, 3).await.unwrap_err();
            });
            let (landed, ()) = tokio::time::timeout(Duration::from_secs(60), both)
                .await
                .unwrap();
            assert_eq!(landed.unwrap(), 1);
            s.state.runtime.set_draining(true);
            assert_eq!(append(&mut a, 4).await.unwrap_err().error_class(), draining);
            s.state.runtime.set_draining(false);
            assert_eq!(ids(&s).await, [1, 2]);
        });
    }

    #[test]
    fn an_idempotency_key_set_after_the_check_does_not_reach_the_write() {
        block_on(async {
            let (s, _dir) = table().await;
            let (mut a, mut b) = (open(&s, "a").await, open(&s, "b").await);
            let _clocks = (a.join(LONG, u64::MAX), b.join(LONG, u64::MAX));
            let (told, ()) = futures::join!(append(&mut a, 1), async {
                let window = window_with_a_group(&s).await;
                let group = locked(&window.inner).submitted.pop().unwrap();
                // What `commit` does, with a `SET` between its check and its write.
                let mark = group.check().await.unwrap();
                sql(&s, "SET krishiv.write.idempotencyKey=k").await;
                let groups = [(group, mark)];
                let refused = write(&groups).await.unwrap_err();
                assert_eq!(refused.error_class(), ErrorClass::KrishivUnsupportedFeature);
                let [(group, _)] = groups;
                // The key is one the group's session sees.
                assert!(group.check().await.is_err());
                group.answer(Err(refused));
            });
            assert_eq!(
                told.unwrap_err().error_class(),
                ErrorClass::KrishivUnsupportedFeature
            );
            sql(&s, "RESET krishiv.write.idempotencyKey").await;
            assert_eq!(ids(&s).await, Vec::<i32>::new());
        });
    }
}
