// SPDX-License-Identifier: Apache-2.0
//! `MvDelta` (the keyed checks and counts of §2.2) and `commit_delta` (§3.2) over a scripted
//! table.
#![expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing; never runs on a compute worker"
)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::{Array as _, Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::FutureExt as _;
use krishiv_common::error::ErrorClass;
use krishiv_types::batch::{Batch, Weights};

use super::*;
use crate::mv_table::{MvTable, OwnCommit, SinkMark};

const Q: &str = "8f2c1d6e-0b6a-4c1e-9d2f-5a7b3c4d5e6f";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Float64, true),
    ]))
}

/// Rows `(k, v)` with weights.
fn rows(r: &[(Option<i64>, f64, i64)]) -> Batch {
    let data = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(r.iter().map(|x| x.0).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(
                r.iter().map(|x| x.1).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Batch::with_weights(
        data,
        Weights::Column(Int64Array::from(r.iter().map(|x| x.2).collect::<Vec<_>>())),
    )
    .unwrap()
}

fn total(b: &[RecordBatch]) -> usize {
    b.iter().map(RecordBatch::num_rows).sum()
}

#[test]
fn a_keyed_change_counts_updates_deletes_and_inserts() {
    // k=1 updated, k=2 deleted, k=3 and NULL inserted.
    let d = MvDelta::new(
        "cat.db.mv",
        Some(vec![0]),
        vec![rows(&[
            (Some(1), 1.0, -1),
            (Some(1), 2.0, 1),
            (Some(2), 3.0, -1),
            (Some(3), 4.0, 1),
            (None, 5.0, 1),
        ])],
    )
    .unwrap();
    assert_eq!(
        d.counts(),
        DeltaCounts {
            source_rows: 4,
            updated: 1,
            deleted: 1,
            inserted: 2,
        }
    );
    assert_eq!(total(d.retractions()), 2);
    assert_eq!(total(d.inserts()), 3);
    // The pure inserts are probed against the table: k=3 and NULL, not the update's new row.
    assert_eq!(total(d.fresh()), 2);
    let mut keys: Vec<Option<i64>> = d
        .fresh()
        .iter()
        .flat_map(|b| {
            let k = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone();
            (0..k.len()).map(move |i| (!k.is_null(i)).then(|| k.value(i)))
        })
        .collect();
    keys.sort();
    assert_eq!(keys, vec![None, Some(3)]);
    assert!(!d.is_empty());
}

#[test]
fn a_bag_change_makes_one_copy_per_weight() {
    let d = MvDelta::new(
        "mv",
        None,
        vec![rows(&[(Some(1), 1.0, -2), (Some(1), 1.0, 3)])],
    )
    .unwrap();
    assert_eq!(total(d.retractions()), 2);
    assert_eq!(total(d.inserts()), 3);
    assert!(d.fresh().is_empty());
    assert_eq!(
        d.counts(),
        DeltaCounts {
            source_rows: 5,
            updated: 0,
            deleted: 2,
            inserted: 3,
        }
    );
    assert_eq!(d.identity(), vec![0, 1]);
}

#[test]
fn keyed_insert_disagreements_fail_before_any_lake_io() {
    for change in [
        rows(&[(Some(1), 1.0, 2)]),
        rows(&[(Some(1), 1.0, 1), (Some(1), 2.0, 1)]),
    ] {
        let e = MvDelta::new("cat.db.mv", Some(vec![0]), vec![change]).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivMvTableStateMismatch,
            "{e}"
        );
        assert!(e.message().contains("cat.db.mv"), "{e}");
    }
    // A bag MV takes both: duplicates are legal.
    MvDelta::new("mv", None, vec![rows(&[(Some(1), 1.0, 2)])]).unwrap();
}

#[test]
fn identity_bytes_are_null_safe_and_bit_exact() {
    let d = MvDelta::new("mv", None, vec![rows(&[(Some(1), 0.0, 1)])]).unwrap();
    let enc = d.encoder().unwrap();
    let b = rows(&[
        (Some(1), 0.0, 1),
        (Some(1), -0.0, 1),
        (None, 0.0, 1),
        (None, 0.0, 1),
        (Some(1), f64::NAN, 1),
    ]);
    let k = enc.encode_batch(b.data()).unwrap();
    assert_ne!(k[0], k[1], "-0.0 is stored apart from 0.0");
    assert_eq!(k[2], k[3], "NULL equals NULL");
    assert_ne!(k[0], k[2]);
    assert_ne!(k[0], k[4]);
    // A global aggregate has no key column: every row is the one key.
    let g = MvDelta::new("mv", Some(vec![]), vec![rows(&[(Some(1), 0.0, -1)])]).unwrap();
    let k = g.encoder().unwrap().encode_batch(b.data()).unwrap();
    assert!(k.iter().all(Vec::is_empty));
}

#[test]
fn a_batch_without_an_identity_column_is_an_error_not_a_panic() {
    let d = MvDelta::new("mv", None, vec![rows(&[(Some(1), 0.0, 1)])]).unwrap();
    let enc = d.encoder().unwrap();
    let b = rows(&[(Some(1), 0.0, 1)]);
    let none = b.data().project(&[]).unwrap();
    assert!(
        enc.encode_batch(&none).is_err(),
        "a missing identity column is an error"
    );
}

/// A table whose checks and attempts are scripted in order; records the calls.
struct Script {
    own: Mutex<Vec<Option<OwnCommit>>>,
    checks: Mutex<Vec<TableCheck>>,
    attempts: Mutex<Vec<DeltaAttempt>>,
    calls: Mutex<Vec<String>>,
}

fn v(n: u64) -> TableVersion {
    TableVersion::Delta { version: n }
}

fn race() -> DeltaAttempt {
    DeltaAttempt::LostRace(crate::error::internal("lost".into()))
}

impl Script {
    fn new(
        own: Vec<Option<OwnCommit>>,
        checks: Vec<TableCheck>,
        attempts: Vec<DeltaAttempt>,
    ) -> Self {
        Self {
            own: Mutex::new(own),
            checks: Mutex::new(checks),
            attempts: Mutex::new(attempts),
            calls: Mutex::new(Vec::new()),
        }
    }
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
    fn next<T>(list: &Mutex<Vec<T>>) -> Option<T> {
        let mut l = list.lock().unwrap();
        (!l.is_empty()).then(|| l.remove(0))
    }
}

impl MvTable for Script {
    fn check<'a>(
        &'a self,
        since: TableVersion,
        _own: &'a SinkMark,
        _table_id: &'a str,
    ) -> BoxFuture<'a, Result<TableCheck>> {
        self.calls.lock().unwrap().push(format!("check {since:?}"));
        let c = Self::next(&self.checks).expect("a scripted check");
        async move { Ok(c) }.boxed()
    }

    fn newest_own_commit<'a>(
        &'a self,
        _own: &'a SinkMark,
    ) -> BoxFuture<'a, Result<Option<OwnCommit>>> {
        let o = Self::next(&self.own).flatten();
        async move { Ok(o) }.boxed()
    }
}

impl MvSink for Script {
    fn admit_fence<'a>(
        &'a self,
        _commit: &'a MvCommit,
        _table_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        async { Ok(()) }.boxed()
    }

    fn append<'a>(
        &'a self,
        _commit: &'a MvCommit,
        _table_id: &'a str,
        _head: TableVersion,
        _rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<TableVersion>> {
        unreachable!("not appended")
    }

    fn overwrite<'a>(
        &'a self,
        _commit: &'a MvCommit,
        _table_id: &'a str,
        _schema: SchemaRef,
        _rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<SinkCommit>> {
        unreachable!("not overwritten")
    }

    fn apply_delta<'a>(
        &'a self,
        _commit: &'a MvCommit,
        _table_id: &'a str,
        head: TableVersion,
        delta: &'a MvDelta,
    ) -> BoxFuture<'a, Result<DeltaAttempt>> {
        self.calls.lock().unwrap().push(format!(
            "apply -{} +{} on {head:?}",
            total(delta.retractions()),
            total(delta.inserts())
        ));
        let a = Self::next(&self.attempts).expect("a scripted attempt");
        async move { Ok(a) }.boxed()
    }
}

fn commit(epoch: u64) -> MvCommit {
    MvCommit::new(SinkMark::new(Q, "s0").unwrap(), epoch, BTreeMap::new())
}

fn change() -> MvDelta {
    MvDelta::new(
        "mv",
        Some(vec![0]),
        vec![rows(&[(Some(1), 1.0, -1), (Some(1), 2.0, 1)])],
    )
    .unwrap()
}

#[tokio::test]
async fn a_clean_delta_applies_on_the_checked_head() {
    let t = Script::new(
        vec![None],
        vec![TableCheck::Clean { head: v(4) }],
        vec![DeltaAttempt::Done(SinkCommit::Committed { version: v(5) })],
    );
    let out = commit_delta(&t, &commit(2), v(3), "t", &change())
        .await
        .unwrap();
    assert_eq!(out, SinkCommit::Committed { version: v(5) });
    assert_eq!(
        t.calls(),
        [
            format!("check {:?}", v(3)),
            format!("apply -1 +1 on {:?}", v(4))
        ]
    );
}

#[tokio::test]
async fn a_replay_is_a_no_op_and_an_empty_change_is_skipped() {
    let t = Script::new(
        vec![Some(OwnCommit::new(v(7), 2, Vec::new()))],
        vec![],
        vec![],
    );
    let out = commit_delta(&t, &commit(2), v(3), "t", &change())
        .await
        .unwrap();
    assert_eq!(out, SinkCommit::NoOp { version: v(7) });
    let empty = MvDelta::new("mv", Some(vec![0]), Vec::new()).unwrap();
    let t = Script::new(vec![None], vec![], vec![]);
    let out = commit_delta(&t, &commit(2), v(3), "t", &empty)
        .await
        .unwrap();
    assert_eq!(out, SinkCommit::SkippedEmpty);
    assert!(t.calls().is_empty(), "no check, no write");
}

#[tokio::test]
async fn a_table_not_clean_applies_nothing() {
    let dirty = TableCheck::HistoryExpired { head: v(9) };
    let t = Script::new(vec![None], vec![dirty.clone()], vec![]);
    let out = commit_delta(&t, &commit(2), v(3), "t", &change())
        .await
        .unwrap();
    assert_eq!(out, SinkCommit::NotClean(dirty));
    assert_eq!(t.calls().len(), 1);
}

/// §3.2 step 5: a lost race checks `checked` again (not the head it lost on), then resolves on
/// the new head; a winner holding this mark is a no-op; a dirty re-check is the outcome.
#[tokio::test]
async fn a_lost_race_rechecks_the_checked_version() {
    let t = Script::new(
        vec![None, None],
        vec![
            TableCheck::Clean { head: v(4) },
            TableCheck::Clean { head: v(6) },
        ],
        vec![
            race(),
            DeltaAttempt::Done(SinkCommit::Committed { version: v(7) }),
        ],
    );
    let out = commit_delta(&t, &commit(2), v(3), "t", &change())
        .await
        .unwrap();
    assert_eq!(out, SinkCommit::Committed { version: v(7) });
    assert_eq!(
        t.calls(),
        [
            format!("check {:?}", v(3)),
            format!("apply -1 +1 on {:?}", v(4)),
            format!("check {:?}", v(3)),
            format!("apply -1 +1 on {:?}", v(6)),
        ]
    );
    // The winner was this group, committed by another process.
    let t = Script::new(
        vec![None, Some(OwnCommit::new(v(5), 2, Vec::new()))],
        vec![TableCheck::Clean { head: v(4) }],
        vec![race()],
    );
    let out = commit_delta(&t, &commit(2), v(3), "t", &change())
        .await
        .unwrap();
    assert_eq!(out, SinkCommit::NoOp { version: v(5) });
    // The winner was a foreign write.
    let dirty = TableCheck::ModifiedExternally {
        head: v(5),
        version: v(5),
        writer: None,
    };
    let t = Script::new(
        vec![None, None],
        vec![TableCheck::Clean { head: v(4) }, dirty.clone()],
        vec![race()],
    );
    let out = commit_delta(&t, &commit(2), v(3), "t", &change())
        .await
        .unwrap();
    assert_eq!(out, SinkCommit::NotClean(dirty));
}

#[tokio::test]
async fn lost_races_are_bounded() {
    let n = MAX_DELTA_ATTEMPTS;
    let t = Script::new(
        vec![None; n],
        (0..n)
            .map(|i| TableCheck::Clean {
                head: v(4 + i as u64),
            })
            .collect(),
        (0..n).map(|_| race()).collect(),
    );
    let e = commit_delta(&t, &commit(2), v(3), "t", &change())
        .await
        .unwrap_err();
    assert!(e.message().contains("lost"), "{e}");
    assert_eq!(t.calls().len(), 2 * n);
}

#[tokio::test]
async fn the_formats_retry_budget_bounds_lost_races() {
    let n = 3;
    let t = Script::new(
        vec![None; n],
        (0..n)
            .map(|i| TableCheck::Clean {
                head: v(4 + i as u64),
            })
            .collect(),
        (0..n).map(|_| race()).collect(),
    );
    let c = commit(2).with_max_attempts(n as u64);
    assert_eq!(c.max_attempts(), n);
    let e = commit_delta(&t, &c, v(3), "t", &change())
        .await
        .unwrap_err();
    assert!(e.message().contains("lost"), "{e}");
    assert_eq!(t.calls().len(), 2 * n);
    assert_eq!(commit(2).with_max_attempts(0).max_attempts(), 1);
}

#[test]
fn an_empty_keyed_change_has_an_encoder_without_columns() {
    let d = MvDelta::new("cat.db.mv", Some(vec![0]), Vec::new()).unwrap();
    assert!(d.is_empty());
    assert!(d.encoder().unwrap().columns.is_empty());
}

#[test]
fn a_huge_weight_is_refused_before_any_copy_is_made() {
    let e = MvDelta::new("mv", None, vec![rows(&[(Some(1), 0.0, 1_000_000_000)])]).unwrap_err();
    assert!(e.to_string().contains("UNABLE_TO_ACQUIRE_MEMORY"), "{e}");
    let e = MvDelta::new("mv", None, vec![rows(&[(Some(1), 0.0, i64::MIN)])]).unwrap_err();
    assert!(e.to_string().contains("UNABLE_TO_ACQUIRE_MEMORY"), "{e}");
    // A small weight is unchanged.
    MvDelta::new("mv", None, vec![rows(&[(Some(1), 0.0, 3)])]).unwrap();
}

/// A reservation of `limit` bytes' pool for the copies of a change.
fn reservation(
    limit: usize,
) -> (
    Arc<dyn krishiv_memory::MemoryPool>,
    krishiv_memory::Reservation,
) {
    use krishiv_memory::{ConsumerHandle, MemoryConfig, MemoryPool as _, TreePool};
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    });
    let pool: Arc<dyn krishiv_memory::MemoryPool> = pool.child("delta", None);
    let r = ConsumerHandle::register(Arc::clone(&pool), "mv delta", None).reservation();
    (pool, r)
}

#[test]
fn a_change_whose_copies_do_not_fit_its_reservation_is_refused_then_a_fitting_one_is_sized() {
    let change = || vec![rows(&[(Some(1), 0.0, 1_000), (Some(2), 0.0, 1_000)])];
    let (_p, mut small) = reservation(1_024);
    let e = MvDelta::with_reservation("mv", None, change(), &mut small).unwrap_err();
    assert!(e.to_string().contains("UNABLE_TO_ACQUIRE_MEMORY"), "{e}");
    assert_eq!(small.size(), 0, "a refused change holds nothing");

    let (_p, mut big) = reservation(64 << 20);
    let d = MvDelta::with_reservation("mv", None, change(), &mut big).unwrap();
    assert!(!d.is_empty());
    assert!(big.size() > 0, "the copies are charged to the reservation");
    let held = big.size();
    drop(d);
    assert_eq!(
        big.size(),
        held,
        "the caller releases the bytes, not the delta"
    );
}

#[test]
fn the_unmetered_refusal_names_the_size_of_the_change() {
    let e = MvDelta::new("mv", None, vec![rows(&[(Some(1), 0.0, 1 << 30)])]).unwrap_err();
    let text = e.to_string();
    assert!(!text.contains("18446744073709551615"), "{text}");
}
