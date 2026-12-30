// SPDX-License-Identifier: Apache-2.0
//! Tests of the Iceberg MV sink's incremental MERGE (`mv_delta.rs`, design `0.4-M3-lake-mvs.md`
//! §2.2-§2.4, §3.2) through krishiv-exec's `commit_delta`, on `mv_sink_tests`' fixture: a keyed
//! change deletes by position and appends in one row-delta snapshot carrying the mark (operation
//! `overwrite`, `delete` or `append` as Java's `BaseRowDelta`), a bag change deletes the first
//! copies in (file path, position) order, the state mismatches write nothing, a replay is a
//! `NoOp`, a foreign append in the window is a lost race that the next check reports, a v3
//! table gets DVs and its inserts the lineage columns, a target that changes its partition spec
//! between refreshes equals a recompute, a non-main ref takes the commit, an
//! attempt onto a ref without a snapshot appends.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
use iceberg::spec::{DataFileFormat, Operation, Transform, UnboundPartitionSpec};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{
    DeltaAttempt, MvCommit, MvDelta, MvSink as _, MvTable as _, SinkCommit, TableCheck,
    TableVersion, commit_delta,
};
use krishiv_exec::planner::RowLevelOperation;
use krishiv_exec::{Executor, ExecutorConfig, TokioExecutor};
use krishiv_memory::{MemoryConfig, MemoryPool as _, TreePool};
use krishiv_types::batch::{Batch, Weights};

use super::maintenance_tests::{edit, make_current};
use super::mor_tests::{Mor, delete_entries, upgrade};
use super::mv::IcebergMvTable;
use super::mv_sink_tests::{Fixture, commit, files_settled_at, foreign, own, snapshot_of, summary};
use super::provider_tests::ixn_schema;
use super::sink_tests::{input_schema, parquet_files, provider, read_back};

const MV: &str = "cat.db.mv";

/// Rows `(id, name)` of `input_schema` (`x = id % 3`).
fn named(rows: &[(i64, &str)]) -> RecordBatch {
    let names: Vec<String> = rows.iter().map(|r| r.1.to_owned()).collect();
    let names: ArrayRef = match krishiv_types::DataType::String.to_arrow() {
        arrow_schema::DataType::Utf8View => Arc::new(arrow_array::StringViewArray::from(names)),
        _ => Arc::new(arrow_array::StringArray::from(names)),
    };
    RecordBatch::try_new(
        input_schema(),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|r| (r.0 % 3) as i32).collect::<Vec<_>>(),
            )),
            names,
        ],
    )
    .unwrap()
}

/// M1's weighted rows `(id, name, weight)`.
fn change(rows: &[(i64, &str, i64)]) -> Batch {
    let data = named(&rows.iter().map(|r| (r.0, r.1)).collect::<Vec<_>>());
    Batch::with_weights(
        data,
        Weights::Column(Int64Array::from(
            rows.iter().map(|r| r.2).collect::<Vec<_>>(),
        )),
    )
    .unwrap()
}

fn keyed(rows: &[(i64, &str, i64)]) -> MvDelta {
    MvDelta::new(MV, Some(vec![0]), vec![change(rows)]).unwrap()
}

fn bag(rows: &[(i64, &str, i64)]) -> MvDelta {
    MvDelta::new(MV, None, vec![change(rows)]).unwrap()
}

/// `id|x|name` of `(id, name)` rows, sorted by id as `read_back` is.
fn rendered(rows: &[(i64, &str)]) -> Vec<String> {
    let mut rows = rows.to_vec();
    rows.sort_by_key(|r| r.0);
    rows.iter()
        .map(|(i, n)| format!("{i}|{}|{n}", i % 3))
        .collect()
}

fn executor() -> Arc<dyn Executor> {
    TokioExecutor::new(&ExecutorConfig {
        compute_threads: 2,
        blocking_threads: 2,
        ..ExecutorConfig::default()
    })
    .unwrap()
}

/// The fixture's MV sink on `ref_name`, reading with its own executor.
fn mv_sink(f: &Fixture, ref_name: &str) -> IcebergMvTable {
    f.sink(ref_name).with_executor(executor())
}

fn apply(
    f: &Fixture,
    sink: &IcebergMvTable,
    commit: &MvCommit,
    checked: TableVersion,
    delta: &MvDelta,
) -> Result<SinkCommit, KrishivError> {
    let uuid = f.uuid();
    f.env
        .rt
        .block_on(commit_delta(sink, commit, checked, &uuid, delta))
}

fn committed(out: Result<SinkCommit, KrishivError>) -> TableVersion {
    match out {
        Ok(SinkCommit::Committed { version }) => version,
        other => panic!("not committed: {other:?}"),
    }
}

/// A table seeded with `rows` by the sink's epoch 1, and that version.
fn seeded(f: &Fixture, sink: &IcebergMvTable, rows: &[(i64, &str)]) -> TableVersion {
    f.append(sink, &commit(own(), 1), vec![named(rows)])
        .unwrap()
}

fn operation(f: &Fixture, v: &TableVersion) -> Operation {
    let m = f.catalog.metadata();
    m.snapshot_by_id(snapshot_of(v))
        .unwrap()
        .summary()
        .operation
        .clone()
}

fn summary_of(f: &Fixture, v: &TableVersion, key: &str) -> Option<String> {
    summary(&f.catalog.metadata(), snapshot_of(v), key)
}

#[test]
fn a_keyed_change_deletes_by_position_and_appends_in_one_row_delta() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let first = seeded(
        &f,
        &sink,
        &[(0, "n0"), (1, "n1"), (2, "n2"), (3, "n3"), (4, "n4")],
    );

    // Key 1 updated, key 3 deleted, key 7 inserted.
    let delta = keyed(&[(1, "n1", -1), (1, "u1", 1), (3, "n3", -1), (7, "n7", 1)]);
    let version = committed(apply(&f, &sink, &commit(own(), 2), first.clone(), &delta));

    assert_eq!(version, f.head("main"));
    let m = f.catalog.metadata();
    let snap = m.snapshot_by_id(snapshot_of(&version)).unwrap();
    assert_eq!(snap.parent_snapshot_id(), Some(snapshot_of(&first)));
    assert_eq!(snap.summary().operation, Operation::Overwrite);
    let [query, sink_id, epoch] = own().iceberg_summary(2);
    for (k, v) in [query, sink_id, epoch] {
        assert_eq!(
            summary_of(&f, &version, k).as_deref(),
            Some(v.as_str()),
            "{k}"
        );
    }
    assert_eq!(
        summary_of(&f, &version, "krishiv.mv.source-versions").as_deref(),
        Some(r#"{"db.src":"v2"}"#)
    );
    // Java's row-delta summary: one position delete file of two positions, one data file of
    // two rows.
    for (k, v) in [
        ("added-data-files", "1"),
        ("added-records", "2"),
        ("added-delete-files", "1"),
        ("added-position-delete-files", "1"),
        ("added-position-deletes", "2"),
        ("total-records", "7"),
        ("total-position-deletes", "2"),
    ] {
        assert_eq!(summary_of(&f, &version, k).as_deref(), Some(v), "{k}");
    }
    let deletes = delete_entries(&f.env, &m);
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].format, DataFileFormat::Parquet);
    assert_eq!(deletes[0].records, 2);
    assert_eq!(
        read_back(&f.env, &f.catalog),
        rendered(&[(0, "n0"), (1, "u1"), (2, "n2"), (4, "n4"), (7, "n7")])
    );
    // The commit is the sink's own: the next check from it is clean.
    let check = f
        .env
        .rt
        .block_on(sink.check(version, &own(), &f.uuid()))
        .unwrap();
    assert!(check.is_clean(), "{check:?}");
    assert_eq!(f.pool.reserved(), 0);
}

#[test]
fn a_delete_only_change_is_a_delete_snapshot_and_an_insert_only_one_an_append() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let first = seeded(&f, &sink, &[(0, "n0"), (1, "n1"), (2, "n2")]);

    let deleted = committed(apply(
        &f,
        &sink,
        &commit(own(), 2),
        first,
        &keyed(&[(0, "n0", -1), (2, "n2", -1)]),
    ));
    assert_eq!(operation(&f, &deleted), Operation::Delete);
    assert_eq!(read_back(&f.env, &f.catalog), rendered(&[(1, "n1")]));

    let appended = committed(apply(
        &f,
        &sink,
        &commit(own(), 3),
        deleted,
        &keyed(&[(5, "n5", 1)]),
    ));
    assert_eq!(operation(&f, &appended), Operation::Append);
    assert_eq!(
        summary_of(&f, &appended, "krishiv.epoch").as_deref(),
        Some("3")
    );
    assert_eq!(
        read_back(&f.env, &f.catalog),
        rendered(&[(1, "n1"), (5, "n5")])
    );
}

#[test]
fn an_attempt_onto_a_ref_without_a_snapshot_appends() {
    // `check` refuses a version without a snapshot (an MV's first refresh is a full refresh),
    // so the attempt is driven directly: inserts append, a retraction has no row.
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let out = f
        .env
        .rt
        .block_on(sink.apply_delta(
            &commit(own(), 1),
            "t",
            f.head("main"),
            &keyed(&[(1, "n1", 1), (2, "n2", 1)]),
        ))
        .unwrap();
    let DeltaAttempt::Done(SinkCommit::Committed { version }) = out else {
        panic!("not committed: {out:?}");
    };
    assert_eq!(operation(&f, &version), Operation::Append);
    assert_eq!(
        summary_of(&f, &version, "krishiv.epoch").as_deref(),
        Some("1")
    );
    assert_eq!(
        read_back(&f.env, &f.catalog),
        rendered(&[(1, "n1"), (2, "n2")])
    );

    let g = Fixture::new(ixn_schema());
    let s = mv_sink(&g, "main");
    let err = g
        .env
        .rt
        .block_on(s.apply_delta(
            &commit(own(), 1),
            "t",
            g.head("main"),
            &keyed(&[(1, "n1", -1)]),
        ))
        .unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivMvTableStateMismatch,
        "{err}"
    );
    assert_eq!(g.catalog.metadata().snapshots().count(), 0);
}

/// The live row ids `(data file path, position)` of rows with `id = <id>`, sorted.
fn copies(f: &Fixture, id: i64) -> Vec<(String, i64)> {
    let mor = Mor::over(
        &f.env,
        provider(&f.env, &f.catalog.location(), &f.catalog),
        RowLevelOperation::Delete,
    );
    let mut out: Vec<(String, i64)> = mor
        .ids(&format!("id = {id}"))
        .into_iter()
        .map(|(file, pos)| {
            let (entry, _) = mor.p.touched(&[file]).unwrap().pop().unwrap();
            (entry.file.path.clone(), pos)
        })
        .collect();
    out.sort();
    out
}

#[test]
fn a_bag_change_deletes_the_first_copies_in_path_and_position_order() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    // Two files, each holding two copies of (2, n2) around other rows.
    let first = f
        .append(
            &sink,
            &commit(own(), 1),
            vec![named(&[(5, "n5"), (2, "n2"), (6, "n6"), (2, "n2")])],
        )
        .unwrap();
    let second = f
        .append(
            &sink,
            &commit(own(), 2),
            vec![named(&[(2, "n2"), (7, "n7"), (2, "n2")])],
        )
        .unwrap();
    let before = copies(&f, 2);
    assert_eq!(before.len(), 4);
    let _ = first;

    let version = committed(apply(
        &f,
        &sink,
        &commit(own(), 3),
        second,
        &bag(&[(2, "n2", -3), (8, "n8", 2)]),
    ));
    let after = copies(&f, 2);
    // The first three in (path, position) order are gone; the last stays.
    assert_eq!(after, before[3..].to_vec());
    assert_eq!(
        summary_of(&f, &version, "added-position-deletes").as_deref(),
        Some("3")
    );
    assert_eq!(
        read_back(&f.env, &f.catalog),
        rendered(&[
            (2, "n2"),
            (5, "n5"),
            (6, "n6"),
            (7, "n7"),
            (8, "n8"),
            (8, "n8")
        ])
    );
}

#[test]
fn a_mismatch_writes_nothing() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let first = seeded(&f, &sink, &[(0, "n0"), (1, "n1")]);
    let files = parquet_files(&f.env, false).len();
    let snapshots = f.catalog.metadata().snapshots().count();
    for (delta, reason) in [
        // A retraction of a key the table does not hold.
        (keyed(&[(9, "n9", -1)]), "no row"),
        // A retraction of a stored row with other values is another row in a bag.
        (bag(&[(1, "other", -1)]), "bag values"),
        // More copies than the table holds.
        (bag(&[(1, "n1", -2)]), "bag copies"),
        // A keyed insert of a key the table holds, without its retraction.
        (keyed(&[(1, "u1", 1)]), "fresh key present"),
    ] {
        let err = apply(&f, &sink, &commit(own(), 2), first.clone(), &delta).unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivMvTableStateMismatch,
            "{reason}: {err}"
        );
    }
    assert_eq!(f.catalog.metadata().snapshots().count(), snapshots);
    assert_eq!(files_settled_at(&f, files), files);
    assert_eq!(
        read_back(&f.env, &f.catalog),
        rendered(&[(0, "n0"), (1, "n1")])
    );
    assert_eq!(f.pool.reserved(), 0);
}

#[test]
fn a_replay_is_a_noop() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let first = seeded(&f, &sink, &[(0, "n0"), (1, "n1")]);
    let delta = keyed(&[(0, "n0", -1), (0, "u0", 1)]);
    let version = committed(apply(&f, &sink, &commit(own(), 2), first.clone(), &delta));
    let snapshots = f.catalog.metadata().snapshots().count();

    let again = apply(&f, &sink, &commit(own(), 2), first, &delta).unwrap();
    assert_eq!(again, SinkCommit::NoOp { version });
    assert_eq!(f.catalog.metadata().snapshots().count(), snapshots);
    assert_eq!(
        read_back(&f.env, &f.catalog),
        rendered(&[(0, "u0"), (1, "n1")])
    );
}

/// Another run of this very sink is no lost race: the write ends (commit protocol §7.2 "The
/// writer in the mark").
#[test]
fn another_runs_commit_in_the_window_is_refused_not_retried() {
    use super::mv_writer_tests::{by, run};
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let first = seeded(&f, &sink, &[(0, "n0"), (1, "n1")]);
    let other = f.sink("main");
    let landed = super::mv_race_tests::staged(&f, || {
        f.append(&other, &by(run(8, 1), 2), vec![named(&[(10, "n10")])])
            .unwrap();
    });
    let theirs = landed.0.current_snapshot_id();
    let files = parquet_files(&f.env, false).len();
    let fired = super::mv_race_tests::in_the_window(&f.catalog, landed);

    let delta = keyed(&[(0, "n0", -1), (5, "n5", 1)]);
    let err = apply(&f, &sink, &by(run(7, 1), 2), first, &delta).unwrap_err();
    assert_eq!(
        err.error_class(),
        krishiv_common::error::ErrorClass::KrishivSinkWriterConflict,
        "{err}"
    );
    assert!(fired.load(Ordering::SeqCst), "it landed in the window");
    assert_eq!(f.catalog.metadata().current_snapshot_id(), theirs);
    assert_eq!(files_settled_at(&f, files), files);
}

/// A delta stores the writer token, and one under a lower token is refused on its base and
/// when the higher one lands in the window.
#[test]
fn a_delta_stores_its_token_and_a_lower_one_is_refused() {
    use super::mv_fence_tests::{assert_fenced, fenced, stored};
    use krishiv_common::error::ErrorClass::KrishivSinkWriterFencedLowerToken as LowerToken;
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let first = seeded(&f, &sink, &[(0, "n0"), (1, "n1")]);
    let delta = keyed(&[(0, "n0", -1), (5, "n5", 1)]);
    apply(&f, &sink, &fenced(own(), 2, Some(5), 1), first, &delta).unwrap();
    let text = stored(&f).unwrap();
    assert!(text.starts_with("v1:5/"), "{text}");
    let rows = rendered(&[(1, "n1"), (5, "n5")]);
    assert_eq!(read_back(&f.env, &f.catalog), rows);

    let delta = keyed(&[(1, "n1", -1)]);
    let old = fenced(own(), 3, Some(4), 9);
    let err = apply(&f, &sink, &old, f.head("main"), &delta).unwrap_err();
    assert_fenced(&err, LowerToken);

    let other = f.sink("main");
    let head = f.head("main");
    let landed = super::mv_race_tests::staged(&f, || {
        let newer = fenced(own(), 3, Some(6), 1);
        f.append(&other, &newer, vec![named(&[(10, "n10")])])
            .unwrap();
    });
    let theirs = landed.0.current_snapshot_id();
    let files = parquet_files(&f.env, false).len();
    let fired = super::mv_race_tests::in_the_window(&f.catalog, landed);
    let mine = fenced(own(), 3, Some(5), 1);
    let err = apply(&f, &sink, &mine, head, &delta).unwrap_err();
    assert_fenced(&err, LowerToken);
    assert!(fired.load(Ordering::SeqCst), "it landed in the window");
    assert_eq!(f.catalog.metadata().current_snapshot_id(), theirs);
    assert_eq!(files_settled_at(&f, files), files);
}

#[test]
fn a_foreign_append_in_the_window_loses_the_race_and_the_next_check_reports_it() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let first = seeded(&f, &sink, &[(0, "n0"), (1, "n1")]);
    let other = f.sink("main");
    let landed = super::mv_race_tests::staged(&f, || {
        f.append(&other, &commit(foreign(), 1), vec![named(&[(10, "n10")])])
            .unwrap();
    });
    let theirs = landed.0.current_snapshot_id().unwrap();
    let files = parquet_files(&f.env, false).len();
    let fired = super::mv_race_tests::in_the_window(&f.catalog, landed);

    let out = apply(
        &f,
        &sink,
        &commit(own(), 2),
        first,
        &keyed(&[(0, "n0", -1), (5, "n5", 1)]),
    )
    .unwrap();
    assert!(
        fired.load(Ordering::SeqCst),
        "the append landed in the window"
    );
    let SinkCommit::NotClean(TableCheck::ModifiedExternally { writer, .. }) = out else {
        panic!("not ModifiedExternally: {out:?}");
    };
    assert_eq!(writer, Some(foreign()));
    assert_eq!(f.catalog.metadata().current_snapshot_id(), Some(theirs));
    // The lost attempt's data and delete files are gone (the foreign append's file, written
    // before the window, stays).
    assert_eq!(files_settled_at(&f, files), files);
    assert_eq!(f.pool.reserved(), 0);
}

#[test]
fn a_v3_table_gets_dvs_and_its_inserts_lineage() {
    let f = Fixture::new(ixn_schema());
    upgrade(&f.env, &f.catalog);
    let sink = mv_sink(&f, "main");
    let first = seeded(&f, &sink, &[(0, "n0"), (1, "n1"), (2, "n2")]);
    let version = committed(apply(
        &f,
        &sink,
        &commit(own(), 2),
        first,
        &keyed(&[(1, "n1", -1), (1, "u1", 1)]),
    ));
    assert_eq!(operation(&f, &version), Operation::Overwrite);
    let m = f.catalog.metadata();
    let deletes = delete_entries(&f.env, &m);
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].format, DataFileFormat::Puffin);
    assert_eq!(summary_of(&f, &version, "added-dvs").as_deref(), Some("1"));
    assert_eq!(
        read_back(&f.env, &f.catalog),
        rendered(&[(0, "n0"), (1, "u1"), (2, "n2")])
    );
    // Row lineage: the inserted row got a fresh row id after the seeded rows' and the commit's
    // sequence number; the rows the delta left alone keep both.
    let lineage = super::cow_tests::lineage_rows(&f.env, &f.catalog);
    // `id|_row_id|_last_updated_sequence_number`: ids 0 and 2 keep their row ids and sequence 1;
    // the replacement of id 1 takes the next row id (3) and the commit's sequence number (2).
    assert_eq!(lineage, ["0|0|1", "1|3|2", "2|2|1"]);
    assert!(m.next_row_id() >= 4, "next-row-id {}", m.next_row_id());
}

/// The view's own table changes its partition spec between two refreshes: the change deletes rows
/// of the older spec's files, its inserts take the new spec, and the table is the full recompute.
#[test]
fn a_target_that_changes_its_spec_between_refreshes_equals_a_recompute() {
    for v3 in [false, true] {
        let f = Fixture::new(ixn_schema());
        if v3 {
            upgrade(&f.env, &f.catalog);
        }
        let sink = mv_sink(&f, "main");
        let mut version = seeded(&f, &sink, &[(0, "n0"), (1, "n1"), (2, "n2"), (3, "n3")]);
        let specs = [
            (2, "x_identity", Transform::Identity),
            (1, "id_bucket", Transform::Bucket(4)),
        ];
        let changes = [
            keyed(&[(1, "n1", -1), (1, "u1", 1), (3, "n3", -1), (7, "n7", 1)]),
            // Row 0 is in a file of the first spec, rows 1 and 7 in files of the second.
            bag(&[(0, "n0", -1), (1, "u1", -1), (7, "n7", -1), (7, "u7", 1)]),
        ];
        let recomputed: [&[(i64, &str)]; 2] = [
            &[(0, "n0"), (1, "u1"), (2, "n2"), (7, "n7")],
            &[(2, "n2"), (7, "u7")],
        ];
        for (i, ((source, name, transform), delta)) in specs.into_iter().zip(&changes).enumerate() {
            let spec = UnboundPartitionSpec::builder()
                .add_partition_field(source, name, transform)
                .unwrap()
                .build();
            let meta = edit(f.catalog.metadata(), |b| {
                b.add_partition_spec(spec)
                    .unwrap()
                    .set_default_partition_spec(-1)
                    .unwrap()
            });
            make_current(&f.catalog, meta, &format!("respec-{i}"));
            let epoch = 2 + u64::try_from(i).unwrap();
            version = committed(apply(&f, &sink, &commit(own(), epoch), version, delta));
            assert_eq!(
                read_back(&f.env, &f.catalog),
                rendered(recomputed[i]),
                "v3 {v3}, change {i}"
            );
            let check = f
                .env
                .rt
                .block_on(sink.check(version.clone(), &own(), &f.uuid()));
            assert!(check.unwrap().is_clean(), "v3 {v3}, change {i}");
        }
        assert_eq!(f.pool.reserved(), 0);
    }
}

#[test]
fn a_non_main_ref_takes_the_row_delta_and_main_stays() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "mv");
    let first = seeded(&f, &sink, &[(0, "n0"), (1, "n1")]);
    let main = f.sink("main");
    let on_main = f
        .append(&main, &commit(foreign(), 1), vec![named(&[(9, "n9")])])
        .unwrap();
    let version = committed(apply(
        &f,
        &sink,
        &commit(own(), 2),
        first.clone(),
        &keyed(&[(0, "n0", -1), (4, "n4", 1)]),
    ));
    assert_eq!(version, f.head("mv"));
    assert_eq!(f.head("main"), on_main);
    let m = f.catalog.metadata();
    assert_eq!(
        m.snapshot_by_id(snapshot_of(&version))
            .unwrap()
            .parent_snapshot_id(),
        Some(snapshot_of(&first))
    );
    assert_eq!(read_back(&f.env, &f.catalog), rendered(&[(9, "n9")]));
}

#[test]
fn a_resolution_the_pool_cannot_hold_is_refused_before_any_write() {
    let f = Fixture::new(ixn_schema());
    let first = seeded(&f, &mv_sink(&f, "main"), &[(0, "n0"), (1, "n1")]);
    let files = parquet_files(&f.env, false).len();
    let snapshots = f.catalog.metadata().snapshots().count();
    // A pool of 16 bytes holds no identity entry (`ENTRY_BYTES` alone is 64).
    let tiny = TreePool::new(&MemoryConfig::default()).child("tiny", Some(16));
    let sink = f
        .sink_in("main", Arc::clone(&tiny))
        .with_executor(executor());
    let err = apply(
        &f,
        &sink,
        &commit(own(), 2),
        first,
        &keyed(&[(1, "u1", 1), (1, "n1", -1)]),
    )
    .unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::UnableToAcquireMemory,
        "{err}"
    );
    assert_eq!(f.catalog.metadata().snapshots().count(), snapshots);
    assert_eq!(files_settled_at(&f, files), files);
    assert_eq!(tiny.reserved(), 0);
}

#[test]
fn an_absent_branch_does_not_inherit_the_files_of_main() {
    let f = Fixture::new(ixn_schema());
    seeded(&f, &mv_sink(&f, "main"), &[(0, "n0")]);
    let snapshots = f.catalog.metadata().snapshots().count();
    let branch = mv_sink(&f, "mv");
    let err = f
        .env
        .rt
        .block_on(branch.apply_delta(
            &commit(own(), 1),
            "t",
            f.head("mv"),
            &keyed(&[(5, "n5", 1)]),
        ))
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError, "{err}");
    assert_eq!(f.catalog.metadata().snapshots().count(), snapshots);
}

#[test]
fn a_sink_without_an_executor_refuses_to_resolve() {
    let f = Fixture::new(ixn_schema());
    let plain = f.sink("main");
    let first = seeded(&f, &plain, &[(0, "n0")]);
    let err = apply(
        &f,
        &plain,
        &commit(own(), 2),
        first,
        &keyed(&[(0, "n0", -1)]),
    )
    .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError, "{err}");
}

/// An earlier group of the sink's own mark lands after the head the positions were resolved
/// at (an unknown outcome landing late, §4.1): the attempt is a lost race, and through
/// `commit_delta` the positions are resolved again on the new head.
fn an_own_group_in_the_window_is_a_lost_race(v3: bool) {
    let f = Fixture::new(ixn_schema());
    if v3 {
        upgrade(&f.env, &f.catalog);
    }
    let sink = mv_sink(&f, "main");
    let first = seeded(&f, &sink, &[(0, "n0"), (1, "n1"), (2, "n2")]);
    let landed = super::mv_race_tests::staged(&f, || {
        // The earlier group (epoch 2) deletes row 1 and the later one (epoch 3) retracts row 0.
        committed(apply(
            &f,
            &sink,
            &commit(own(), 2),
            first.clone(),
            &keyed(&[(1, "n1", -1)]),
        ));
    });
    let fired = super::mv_race_tests::in_the_window(&f.catalog, landed);
    let attempt = f.env.rt.block_on(sink.apply_delta(
        &commit(own(), 3),
        "t",
        first.clone(),
        &keyed(&[(0, "n0", -1)]),
    ));
    assert!(fired.load(Ordering::SeqCst), "the own group landed");
    assert!(
        matches!(attempt, Ok(DeltaAttempt::LostRace(_))),
        "not a lost race: {attempt:?}"
    );

    // Through `commit_delta` both groups' rows are gone.
    let out = apply(
        &f,
        &sink,
        &commit(own(), 3),
        first,
        &keyed(&[(0, "n0", -1)]),
    );
    committed(out);
    assert_eq!(read_back(&f.env, &f.catalog), rendered(&[(2, "n2")]));
    assert_eq!(f.pool.reserved(), 0);
}

#[test]
fn an_own_group_in_the_window_is_a_lost_race_v2() {
    an_own_group_in_the_window_is_a_lost_race(false);
}

#[test]
fn an_own_group_in_the_window_is_a_lost_race_v3() {
    an_own_group_in_the_window_is_a_lost_race(true);
}

#[test]
fn a_key_out_of_schema_order_is_matched_by_its_columns() {
    // Key (name, id): the identity columns are read in key order, not schema order.
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let first = seeded(&f, &sink, &[(0, "n0"), (1, "n1"), (2, "n2")]);
    let delta = MvDelta::new(
        MV,
        Some(vec![2, 0]),
        vec![change(&[(1, "n1", -1), (1, "u1", 1)])],
    )
    .unwrap();
    committed(apply(&f, &sink, &commit(own(), 2), first, &delta));
    assert_eq!(
        read_back(&f.env, &f.catalog),
        rendered(&[(0, "n0"), (1, "u1"), (2, "n2")])
    );
}

#[test]
fn a_merge_checked_on_another_table_is_a_lost_race_before_any_file() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let mut head = f.head("main");
    let TableVersion::Iceberg { table_uuid, .. } = &mut head else {
        panic!("not an Iceberg version");
    };
    *table_uuid = "00000000-0000-0000-0000-000000000000".to_owned();
    let out = f
        .env
        .rt
        .block_on(sink.apply_delta(&commit(own(), 1), "t", head, &keyed(&[(1, "n1", 1)])))
        .unwrap();
    let DeltaAttempt::LostRace(e) = out else {
        panic!("not a lost race: {out:?}");
    };
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{e}"
    );
    assert!(parquet_files(&f.env, false).is_empty());
    assert_eq!(f.catalog.metadata().snapshots().count(), 0);
}

#[test]
fn a_checked_head_missing_from_the_reload_is_a_lost_race() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let mut head = seeded(&f, &sink, &[(0, "n0"), (1, "n1")]);
    let TableVersion::Iceberg { snapshot_id, .. } = &mut head else {
        panic!("not an Iceberg version");
    };
    // A refs-only answer after a concurrent append omits the snapshot `check` read.
    *snapshot_id = Some(i64::MAX - 7);
    let out = f
        .env
        .rt
        .block_on(sink.apply_delta(&commit(own(), 2), "t", head, &keyed(&[(1, "n1", -1)])))
        .unwrap();
    let DeltaAttempt::LostRace(e) = out else {
        panic!("not a lost race: {out:?}");
    };
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{e}"
    );
    assert_eq!(
        read_back(&f.env, &f.catalog),
        rendered(&[(0, "n0"), (1, "n1")])
    );
}

/// Review of #1402 (`mv_sink.rs:151`): an insert-only change staged on an empty ref without a keyed
/// scan is not rebased onto a lower epoch of this sink that landed the key first.
#[test]
fn an_insert_onto_an_empty_ref_does_not_rebase_over_a_lower_epoch_s_key() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let head = f.head("main");
    let landed = super::mv_race_tests::staged(&f, || {
        let other = mv_sink(&f, "main");
        let out = f
            .env
            .rt
            .block_on(other.apply_delta(
                &commit(own(), 2),
                "t",
                head.clone(),
                &keyed(&[(1, "n1", 1)]),
            ))
            .unwrap();
        assert!(matches!(out, DeltaAttempt::Done(_)), "{out:?}");
    });
    let fired = super::mv_race_tests::in_the_window(&f.catalog, landed);
    let out = f
        .env
        .rt
        .block_on(sink.apply_delta(&commit(own(), 3), "t", head, &keyed(&[(1, "n1", 1)])))
        .unwrap();
    assert!(fired.load(Ordering::SeqCst), "epoch 2 landed in the window");
    let DeltaAttempt::LostRace(e) = out else {
        panic!("not a lost race: {out:?}");
    };
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{e}"
    );
    assert_eq!(read_back(&f.env, &f.catalog), rendered(&[(1, "n1")]));
}

#[test]
fn an_insert_onto_an_empty_ref_finds_a_replay_of_its_own_epoch_in_the_window() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let head = f.head("main");
    let landed = super::mv_race_tests::staged(&f, || {
        let other = mv_sink(&f, "main");
        let out = f
            .env
            .rt
            .block_on(other.apply_delta(
                &commit(own(), 2),
                "t",
                head.clone(),
                &keyed(&[(1, "n1", 1)]),
            ))
            .unwrap();
        assert!(matches!(out, DeltaAttempt::Done(_)), "{out:?}");
    });
    let fired = super::mv_race_tests::in_the_window(&f.catalog, landed);
    let out = f
        .env
        .rt
        .block_on(sink.apply_delta(&commit(own(), 2), "t", head, &keyed(&[(1, "n1", 1)])))
        .unwrap();
    assert!(fired.load(Ordering::SeqCst), "epoch 2 landed in the window");
    assert!(
        matches!(out, DeltaAttempt::Done(SinkCommit::NoOp { .. })),
        "not a NoOp: {out:?}"
    );
    assert_eq!(read_back(&f.env, &f.catalog), rendered(&[(1, "n1")]));
}

#[test]
fn a_keyed_insert_of_an_epoch_that_landed_after_the_mark_check_is_a_noop() {
    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let first = seeded(&f, &sink, &[(0, "n0")]);
    let delta = keyed(&[(1, "n1", 1)]);
    let landed = committed(apply(&f, &sink, &commit(own(), 2), first, &delta));
    // The replay is the head `check` returned: resolving would call its key an existing one.
    let out = f
        .env
        .rt
        .block_on(sink.apply_delta(&commit(own(), 2), "t", landed.clone(), &delta))
        .unwrap();
    assert!(
        matches!(&out, DeltaAttempt::Done(SinkCommit::NoOp { version }) if *version == landed),
        "{out:?}"
    );
    assert_eq!(
        read_back(&f.env, &f.catalog),
        rendered(&[(0, "n0"), (1, "n1")])
    );
}

/// The resolved positions stay charged while they are staged and committed: the smallest pool a
/// delete commits in holds the resolution *and* the writer, so a pool between the two is refused
/// before any write, and the one that suffices ends with nothing reserved.
#[test]
fn the_resolved_positions_stay_charged_until_the_commit() {
    let attempt = |limit: usize| {
        let f = Fixture::new(ixn_schema());
        let first = seeded(&f, &mv_sink(&f, "main"), &[(0, "n0"), (1, "n1")]);
        let snapshots = f.catalog.metadata().snapshots().count();
        let pool = TreePool::new(&MemoryConfig::default()).child("sized", Some(limit));
        let sink = f
            .sink_in("main", Arc::clone(&pool))
            .with_executor(executor());
        let out = apply(
            &f,
            &sink,
            &commit(own(), 2),
            first,
            &keyed(&[(1, "n1", -1)]),
        );
        if out.is_err() {
            assert_eq!(f.catalog.metadata().snapshots().count(), snapshots);
        }
        assert_eq!(pool.reserved(), 0);
        out.map(|_| ())
    };
    let mut limit = 64;
    let fits = loop {
        match attempt(limit) {
            Ok(()) => break limit,
            Err(e) => assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory, "{e}"),
        }
        limit += 64;
        assert!(limit <= 16 << 20, "no pool size commits the delete");
    };
    // The resolution alone (one candidate: its file reference and `ENTRY_BYTES`, twice with the
    // retraction's key) fits long before the writer's first charge does.
    assert!(fits > 3 * 64, "the commit fits in {fits} bytes");
}

/// Two runs of one pipeline: the second starts with a higher token while the first is paused
/// between its sink commit and its checkpoint. Each epoch is in the table once, and every kind
/// of commit of the first run is refused from the second run's first commit on.
#[test]
fn a_replaced_run_cannot_write_and_each_epoch_is_there_once() {
    use super::mv_fence_tests::{assert_fenced, fenced};
    use krishiv_common::error::ErrorClass::KrishivSinkWriterFencedLowerToken as LowerToken;
    use krishiv_exec::mv_table::commit_overwrite;

    let f = Fixture::new(ixn_schema());
    let sink = mv_sink(&f, "main");
    let old = |epoch| fenced(own(), epoch, Some(5), 1);
    let new = |epoch| fenced(own(), epoch, Some(6), 1);
    let overwrite = |c: &MvCommit, rows: &[(i64, &str)]| {
        let (uuid, rows) = (f.uuid(), vec![named(rows)]);
        let done = commit_overwrite(&sink, c, &uuid, input_schema(), rows);
        f.env.rt.block_on(done)
    };
    let old_run_is_out = |epoch| {
        let (id, live) = (f.head("main"), read_back(&f.env, &f.catalog));
        let late = old(epoch);
        let insert = keyed(&[(92, "n92", 1)]);
        let err = f.append(&sink, &late, vec![named(&[(90, "n90")])]);
        assert_fenced(&err.unwrap_err(), LowerToken);
        assert_fenced(&overwrite(&late, &[(91, "n91")]).unwrap_err(), LowerToken);
        let err = apply(&f, &sink, &late, f.head("main"), &insert);
        assert_fenced(&err.unwrap_err(), LowerToken);
        assert_eq!(f.head("main"), id);
        assert_eq!(read_back(&f.env, &f.catalog), live);
    };

    f.append(&sink, &old(1), vec![named(&[(0, "n0")])]).unwrap();
    f.append(&sink, &old(2), vec![named(&[(1, "n1")])]).unwrap();
    // Epoch 2 landed, its checkpoint did not: the new run writes it again.
    let replay = f.commit_append(&sink, &new(2), f.head("main"), vec![named(&[(1, "n1")])]);
    assert!(matches!(replay, SinkCommit::NoOp { .. }), "{replay:?}");
    let live = rendered(&[(0, "n0"), (1, "n1")]);
    assert_eq!(read_back(&f.env, &f.catalog), live);

    f.append(&sink, &new(3), vec![named(&[(2, "n2")])]).unwrap();
    old_run_is_out(4);

    let change = keyed(&[(0, "n0", -1), (5, "n5", 1)]);
    apply(&f, &sink, &new(4), f.head("main"), &change).unwrap();
    let live = rendered(&[(1, "n1"), (2, "n2"), (5, "n5")]);
    assert_eq!(read_back(&f.env, &f.catalog), live);
    old_run_is_out(5);

    overwrite(&new(5), &[(7, "n7")]).unwrap();
    assert_eq!(read_back(&f.env, &f.catalog), rendered(&[(7, "n7")]));
    old_run_is_out(6);
}
