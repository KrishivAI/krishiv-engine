// SPDX-License-Identifier: Apache-2.0
//! A sink's table put back to an earlier snapshot (`mv_restore.rs`): the rows, the token and the
//! mark move in one commit, and neither an older run nor the restarted one loses or doubles rows.

use std::sync::atomic::Ordering;

use iceberg::spec::{
    NestedField, NullOrder, PrimitiveType, Schema, SnapshotReference, SnapshotRetention,
    SortDirection, SortField, SortOrder, TableMetadataBuilder, Transform, Type,
    UnboundPartitionSpec,
};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{
    MetadataChange, MvCommit, MvSink as _, SINK_FENCE, SinkCommit, TableCheck, TableVersion,
};

use super::mv::IcebergMvTable;
use super::mv_fence_tests::{assert_fenced, fenced, stored};
use super::mv_race_tests::{foreign_change, in_the_window, staged};
use super::mv_sink_tests::{Fixture, commit, foreign, own, snapshot_of, summary};
use super::provider_tests::ixn_schema;
use super::sink_tests::{expected, local_path, range, read_back};

fn restore(
    f: &Fixture,
    sink: &IcebergMvTable,
    commit: &MvCommit,
    to: &TableVersion,
) -> Result<SinkCommit, KrishivError> {
    let uuid = f.uuid();
    f.env.rt.block_on(sink.restore(commit, &uuid, to))
}

fn committed(done: SinkCommit) -> TableVersion {
    match done {
        SinkCommit::Committed { version } => version,
        other => panic!("{other:?}"),
    }
}

/// Epochs 1 to `n` by the run of token 5, two rows each; the version after each.
fn epochs(f: &Fixture, sink: &IcebergMvTable, n: i64) -> Vec<TableVersion> {
    (1..=n)
        .map(|e| {
            let c = fenced(own(), e.unsigned_abs(), Some(5), 1);
            f.append(sink, &c, vec![range(2 * e - 2, 2 * e)]).unwrap()
        })
        .collect()
}

#[test]
fn a_restore_undoes_later_epochs_and_the_restarted_run_writes_them_again() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let v = epochs(&f, &sink, 4);
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..8));
    let snapshots = f.catalog.metadata().snapshots().count();

    let start = fenced(own(), 2, Some(6), 1);
    let done = committed(restore(&f, &sink, &start, &v[1]).unwrap());
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..4));
    let m = f.catalog.metadata();
    let id = snapshot_of(&done);
    assert_eq!(m.snapshots().count(), snapshots + 1, "one commit");
    assert_eq!(m.current_snapshot_id(), Some(id));
    let made = m.snapshot_by_id(id).unwrap();
    assert_eq!(made.parent_snapshot_id(), Some(snapshot_of(&v[1])));
    let fence = start.fence().unwrap();
    assert_eq!(summary(&m, id, SINK_FENCE), Some(fence.to_tag()));
    assert_eq!(summary(&m, id, "krishiv.epoch").as_deref(), Some("2"));
    assert_eq!(summary(&m, id, "total-records").as_deref(), Some("4"));
    assert_eq!(stored(&f), Some(fence.to_text()));

    // The old run's late commit.
    let late = fenced(own(), 5, Some(5), 1);
    let err = f.append(&sink, &late, vec![range(8, 10)]).unwrap_err();
    assert_fenced(&err, ErrorClass::KrishivSinkWriterFencedLowerToken);

    // The restarted run writes epoch 3 again, and a replay of it is a no-op.
    let third = fenced(own(), 3, Some(6), 1);
    let done = f.commit_append(&sink, &third, f.head("main"), vec![range(4, 6)]);
    assert!(matches!(done, SinkCommit::Committed { .. }), "{done:?}");
    let done = f.commit_append(&sink, &third, f.head("main"), vec![range(4, 6)]);
    assert!(matches!(done, SinkCommit::NoOp { .. }), "{done:?}");
    f.append(&sink, &fenced(own(), 4, Some(6), 1), vec![range(6, 8)])
        .unwrap();
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..8));
}

#[test]
fn a_table_still_at_the_version_gets_the_restore_commit_too() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let v = epochs(&f, &sink, 1);
    let start = fenced(own(), 1, Some(6), 1);
    let done = committed(restore(&f, &sink, &start, &v[0]).unwrap());
    assert_ne!(done, v[0]);
    assert_eq!(stored(&f), Some(start.fence().unwrap().to_text()));
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..2));
    let late = fenced(own(), 2, Some(5), 1);
    let err = f.append(&sink, &late, vec![range(2, 4)]).unwrap_err();
    assert_fenced(&err, ErrorClass::KrishivSinkWriterFencedLowerToken);
}

/// The old run read its base, the restore lands, then the old run's request arrives. The table
/// was still at the version restored to, so only the new snapshot can stop the request.
#[test]
fn a_commit_in_flight_during_the_restore_is_refused() {
    for epochs_after in [0, 2] {
        let f = Fixture::new(ixn_schema());
        let sink = f.sink("main");
        let other = f.sink("main");
        let v = epochs(&f, &sink, 1 + epochs_after);
        let start = fenced(own(), 1, Some(6), 1);
        let landed = staged(&f, || {
            committed(restore(&f, &other, &start, &v[0]).unwrap());
        });
        let fired = in_the_window(&f.catalog, landed);
        let late = fenced(own(), 9, Some(5), 1);
        let err = f.append(&sink, &late, vec![range(20, 22)]).unwrap_err();
        assert_fenced(&err, ErrorClass::KrishivSinkWriterFencedLowerToken);
        assert!(fired.load(Ordering::SeqCst), "it landed in the window");
        assert_eq!(read_back(&f.env, &f.catalog), expected(0..2));
        assert_eq!(f.pool.reserved(), 0);
    }
}

/// The other order: the old run's commit lands while the restore is in flight and is undone.
#[test]
fn a_commit_landing_during_the_restore_is_undone() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let other = f.sink("main");
    let v = epochs(&f, &sink, 1);
    let landed = staged(&f, || {
        let late = fenced(own(), 2, Some(5), 1);
        f.append(&other, &late, vec![range(2, 4)]).unwrap();
    });
    let fired = in_the_window(&f.catalog, landed);
    let start = fenced(own(), 1, Some(6), 1);
    committed(restore(&f, &sink, &start, &v[0]).unwrap());
    assert!(fired.load(Ordering::SeqCst), "it landed in the window");
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..2));
    let again = fenced(own(), 2, Some(6), 1);
    let done = f.commit_append(&sink, &again, f.head("main"), vec![range(2, 4)]);
    assert!(matches!(done, SinkCommit::Committed { .. }), "{done:?}");
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..4));
}

#[test]
fn a_repeated_restore_of_one_start_changes_nothing() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let v = epochs(&f, &sink, 2);
    let start = fenced(own(), 1, Some(6), 1);
    let first = committed(restore(&f, &sink, &start, &v[0]).unwrap());
    f.append(&sink, &fenced(own(), 2, Some(6), 1), vec![range(2, 4)])
        .unwrap();
    let head = f.head("main");
    match restore(&f, &sink, &start, &v[0]).unwrap() {
        SinkCommit::NoOp { version } => assert_eq!(version, first),
        other => panic!("{other:?}"),
    }
    assert_eq!(f.head("main"), head, "epoch 2 stays");

    // A start of a later token restores again, and the one before it is refused.
    let next = fenced(own(), 1, Some(7), 1);
    committed(restore(&f, &sink, &next, &v[0]).unwrap());
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..2));
    let err = restore(&f, &sink, &start, &v[0]).unwrap_err();
    assert_fenced(&err, ErrorClass::KrishivSinkWriterFencedLowerToken);
}

#[test]
fn the_schema_of_the_version_comes_back() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let v = epochs(&f, &sink, 1);
    let old = f.catalog.metadata().current_schema().as_struct().clone();
    let mut fields = old.fields().to_vec();
    let id = f.catalog.metadata().last_column_id() + 1;
    fields.push(NestedField::optional(id, "z", Type::Primitive(PrimitiveType::String)).into());
    let wider = Schema::builder().with_fields(fields).build().unwrap();
    let state = foreign_change(&f.catalog, |b| b.add_current_schema(wider).unwrap());
    f.catalog.restore(state);
    assert_ne!(*f.catalog.metadata().current_schema().as_struct(), old);

    let start = fenced(own(), 1, Some(6), 1);
    committed(restore(&f, &sink, &start, &v[0]).unwrap());
    assert_eq!(*f.catalog.metadata().current_schema().as_struct(), old);
    f.append(&sink, &fenced(own(), 2, Some(6), 1), vec![range(2, 4)])
        .unwrap();
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..4));
}

/// A partition or sort field over a column the restored schema lacks, added while the restore is
/// in flight: with the column in the same commit, and over a column that was there before.
#[test]
fn a_layout_over_a_later_column_landing_during_the_restore_is_refused() {
    for (sorted, column_before) in [(false, false), (false, true), (true, true)] {
        let f = Fixture::new(ixn_schema());
        let sink = f.sink("main");
        let v = epochs(&f, &sink, 1);
        let m = f.catalog.metadata();
        let id = m.last_column_id() + 1;
        let mut fields = m.current_schema().as_struct().fields().to_vec();
        fields.push(NestedField::optional(id, "z", Type::Primitive(PrimitiveType::String)).into());
        let wider = Schema::builder().with_fields(fields).build().unwrap();
        let widen = |b: TableMetadataBuilder| b.add_current_schema(wider).unwrap();
        let layout = |b: TableMetadataBuilder| {
            if sorted {
                let field = SortField::builder()
                    .source_id(id)
                    .transform(Transform::Identity)
                    .direction(SortDirection::Ascending)
                    .null_order(NullOrder::First)
                    .build();
                let order = SortOrder::builder()
                    .with_sort_field(field)
                    .build_unbound()
                    .unwrap();
                b.add_sort_order(order)
                    .unwrap()
                    .set_default_sort_order(-1)
                    .unwrap()
            } else {
                let spec = UnboundPartitionSpec::builder()
                    .add_partition_field(id, "z", Transform::Identity)
                    .unwrap()
                    .build();
                b.add_partition_spec(spec)
                    .unwrap()
                    .set_default_partition_spec(-1)
                    .unwrap()
            }
        };
        let landing = if column_before {
            f.catalog.restore(foreign_change(&f.catalog, widen));
            foreign_change(&f.catalog, layout)
        } else {
            foreign_change(&f.catalog, |b| layout(widen(b)))
        };
        let fired = in_the_window(&f.catalog, landing);
        let head = f.head("main");
        let start = fenced(own(), 1, Some(6), 1);
        let err = restore(&f, &sink, &start, &v[0]).unwrap_err();
        assert!(fired.load(Ordering::SeqCst), "it landed in the window");
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{err}"
        );
        assert!(err.to_string().contains("added later"), "{err}");
        assert_eq!(f.head("main"), head, "nothing was committed");
    }
}

#[test]
fn a_snapshot_with_expired_ancestors_is_restored_only_when_a_mark_comes_first() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let v = epochs(&f, &sink, 2);
    let theirs = f
        .append(&sink, &commit(foreign(), 1), vec![range(4, 6)])
        .unwrap();
    let ours = f
        .append(&sink, &fenced(own(), 3, Some(5), 1), vec![range(6, 8)])
        .unwrap();
    let expired = [snapshot_of(&v[0]), snapshot_of(&v[1])];
    let state = foreign_change(&f.catalog, |b| b.remove_snapshots(&expired));
    f.catalog.restore(state);

    // Epoch 2 is in the table, and its mark is gone.
    let start = fenced(own(), 1, Some(6), 1);
    let err = restore(&f, &sink, &start, &theirs).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(err.to_string().contains("has expired"), "{err}");
    assert_eq!(f.head("main"), ours);

    let start = fenced(own(), 3, Some(6), 1);
    committed(restore(&f, &sink, &start, &ours).unwrap());
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..8));
}

#[test]
fn one_start_restores_two_refs_to_one_snapshot() {
    let f = Fixture::new(ixn_schema());
    let v = epochs(&f, &f.sink("main"), 2);
    let target = snapshot_of(&v[0]);
    let state = foreign_change(&f.catalog, |b| {
        let retention = SnapshotRetention::branch(None, None, None);
        b.set_ref("b", SnapshotReference::new(snapshot_of(&v[1]), retention))
            .unwrap()
    });
    f.catalog.restore(state);
    let start = fenced(own(), 1, Some(6), 1);
    for name in ["main", "b"] {
        let to = TableVersion::Iceberg {
            table_uuid: f.uuid(),
            ref_name: name.to_owned(),
            snapshot_id: Some(target),
        };
        let done = committed(restore(&f, &f.sink(name), &start, &to).unwrap());
        assert_eq!(f.head(name), done, "{name}");
        let done = restore(&f, &f.sink(name), &start, &to).unwrap();
        assert!(matches!(done, SinkCommit::NoOp { .. }), "{name}: {done:?}");
    }
}

#[test]
fn a_restore_that_would_lose_or_double_rows_is_refused() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let v = epochs(&f, &sink, 3);
    let head = f.head("main");
    let unsupported = ErrorClass::KrishivUnsupportedFeature;

    // Without a token, to a version holding a later epoch, and to a snapshot that is gone.
    let err = restore(&f, &sink, &commit(own(), 2), &v[1]).unwrap_err();
    assert_eq!(err.error_class(), unsupported, "{err}");
    let err = restore(&f, &sink, &fenced(own(), 2, None, 2), &v[1]).unwrap_err();
    assert_eq!(err.error_class(), unsupported, "{err}");
    let start = fenced(own(), 1, Some(6), 1);
    let err = restore(&f, &sink, &start, &v[1]).unwrap_err();
    assert_eq!(err.error_class(), unsupported, "{err}");
    assert!(err.to_string().contains("holds epoch 2"), "{err}");
    let named = |snapshot_id, table_uuid| TableVersion::Iceberg {
        table_uuid,
        ref_name: "main".to_owned(),
        snapshot_id,
    };
    let err = restore(&f, &sink, &start, &named(Some(7), f.uuid())).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivTimeTravelNotFound);
    let err = restore(&f, &sink, &start, &named(None, f.uuid())).unwrap_err();
    assert_eq!(err.error_class(), unsupported, "{err}");

    // Another table's version.
    let other = named(Some(snapshot_of(&v[0])), "another".to_owned());
    match restore(&f, &sink, &start, &other).unwrap() {
        SinkCommit::NotClean(TableCheck::MetadataChanged { change, .. }) => {
            assert_eq!(change, MetadataChange::TableReplaced);
        }
        done => panic!("{done:?}"),
    }
    assert_eq!(f.head("main"), head);
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..6));

    // The marks of another query do not count.
    let refresh = fenced(foreign(), 1, Some(6), 1);
    committed(restore(&f, &sink, &refresh, &v[1]).unwrap());
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..4));
}

/// Damaged metadata: the walk over the ancestors ends.
#[test]
fn a_restore_to_a_snapshot_whose_ancestors_form_a_cycle_is_refused() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let v: Vec<_> = (1..=2)
        .map(|e| {
            let c = fenced(foreign(), e, Some(5), 1);
            f.append(&sink, &c, vec![range(0, 2)]).unwrap()
        })
        .collect();
    let (m, location) = f.catalog.state();
    let mut json = serde_json::to_value(&m).unwrap();
    for s in json["snapshots"].as_array_mut().unwrap() {
        if s["snapshot-id"] == snapshot_of(&v[0]) {
            s["parent-snapshot-id"] = snapshot_of(&v[1]).into();
        }
    }
    let damaged = serde_json::to_vec(&json).unwrap();
    std::fs::write(local_path(&location), &damaged).unwrap();
    f.catalog
        .restore((serde_json::from_slice(&damaged).unwrap(), location));

    let err = restore(&f, &sink, &fenced(own(), 1, Some(6), 1), &v[1]).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{err}"
    );
    assert!(err.to_string().contains("form a cycle"), "{err}");
}
