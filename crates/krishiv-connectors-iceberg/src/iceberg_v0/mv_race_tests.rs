// SPDX-License-Identifier: Apache-2.0
//! Races of the MV sink (design `0.4-M3-lake-mvs.md` §3.2 step 5, §2.4, §2.5; review of a9c8783a0
//! P2-3, P2-4, P2-5) on `mv_sink_tests`' fixture, the other commit landing between the sink's load
//! and its request: the sink's own group below `c` passes an append's validation; its own group at
//! `c` (a replay that landed first) is this one, the append answering its version and the overwrite
//! `NoOp`, neither writing a snapshot or leaving a file; an overwrite of a Q with a new column
//! whose fresh ids a foreign `ADD COLUMN` took is mapped again on the new head, never a schema
//! reusing ids; a full refresh puts the writer's retention back.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType as A, Field, Schema as ArrowSchema, SchemaRef};
use iceberg::spec::{
    NestedField, PrimitiveType, Schema, TableMetadata, TableMetadataBuilder, Type,
};
use krishiv_common::error::KrishivError;
use krishiv_exec::mv_table::{ICEBERG_EPOCH, MvSink as _, SinkCommit, commit_overwrite};

use super::mv::IcebergMvTable;
use super::mv_sink_tests::{Fixture, commit, files_settled_at, own, snapshot_of, summary};
use super::provider_tests::ixn_schema;
use super::sink_tests::{
    Catalog, expected, input_schema, local_path, parquet_files, range, read_back,
};

/// The catalog state after `land` commits, put back to the state before it: `land`'s commit
/// is staged to land later ([`in_the_window`]).
pub(super) fn staged(f: &Fixture, land: impl FnOnce()) -> (TableMetadata, String) {
    let before = f.catalog.state();
    land();
    let after = f.catalog.state();
    f.catalog.restore(before);
    after
}

/// `state` lands when the next commit request reaches the catalog, once: after the sink
/// loaded its base, before its request is applied.
pub(super) fn in_the_window(
    catalog: &Arc<Catalog>,
    state: (TableMetadata, String),
) -> Arc<AtomicBool> {
    let fired = Arc::new(AtomicBool::new(false));
    let (weak, flag) = (Arc::downgrade(catalog), Arc::clone(&fired));
    let state = std::sync::Mutex::new(Some(state));
    *catalog.observe.lock().unwrap() = Some(Box::new(move || {
        if !flag.swap(true, Ordering::SeqCst)
            && let (Some(c), Some(s)) = (weak.upgrade(), state.lock().unwrap().take())
        {
            c.restore(s);
        }
    }));
    fired
}

fn overwrite(
    f: &Fixture,
    sink: &IcebergMvTable,
    epoch: u64,
    q: SchemaRef,
    rows: Vec<RecordBatch>,
) -> Result<SinkCommit, KrishivError> {
    let uuid = f.uuid();
    f.env.rt.block_on(commit_overwrite(
        sink,
        &commit(own(), epoch),
        &uuid,
        q,
        rows,
    ))
}

#[test]
fn an_own_group_below_c_landing_in_the_window_passes_the_append() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = f
        .append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    // Group 2 of this sink (another process of it) lands after the check read `head`.
    let other = f.sink("main");
    let landed = staged(&f, || {
        f.append(&other, &commit(own(), 2), vec![range(2, 4)])
            .unwrap();
    });
    let fired = in_the_window(&f.catalog, landed);

    let version = f
        .env
        .rt
        .block_on(sink.append(&commit(own(), 3), "t", head, vec![range(4, 5)]))
        .unwrap();
    assert!(
        fired.load(Ordering::SeqCst),
        "the own group landed in the window"
    );
    assert_eq!(f.head("main"), version);
    let m = f.catalog.metadata();
    assert_eq!(
        summary(&m, snapshot_of(&version), ICEBERG_EPOCH).as_deref(),
        Some("3")
    );
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..5));
}

#[test]
fn an_own_group_at_c_landing_in_the_window_is_this_append() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = f
        .append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    // A replay of group 2 lands first.
    let other = f.sink("main");
    let landed = staged(&f, || {
        f.append(&other, &commit(own(), 2), vec![range(2, 4)])
            .unwrap();
    });
    let replay = landed.0.current_snapshot_id().unwrap();
    let files = parquet_files(&f.env, false).len();
    let fired = in_the_window(&f.catalog, landed);

    let version = f
        .env
        .rt
        .block_on(sink.append(&commit(own(), 2), "t", head, vec![range(2, 4)]))
        .unwrap();
    assert!(
        fired.load(Ordering::SeqCst),
        "the replay landed in the window"
    );
    assert_eq!(snapshot_of(&version), replay);
    assert_eq!(
        f.catalog.metadata().snapshots().count(),
        2,
        "no second commit"
    );
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..4));
    assert_eq!(
        files_settled_at(&f, files),
        files,
        "this write's files deleted"
    );
    assert_eq!(f.pool.reserved(), 0);
}

/// Review of 0a3a8ada6 finding 1: the replay of `c` and the replaying process's next group
/// `c + 1` both land in the window. Snapshot ids are random, so the fixture is redrawn until
/// `c + 1` holds the lower id; the append still answers the snapshot of `c`.
#[test]
fn the_replay_at_c_wins_over_a_later_group_with_a_lower_id() {
    for _ in 0..64 {
        let f = Fixture::new(ixn_schema());
        let sink = f.sink("main");
        let head = f
            .append(&sink, &commit(own(), 1), vec![range(0, 2)])
            .unwrap();
        let other = f.sink("main");
        let mut at_c = None;
        let landed = staged(&f, || {
            at_c = Some(
                f.append(&other, &commit(own(), 2), vec![range(2, 4)])
                    .unwrap(),
            );
            f.append(&other, &commit(own(), 3), vec![range(4, 6)])
                .unwrap();
        });
        let at_c = snapshot_of(&at_c.unwrap());
        if landed.0.current_snapshot_id().unwrap() > at_c {
            continue;
        }
        let fired = in_the_window(&f.catalog, landed);
        let version = f
            .env
            .rt
            .block_on(sink.append(&commit(own(), 2), "t", head, vec![range(2, 4)]))
            .unwrap();
        assert!(
            fired.load(Ordering::SeqCst),
            "both groups landed in the window"
        );
        assert_eq!(snapshot_of(&version), at_c, "the replay of c, not c + 1");
        assert_eq!(
            f.catalog.metadata().snapshots().count(),
            3,
            "no fourth commit"
        );
        assert_eq!(read_back(&f.env, &f.catalog), expected(0..6));
        return;
    }
    panic!("64 draws never gave c + 1 the lower snapshot id");
}

#[test]
fn an_own_group_at_c_found_on_the_base_is_this_append() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = f
        .append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let replay = f
        .append(&sink, &commit(own(), 2), vec![range(2, 4)])
        .unwrap();
    let files = parquet_files(&f.env, false).len();

    // A caller that checked before the replay landed.
    let version = f
        .env
        .rt
        .block_on(sink.append(&commit(own(), 2), "t", head, vec![range(2, 4)]))
        .unwrap();
    assert_eq!(version, replay);
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..4));
    assert_eq!(files_settled_at(&f, files), files);
}

#[test]
fn an_own_group_at_c_landing_in_the_window_makes_the_overwrite_a_noop() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let other = f.sink("main");
    let landed = staged(&f, || {
        let out = overwrite(&f, &other, 2, input_schema(), vec![range(5, 7)]).unwrap();
        assert!(matches!(out, SinkCommit::Committed { .. }), "{out:?}");
    });
    let replay = landed.0.current_snapshot_id().unwrap();
    let files = parquet_files(&f.env, false).len();
    let fired = in_the_window(&f.catalog, landed);

    let out = overwrite(&f, &sink, 2, input_schema(), vec![range(5, 7)]).unwrap();
    assert!(
        fired.load(Ordering::SeqCst),
        "the replay landed in the window"
    );
    let SinkCommit::NoOp { version } = out else {
        panic!("not a NoOp: {out:?}");
    };
    assert_eq!(snapshot_of(&version), replay);
    assert_eq!(f.catalog.metadata().current_snapshot_id(), Some(replay));
    assert_eq!(read_back(&f.env, &f.catalog), expected(5..7));
    assert_eq!(
        files_settled_at(&f, files),
        files,
        "this write's files deleted"
    );
}

#[test]
fn an_own_group_below_c_landing_in_the_window_is_overwritten() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let other = f.sink("main");
    let landed = staged(&f, || {
        f.append(&other, &commit(own(), 2), vec![range(2, 4)])
            .unwrap();
    });
    let fired = in_the_window(&f.catalog, landed);

    let out = overwrite(&f, &sink, 3, input_schema(), vec![range(5, 7)]).unwrap();
    assert!(fired.load(Ordering::SeqCst));
    assert!(matches!(out, SinkCommit::Committed { .. }), "{out:?}");
    assert_eq!(
        read_back(&f.env, &f.catalog),
        expected(5..7),
        "Q's rows only"
    );
}

/// Q: `ixn_schema`'s columns and a new `y` (a fresh field id).
fn q_with_y() -> (SchemaRef, RecordBatch) {
    let q: SchemaRef = Arc::new(ArrowSchema::new(vec![
        Field::new("id", A::Int64, true),
        Field::new("x", A::Int32, true),
        Field::new("name", A::Utf8View, true),
        Field::new("y", A::Int64, true),
    ]));
    let rows = RecordBatch::try_new(
        Arc::clone(&q),
        vec![
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            Arc::new(Int32Array::from(vec![2])),
            Arc::new(StringViewArray::from(vec!["n"])),
            Arc::new(Int64Array::from(vec![3])),
        ],
    )
    .unwrap();
    (q, rows)
}

/// Another writer's metadata-only commit (`mv_overwrite_tests`' helper).
pub(super) fn foreign_change(
    catalog: &Catalog,
    change: impl FnOnce(TableMetadataBuilder) -> TableMetadataBuilder,
) -> (TableMetadata, String) {
    let (m, location) = catalog.state();
    let next = change(TableMetadataBuilder::new_from_metadata(m, Some(location)))
        .build()
        .unwrap()
        .metadata;
    let path = format!(
        "{}/metadata/foreign-{}.metadata.json",
        next.location(),
        next.last_updated_ms()
    );
    std::fs::write(local_path(&path), serde_json::to_vec(&next).unwrap()).unwrap();
    (next, path)
}

/// Review of #1402 (`mv_sink.rs:150`): a ref dropped after the check is a conflict, never made again
/// from the table's other lineage by the retry.
#[test]
fn a_ref_dropped_after_the_check_is_a_conflict_not_a_new_ref() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = f
        .append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let dropped = foreign_change(&f.catalog, |b| b.remove_ref("main"));
    let fired = in_the_window(&f.catalog, dropped);

    let err = f
        .env
        .rt
        .block_on(sink.append(&commit(own(), 2), "t", head, vec![range(2, 4)]))
        .unwrap_err();
    assert!(
        fired.load(Ordering::SeqCst),
        "the ref was dropped in the window"
    );
    assert!(
        format!("{err:?}").contains("ref dropped"),
        "a conflict naming the dropped ref: {err:?}"
    );
    assert!(
        f.catalog.metadata().current_snapshot().is_none(),
        "no ref made again"
    );
}

/// Review of #1402 (`mv_sink.rs:483`): a `SET NOT NULL` landing after the check leaves the ref
/// where it is, so the append's request asserts the schema it was checked against; the append is
/// refused and no snapshot is added.
#[test]
fn a_field_made_required_after_the_check_refuses_the_append() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = f
        .append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let required = foreign_change(&f.catalog, |b| {
        b.add_current_schema(super::sink_tests::required_id_schema())
            .unwrap()
    });
    let snapshots = f.catalog.metadata().snapshots().count();
    let fired = in_the_window(&f.catalog, required);

    let err = f
        .env
        .rt
        .block_on(sink.append(&commit(own(), 2), "t", head, vec![range(2, 4)]))
        .unwrap_err();
    assert!(
        fired.load(Ordering::SeqCst),
        "the schema changed in the window"
    );
    assert!(format!("{err:?}").contains("required"), "{err:?}");
    assert_eq!(f.catalog.metadata().snapshots().count(), snapshots);
}

/// Review of #1402 (`mv_sink.rs:283`): a metadata-only drop and re-add of an optional column
/// after the check gives it a new field id with the same snapshot, name and type; the append
/// that would stage rows under the new id is a lost race, and no snapshot is added.
#[test]
fn a_column_re_added_after_the_check_refuses_the_append() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = f
        .append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let before = f.catalog.metadata();
    let last = before.last_column_id();
    let mut fields = ixn_schema().as_struct().fields().to_vec();
    let x = fields.len() - 1;
    let old = Arc::clone(&fields[x]);
    fields[x] = NestedField::optional(last + 1, old.name.clone(), (*old.field_type).clone()).into();
    let re_added = Schema::builder().with_fields(fields).build().unwrap();
    let landed = foreign_change(&f.catalog, |b| b.add_current_schema(re_added).unwrap());
    let fired = in_the_window(&f.catalog, landed);

    let err = f
        .env
        .rt
        .block_on(sink.append(&commit(own(), 2), "t", head, vec![range(2, 4)]))
        .unwrap_err();
    assert!(
        fired.load(Ordering::SeqCst),
        "the schema changed in the window"
    );
    assert!(format!("{err:?}").contains("schema changed"), "{err:?}");
    assert_eq!(
        f.catalog.metadata().snapshots().count(),
        before.snapshots().count()
    );
}

/// Review of #1402 (`mv_sink.rs:497`): the same mark and epoch on another branch is not this
/// write; the full refresh of `main` is written, never answered `NoOp` from that branch.
#[test]
fn an_own_group_at_c_on_another_branch_is_not_a_replay() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let other = f.sink("b");
    f.append(&other, &commit(own(), 2), vec![range(10, 12)])
        .unwrap();

    let out = overwrite(&f, &sink, 2, input_schema(), vec![range(5, 6)]).unwrap();
    assert!(matches!(out, SinkCommit::Committed { .. }), "{out:?}");
}

/// Review of 0a3a8ada6 finding 2: the refresh maps Q again on the new head and commits, `y`
/// taking the id after the foreign `z`; no id is used twice.
#[test]
fn a_foreign_add_column_taking_q_s_fresh_ids_is_retried_on_the_new_head() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let before = f.catalog.metadata();
    let last = before.last_column_id();
    // A foreign ADD COLUMN takes id `last + 1`, the id Q's `y` was given.
    let mut fields = ixn_schema().as_struct().fields().to_vec();
    fields
        .push(NestedField::optional(last + 1, "z", Type::Primitive(PrimitiveType::String)).into());
    let wider = Schema::builder().with_fields(fields).build().unwrap();
    let landed = foreign_change(&f.catalog, |b| b.add_current_schema(wider).unwrap());
    let fired = in_the_window(&f.catalog, landed);

    let (q, rows) = q_with_y();
    let out = overwrite(&f, &sink, 2, q, vec![rows]).unwrap();
    assert!(
        fired.load(Ordering::SeqCst),
        "the ADD COLUMN landed in the window"
    );
    assert!(matches!(out, SinkCommit::Committed { .. }), "{out:?}");
    let m = f.catalog.metadata();
    assert_eq!(m.snapshots().count(), before.snapshots().count() + 1);
    let y = m.current_schema().field_by_name("y").map(|f| f.id);
    assert_eq!(y, Some(last + 2), "y follows the foreign z");
    assert!(m.current_schema().field_by_name("z").is_none());
    // The rows read back through the mapped ids: `y` holds Q's 3, not a null from the foreign `z`.
    assert_eq!(f.sql("SELECT id, x, y FROM t ORDER BY id"), ["1|2|3"]);
    // Every id is used once in the table's schemas.
    for s in m.schemas_iter() {
        let z = s.field_by_name("z").map(|f| f.id);
        assert!(z.is_none() || z == Some(last + 1));
        let y = s.field_by_name("y").map(|f| f.id);
        assert!(y.is_none() || y == Some(last + 2));
    }
}

#[test]
fn q_s_fresh_ids_commit_when_no_column_is_added_in_the_window() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let last = f.catalog.metadata().last_column_id();
    // A foreign property change only: the rebase keeps the last column id.
    let landed = foreign_change(&f.catalog, |b| {
        b.set_properties(HashMap::from([("k".to_owned(), "v".to_owned())]))
            .unwrap()
    });
    let fired = in_the_window(&f.catalog, landed);

    let (q, rows) = q_with_y();
    let out = overwrite(&f, &sink, 2, q, vec![rows]).unwrap();
    assert!(fired.load(Ordering::SeqCst));
    assert!(matches!(out, SinkCommit::Committed { .. }), "{out:?}");
    let m = f.catalog.metadata();
    assert_eq!(m.current_schema().field_by_name("y").unwrap().id, last + 1);
    assert_eq!(m.properties()["k"], "v");
}

#[test]
fn a_full_refresh_puts_the_writer_s_retention_back() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main").with_retention_ms(1_209_600_000);
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    f.catalog.restore(foreign_change(&f.catalog, |b| {
        b.set_properties(HashMap::from([(
            "history.expire.max-snapshot-age-ms".to_owned(),
            "1000".to_owned(),
        )]))
        .unwrap()
    }));

    let out = overwrite(&f, &sink, 2, input_schema(), vec![range(5, 6)]).unwrap();
    assert!(matches!(out, SinkCommit::Committed { .. }), "{out:?}");
    assert_eq!(
        f.catalog.metadata().properties()["history.expire.max-snapshot-age-ms"],
        "1209600000"
    );
    // Without a retention the property is left as it is.
    let plain = f.sink("main");
    f.catalog.restore(foreign_change(&f.catalog, |b| {
        b.set_properties(HashMap::from([(
            "history.expire.max-snapshot-age-ms".to_owned(),
            "1000".to_owned(),
        )]))
        .unwrap()
    }));
    let out = overwrite(&f, &plain, 3, input_schema(), vec![range(5, 6)]).unwrap();
    assert!(matches!(out, SinkCommit::Committed { .. }), "{out:?}");
    assert_eq!(
        f.catalog.metadata().properties()["history.expire.max-snapshot-age-ms"],
        "1000"
    );
}

#[test]
fn a_check_only_table_takes_no_retention() {
    let f = Fixture::new(ixn_schema());
    let table = f.sink("main");
    // `with_retention_ms` on a writer-less table is a no-op, never a panic.
    let checks_only = IcebergMvTable {
        writer: None,
        ..table
    }
    .with_retention_ms(1);
    assert!(checks_only.writer.is_none());
}
