// SPDX-License-Identifier: Apache-2.0
//! Tests of the MV sink's full-refresh overwrite (design `0.4-M3-lake-mvs.md` §2.5,
//! [`super::mv_sink`]) on `mv_sink_tests`' fixture: Q's rows replace every live file, a
//! foreign append included, in one commit carrying the mark, after which `check` is clean and
//! a replay a `NoOp`; an empty Q still commits; a foreign `ADD COLUMN` is reverted (the
//! snapshot stamped with the schema it sets); Q's own schema replaces a different one (ids by
//! path, a byte column written as an int); a `required` field, in the head or arriving during
//! the commit, and another table at the location are refused and write nothing; §2.4's
//! row-level modes are put back (other properties kept), also when changed in flight.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{ArrayRef, Int8Array, Int64Array, RecordBatch};
use arrow_schema::{DataType as A, Field, Schema as ArrowSchema, SchemaRef};
use iceberg::spec::{
    NestedField, Operation, PrimitiveType, Schema, TableMetadata, TableMetadataBuilder, Type,
};
use krishiv_exec::mv_table::{
    ConstraintChange, MetadataChange, MvTable as _, SinkCommit, TableCheck, TableVersion,
    commit_overwrite,
};

use super::mv::IcebergMvTable;
use super::mv_sink_tests::{Fixture, commit, foreign, own, snapshot_of, summary};
use super::provider_tests::{ixn_schema, provider_session, render};
use super::sink_tests::{Catalog, expected, input_schema, local_path, range, read_back};
use super::table::IcebergTable;
use crate::plan::VersionSpec;

impl Fixture {
    fn overwrite(
        &self,
        sink: &IcebergMvTable,
        epoch: u64,
        q: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> SinkCommit {
        let uuid = self.uuid();
        self.overwrite_as(sink, epoch, &uuid, q, rows)
    }

    fn overwrite_as(
        &self,
        sink: &IcebergMvTable,
        epoch: u64,
        table_id: &str,
        q: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> SinkCommit {
        self.env
            .rt
            .block_on(commit_overwrite(
                sink,
                &commit(own(), epoch),
                table_id,
                q,
                rows,
            ))
            .unwrap()
    }

    fn check(&self, sink: &IcebergMvTable, since: TableVersion) -> TableCheck {
        let uuid = self.uuid();
        self.env
            .rt
            .block_on(sink.check(since, &own(), &uuid))
            .unwrap()
    }

    /// `sql` over the table as it is now.
    pub(super) fn sql(&self, sql: &str) -> Vec<String> {
        let table = self
            .env
            .rt
            .block_on(IcebergTable::load(
                &self.env.reg,
                &self.catalog.location(),
                "db",
                "t",
            ))
            .unwrap();
        let p = self.env.provider(&table, &VersionSpec::Current).unwrap();
        render(&provider_session(p).run(sql).unwrap())
    }
}

/// Another writer's metadata-only commit: `change` applied to the catalog's metadata, written
/// as a new metadata file.
fn foreign_change(
    catalog: &Catalog,
    change: impl FnOnce(TableMetadataBuilder) -> TableMetadataBuilder,
) {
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
    catalog.restore((next, path));
}

/// `ixn_schema` with `extra` after its columns.
fn with_field(extra: NestedField) -> Schema {
    let mut fields = ixn_schema().as_struct().fields().to_vec();
    fields.push(extra.into());
    Schema::builder().with_fields(fields).build().unwrap()
}

/// `ixn_schema` with `x` required.
fn x_required() -> Schema {
    Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "x", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(3, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap()
}

fn snapshot_count(m: &TableMetadata) -> usize {
    m.snapshots().count()
}

#[test]
fn an_overwrite_replaces_every_file_in_one_marked_commit_and_then_checks_clean() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 3)])
        .unwrap();
    // A foreign append the full refresh must remove.
    let other = f.sink("main");
    f.append(&other, &commit(foreign(), 1), vec![range(10, 12)])
        .unwrap();
    let schema_id = f.catalog.metadata().current_schema_id();

    let out = f.overwrite(&sink, 2, input_schema(), vec![range(20, 22), range(22, 23)]);
    let SinkCommit::Committed { version } = out else {
        panic!("not committed: {out:?}");
    };
    assert_eq!(version, f.head("main"));
    assert_eq!(read_back(&f.env, &f.catalog), expected(20..23));
    let m = f.catalog.metadata();
    let id = snapshot_of(&version);
    let snap = m.snapshot_by_id(id).unwrap();
    assert_eq!(snap.summary().operation, Operation::Overwrite);
    assert_eq!(summary(&m, id, "deleted-data-files").as_deref(), Some("2"));
    let [query, sink_id, epoch] = own().iceberg_summary(2);
    for (k, v) in [query, sink_id, epoch] {
        assert_eq!(summary(&m, id, k).as_deref(), Some(v.as_str()), "{k}");
    }
    // Q's schema equals the table's: nothing added, the snapshot keeps the schema id.
    assert_eq!(m.current_schema_id(), schema_id);
    assert_eq!(m.schemas_iter().len(), 1);
    assert_eq!(snap.schema_id(), Some(schema_id));
    assert!(matches!(
        f.check(&sink, version.clone()),
        TableCheck::Clean { .. }
    ));

    // A replay of the epoch is a no-op.
    assert_eq!(
        f.overwrite(&sink, 2, input_schema(), vec![range(30, 31)]),
        SinkCommit::NoOp { version }
    );
    assert_eq!(read_back(&f.env, &f.catalog), expected(20..23));
    assert_eq!(f.pool.reserved(), 0);
}

#[test]
fn an_empty_q_still_commits_removing_every_row_or_as_a_marker() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    // Over an empty table: a marker-only commit.
    let SinkCommit::Committed { version: first } =
        f.overwrite(&sink, 1, input_schema(), Vec::new())
    else {
        panic!("not committed");
    };
    let m = f.catalog.metadata();
    assert_eq!(snapshot_count(&m), 1);
    let [_, _, epoch] = own().iceberg_summary(1);
    assert_eq!(
        summary(&m, snapshot_of(&first), epoch.0).as_deref(),
        Some(epoch.1.as_str())
    );

    let other = f.sink("main");
    f.append(&other, &commit(foreign(), 1), vec![range(0, 4)])
        .unwrap();
    // Over rows: every one removed.
    let out = f.overwrite(&sink, 2, input_schema(), vec![range(0, 0)]);
    assert!(matches!(out, SinkCommit::Committed { .. }), "{out:?}");
    assert!(read_back(&f.env, &f.catalog).is_empty());
}

#[test]
fn a_foreign_add_column_is_reverted_and_the_snapshot_stamped_with_q_s_schema() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let original = f.catalog.metadata().current_schema_id();
    let wider = with_field(NestedField::optional(
        4,
        "z",
        Type::Primitive(PrimitiveType::Long),
    ));
    foreign_change(&f.catalog, |b| b.add_current_schema(wider).unwrap());
    assert_ne!(f.catalog.metadata().current_schema_id(), original);

    let out = f.overwrite(&sink, 2, input_schema(), vec![range(5, 7)]);
    let SinkCommit::Committed { version } = out else {
        panic!("not committed: {out:?}");
    };
    let m = f.catalog.metadata();
    assert_eq!(
        m.current_schema_id(),
        original,
        "the original schema reused"
    );
    assert_eq!(m.schemas_iter().len(), 2);
    assert_eq!(
        m.snapshot_by_id(snapshot_of(&version)).unwrap().schema_id(),
        Some(original)
    );
    assert_eq!(read_back(&f.env, &f.catalog), expected(5..7));
    assert!(matches!(f.check(&sink, version), TableCheck::Clean { .. }));
}

#[test]
fn q_s_own_schema_replaces_another_keeping_ids_by_path() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    // Q: `id` kept, `name` and `x` gone, `y` a byte (an Iceberg int).
    let q: SchemaRef = Arc::new(ArrowSchema::new(vec![
        Field::new("id", A::Int64, false),
        Field::new("y", A::Int8, false),
    ]));
    let rows = RecordBatch::try_new(
        Arc::clone(&q),
        vec![
            Arc::new(Int64Array::from(vec![7, 8])) as ArrayRef,
            Arc::new(Int8Array::from(vec![-1, 2])),
        ],
    )
    .unwrap();

    let out = f.overwrite(&sink, 2, Arc::clone(&q), vec![rows]);
    let SinkCommit::Committed { version } = out else {
        panic!("not committed: {out:?}");
    };
    let m = f.catalog.metadata();
    let s = m.current_schema();
    let id = s.field_by_name("id").unwrap();
    let y = s.field_by_name("y").unwrap();
    assert_eq!(id.id, 1, "kept by path");
    assert!(y.id > 3, "a fresh id: {}", y.id);
    assert!(!id.required && !y.required, "every field optional");
    assert_eq!(*y.field_type, Type::Primitive(PrimitiveType::Int));
    assert_eq!(s.as_struct().fields().len(), 2);
    assert_eq!(
        m.snapshot_by_id(snapshot_of(&version)).unwrap().schema_id(),
        Some(m.current_schema_id())
    );
    assert_eq!(f.sql("SELECT id, y FROM t ORDER BY id"), ["7|-1", "8|2"]);
    assert!(matches!(f.check(&sink, version), TableCheck::Clean { .. }));
}

#[test]
fn a_required_field_in_the_head_is_refused_and_writes_nothing() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    foreign_change(&f.catalog, |b| b.add_current_schema(x_required()).unwrap());
    let before = f.catalog.metadata();

    let out = f.overwrite(&sink, 2, input_schema(), vec![range(5, 6)]);
    let SinkCommit::NotClean(TableCheck::MetadataChanged { change, .. }) = out else {
        panic!("not refused: {out:?}");
    };
    assert_eq!(
        change,
        MetadataChange::Constraint(ConstraintChange::NotNull {
            column: "x".to_owned()
        })
    );
    assert_eq!(
        snapshot_count(&f.catalog.metadata()),
        snapshot_count(&before)
    );
    assert_eq!(f.pool.reserved(), 0);
}

#[test]
fn a_default_spec_over_a_column_q_removes_is_refused_and_writes_nothing() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    foreign_change(&f.catalog, |b| {
        let spec = iceberg::spec::UnboundPartitionSpec::builder()
            .add_partition_field(3, "name", iceberg::spec::Transform::Identity)
            .unwrap()
            .build();
        b.add_partition_spec(spec)
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
    });
    let before = f.catalog.metadata();

    let out = f.overwrite(
        &sink,
        2,
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", A::Int64, true),
            Field::new("x", A::Int32, true),
        ])),
        vec![],
    );
    let SinkCommit::NotClean(TableCheck::MetadataChanged { change, .. }) = out else {
        panic!("not refused: {out:?}");
    };
    assert!(
        matches!(change, MetadataChange::Unrecognized { .. }),
        "{change:?}"
    );
    assert_eq!(
        snapshot_count(&f.catalog.metadata()),
        snapshot_count(&before)
    );
    assert_eq!(f.pool.reserved(), 0);
}

#[test]
fn a_required_field_arriving_during_the_commit_is_refused() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let fired = Arc::new(AtomicBool::new(false));
    {
        let (catalog, fired) = (Arc::downgrade(&f.catalog), Arc::clone(&fired));
        *f.catalog.observe.lock().unwrap() = Some(Box::new(move || {
            if !fired.swap(true, Ordering::SeqCst)
                && let Some(c) = catalog.upgrade()
            {
                foreign_change(&c, |b| b.add_current_schema(x_required()).unwrap());
            }
        }));
    }
    let snapshots = snapshot_count(&f.catalog.metadata());

    let out = f.overwrite(&sink, 2, input_schema(), vec![range(5, 6)]);
    assert!(fired.load(Ordering::SeqCst), "the foreign change ran");
    let SinkCommit::NotClean(TableCheck::MetadataChanged { change, .. }) = out else {
        panic!("not refused: {out:?}");
    };
    assert!(
        matches!(
            change,
            MetadataChange::Constraint(ConstraintChange::NotNull { .. })
        ),
        "{change:?}"
    );
    let m = f.catalog.metadata();
    assert_eq!(snapshot_count(&m), snapshots);
    assert!(
        m.current_schema().field_by_name("x").unwrap().required,
        "not reverted"
    );
}

#[test]
fn another_table_at_the_location_is_refused() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let out = f.overwrite_as(
        &sink,
        1,
        "00000000-0000-4000-8000-000000000000",
        input_schema(),
        vec![range(0, 1)],
    );
    let SinkCommit::NotClean(TableCheck::MetadataChanged { change, .. }) = out else {
        panic!("not refused: {out:?}");
    };
    assert_eq!(change, MetadataChange::TableReplaced);
    assert_eq!(snapshot_count(&f.catalog.metadata()), 0);
}

#[test]
fn a_foreign_row_level_mode_is_put_back_and_other_properties_kept() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let v1 = f
        .append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    foreign_change(&f.catalog, |b| {
        b.set_properties(HashMap::from([
            ("write.delete.mode".to_owned(), "copy-on-write".to_owned()),
            ("owner.note".to_owned(), "kept".to_owned()),
        ]))
        .unwrap()
        .remove_properties(&["write.merge.mode".to_owned()])
        .unwrap()
    });
    assert!(
        matches!(
            f.check(&sink, v1),
            TableCheck::MetadataChanged {
                change: MetadataChange::Property { .. },
                ..
            }
        ),
        "the changed mode is seen"
    );

    let out = f.overwrite(&sink, 2, input_schema(), vec![range(5, 7)]);
    let SinkCommit::Committed { version } = out else {
        panic!("not committed: {out:?}");
    };
    let m = f.catalog.metadata();
    let props = m.properties();
    assert_eq!(props["write.delete.mode"], "merge-on-read");
    assert_eq!(props["write.merge.mode"], "merge-on-read");
    assert_eq!(props["owner.note"], "kept", "an accepted property survives");
    assert_eq!(read_back(&f.env, &f.catalog), expected(5..7));
    assert!(matches!(f.check(&sink, version), TableCheck::Clean { .. }));
}

#[test]
fn a_row_level_mode_changed_while_the_request_is_in_flight_is_put_back() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    f.append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let fired = Arc::new(AtomicBool::new(false));
    {
        let (catalog, fired) = (Arc::downgrade(&f.catalog), Arc::clone(&fired));
        *f.catalog.observe.lock().unwrap() = Some(Box::new(move || {
            if !fired.swap(true, Ordering::SeqCst)
                && let Some(c) = catalog.upgrade()
            {
                foreign_change(&c, |b| {
                    b.set_properties(HashMap::from([(
                        "write.merge.mode".to_owned(),
                        "copy-on-write".to_owned(),
                    )]))
                    .unwrap()
                });
            }
        }));
    }

    let out = f.overwrite(&sink, 2, input_schema(), vec![range(5, 6)]);
    assert!(fired.load(Ordering::SeqCst), "the foreign change ran");
    let SinkCommit::Committed { version } = out else {
        panic!("not committed: {out:?}");
    };
    assert_eq!(
        f.catalog.metadata().properties()["write.merge.mode"],
        "merge-on-read"
    );
    assert!(matches!(f.check(&sink, version), TableCheck::Clean { .. }));
}
