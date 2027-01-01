// SPDX-License-Identifier: Apache-2.0
//! `convert_equality_deletes` over whole tables: the rows are the same before and after, for the histories a
//! streaming upsert writer leaves and against every kind of concurrent commit.

use std::sync::atomic::{AtomicBool, AtomicI64};
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType as A;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Literal, NestedField, Operation,
    PrimitiveType, Schema, SnapshotReference, SnapshotRetention, Struct, Transform, Type,
    UnboundPartitionSpec,
};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::{RewriteOrder, RowLevelOperation};

use super::append_tests::MAX;
use super::commit::CommitTable;
use super::commit_tests::TestClock;
use super::cow_tests::{
    Dml, add_deletes, append, create, dvs_in_one_puffin, live, position_delete, remove_all_deletes,
    summary,
};
use super::maintenance::convert_deletes::{Converted, convert_equality_deletes};
use super::maintenance_tests::{edit, make_current};
use super::mor_tests::{files_ending, upgrade};
use super::provider_tests::{
    Env, batch, data_file, env, id_field, provider_session, render, write_parquet,
};
use super::rewrite_group_tests::{
    equality_delete, equality_delete_in, options, overtaken_by, run_group_with,
};
use super::sink::WriteTarget;
use super::sink_tests::{self, Catalog, expected, range, read_back};
use super::table::IcebergTable;
use super::validate::DEFAULT_MAX_INTERVENING;
use super::write::DEFAULT_MAX_OPEN_FILES;
use crate::plan::VersionSpec;

/// Runs the conversion on the table as `catalog` has it now.
#[expect(
    clippy::unwrap_in_result,
    reason = "a test helper: a setup failure panics, the conversion's own error is returned"
)]
pub(in crate::iceberg_v0) fn convert(
    env: &Env,
    catalog: &Arc<Catalog>,
    pairs: &[(&str, &str)],
) -> Result<Converted, KrishivError> {
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))
        .unwrap()
        .with_committer(Arc::clone(catalog) as Arc<dyn CommitTable>);
    let base = catalog.metadata();
    let clock = TestClock {
        now: AtomicI64::new(base.last_updated_ms() + 1_000),
        waits: Mutex::default(),
        max_jitter: AtomicBool::new(false),
    };
    let target = WriteTarget {
        committer: Arc::clone(catalog) as Arc<dyn CommitTable>,
        branch: "main".to_owned(),
        staged: None,
        base,
        registered: env.reg.registered().unwrap(),
        file_io: env.reg.file_io(),
        max_metadata_bytes: MAX,
        max_open_files: DEFAULT_MAX_OPEN_FILES,
        statistics: false,
        max_intervening: DEFAULT_MAX_INTERVENING,
    };
    env.rt.block_on(convert_equality_deletes(
        &target,
        &table,
        &clock,
        &options(pairs),
        None,
    ))
}

/// An equality delete file of `rows` on the columns `ids`; its manifest entry declares `count` rows.
fn equality(
    env: &Env,
    name: &str,
    rows: &RecordBatch,
    ids: Vec<i32>,
    partition: Struct,
    count: u64,
) -> DataFile {
    let path = env.at(name);
    let size = write_parquet(&path, rows);
    DataFileBuilder::default()
        .content(DataContentType::EqualityDeletes)
        .file_path(path)
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(size)
        .record_count(count)
        .partition(partition)
        .partition_spec_id(0)
        .equality_ids(Some(ids))
        .build()
        .unwrap()
}

/// A data file of the one row `(id, 0, name)`.
fn one_row(env: &Env, file: &str, id: i64, name: &str) -> DataFile {
    let path = env.at(file);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![id])),
        Arc::new(Int32Array::from(vec![0])),
        Arc::new(StringArray::from(vec![name])),
    ];
    let rows = batch(
        vec![
            id_field("id", A::Int64, 1),
            id_field("x", A::Int32, 2),
            id_field("name", A::Utf8, 3),
        ],
        columns,
    );
    let size = write_parquet(&path, &rows);
    data_file(&path, size, 1, Struct::empty())
}

fn of_partition(x: i32) -> Struct {
    Struct::from_iter([Some(Literal::int(x))])
}

/// The live delete files are deletion vectors, `count` of them.
fn assert_only_vectors(env: &Env, catalog: &Arc<Catalog>, count: usize) {
    let deletes = live(env, &catalog.metadata()).1;
    assert_eq!(deletes.len(), count, "{deletes:?}");
    assert!(
        deletes.iter().all(|d| d.ends_with(".puffin")),
        "{deletes:?}"
    );
}

/// What Flink's upsert writer leaves: each commit deletes a key and inserts it again at one sequence number, so the
/// new row survives its own commit's delete and falls to the next one's.
#[test]
fn an_upsert_history_keeps_the_newest_rows() {
    let env = env();
    let t = create(&env, 3, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 6));
    for n in [1, 2] {
        add_deletes(&env, &catalog, |_| {
            vec![
                one_row(&env, &format!("up-{n}.parquet"), 1, &format!("new{n}")),
                equality_delete(&env, &format!("eq-{n}.parquet"), 1),
            ]
        });
    }
    add_deletes(&env, &catalog, |_| {
        vec![equality_delete(&env, "eq-3.parquet", 4)]
    });
    let rows = ["0|0|n0", "1|0|new2", "2|2|n2", "3|0|n3", "5|2|n5"];
    assert_eq!(read_back(&env, &catalog), rows);

    // Rows 1 and 4 of the first file, and the first new row.
    let done = convert(&env, &catalog, &[]).unwrap();
    assert_eq!(
        done,
        Converted {
            equality_files: 3,
            added_dvs: 2,
            replaced_files: 0,
            rows: 3,
            failed_batches: 0
        }
    );
    assert_eq!(read_back(&env, &catalog), rows);
    assert_only_vectors(&env, &catalog, 2);
    // Not `replace`: a compaction that is under way must see the new vectors.
    assert_eq!(summary(&catalog.metadata()).0, Operation::Delete);
}

/// Null equals null and NaN equals NaN in a key; two files have different key columns.
#[test]
fn null_nan_and_several_key_columns() {
    let env = env();
    let field = |id, name: &str, t| NestedField::optional(id, name, Type::Primitive(t)).into();
    let schema = Schema::builder()
        .with_fields([
            field(1, "id", PrimitiveType::Long),
            field(2, "v", PrimitiveType::Double),
            field(3, "name", PrimitiveType::String),
        ])
        .build()
        .unwrap();
    let t = sink_tests::create(&env, schema, false, &[]);
    let id = || id_field("id", A::Int64, 1);
    let v = || id_field("v", A::Float64, 2);
    let path = env.at("data.parquet");
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![
            None,
            Some(2),
            Some(3),
            None,
            Some(5),
            Some(6),
        ])),
        Arc::new(Float64Array::from(vec![
            Some(1.0),
            Some(f64::NAN),
            Some(3.0),
            None,
            Some(5.0),
            Some(f64::NAN),
        ])),
        Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e", "f"])),
    ];
    let rows = batch(vec![id(), v(), id_field("name", A::Utf8, 3)], columns);
    let size = write_parquet(&path, &rows);
    let t = env.append(&t, vec![data_file(&path, size, 6, Struct::empty())]);
    let catalog = Catalog::new(&t);
    add_deletes(&env, &catalog, |_| {
        let both: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![None, Some(2)])),
            Arc::new(Float64Array::from(vec![None, Some(f64::NAN)])),
        ];
        let both = batch(vec![id(), v()], both);
        vec![
            equality(&env, "two.parquet", &both, vec![1, 2], Struct::empty(), 2),
            equality_delete(&env, "one.parquet", 5),
        ]
    });
    upgrade(&env, &catalog);
    let names = || {
        let table = env
            .rt
            .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))
            .unwrap();
        let p = env.provider(&table, &VersionSpec::Current).unwrap();
        render(
            &provider_session(p)
                .run("SELECT name FROM t ORDER BY name")
                .unwrap(),
        )
    };
    assert_eq!(names(), ["a", "c", "f"]);

    let done = convert(&env, &catalog, &[]).unwrap();
    assert_eq!((done.equality_files, done.added_dvs, done.rows), (2, 1, 3));
    assert_eq!(names(), ["a", "c", "f"]);
    assert_only_vectors(&env, &catalog, 1);
}

/// A delete of one partition reaches that partition's file only.
#[test]
fn a_partitions_delete_stays_in_its_partition() {
    let env = env();
    let t = create(&env, 3, true, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 9));
    add_deletes(&env, &catalog, |_| {
        vec![
            equality_delete_in(&env, "eq-1.parquet", 4, of_partition(1)),
            // No row of the partition x = 2 has this id.
            equality_delete_in(&env, "eq-2.parquet", 3, of_partition(2)),
        ]
    });
    let rows = expected((0..9).filter(|i| *i != 4));
    assert_eq!(read_back(&env, &catalog), rows);
    let done = convert(&env, &catalog, &[]).unwrap();
    assert_eq!((done.equality_files, done.added_dvs, done.rows), (2, 1, 1));
    assert_eq!(read_back(&env, &catalog), rows);
    assert_only_vectors(&env, &catalog, 1);
}

/// An unpartitioned equality delete applies to the data files of every spec.
#[test]
fn a_global_delete_reaches_the_files_of_a_later_spec() {
    let env = env();
    let t = create(&env, 3, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 3));
    let spec = UnboundPartitionSpec::builder()
        .add_partition_field(2, "x_identity", Transform::Identity)
        .unwrap()
        .build();
    let meta = edit(catalog.metadata(), |b| {
        b.add_partition_spec(spec)
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
    });
    make_current(&catalog, meta, "spec-one");
    append(&env, &catalog, range(3, 9));
    add_deletes(&env, &catalog, |_| {
        vec![
            equality_delete(&env, "eq-1.parquet", 1),
            equality_delete(&env, "eq-2.parquet", 5),
        ]
    });
    let rows = expected([0, 2, 3, 4, 6, 7, 8]);
    assert_eq!(read_back(&env, &catalog), rows);
    let done = convert(&env, &catalog, &[]).unwrap();
    assert_eq!((done.equality_files, done.added_dvs, done.rows), (2, 2, 2));
    assert_eq!(read_back(&env, &catalog), rows);
    assert_only_vectors(&env, &catalog, 2);
}

/// The new vector of a data file holds the positions deleted before: those of its vector, or of its position delete
/// files from before the upgrade.
#[test]
fn earlier_position_deletes_are_merged() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 3));
    let first = live(&env, &catalog.metadata()).0.remove(0);
    append(&env, &catalog, range(3, 6));
    let is_first = |f: &&String| f.ends_with(first.as_str());
    add_deletes(&env, &catalog, |files| {
        let of = files.iter().find(is_first).unwrap();
        vec![position_delete(&env, "pos.parquet", of, 0)]
    });
    upgrade(&env, &catalog);
    add_deletes(&env, &catalog, |files| {
        let other: Vec<String> = files.iter().filter(|f| !is_first(f)).cloned().collect();
        dvs_in_one_puffin(&env, "old.puffin", &other, &[0])
    });
    add_deletes(&env, &catalog, |_| {
        vec![
            equality_delete(&env, "eq-1.parquet", 1),
            equality_delete(&env, "eq-2.parquet", 4),
        ]
    });
    assert_eq!(read_back(&env, &catalog), expected([2, 5]));
    let done = convert(&env, &catalog, &[]).unwrap();
    assert_eq!(
        done,
        Converted {
            equality_files: 2,
            added_dvs: 2,
            replaced_files: 2,
            rows: 2,
            failed_batches: 0
        }
    );
    assert_eq!(read_back(&env, &catalog), expected([2, 5]));
    assert_only_vectors(&env, &catalog, 2);
    let deletes = live(&env, &catalog.metadata()).1;
    assert!(!deletes.contains(&"old.puffin".to_owned()), "{deletes:?}");
}

/// Equality deletes that match no row, or have no older data file, go without a vector; a second run commits nothing.
#[test]
fn deletes_without_a_row_are_only_removed() {
    for older_data in [true, false] {
        let env = env();
        let t = create(&env, 3, false, &[]);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(0, 3));
        if !older_data {
            Dml::open(&env, &catalog, RowLevelOperation::Delete)
                .delete("id < 3")
                .unwrap();
        }
        // With no older data file it would match the row 4 appended next, were it not older than that row.
        let id = if older_data { 99 } else { 4 };
        add_deletes(&env, &catalog, |_| {
            vec![equality_delete(&env, "eq.parquet", id)]
        });
        append(&env, &catalog, range(3, 6));
        let rows = expected(if older_data { 0..6 } else { 3..6 });
        assert_eq!(read_back(&env, &catalog), rows);
        let removed = Converted {
            equality_files: 1,
            ..Converted::default()
        };
        assert_eq!(convert(&env, &catalog, &[]).unwrap(), removed);
        assert_eq!(read_back(&env, &catalog), rows);
        assert_only_vectors(&env, &catalog, 0);
        assert!(files_ending(&env, ".puffin").is_empty());

        let before = catalog.location();
        assert_eq!(
            convert(&env, &catalog, &[]).unwrap(),
            Converted::default(),
            "older_data: {older_data}"
        );
        assert_eq!(catalog.location(), before);
    }
}

#[test]
fn a_v2_table_is_refused() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 3));
    let error = convert(&env, &catalog, &[]).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivIcebergProcedureArgument
    );
    assert!(error.to_string().contains("version 2"), "{error}");
}

/// A compaction planned before the equality delete, whose files keep the starting sequence number, commits after the
/// conversion. Its file holds the deleted row and the equality delete that hid it is gone, so it must be refused; it
/// would not be if the conversion were a `replace`.
#[test]
fn a_compaction_does_not_outlive_the_conversion() {
    let env = env();
    let t = create(&env, 3, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 3));
    append(&env, &catalog, range(3, 6));
    let (dml, groups) = planned_compaction(&env, &catalog);
    add_deletes(&env, &catalog, |_| {
        vec![equality_delete(&env, "eq.parquet", 1)]
    });
    let done = convert(&env, &catalog, &[]).unwrap();
    assert_eq!((done.equality_files, done.added_dvs, done.rows), (1, 1, 1));

    let error = run_group_with(&dml, &groups[0], None).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{error}"
    );
    assert_eq!(read_back(&env, &catalog), expected([0, 2, 3, 4, 5]));
    assert_only_vectors(&env, &catalog, 1);
}

/// The other order: the compaction lands while the conversion is under way, which is refused; run again, it converts
/// the delete for the compacted file.
#[test]
fn a_conversion_does_not_outlive_a_compaction() {
    let env = env();
    let t = create(&env, 3, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 3));
    append(&env, &catalog, range(3, 6));
    let (dml, groups) = planned_compaction(&env, &catalog);
    add_deletes(&env, &catalog, |_| {
        vec![equality_delete(&env, "eq.parquet", 1)]
    });
    let error = race(&env, &catalog, &[], |_, _| {
        run_group_with(&dml, &groups[0], None).unwrap();
    })
    .unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{error}"
    );
    assert!(files_ending(&env, ".puffin").is_empty());
    assert_eq!(read_back(&env, &catalog), expected([0, 2, 3, 4, 5]));

    let done = convert(&env, &catalog, &[]).unwrap();
    assert_eq!((done.equality_files, done.added_dvs, done.rows), (1, 1, 1));
    assert_eq!(read_back(&env, &catalog), expected([0, 2, 3, 4, 5]));
    assert_only_vectors(&env, &catalog, 1);
}

/// A rewrite of every data file into one, planned now.
fn planned_compaction<'a>(
    env: &'a Env,
    catalog: &Arc<Catalog>,
) -> (Dml<'a>, Vec<krishiv_exec::planner::RewriteGroup>) {
    let dml = Dml::open(env, catalog, RowLevelOperation::Delete);
    let groups = dml
        .table
        .plan_rewrite(
            &options(&[("rewrite-all", "true")]),
            &RewriteOrder::default(),
            None,
        )
        .unwrap();
    assert_eq!(groups.len(), 1);
    (dml, groups)
}

/// Runs the conversion on the table as it is, with `other`'s commit landing just before the conversion's first.
fn race(
    env: &Env,
    catalog: &Arc<Catalog>,
    pairs: &[(&str, &str)],
    other: impl FnOnce(&Env, &Arc<Catalog>),
) -> Result<Converted, KrishivError> {
    let planned = catalog.state();
    other(env, catalog);
    let raced = catalog.state();
    catalog.restore(planned);
    overtaken_by(catalog, raced);
    convert(env, catalog, pairs)
}

/// One concurrent commit against the conversion of a delete of row 1. The table is the files `0..3` and `3..6`;
/// only the first gets a vector. The rows are always those the other writer left.
fn raced(conflict: bool, other: impl FnOnce(&Env, &Arc<Catalog>, &str)) {
    let env = env();
    let t = create(&env, 3, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 3));
    let first = live(&env, &catalog.metadata()).0.remove(0);
    append(&env, &catalog, range(3, 6));
    add_deletes(&env, &catalog, |_| {
        vec![equality_delete(&env, "eq.parquet", 1)]
    });
    let mut rows = Vec::new();
    let mut puffins = 0;
    let result = race(&env, &catalog, &[], |env, catalog| {
        other(env, catalog, &first);
        rows = read_back(env, catalog);
        puffins = files_ending(env, ".puffin").len();
    });
    let left = files_ending(&env, ".puffin").len();
    let deletes = live(&env, &catalog.metadata()).1;
    if conflict {
        let error = result.unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivIcebergCommitConflict,
            "{error}"
        );
        assert_eq!(left, puffins, "the conversion's files are deleted");
    } else {
        let done = result.unwrap();
        assert_eq!((done.equality_files, done.added_dvs, done.rows), (1, 1, 1));
        assert_eq!(left, puffins + 1);
        assert!(!deletes.contains(&"eq.parquet".to_owned()), "{deletes:?}");
    }
    assert_eq!(read_back(&env, &catalog), rows);
}

#[test]
fn a_concurrent_append_is_no_conflict() {
    raced(false, |env, catalog, _| append(env, catalog, range(6, 8)));
}

#[test]
fn a_concurrent_equality_delete_is_no_conflict() {
    raced(false, |env, catalog, _| {
        add_deletes(env, catalog, |_| {
            vec![equality_delete(env, "later.parquet", 2)]
        });
    });
}

#[test]
fn a_rewrite_of_the_data_file_is_a_conflict() {
    raced(true, |env, catalog, _| {
        Dml::open(env, catalog, RowLevelOperation::Delete)
            .delete("id = 0")
            .unwrap();
    });
}

#[test]
fn a_rewrite_of_another_data_file_is_no_conflict() {
    raced(false, |env, catalog, _| {
        Dml::open(env, catalog, RowLevelOperation::Delete)
            .delete("id = 3")
            .unwrap();
    });
}

/// Another writer's vector for the first data file, or for the other one.
fn raced_by_a_vector(for_first: bool) {
    raced(for_first, |env, catalog, first| {
        add_deletes(env, catalog, |files| {
            let of: Vec<String> = files
                .iter()
                .filter(|f| f.ends_with(first) == for_first)
                .cloned()
                .collect();
            assert_eq!(of.len(), 1);
            dvs_in_one_puffin(env, "other.puffin", &of, &[2])
        });
    });
}

#[test]
fn a_new_vector_of_the_data_file_is_a_conflict() {
    raced_by_a_vector(true);
}

#[test]
fn a_new_vector_of_another_data_file_is_no_conflict() {
    raced_by_a_vector(false);
}

#[test]
fn a_removed_equality_delete_is_a_conflict() {
    raced(true, |env, catalog, _| remove_all_deletes(env, catalog));
}

#[test]
fn a_rollback_past_the_planned_snapshot_is_a_conflict() {
    raced(true, |_, catalog, _| {
        let meta = catalog.metadata();
        let planned = meta.current_snapshot().unwrap();
        let before = planned.parent_snapshot_id().unwrap();
        let meta = edit(meta.clone(), |b| {
            let branch = SnapshotRetention::branch(None, None, None);
            b.set_ref("main", SnapshotReference::new(before, branch))
                .unwrap()
        });
        make_current(catalog, meta, "rolled-back");
    });
}

/// Two commits, one per partition. Another writer rewrites the data file of one of them: that commit fails and its
/// files are deleted, the other one lands.
#[test]
fn partial_progress_keeps_the_other_commits() {
    let env = env();
    let t = create(&env, 3, true, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 9));
    add_deletes(&env, &catalog, |_| {
        // Each entry declares so many rows that the two deletes are not packed into one group.
        [(1, 1_i64), (2, 2)]
            .into_iter()
            .map(|(x, id)| {
                let rows = batch(
                    vec![id_field("id", A::Int64, 1)],
                    vec![Arc::new(Int64Array::from(vec![id]))],
                );
                let name = format!("eq-{x}.parquet");
                equality(&env, &name, &rows, vec![1], of_partition(x), 600_000)
            })
            .collect()
    });
    let done = race(
        &env,
        &catalog,
        &[
            ("partial-progress.enabled", "true"),
            ("partial-progress.max-commits", "2"),
        ],
        |env, catalog| {
            Dml::open(env, catalog, RowLevelOperation::Delete)
                .delete("id = 4")
                .unwrap();
        },
    )
    .unwrap();
    assert_eq!(
        done,
        Converted {
            equality_files: 1,
            added_dvs: 1,
            replaced_files: 0,
            rows: 1,
            failed_batches: 1
        }
    );
    assert_eq!(read_back(&env, &catalog), expected([0, 3, 5, 6, 7, 8]));
    let deletes = live(&env, &catalog.metadata()).1;
    assert_eq!(deletes.len(), 2, "{deletes:?}");
    assert!(deletes.contains(&"eq-1.parquet".to_owned()), "{deletes:?}");
    assert_eq!(files_ending(&env, ".puffin").len(), 1);
}
