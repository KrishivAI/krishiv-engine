// SPDX-License-Identifier: Apache-2.0
//! `rewrite_data_files` over the row-level table (36e-2a): the planned groups of small files,
//! each one commit of the group's rows through [`RowLevelTable::group_rewriter`], driven as the
//! session's `CALL` path drives them (`scan_files` of the group into the sink). Sorted rewrites
//! and `where` run through the session: krishiv-catalogs' `declared/rewrite_sort_tests.rs`.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Literal, ManifestStatus, Operation,
    SnapshotReference, SnapshotRetention, Struct, TableMetadata, Transform, UnboundPartitionSpec,
};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::Sink;
use krishiv_exec::planner::{
    REWRITE_GROUP_OPTION, REWRITE_STARTING_SEQUENCE_OPTION, REWRITE_WRITE_MAX_OPTION, RewriteBatch,
    RewriteGroup, RewriteOrder, RowLevelOperation, RowLevelWrite,
};

use super::append_tests::MAX;
use super::cow_tests::{
    Dml, add_deletes, append, create, dvs_in_one_puffin, live, position_delete,
    position_delete_scoped, summary,
};
use super::maintenance_tests::{edit, make_current, walk_local};
use super::merge::read_copies;
use super::mor_tests::Mor;
use super::provider_tests::{Env, batch, env, id_field, write_parquet};
use super::scan::read_manifest_files;
use super::sink_tests::{Catalog, PerDriver, expected, range, read_back, rows, run};

/// The golden case whose answer Krishiv does not copy: Iceberg brings a deleted row back.
const DIVERGES: &str = "true_equality_delete_then_append";

pub(super) fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

/// One group's commit: its files' rows, unchanged, into the group sink.
pub(super) fn run_group(dml: &Dml<'_>, group: &RewriteGroup) {
    run_group_with(dml, group, None).unwrap();
}

/// [`run_group`] with the call's `use-starting-sequence-number`, when given; the commit's error.
pub(super) fn run_group_with(
    dml: &Dml<'_>,
    group: &RewriteGroup,
    starting: Option<&str>,
) -> Result<(), KrishivError> {
    run_group_into(dml, group, starting, |request| {
        dml.table.group_rewriter(request)
    })
}

/// The group's rows into the sink `make` builds for them.
#[expect(
    clippy::unwrap_in_result,
    reason = "a test helper: a setup failure panics, the write's own error is returned"
)]
pub(super) fn run_group_into(
    dml: &Dml<'_>,
    group: &RewriteGroup,
    starting: Option<&str>,
    make: impl FnOnce(&RowLevelWrite) -> Result<Arc<dyn Sink>, KrishivError>,
) -> Result<(), KrishivError> {
    // Every column of the write, the lineage columns of a v3 table with them.
    let schema = dml.input();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let rows: Vec<RecordBatch> = dml.query(
        dml.table.scan_files(&group.files).unwrap(),
        &format!("SELECT {} FROM t", names.join(", ")),
    );
    // One driver writes the group (the planner's single output partition), so the files come
    // from the size ceiling alone.
    let rows: Vec<RecordBatch> = rows
        .into_iter()
        .map(|b| RecordBatch::try_new(Arc::clone(&schema), b.columns().to_vec()).unwrap())
        .collect();
    let mut batches = vec![arrow_select::concat::concat_batches(&schema, &rows).unwrap()];
    if batches.is_empty() {
        batches.push(RecordBatch::new_empty(Arc::clone(&schema)));
    }
    let mut request = RowLevelWrite::new(
        RowLevelOperation::Delete,
        "`db`.`t`",
        schema,
        group.files.clone(),
        None,
    );
    request.write_id = Some(format!("rewrite-{}", super::sink::unique_u64()));
    request
        .options
        .insert(REWRITE_GROUP_OPTION.to_owned(), String::new());
    request.options.insert(
        REWRITE_WRITE_MAX_OPTION.to_owned(),
        group.write_max_file_size.to_string(),
    );
    if let Some(v) = starting {
        request
            .options
            .insert(REWRITE_STARTING_SEQUENCE_OPTION.to_owned(), v.to_owned());
    }
    let sink = make(&request)?;
    let input = Arc::new(PerDriver {
        schema: dml.input(),
        batches,
        stall: false,
    });
    run(dml.env, sink, input, None).0
}

#[test]
fn small_files_are_compacted_into_one_and_no_row_changes() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    for start in [0, 5, 10, 15] {
        append(&env, &catalog, range(start, start + 5));
    }
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    assert_eq!(dml.table.live_data_files().unwrap(), 4);
    let groups = dml
        .table
        .plan_rewrite(
            &options(&[("min-input-files", "2")]),
            &RewriteOrder::default(),
            None,
        )
        .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].files.len(), 4);
    run_group(&dml, &groups[0]);

    assert_eq!(read_back(&env, &catalog), expected(0..20));
    assert_eq!(summary(&catalog.metadata()).0, Operation::Replace);
    let after = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    assert_eq!(after.table.live_data_files().unwrap(), 1);
    // Nothing is left to compact: below `min-input-files` a lone file is a no-op plan.
    assert!(
        after
            .table
            .plan_rewrite(
                &options(&[("min-input-files", "2")]),
                &RewriteOrder::default(),
                None
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn files_below_min_input_files_plan_no_group() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 5));
    append(&env, &catalog, range(5, 10));
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    // The default `min-input-files` is 5.
    assert!(
        dml.table
            .plan_rewrite(&options(&[]), &RewriteOrder::default(), None)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn an_unknown_option_is_refused() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 5));
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    assert!(
        dml.table
            .plan_rewrite(&options(&[("bogus", "1")]), &RewriteOrder::default(), None)
            .is_err()
    );
}

#[test]
fn a_table_without_a_snapshot_reads_no_option() {
    // Spark 4.1.0 + Iceberg 1.12.0 answer zeros (fixture `rewrite_options.json`, `empty`).
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    for bad in [("bogus", "1"), ("min-input-files", "0")] {
        assert!(
            dml.table
                .plan_rewrite(&options(&[bad]), &RewriteOrder::default(), None)
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn a_spec_id_the_table_lacks_is_refused() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 5));
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let e = dml
        .table
        .plan_rewrite(
            &options(&[("output-spec-id", "7")]),
            &RewriteOrder::default(),
            None,
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("Cannot use output spec id 7"), "{e}");
    // The current spec is accepted.
    assert!(
        dml.table
            .plan_rewrite(
                &options(&[("output-spec-id", "0")]),
                &RewriteOrder::default(),
                None
            )
            .unwrap()
            .is_empty()
    );
}

/// The table has spec 0, but spec 1 is current: a rewrite into spec 0 is not Krishiv's yet, and
/// is refused rather than written with the current spec.
#[test]
fn an_older_spec_id_is_refused_as_unsupported() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 5));
    let spec = UnboundPartitionSpec::builder()
        .add_partition_field(2, "x_identity", Transform::Identity)
        .unwrap()
        .build();
    let (meta, _) = catalog.state();
    let meta = edit(meta, |b| {
        b.add_partition_spec(spec)
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
    });
    make_current(&catalog, meta, "spec-one");
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let e = dml
        .table
        .plan_rewrite(
            &options(&[("output-spec-id", "0")]),
            &RewriteOrder::default(),
            None,
        )
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(
        dml.table
            .plan_rewrite(
                &options(&[("output-spec-id", "1")]),
                &RewriteOrder::default(),
                None
            )
            .is_ok()
    );
}

/// Java reads `write.target-file-size-bytes` first, also when the option overrides it.
#[test]
fn a_target_property_that_does_not_parse_fails_the_call() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 5));
    let (meta, _) = catalog.state();
    let meta = edit(meta, |b| {
        b.set_properties(std::collections::HashMap::from([(
            "write.target-file-size-bytes".to_owned(),
            "x".to_owned(),
        )]))
        .unwrap()
    });
    make_current(&catalog, meta, "bad-target");
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let e = dml
        .table
        .plan_rewrite(
            &options(&[("target-file-size-bytes", "100")]),
            &RewriteOrder::default(),
            None,
        )
        .unwrap_err()
        .to_string();
    assert!(e.contains("For input string: \"x\""), "{e}");
}

/// A v2 position delete file names its data file by equal path bounds only, with
/// `referenced_data_file` unset (Spark's and Krishiv's writers): its rows count towards
/// `delete-ratio-threshold`, as in Java's `ContentFileUtil.isFileScoped`.
#[test]
fn position_deletes_scoped_by_their_bounds_count_in_the_delete_ratio() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    let picked = |ratio: &str| {
        Dml::open(&env, &catalog, RowLevelOperation::Delete)
            .table
            .plan_rewrite(
                &options(&[("delete-ratio-threshold", ratio)]),
                &RewriteOrder::default(),
                None,
            )
            .unwrap()
            .len()
    };
    // One file is below `min-input-files`: only its deletes can select it.
    assert_eq!(picked("0.1"), 0);
    Mor::open(&env, &catalog, RowLevelOperation::Delete)
        .delete("id IN (1, 2)")
        .unwrap();
    assert_eq!(picked("0.2"), 1);
    assert_eq!(picked("0.3"), 0);
}

/// An equality delete file on `id` deleting the rows with `id`.
pub(super) fn equality_delete(env: &Env, name: &str, id: i64) -> DataFile {
    equality_delete_in(env, name, id, Struct::empty())
}

/// [`equality_delete`] of one partition.
pub(super) fn equality_delete_in(env: &Env, name: &str, id: i64, partition: Struct) -> DataFile {
    let path = env.at(name);
    let rows = batch(
        vec![id_field("id", arrow_schema::DataType::Int64, 1)],
        vec![Arc::new(arrow_array::Int64Array::from(vec![id]))],
    );
    let size = write_parquet(&path, &rows);
    DataFileBuilder::default()
        .content(DataContentType::EqualityDeletes)
        .file_path(path)
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(size)
        .record_count(1)
        .partition(partition)
        .partition_spec_id(0)
        .equality_ids(Some(vec![1]))
        .build()
        .unwrap()
}

/// `(status, data sequence number, content)` of every entry of the current snapshot, sorted, as
/// the goldens' `entries`.
fn entries(env: &Env, m: &TableMetadata) -> Vec<(i64, i64, i64)> {
    let io = env.reg.file_io();
    let version = m.format_version();
    let list = m.current_snapshot().unwrap().manifest_list().to_owned();
    let mut out = env.rt.block_on(async {
        let mut out = Vec::new();
        for mf in read_manifest_files(&io, &list, version as u8, MAX)
            .await
            .unwrap()
        {
            for e in read_copies(&io, m, &mf, version, MAX).await.unwrap() {
                let content = match e.file.content_type() {
                    DataContentType::Data => 0,
                    DataContentType::PositionDeletes => 1,
                    DataContentType::EqualityDeletes => 2,
                };
                let status = match e.status {
                    ManifestStatus::Existing => 0,
                    ManifestStatus::Added => 1,
                    ManifestStatus::Deleted => 2,
                };
                out.push((status, e.data_sequence_number.unwrap(), content));
            }
        }
        out
    });
    out.sort_unstable();
    out
}

/// The `use_starting_sequence_number` cases of the Spark 4.1.4 + Iceberg 1.12.0 run.
fn golden_cases() -> serde_json::Map<String, serde_json::Value> {
    golden_section("use_starting_sequence_number")
}

fn golden_section(name: &str) -> serde_json::Map<String, serde_json::Value> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/iceberg-1.12.0/w2a_goldens.json");
    let fixture: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    fixture[name].as_object().unwrap().clone()
}

/// One file of ids 1 to 3, its whole-table group planned, then a foreign delete of id 1 committed
/// before the group's commit: every case of the Spark run but the one Krishiv answers
/// differently on purpose (the next test).
#[test]
fn a_delete_committed_during_a_rewrite_answers_as_iceberg_does() {
    let mut cases = golden_cases();
    assert!(cases.remove(DIVERGES).is_some());
    assert_eq!(cases.len(), 6);
    for (name, case) in &cases {
        let version = u8::try_from(case["format_version"].as_i64().unwrap()).unwrap();
        let starting = case["use_starting_sequence_number"].as_bool().unwrap();
        let env = env();
        let t = create(&env, version, false, &[]);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(1, 4));
        let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
        let groups = dml
            .table
            .plan_rewrite(
                &options(&[("rewrite-all", "true")]),
                &RewriteOrder::default(),
                None,
            )
            .unwrap();
        assert_eq!(groups.len(), 1, "{name}");
        add_deletes(&env, &catalog, |files| {
            match case["concurrent"].as_str().unwrap() {
                "equality delete" => vec![equality_delete(&env, "foreign.parquet", 1)],
                "position delete" => vec![position_delete(&env, "foreign.parquet", &files[0], 0)],
                "deletion vector" => dvs_in_one_puffin(&env, "foreign.puffin", files, &[0]),
                other => panic!("{name}: {other}"),
            }
        });
        let snapshots = catalog.metadata().snapshots().count();
        // The default is true.
        let given = (!starting).then_some("false");
        let result = run_group_with(&dml, &groups[0], given);
        let m = catalog.metadata();
        match case["error"]["message"].as_str() {
            None => {
                result.unwrap();
                assert_eq!(summary(&m).0, Operation::Replace, "{name}");
                let want: Vec<(i64, i64, i64)> = {
                    let mut w: Vec<_> = case["entries"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|e| {
                            let at = |i: usize| e[i].as_i64().unwrap();
                            (at(0), at(1), at(2))
                        })
                        .collect();
                    w.sort_unstable();
                    w
                };
                assert_eq!(entries(&env, &m), want, "{name}");
            }
            Some(text) => {
                let e = result.unwrap_err();
                assert_eq!(
                    e.error_class(),
                    ErrorClass::KrishivIcebergCommitConflict,
                    "{name}: {e}"
                );
                assert!(e.to_string().contains(text), "{name}: {e}");
                assert_eq!(m.snapshots().count(), snapshots, "{name}");
            }
        }
        assert_eq!(read_back(&env, &catalog), expected(2..4), "{name}");
    }
}

/// An equality delete, then an append, both committed during the rewrite: the delete is older
/// than every data file but the compacted one, which keeps the starting snapshot's sequence
/// number and still needs it. A deliberate divergence: Iceberg 1.12.0 drops the delete here and
/// the deleted row 1 comes back (the golden's rows).
#[test]
fn an_equality_delete_stays_for_the_compacted_file_after_a_later_append() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(1, 4));
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let groups = dml
        .table
        .plan_rewrite(
            &options(&[("rewrite-all", "true")]),
            &RewriteOrder::default(),
            None,
        )
        .unwrap();
    add_deletes(&env, &catalog, |_| {
        vec![equality_delete(&env, "foreign.parquet", 1)]
    });
    append(&env, &catalog, range(10, 12));
    let iceberg = &golden_cases()[DIVERGES];
    assert_eq!(
        iceberg["rows"],
        serde_json::json!([[1], [2], [3], [10], [11]])
    );
    run_group(&dml, &groups[0]);
    let m = catalog.metadata();
    assert_eq!(live(&env, &m).1, ["foreign.parquet"]);
    assert_eq!(read_back(&env, &catalog), expected([2, 3, 10, 11]));
}

/// A compaction that lands while a serializable statement runs adds no row, so it is no
/// conflict when it touched another file (operation `replace`, not `overwrite`).
#[test]
fn a_compaction_of_other_files_does_not_conflict_with_a_serializable_delete() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 5));
    append(&env, &catalog, range(5, 10));
    let statement = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let compaction = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let groups = compaction
        .table
        .plan_rewrite(
            &options(&[("rewrite-all", "true"), ("max-file-group-input-files", "1")]),
            &RewriteOrder::default(),
            None,
        )
        .unwrap();
    assert_eq!(groups.len(), 2);
    // The group that does not hold id 1.
    let other = groups
        .iter()
        .find(|g| {
            compaction
                .query(
                    compaction.table.scan_files(&g.files).unwrap(),
                    "SELECT id FROM t WHERE id = 1",
                )
                .iter()
                .all(|b| b.num_rows() == 0)
        })
        .unwrap();
    run_group(&compaction, other);
    statement.delete("id = 1").unwrap();
    assert_eq!(
        read_back(&env, &catalog),
        expected((0..10).filter(|i| *i != 1))
    );
}

/// Gives the current snapshot, a foreign equality delete of one row, the totals its real writer
/// records: the parent's, plus that delete. (Totals follow from the parent's, so a commit on a
/// snapshot without them records none.)
fn record_totals(catalog: &Catalog) {
    let m = catalog.metadata();
    let current = m.current_snapshot().unwrap();
    let parent = m
        .snapshot_by_id(current.parent_snapshot_id().unwrap())
        .unwrap();
    let mut json = serde_json::to_value(&m).unwrap();
    let snapshot = json["snapshots"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|s| s["snapshot-id"] == current.snapshot_id())
        .unwrap();
    for (key, value) in &parent.summary().additional_properties {
        if key.starts_with("total-") {
            let added = matches!(
                key.as_str(),
                "total-delete-files" | "total-equality-deletes"
            );
            let total = value.parse::<u64>().unwrap() + u64::from(added);
            snapshot["summary"][key] = total.to_string().into();
        }
    }
    make_current(catalog, serde_json::from_value(json).unwrap(), "totals");
}

/// The first file of partition `x = 0` rewritten through the batch of `options`, after an
/// equality delete of its id 3; a file of the same partition is newer than the delete, one of
/// another partition older.
fn rewrite_below_an_equality_delete(
    env: &Env,
    options: &BTreeMap<String, String>,
    check: impl FnOnce(&Arc<Catalog>, &dyn RewriteBatch),
) {
    let t = create(env, 2, true, &[]);
    let catalog = Catalog::new(&t);
    append(env, &catalog, rows(&[Some(1), Some(4)]));
    append(env, &catalog, rows(&[Some(3), Some(6), Some(9)]));
    let partition = Struct::from_iter([Some(Literal::int(0))]);
    add_deletes(env, &catalog, |_| {
        vec![equality_delete_in(env, "eq.parquet", 3, partition)]
    });
    record_totals(&catalog);
    append(env, &catalog, rows(&[Some(12), Some(15)]));
    let dml = Dml::open(env, &catalog, RowLevelOperation::Delete);
    let groups = dml
        .table
        .plan_rewrite(options, &RewriteOrder::default(), None)
        .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].files.len(), 1);
    let batch = dml.table.rewrite_batch(options).unwrap();
    run_group_into(&dml, &groups[0], None, |r| batch.group_sink(0, r)).unwrap();
    check(&catalog, batch.as_ref());
}

/// Only the file with a delete is picked, whatever its size.
fn with_deletes_only(dangling: &str) -> BTreeMap<String, String> {
    options(&[
        ("min-file-size-bytes", "1"),
        ("delete-file-threshold", "1"),
        ("remove-dangling-deletes", dangling),
    ])
}

/// The rewritten file no longer needs the equality delete, and no other file does: it goes in a
/// second commit when the call asks for it, as Iceberg 1.12.0 does.
#[test]
fn a_dangling_equality_delete_is_removed_as_iceberg_does() {
    let golden = golden_section("remove_dangling_deletes");
    for (case, flag) in [("eq_true", true), ("eq_false", false)] {
        let env = env();
        let options = with_deletes_only(if flag { "true" } else { "false" });
        rewrite_below_an_equality_delete(&env, &options, |catalog, batch| {
            let commits = golden[case]["snapshots_added"].as_array().unwrap();
            env.rt.block_on(batch.commit(&[0])).unwrap();
            assert_summary(&catalog.metadata(), &commits[0]["summary"]);
            assert_eq!(batch.cadence().remove_dangling_deletes, flag);
            if flag {
                let removed = env.rt.block_on(batch.remove_dangling_deletes()).unwrap();
                assert_eq!(removed, 1);
                assert_summary(&catalog.metadata(), &commits[1]["summary"]);
                // Nothing is left to remove, so nothing is committed.
                let snapshots = catalog.metadata().snapshots().count();
                let removed = env.rt.block_on(batch.remove_dangling_deletes()).unwrap();
                assert_eq!(removed, 0);
                assert_eq!(catalog.metadata().snapshots().count(), snapshots);
            }
            assert_eq!(read_back(&env, catalog), expected([1, 4, 6, 9, 12, 15]));
        });
    }
}

/// Every count of the golden's summary that does not depend on how manifests are merged.
fn assert_summary(m: &TableMetadata, golden: &serde_json::Value) {
    let (operation, got) = summary(m);
    assert_eq!(operation, Operation::Replace);
    for (key, want) in golden.as_object().unwrap() {
        if !key.starts_with("manifests-") {
            assert_eq!(got.get(key).map(String::as_str), want.as_str(), "{key}");
        }
    }
}

fn parquet_files(env: &Env) -> usize {
    let files = walk_local(&krishiv_exec::files::file_url(env.dir.path()));
    files.iter().filter(|f| f.0.ends_with(".parquet")).count()
}

/// An aborted group leaves neither its files nor a snapshot.
#[test]
fn an_aborted_group_deletes_the_files_it_staged() {
    let env = env();
    rewrite_below_an_equality_delete(&env, &with_deletes_only("false"), |catalog, batch| {
        let committed = live(&env, &catalog.metadata());
        let snapshots = catalog.metadata().snapshots().count();
        let staged = parquet_files(&env);
        env.rt.block_on(batch.abort(&[0]));
        assert_eq!(parquet_files(&env), staged - 1);
        assert_eq!(catalog.metadata().snapshots().count(), snapshots);
        assert_eq!(live(&env, &catalog.metadata()), committed);
        assert_eq!(read_back(&env, catalog), expected([1, 4, 6, 9, 12, 15]));
    });
}

/// A group of one file each, committed one at a time.
fn one_file_per_commit() -> BTreeMap<String, String> {
    options(&[
        ("rewrite-all", "true"),
        ("max-file-group-input-files", "1"),
        ("partial-progress.enabled", "true"),
        ("partial-progress.max-commits", "2"),
    ])
}

/// Files of ids 1, 2 and 3, 4, one group each. The first group is committed, the second staged;
/// then `delete` (given the second group's file and its first id) is committed by another writer.
/// `check` gets that id and the answer of the second group's commit.
fn delete_between_two_commits(
    starting: Option<&str>,
    delete: impl FnOnce(&Env, &str, i64) -> DataFile,
    check: impl FnOnce(&Env, &Arc<Catalog>, i64, Result<(), KrishivError>),
) {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, rows(&[Some(1), Some(2)]));
    let first = live(&env, &catalog.metadata()).0;
    append(&env, &catalog, rows(&[Some(3), Some(4)]));
    let both = live(&env, &catalog.metadata()).0;
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let options = one_file_per_commit();
    let groups = dml
        .table
        .plan_rewrite(&options, &RewriteOrder::default(), None)
        .unwrap();
    assert_eq!(groups.len(), 2);
    let batch = dml.table.rewrite_batch(&options).unwrap();
    for (i, group) in groups.iter().enumerate() {
        run_group_into(&dml, group, starting, |r| batch.group_sink(i, r)).unwrap();
    }
    env.rt.block_on(batch.commit(&[0])).unwrap();
    let mut id = 0;
    add_deletes(&env, &catalog, |files| {
        let of = files
            .iter()
            .find(|f| both.iter().any(|b| f.ends_with(b.as_str())))
            .unwrap();
        id = if of.ends_with(first[0].as_str()) {
            1
        } else {
            3
        };
        vec![delete(&env, of, id)]
    });
    let answer = env.rt.block_on(batch.commit(&[1])).map(|_| ());
    check(&env, &catalog, id, answer);
}

fn without(id: i64) -> Vec<String> {
    expected((1..=4).filter(|&i| i != id))
}

/// A later commit is validated from the snapshot the call planned, not from its own base: a delete
/// of its files committed between two commits is a conflict, and the first commit stays.
#[test]
fn a_position_delete_between_two_commits_fails_the_second() {
    delete_between_two_commits(
        None,
        |env, of, _| position_delete(env, "pos.parquet", of, 0),
        |env, catalog, id, answer| {
            let error = answer.unwrap_err();
            assert_eq!(
                error.error_class(),
                ErrorClass::KrishivIcebergCommitConflict
            );
            // Two appends, the first group's commit and the delete.
            assert_eq!(catalog.metadata().snapshots().count(), 4);
            assert_eq!(live(env, &catalog.metadata()).0.len(), 2);
            // Two source files, the first group's file and the delete: the second group's is gone.
            assert_eq!(parquet_files(env), 4);
            assert_eq!(read_back(env, catalog), without(id));
        },
    );
}

/// The files of a later commit keep the planned snapshot's sequence number, so the delete still
/// applies to them; without it the commit is refused.
#[test]
fn an_equality_delete_between_two_commits_still_applies() {
    for (starting, commits) in [(None, true), (Some("false"), false)] {
        delete_between_two_commits(
            starting,
            |env, _, id| equality_delete(env, "eq.parquet", id),
            |env, catalog, id, answer| {
                assert_eq!(answer.is_ok(), commits, "{answer:?}");
                if let Err(error) = answer {
                    assert_eq!(
                        error.error_class(),
                        ErrorClass::KrishivIcebergCommitConflict
                    );
                }
                let snapshots = catalog.metadata().snapshots().count();
                assert_eq!(snapshots, 4 + usize::from(commits));
                assert_eq!(read_back(env, catalog), without(id));
            },
        );
    }
}

/// `dv` (built for an unpartitioned file) as the deletion vector of a file of `partition`.
fn dv_in(dv: &DataFile, partition: Struct) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(dv.file_path().to_owned())
        .file_format(DataFileFormat::Puffin)
        .file_size_in_bytes(dv.file_size_in_bytes())
        .record_count(dv.record_count())
        .partition(partition)
        .partition_spec_id(0)
        .referenced_data_file(dv.referenced_data_file())
        .content_offset(dv.content_offset())
        .content_size_in_bytes(dv.content_size_in_bytes())
        .build()
        .unwrap()
}

/// Only the delete that applies to nothing goes: a deletion vector and an equality delete of an
/// older partition spec that a file still needs stay, whatever the table's current spec.
#[test]
fn live_deletes_of_an_older_spec_are_not_dangling() {
    let env = env();
    let t = create(&env, 3, true, &[]);
    let catalog = Catalog::new(&t);
    let zero = || Struct::from_iter([Some(Literal::int(0))]);
    // Older than every delete, in another partition: no commit drops deletes by age alone.
    append(&env, &catalog, rows(&[Some(1)]));
    append(&env, &catalog, rows(&[Some(3), Some(6)]));
    let before = live(&env, &catalog.metadata()).0;
    add_deletes(&env, &catalog, |_| {
        vec![equality_delete_in(&env, "old.parquet", 3, zero())]
    });
    append(&env, &catalog, rows(&[Some(12), Some(15), Some(18)]));
    add_deletes(&env, &catalog, |files| {
        let newest = files
            .iter()
            .find(|f| !before.iter().any(|b| f.ends_with(b.as_str())))
            .unwrap();
        let dv = dvs_in_one_puffin(&env, "dv.puffin", std::slice::from_ref(newest), &[0]);
        vec![
            dv_in(&dv[0], zero()),
            equality_delete_in(&env, "late.parquet", 15, zero()),
        ]
    });
    let (meta, _) = catalog.state();
    let meta = edit(meta, |b| {
        b.add_partition_spec(UnboundPartitionSpec::builder().build())
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
    });
    make_current(&catalog, meta, "unpartitioned");
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let options = one_file_per_commit();
    let groups = dml
        .table
        .plan_rewrite(&options, &RewriteOrder::default(), None)
        .unwrap();
    // The file of ids 3 and 6 alone is rewritten, into the unpartitioned spec.
    let read = |g: &RewriteGroup| {
        dml.query(
            dml.table.scan_files(&g.files).unwrap(),
            "SELECT id FROM t WHERE id = 6",
        )
        .iter()
        .map(RecordBatch::num_rows)
        .sum::<usize>()
    };
    let at = groups.iter().position(|g| read(g) == 1).unwrap();
    let batch = dml.table.rewrite_batch(&options).unwrap();
    run_group_into(&dml, &groups[at], None, |r| batch.group_sink(at, r)).unwrap();
    env.rt.block_on(batch.commit(&[at])).unwrap();
    assert_eq!(live(&env, &catalog.metadata()).1.len(), 3);
    let removed = env.rt.block_on(batch.remove_dangling_deletes()).unwrap();
    assert_eq!(removed, 1);
    let mut left = live(&env, &catalog.metadata()).1;
    left.sort();
    assert_eq!(left, ["dv.puffin", "late.parquet"]);
    assert_eq!(read_back(&env, &catalog), expected([1, 6, 18]));
}

/// The delete files of a table that took the planned one's place are not this call's to remove.
#[test]
fn a_replaced_table_keeps_its_dangling_deletes() {
    let env = env();
    rewrite_below_an_equality_delete(&env, &with_deletes_only("true"), |catalog, batch| {
        env.rt.block_on(batch.commit(&[0])).unwrap();
        let other = create(&super::provider_tests::env(), 2, true, &[])
            .metadata()
            .uuid();
        let (meta, _) = catalog.state();
        let meta = edit(meta, |b| b.assign_uuid(other));
        make_current(catalog, meta, "replaced");
        let before = live(&env, &catalog.metadata());
        let snapshots = catalog.metadata().snapshots().count();
        let error = env
            .rt
            .block_on(batch.remove_dangling_deletes())
            .unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivIcebergCommitConflict
        );
        assert!(
            error.to_string().contains("the table was replaced"),
            "{error}"
        );
        assert_eq!(catalog.metadata().snapshots().count(), snapshots);
        assert_eq!(live(&env, &catalog.metadata()), before);
    });
}

/// Before the next commit request reaches the catalog, another writer's commit does: the table is `state`.
pub(super) fn overtaken_by(catalog: &Arc<Catalog>, state: (TableMetadata, String)) {
    let inner = Arc::downgrade(catalog);
    let state = std::sync::Mutex::new(Some(state));
    *catalog.observe.lock().unwrap() = Some(Box::new(move || {
        if let (Some(catalog), Some(state)) = (inner.upgrade(), state.lock().unwrap().take()) {
            catalog.restore(state);
        }
    }));
}

/// A rollback that lands during the removal brings back the file the equality delete applies to: the delete stays, or
/// its row would come back.
#[test]
fn a_rollback_during_the_removal_keeps_the_delete() {
    let env = env();
    rewrite_below_an_equality_delete(&env, &with_deletes_only("true"), |catalog, batch| {
        let planned = catalog.metadata().current_snapshot_id().unwrap();
        env.rt.block_on(batch.commit(&[0])).unwrap();
        let committed = catalog.state();
        let rolled_back = edit(committed.0.clone(), |b| {
            b.set_ref(
                "main",
                SnapshotReference::new(
                    planned,
                    SnapshotRetention::Branch {
                        min_snapshots_to_keep: None,
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                ),
            )
            .unwrap()
        });
        make_current(catalog, rolled_back, "rolled-back");
        let rolled_back = catalog.state();
        catalog.restore(committed);
        overtaken_by(catalog, rolled_back);
        let removed = env.rt.block_on(batch.remove_dangling_deletes()).unwrap();
        assert_eq!(removed, 0);
        assert_eq!(catalog.metadata().current_snapshot_id(), Some(planned));
        assert_eq!(live(&env, &catalog.metadata()).1, ["eq.parquet"]);
        assert_eq!(read_back(&env, catalog), expected([1, 4, 6, 9, 12, 15]));
    });
}

/// A removal overtaken by an append does not fail: it is planned again, and the deletes still go. (That it is not
/// rebased is what `a_rollback_during_the_removal_keeps_the_delete` shows.)
#[test]
fn an_append_during_the_removal_plans_it_again() {
    let env = env();
    rewrite_below_an_equality_delete(&env, &with_deletes_only("true"), |catalog, batch| {
        env.rt.block_on(batch.commit(&[0])).unwrap();
        let committed = catalog.state();
        append(&env, catalog, rows(&[Some(18)]));
        let appended = catalog.state();
        catalog.restore(committed);
        overtaken_by(catalog, appended);
        let removed = env.rt.block_on(batch.remove_dangling_deletes()).unwrap();
        assert_eq!(removed, 1);
        assert!(live(&env, &catalog.metadata()).1.is_empty());
        assert_eq!(read_back(&env, catalog), expected([1, 4, 6, 9, 12, 15, 18]));
    });
}

/// In an unpartitioned v2 table, the position delete of one live file and the equality delete of every file stay; the
/// position delete of a file that is gone goes.
#[test]
fn live_v2_deletes_of_an_unpartitioned_table_are_not_dangling() {
    let env = env();
    let t = create(&env, 2, false, &[]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, rows(&[Some(1), Some(2)]));
    add_deletes(&env, &catalog, |files| {
        vec![
            position_delete_scoped(&env, "pos.parquet", &files[0], 0, true),
            position_delete_scoped(&env, "gone.parquet", &env.at("gone-data.parquet"), 0, true),
            equality_delete(&env, "eq.parquet", 2),
        ]
    });
    append(&env, &catalog, rows(&[Some(3)]));
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let batch = dml.table.rewrite_batch(&one_file_per_commit()).unwrap();
    let removed = env.rt.block_on(batch.remove_dangling_deletes()).unwrap();
    assert_eq!(removed, 1);
    let mut left = live(&env, &catalog.metadata()).1;
    left.sort();
    assert_eq!(left, ["eq.parquet", "pos.parquet"]);
    assert_eq!(read_back(&env, &catalog), expected([3]));
}
