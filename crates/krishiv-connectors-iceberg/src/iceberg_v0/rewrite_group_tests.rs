// SPDX-License-Identifier: Apache-2.0
//! `rewrite_data_files` over the row-level table (36e-2a): the planned groups of small files,
//! each one commit of the group's rows through [`RowLevelTable::group_rewriter`], driven as the
//! session's `CALL` path drives them (`scan_files` of the group into the sink). Sorted rewrites
//! and `where` run through the session: krishiv-catalogs' `declared/rewrite_sort_tests.rs`.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, ManifestStatus, Operation, Struct,
    TableMetadata, Transform, UnboundPartitionSpec,
};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::{
    REWRITE_GROUP_OPTION, REWRITE_STARTING_SEQUENCE_OPTION, REWRITE_WRITE_MAX_OPTION, RewriteGroup,
    RewriteOrder, RowLevelOperation, RowLevelWrite,
};

use super::append_tests::MAX;
use super::cow_tests::{
    Dml, add_deletes, append, create, dvs_in_one_puffin, live, position_delete, summary,
};
use super::maintenance_tests::{edit, make_current};
use super::merge::read_copies;
use super::mor_tests::Mor;
use super::provider_tests::{Env, batch, env, id_field, write_parquet};
use super::scan::read_manifest_files;
use super::sink_tests::{Catalog, PerDriver, expected, range, read_back, run};

/// The golden case whose answer Krishiv does not copy: Iceberg brings a deleted row back.
const DIVERGES: &str = "true_equality_delete_then_append";

fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

/// One group's commit: its files' rows, unchanged, into the group sink.
fn run_group(dml: &Dml<'_>, group: &RewriteGroup) {
    run_group_with(dml, group, None).unwrap();
}

/// [`run_group`] with the call's `use-starting-sequence-number`, when given; the commit's error.
#[expect(
    clippy::unwrap_in_result,
    reason = "a test helper: a setup failure panics, the commit's own error is returned"
)]
fn run_group_with(
    dml: &Dml<'_>,
    group: &RewriteGroup,
    starting: Option<&str>,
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
    let sink = dml.table.group_rewriter(&request)?;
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
fn equality_delete(env: &Env, name: &str, id: i64) -> DataFile {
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
        .partition(Struct::empty())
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
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/iceberg-1.12.0/w2a_goldens.json");
    let fixture: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    fixture["use_starting_sequence_number"]
        .as_object()
        .unwrap()
        .clone()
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
