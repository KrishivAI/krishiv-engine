// SPDX-License-Identifier: Apache-2.0
//! `rewrite_data_files` over the row-level table (36e-2a): the planned groups of small files,
//! each one commit of the group's rows through [`RowLevelTable::group_rewriter`], driven as the
//! session's `CALL` path drives them (`scan_files` of the group into the sink). Sorted rewrites
//! and `where` run through the session: krishiv-catalogs' `declared/rewrite_sort_tests.rs`.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use iceberg::spec::{Transform, UnboundPartitionSpec};
use krishiv_common::error::ErrorClass;
use krishiv_exec::planner::{
    REWRITE_GROUP_OPTION, REWRITE_WRITE_MAX_OPTION, RewriteGroup, RewriteOrder, RowLevelOperation,
    RowLevelWrite,
};

use super::cow_tests::{Dml, append, create};
use super::maintenance_tests::{edit, make_current};
use super::mor_tests::Mor;
use super::provider_tests::env;
use super::sink_tests::{Catalog, PerDriver, expected, range, read_back, run};

fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

/// One group's commit: its files' rows, unchanged, into the group sink.
fn run_group(dml: &Dml<'_>, group: &RewriteGroup) {
    let rows: Vec<RecordBatch> = dml.query(
        dml.table.scan_files(&group.files).unwrap(),
        "SELECT id, x, name FROM t",
    );
    let schema = dml.input();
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
    let sink = dml.table.group_rewriter(&request).unwrap();
    let input = Arc::new(PerDriver {
        schema: dml.input(),
        batches,
        stall: false,
    });
    run(dml.env, sink, input, None).0.unwrap();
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
