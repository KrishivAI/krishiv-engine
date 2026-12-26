// SPDX-License-Identifier: Apache-2.0
//! `VACUUM .. USING INVENTORY`: the inventory's schema, which rows are candidates, NULL fields,
//! whole runs on a local table, the memory limit and cancellation.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray,
    StringViewArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::{FutureExt, StreamExt};
use krishiv_common::error::{ErrorClass, KrishivError};

use super::compare_tests::Env;
use super::run_tests::{commit_infos, operations, request, run, table};
use super::{HiddenNames, Inventory, VacuumOutcome, VacuumRequest};
use crate::table::hadoop_path;

const BASE: &str = "file:/t";

type Row<'a> = (Option<&'a str>, Option<i64>, Option<bool>, Option<i64>);

/// A file of one byte, written at time 0.
fn file(path: &str) -> Row<'_> {
    (Some(path), Some(1), Some(false), Some(0))
}

fn fields() -> Vec<Field> {
    vec![
        Field::new("path", DataType::Utf8, true),
        Field::new("length", DataType::Int64, true),
        Field::new("isDir", DataType::Boolean, true),
        Field::new("modificationTime", DataType::Int64, true),
    ]
}

fn batch(rows: &[Row<'_>]) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|r| r.0).collect::<StringArray>()),
        Arc::new(rows.iter().map(|r| r.1).collect::<Int64Array>()),
        Arc::new(rows.iter().map(|r| r.2).collect::<BooleanArray>()),
        Arc::new(rows.iter().map(|r| r.3).collect::<Int64Array>()),
    ];
    RecordBatch::try_new(Arc::new(Schema::new(fields())), columns).unwrap()
}

/// An inventory of these batches.
fn of(schema: SchemaRef, batches: Vec<RecordBatch>) -> Inventory {
    Inventory::new(schema, move || {
        let rows = futures::stream::iter(batches.clone().into_iter().map(Ok)).boxed();
        async move { Ok(rows) }.boxed()
    })
}

fn inventory(rows: &[Row<'_>]) -> Inventory {
    let batch = batch(rows);
    of(batch.schema(), vec![batch])
}

fn with_schema(fields: Vec<Field>) -> Inventory {
    of(Arc::new(Schema::new(fields)), Vec::new())
}

fn block_on<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn hidden() -> HiddenNames {
    HiddenNames::new(&["p".to_owned()], false)
}

/// The paths of the candidates under [`BASE`].
fn paths(inventory: &Inventory) -> Vec<String> {
    let entries = block_on(inventory.entries(BASE, &hidden(), None)).unwrap();
    entries.iter().map(|e| e.path.to_string()).collect()
}

#[test]
fn the_schema_is_the_four_nullable_columns_in_order() {
    with_schema(fields()).check().unwrap();

    // Other columns are ignored wherever they stand.
    let mut more = fields();
    more.insert(1, Field::new("etag", DataType::Utf8, false));
    more.push(Field::new("owner", DataType::Int32, true));
    with_schema(more).check().unwrap();

    let broken = |change: &dyn Fn(&mut Vec<Field>)| {
        let mut f = fields();
        change(&mut f);
        with_schema(f).check().unwrap_err()
    };
    let errors = [
        broken(&|f| drop(f.remove(2))),
        broken(&|f| f.swap(0, 1)),
        broken(&|f| f.push(f[0].clone())),
        broken(&|f| f[2] = Field::new("isdir", DataType::Boolean, true)),
        broken(&|f| f[1] = Field::new("length", DataType::Int32, true)),
        broken(&|f| f[0] = Field::new("path", DataType::Utf8, false)),
    ];
    for err in errors {
        assert_eq!(err.error_class(), ErrorClass::DeltaInvalidInventorySchema);
        let text = err.to_string();
        assert!(
            text.contains("|-- modificationTime: long (nullable = true)"),
            "{text}"
        );
    }
}

#[test]
fn every_string_layout_and_an_extra_column_are_read() {
    let layouts: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["file:/t/a"])),
        Arc::new(LargeStringArray::from(vec!["file:/t/a"])),
        Arc::new(StringViewArray::from(vec!["file:/t/a"])),
    ];
    for path in layouts {
        let mut f = fields();
        f[0] = Field::new("path", path.data_type().clone(), true);
        f.insert(0, Field::new("extra", DataType::Int32, true));
        let schema = Arc::new(Schema::new(f));
        let rest = batch(&[(None, Some(7), Some(false), Some(5))]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![9])),
            path,
            Arc::clone(rest.column(1)),
            Arc::clone(rest.column(2)),
            Arc::clone(rest.column(3)),
        ];
        let rows = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let entries = block_on(of(schema, vec![rows]).entries(BASE, &hidden(), None)).unwrap();
        assert_eq!(entries.len(), 1);
        let e = &entries[0];
        assert_eq!(e.path.as_ref(), "a");
        assert_eq!((e.is_dir, e.modified_ms, e.size), (false, 5, 7));
    }
}

#[test]
fn only_paths_spelled_below_the_root_are_candidates() {
    let kept = paths(&inventory(&[
        file("file:/t/a.parquet"),
        file("file:/t/p=1/b.parquet"),
        file("file:/t/_change_data/c"),
        // Another table, another spelling of the root, the root, no root.
        file("file:/t2/a.parquet"),
        file("file:///t/a.parquet"),
        file("file:/t"),
        file("file:/t/"),
        file("a.parquet"),
        // Hidden by its first name; as in delta-spark, a hidden name further down does not count.
        file("file:/t/_delta_log/00000000000000000000.json"),
        file("file:/t//_delta_log/00000000000000000000.json"),
        file("file:/t/./d.parquet"),
        file("file:/t/sub/.x"),
        // Other spellings of a path below the root.
        file("file:/t/sub//e/./f"),
        file("file:/t/sub/../g"),
        file("file:/t/sub/../_delta_log/00000000000000000000.json"),
        // Never outside the root.
        file("file:/t/../other/a.parquet"),
        file("file:/t/sub/../../other/a.parquet"),
    ]));
    let below = ["sub/.x", "sub/e/f", "g"];
    assert_eq!(kept[..3], ["a.parquet", "p=1/b.parquet", "_change_data/c"]);
    assert_eq!(kept[3..], below);
}

#[test]
fn the_metadata_directory_is_hidden_only_under_uniform_iceberg() {
    let rows = inventory(&[file("file:/t/metadata/v1.metadata.json")]);
    assert_eq!(paths(&rows), ["metadata/v1.metadata.json"]);
    let uniform = HiddenNames::new(&[], true);
    let entries = block_on(rows.entries(BASE, &uniform, None)).unwrap();
    assert!(entries.is_empty());
}

#[test]
fn a_null_field_fails_only_in_a_candidate_row() {
    let nulls: [(Row<'_>, u64); 3] = [
        ((Some("file:/t/a"), None, Some(false), Some(0)), 1),
        ((Some("file:/t/a"), Some(1), None, Some(0)), 2),
        ((Some("file:/t/a"), Some(1), Some(false), None), 3),
    ];
    for (row, index) in nulls {
        let err = block_on(inventory(&[row]).entries(BASE, &hidden(), None)).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::RowValueIsNull);
        assert!(err.to_string().contains(&index.to_string()), "{err}");
    }
    let skipped = inventory(&[
        (None, None, None, None),
        (Some("file:/elsewhere/a"), None, None, None),
        (Some("file:/t/_hidden/a"), None, None, None),
    ]);
    assert!(paths(&skipped).is_empty());
}

#[test]
fn a_run_deletes_what_the_inventory_names_and_nothing_else() {
    let f = table();
    let base = hadoop_path(&f.root);
    let old = format!("{base}/p=a/old.parquet");
    let live = format!("{base}/p=a/live.parquet");
    let twice = format!("{base}//p=a/./live.parquet");
    let missing = format!("{base}/p=a/missing.parquet");
    let rows = [file(&old), file(&live), file(&twice)];

    let dry = VacuumRequest {
        inventory: Some(inventory(&rows)),
        ..request(true)
    };
    let VacuumOutcome::DryRun(listed) = run(&f, &dry).unwrap() else {
        panic!("a dry run returns its rows");
    };
    assert_eq!(listed, std::slice::from_ref(&old));
    assert!(operations(&f).is_empty());

    let real = VacuumRequest {
        inventory: Some(inventory(&[rows[0], rows[1], rows[2], file(&missing)])),
        logging: Some(true),
        ..request(false)
    };
    assert!(matches!(
        run(&f, &real).unwrap(),
        VacuumOutcome::Done {
            files_to_delete: 2,
            directories: 1,
            ..
        }
    ));
    assert!(!f.dir.join("p=a/old.parquet").exists());
    // Live under any spelling; unreferenced but not in the inventory.
    assert!(f.dir.join("p=a/live.parquet").exists());
    assert!(f.dir.join("p=b/gone.parquet").exists());
    assert_eq!(operations(&f), ["VACUUM START", "VACUUM END"]);
    let start = &commit_infos(&f)[0];
    assert_eq!(start["operationMetrics"]["numFilesToDelete"], "2");
    assert_eq!(start["operationMetrics"]["sizeOfDataToDelete"], "2");
}

#[test]
fn a_path_through_a_link_is_not_in_the_delete_set() {
    let f = table();
    std::os::unix::fs::symlink("p=a", f.dir.join("link")).unwrap();
    let base = hadoop_path(&f.root);
    let old = format!("{base}/p=a/old.parquet");
    let linked = format!("{base}/link/live.parquet");
    let dry = VacuumRequest {
        inventory: Some(inventory(&[file(&old), file(&linked)])),
        ..request(true)
    };
    let VacuumOutcome::DryRun(listed) = run(&f, &dry).unwrap() else {
        panic!("a dry run returns its rows");
    };
    assert!(listed.contains(&old), "{listed:?}");
    assert!(!listed.contains(&linked), "{listed:?}");
}

#[test]
fn files_inside_the_retention_window_stay() {
    let f = table();
    let old = format!("{}/p=a/old.parquet", hadoop_path(&f.root));
    let recent = (Some(old.as_str()), Some(1), Some(false), Some(i64::MAX));
    let req = VacuumRequest {
        inventory: Some(inventory(&[recent])),
        ..request(false)
    };
    run(&f, &req).unwrap();
    assert!(f.dir.join("p=a/old.parquet").exists());
}

#[test]
fn a_bad_inventory_deletes_and_commits_nothing() {
    let f = table();
    let old = format!("{}/p=a/old.parquet", hadoop_path(&f.root));
    let rows = batch(&[file(&old)]);
    let failing = Inventory::new(rows.schema(), move || {
        let rows = vec![
            Ok(rows.clone()),
            Err(KrishivError::from(
                krishiv_common::error::OperationCanceled {},
            )),
        ];
        async move { Ok(futures::stream::iter(rows).boxed()) }.boxed()
    });
    for (inventory, class) in [
        (failing, ErrorClass::OperationCanceled),
        (
            with_schema(fields()[..3].to_vec()),
            ErrorClass::DeltaInvalidInventorySchema,
        ),
    ] {
        let req = VacuumRequest {
            inventory: Some(inventory),
            logging: Some(true),
            ..request(false)
        };
        assert_eq!(run(&f, &req).unwrap_err().error_class(), class);
        assert!(f.dir.join("p=a/old.parquet").exists());
        assert!(operations(&f).is_empty());
    }
}

#[test]
fn the_inventory_is_charged_to_the_query_and_stops_with_it() {
    let names: Vec<String> = (0..20_000).map(|i| format!("{BASE}/f{i:0>60}")).collect();
    let rows: Vec<Row<'_>> = names.iter().map(|n| file(n)).collect();
    let inventory = inventory(&rows);
    let tmp = tempfile::tempdir().unwrap();

    let small = Env::new(Some(64 << 10), tmp.path());
    let err = block_on(inventory.entries(BASE, &hidden(), Some(&small.sorter))).unwrap_err();
    assert_ne!(err.error_class(), ErrorClass::InternalError);
    assert_ne!(err.error_class(), ErrorClass::OperationCanceled);

    let other = tempfile::tempdir().unwrap();
    let env = Env::new(None, other.path());
    let all = block_on(inventory.entries(BASE, &hidden(), Some(&env.sorter))).unwrap();
    assert_eq!(all.len(), names.len());
    env.sorter.query().cancel();
    let err = block_on(inventory.entries(BASE, &hidden(), Some(&env.sorter))).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::OperationCanceled);
}
