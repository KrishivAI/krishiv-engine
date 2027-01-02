// SPDX-License-Identifier: Apache-2.0
//! The hidden columns of a Lance table.

use arrow_schema::DataType as ArrowType;

use super::*;

const HIDDEN: [&[&str]; 5] = [
    &["_rowid"],
    &["_rowaddr"],
    &["_fragid"],
    &["_row_created_at_version"],
    &["_row_last_updated_at_version"],
];

/// The rows of `batches` as numbers, sorted; every column is an integer.
fn rows(batches: &[Batch]) -> Vec<Vec<Option<i64>>> {
    let mut rows = Vec::new();
    for batch in batches {
        let columns: Vec<_> = batch
            .data()
            .columns()
            .iter()
            .map(|c| arrow_cast::cast(c, &ArrowType::Int64).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let value = |c: &arrow_array::ArrayRef| {
                let c = c.as_primitive::<engine::Int64Type>();
                c.iter().nth(row).unwrap()
            };
            rows.push(columns.iter().map(value).collect());
        }
    }
    rows.sort_unstable();
    rows
}

#[tokio::test]
async fn the_scan_lists_them_after_the_tables_own_columns() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), batch(0..3)).await;
    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();

    let hidden: Vec<_> = table
        .hidden_columns()
        .into_iter()
        .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
        .collect();
    let expected = [
        ("_rowid", ArrowType::Int64, false),
        ("_rowaddr", ArrowType::Int64, false),
        ("_fragid", ArrowType::Int32, false),
        ("_row_created_at_version", ArrowType::Int64, true),
        ("_row_last_updated_at_version", ArrowType::Int64, true),
    ]
    .map(|(name, data_type, nullable)| (name.to_owned(), data_type, nullable));
    assert_eq!(hidden, expected);

    assert_eq!(table.schema().fields().len(), 1);
    let scan = table.scan().unwrap().table_schema();
    assert_eq!(scan.fields().len(), 6);
    let all = run(&table, None, &query()).await.unwrap();
    assert!(all.iter().all(|b| b.data().schema() == scan));
}

#[tokio::test]
async fn a_row_is_known_by_its_fragment_and_place() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), batch(0..2)).await;
    write(dir.path(), batch(2..4)).await;
    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();

    let second = 1_i64 << 32;
    let expected = |a: i64, address: i64, fragment: i64| {
        let versions = [Some(1), Some(1)];
        let place = [address, address, fragment].map(Some);
        [&place[..], &versions, &[Some(a)]].concat()
    };
    let expected = [
        expected(0, 0, 0),
        expected(1, 1, 0),
        expected(2, second, 1),
        expected(3, second + 1, 1),
    ];
    let mut columns = HIDDEN.to_vec();
    columns.push(&["a"]);
    let read = run(&table, Some(&columns), &query()).await.unwrap();
    assert_eq!(rows(&read), expected);

    // Without a stored column.
    let read = run(&table, Some(&HIDDEN), &query()).await.unwrap();
    let expected: Vec<_> = expected.iter().map(|row| row[..5].to_vec()).collect();
    assert_eq!(rows(&read), expected);
}

#[tokio::test]
async fn a_table_with_stable_row_ids_knows_the_versions_of_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let params = WriteParams {
        data_storage_version: Some(LanceFileVersion::V2_3),
        session: Some(lance_session(&local(), dir.path())),
        enable_stable_row_ids: true,
        ..Default::default()
    };
    let first = batch(0..2);
    let schema = first.schema();
    InsertBuilder::new(url(dir.path()).as_str())
        .with_params(&params)
        .execute_stream(RecordBatchIterator::new([Ok(first)], schema))
        .await
        .unwrap();
    write(dir.path(), batch(2..4)).await;
    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();

    let columns: [&[&str]; 4] = [
        &["_rowid"],
        &["_row_created_at_version"],
        &["_row_last_updated_at_version"],
        &["a"],
    ];
    let read = run(&table, Some(&columns), &query()).await.unwrap();
    let expected = [[0, 1, 1, 0], [1, 1, 1, 1], [2, 2, 2, 2], [3, 2, 2, 3]];
    assert_eq!(rows(&read), expected.map(|row| row.map(Some).to_vec()));
}

#[tokio::test]
async fn deleted_rows_leave_the_places_of_the_others() {
    let dir = tempfile::tempdir().unwrap();
    delete(&write(dir.path(), batch(10..15)).await, &[0, 2]).await;
    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();
    let columns: [&[&str]; 2] = [&["_rowaddr"], &["a"]];
    let read = run(&table, Some(&columns), &query()).await.unwrap();
    let expected = [[1, 11], [3, 13], [4, 14]].map(|row| row.map(Some).to_vec());
    assert_eq!(rows(&read), expected);
}

#[tokio::test]
async fn a_selective_filter_keeps_the_places_of_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let table = wide(dir.path()).await;
    let path = |c: &str| ColumnPath(vec![c.to_owned()]);
    let pushdowns = ScanPushdowns {
        projection: Some(vec![path("_rowid"), path("a"), path("t")]),
        filters: vec![on_a(CmpOp::Eq, 5_000, RowLevel::Full)],
        ..ScanPushdowns::default()
    };
    // The wide `t` makes reading `a` first worthwhile; its text is the number of `a`.
    let read = run_with(&table, pushdowns, &query()).await.unwrap();
    assert_eq!(rows(&read), [[Some(5_000); 3]]);
}

#[tokio::test]
async fn a_column_of_the_name_hides_one() {
    let dir = tempfile::tempdir().unwrap();
    let own = Int64Array::from(vec![70, 80]);
    let rows_of = RecordBatch::try_from_iter([("_fragid", Arc::new(own) as a59::ArrayRef)]);
    write(dir.path(), rows_of.unwrap()).await;
    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();
    assert_eq!(table.hidden_columns().len(), 4);
    let columns: [&[&str]; 2] = [&["_rowid"], &["_fragid"]];
    let read = run(&table, Some(&columns), &query()).await.unwrap();
    let expected = [[0, 70], [1, 80]].map(|row| row.map(Some).to_vec());
    assert_eq!(rows(&read), expected);
}
