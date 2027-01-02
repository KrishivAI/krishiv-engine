// SPDX-License-Identifier: Apache-2.0
//! DELETE, UPDATE and MERGE, as the engine sends their rows. The expected versions and files are
//! those lance-spark 0.9.0 made for the same statements.

use arrow_array::{BooleanArray, Int64Array, RecordBatch, UInt32Array};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use krishiv_exec::planner::{
    MERGE_ON_READ_OPTION, ROW_WRITE_COLUMN, RowLevelOperation, RowLevelTable, RowLevelWrite,
};
use krishiv_exec::{ROW_FILE_COLUMN, ROW_POSITION_COLUMN};
use lance_table_runtime::rowids::load_row_id_sequence;

use super::*;

mod golden;
#[cfg(feature = "cloud")]
mod object_stores;

/// A table of the values 0 to 5 in one fragment.
async fn six(folder: &Path, options: &[(&str, &str)]) -> LanceTable {
    let schema = columns();
    let mut request = WriteRequest::new(WriteMode::Append, "t", Arc::clone(&schema));
    for (key, value) in options {
        request
            .options
            .insert((*key).to_owned(), (*value).to_owned());
    }
    let sink = new_table(folder, &schema).writer(&request).unwrap();
    write_as(sink, schema, vec![rows(0..6)], End::Done, query())
        .await
        .unwrap();
    latest(folder).await
}

fn row_level(table: &LanceTable, op: RowLevelOperation) -> Arc<dyn RowLevelTable> {
    let table = table.clone().writable(Handle::current());
    table.row_level(op).unwrap()
}

/// The rows of `scan`: `a`, the fragment and the offset, in table order.
async fn placed(scan: Arc<dyn krishiv_exec::ScanPushdown>) -> RecordBatch {
    placed_with(scan, &["a"]).await
}

/// The rows of `scan`: `columns`, the fragment and the offset, in table order.
async fn placed_with(scan: Arc<dyn krishiv_exec::ScanPushdown>, columns: &[&str]) -> RecordBatch {
    let source = scan
        .build(ScanPushdowns {
            partition_order: true,
            ..ScanPushdowns::default()
        })
        .unwrap();
    let schema = source.schema();
    let query = query();
    let runner = QueryRunner::new(TokioExecutor::deterministic(1).unwrap());
    let mut stream = runner
        .execute(Arc::new(Leaf(source)), Arc::clone(&query))
        .await
        .unwrap();
    let mut batches = Vec::new();
    while let Some(next) = futures::StreamExt::next(&mut stream).await {
        batches.push(next.unwrap().data().clone());
    }
    query.finished().await;
    // Without the hidden columns, which a scan that names no columns lists before the place.
    let kept: Vec<usize> = columns
        .iter()
        .chain(&[ROW_FILE_COLUMN, ROW_POSITION_COLUMN])
        .map(|c| schema.index_of(c).unwrap())
        .collect();
    let all = concat_batches(&schema, &batches).unwrap();
    all.project(&kept).unwrap()
}

/// The rows of `batch` whose `a` is one of `wanted`.
fn only(batch: &RecordBatch, wanted: &[i64]) -> RecordBatch {
    let a = batch.column(0).as_primitive::<engine::Int64Type>();
    let picked: UInt32Array = (0_u32..)
        .zip(a.values())
        .filter(|(_, a)| wanted.contains(a))
        .map(|(i, _)| i)
        .collect();
    take_record_batch(batch, &picked).unwrap()
}

/// `batch` with `by` added to its `a`.
fn plus(batch: &RecordBatch, by: i64) -> RecordBatch {
    let a = batch.column(0).as_primitive::<engine::Int64Type>();
    let mut columns = batch.columns().to_vec();
    columns[0] = Arc::new(a.iter().map(|a| a.map(|a| a + by)).collect::<Int64Array>());
    RecordBatch::try_new(batch.schema(), columns).unwrap()
}

async fn change(
    table: &LanceTable,
    op: RowLevelOperation,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    key: Option<&str>,
    end: End,
) -> Result<(), KrishivError> {
    let mut request = RowLevelWrite::new(op, "t", Arc::clone(&schema), Vec::new(), None);
    request
        .options
        .insert(MERGE_ON_READ_OPTION.to_owned(), "true".to_owned());
    if let Some(key) = key {
        request.options.insert(
            krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION.to_owned(),
            key.to_owned(),
        );
    }
    let sink = row_level(table, op).rewriter(&request)?;
    write_as(sink, schema, batches, end, query()).await
}

/// `DELETE WHERE a IN (values)`.
async fn delete(table: &LanceTable, values: &[i64]) -> Result<(), KrishivError> {
    let op = RowLevelOperation::Delete;
    let all = placed(row_level(table, op).scan().unwrap()).await;
    let places = only(&all, values).project(&[1, 2]).unwrap();
    change(table, op, places.schema(), vec![places], None, End::Done).await
}

/// `UPDATE SET a = a + 10 WHERE a IN (values)`.
async fn update(table: &LanceTable, values: &[i64]) -> Result<(), KrishivError> {
    let op = RowLevelOperation::Update;
    let all = placed(row_level(table, op).scan().unwrap()).await;
    let new = plus(&only(&all, values), 10);
    change(table, op, new.schema(), vec![new], None, End::Done).await
}

fn deletion_files(folder: &Path) -> usize {
    std::fs::read_dir(folder.join("_deletions")).map_or(0, Iterator::count)
}

/// The stable row id of the row at `offset` of `fragment`.
async fn stable_id(table: &LanceTable, fragment: u64, offset: i64) -> u64 {
    let stored = table.inner.latest.as_ref().unwrap();
    let fragment = stored
        .get_fragment(usize::try_from(fragment).unwrap())
        .unwrap();
    let ids = load_row_id_sequence(stored, fragment.metadata())
        .await
        .unwrap();
    ids.iter().nth(usize::try_from(offset).unwrap()).unwrap()
}

/// The row id and `a` of each row that is left, sorted by id.
async fn ids(table: &LanceTable) -> Vec<(u64, i64)> {
    let op = RowLevelOperation::Update;
    let all = placed(row_level(table, op).scan().unwrap()).await;
    let a = all.column(0).as_primitive::<engine::Int64Type>();
    let files = all.column(1).as_binary_view();
    let offsets = all.column(2).as_primitive::<engine::Int64Type>();
    let mut found = Vec::new();
    for ((a, file), offset) in a.values().iter().zip(files).zip(offsets.values()) {
        let fragment = u64::from_be_bytes(file.unwrap().try_into().unwrap());
        found.push((stable_id(table, fragment, *offset).await, *a));
    }
    found.sort_unstable();
    found
}

#[tokio::test]
async fn a_delete_marks_rows_and_writes_no_data() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let table = six(&folder, &[]).await;
    let files = data_files(&folder);
    delete(&table, &[1, 4]).await.unwrap();
    let table = latest(&folder).await;
    assert_eq!(table.version(), 2);
    assert_eq!(numbers(&table).await.unwrap(), [0, 2, 3, 5]);
    assert_eq!((data_files(&folder), deletion_files(&folder)), (files, 1));
    // A second delete keeps the marks of the first.
    delete(&table, &[0]).await.unwrap();
    assert_eq!(numbers(&latest(&folder).await).await.unwrap(), [2, 3, 5]);
}

#[tokio::test]
async fn a_delete_of_nothing_makes_a_version_and_a_delete_of_all_drops_the_fragment() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    delete(&six(&folder, &[]).await, &[99]).await.unwrap();
    let table = latest(&folder).await;
    assert_eq!(table.version(), 2);
    assert_eq!(numbers(&table).await.unwrap(), [0, 1, 2, 3, 4, 5]);
    delete(&table, &[0, 1, 2, 3, 4, 5]).await.unwrap();
    let table = latest(&folder).await;
    assert_eq!(table.version(), 3);
    assert!(table.inner.units.is_empty());
    assert_eq!(deletion_files(&folder), 0);
}

#[tokio::test]
async fn an_update_of_a_table_with_nanosecond_timestamps_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let a: a59::ArrayRef = Arc::new(a59::Int64Array::from(vec![1]));
    let at: a59::ArrayRef = Arc::new(a59::TimestampNanosecondArray::from(vec![1_234]));
    let stored = a59::RecordBatch::try_from_iter([("a", a), ("at", at)]).unwrap();
    super::super::write_as(&folder, stored, LanceFileVersion::Stable).await;
    let table = latest(&folder).await;
    let op = RowLevelOperation::Update;
    let all = placed_with(row_level(&table, op).scan().unwrap(), &["a", "at"]).await;
    let error = change(&table, op, all.schema(), vec![all], None, End::Done)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("nanosecond"), "{error}");
    assert_eq!(latest(&folder).await.version(), 1);
}

#[tokio::test]
async fn an_update_moves_rows_to_a_new_fragment() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    update(&six(&folder, &[]).await, &[0, 2]).await.unwrap();
    let table = latest(&folder).await;
    assert_eq!(table.version(), 2);
    assert_eq!(numbers(&table).await.unwrap(), [1, 3, 4, 5, 10, 12]);
    assert_eq!(data_files(&folder).len(), 2);
    assert_eq!(deletion_files(&folder), 1);
    // Rows of both fragments; the old one ends up empty and goes.
    update(&table, &[1, 3, 4, 5, 10]).await.unwrap();
    let table = latest(&folder).await;
    assert_eq!(numbers(&table).await.unwrap(), [11, 12, 13, 14, 15, 20]);
    assert_eq!(table.inner.units.len(), 2);
}

#[tokio::test]
async fn an_updated_row_keeps_its_stable_id_across_files() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let options = [("enable_stable_row_ids", "true"), ("max_row_per_file", "2")];
    let table = six(&folder, &options).await;
    assert_eq!(
        ids(&table).await,
        [(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]
    );
    // Sent out of table order, and split over several new files.
    let op = RowLevelOperation::Update;
    let all = placed(row_level(&table, op).scan().unwrap()).await;
    let order = UInt32Array::from(vec![5, 0, 3, 2, 4]);
    let new = plus(&take_record_batch(&all, &order).unwrap(), 10);
    let mut request = RowLevelWrite::new(op, "t", new.schema(), Vec::new(), None);
    for (key, value) in [(MERGE_ON_READ_OPTION, "true"), ("max_row_per_file", "2")] {
        request.options.insert(key.to_owned(), value.to_owned());
    }
    let sink = row_level(&table, op).rewriter(&request).unwrap();
    write_as(sink, new.schema(), vec![new], End::Done, query())
        .await
        .unwrap();
    assert_eq!(
        ids(&latest(&folder).await).await,
        [(0, 10), (1, 1), (2, 12), (3, 13), (4, 14), (5, 15)]
    );
}

/// `all` of a table as a MERGE sends it: 1 is deleted, 2 is updated and 7 is inserted.
fn merged(all: &RecordBatch) -> RecordBatch {
    let rows = concat_batches(
        &all.schema(),
        &[only(all, &[1]), plus(&only(all, &[2]), 10)],
    );
    let rows = rows.unwrap();
    let absent = UInt32Array::from(vec![Some(0), Some(1), None]);
    let mut columns: Vec<ArrayRef> = rows
        .columns()
        .iter()
        .map(|c| arrow_select::take::take(c, &absent, None).unwrap())
        .collect();
    columns[0] = Arc::new(Int64Array::from(vec![1, 12, 7]));
    columns.push(Arc::new(BooleanArray::from(vec![false, true, true])));
    let places = rows.schema().field(1).data_type().clone();
    let schema = S::new(vec![
        F::new("a", A::Int64, true),
        F::new(ROW_FILE_COLUMN, places, true),
        F::new(ROW_POSITION_COLUMN, A::Int64, true),
        F::new(ROW_WRITE_COLUMN, A::Boolean, false),
    ]);
    RecordBatch::try_new(Arc::new(schema), columns).unwrap()
}

#[tokio::test]
async fn a_merge_deletes_updates_and_inserts_in_one_version() {
    for (stable, inserted) in [("false", None), ("true", Some(6))] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("t");
        let table = six(&folder, &[("enable_stable_row_ids", stable)]).await;
        let op = RowLevelOperation::Merge;
        let batch = merged(&placed(row_level(&table, op).scan().unwrap()).await);
        change(&table, op, batch.schema(), vec![batch], None, End::Done)
            .await
            .unwrap();
        let table = latest(&folder).await;
        assert_eq!(table.version(), 2);
        assert_eq!(numbers(&table).await.unwrap(), [0, 3, 4, 5, 7, 12]);
        if let Some(id) = inserted {
            assert_eq!(
                ids(&table).await,
                [(0, 0), (2, 12), (3, 3), (4, 4), (5, 5), (id, 7)]
            );
        }
    }
}

#[tokio::test]
async fn a_merge_that_only_inserts_sends_plain_rows() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let table = six(&folder, &[]).await;
    let op = RowLevelOperation::Merge;
    change(&table, op, columns(), vec![rows(6..8)], None, End::Done)
        .await
        .unwrap();
    let table = latest(&folder).await;
    assert_eq!(numbers(&table).await.unwrap(), [0, 1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(deletion_files(&folder), 0);
}

#[tokio::test]
async fn a_repeated_update_with_the_same_key_lands_once() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let table = six(&folder, &[]).await;
    let op = RowLevelOperation::Update;
    let again = async |table: &LanceTable| {
        let all = placed(row_level(table, op).scan().unwrap()).await;
        let new = plus(&only(&all, &[5]), 0);
        change(table, op, new.schema(), vec![new], Some("job"), End::Done).await
    };
    again(&table).await.unwrap();
    let files = data_files(&folder);
    again(&latest(&folder).await).await.unwrap();
    assert_eq!(latest(&folder).await.version(), 2);
    assert_eq!(data_files(&folder), files);
}

#[tokio::test]
async fn two_copies_of_a_merge_planned_on_one_version_insert_once() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let table = six(&folder, &[]).await;
    let op = RowLevelOperation::Merge;
    let copy = async || {
        change(
            &table,
            op,
            columns(),
            vec![rows(6..8)],
            Some("job"),
            End::Done,
        )
        .await
    };
    copy().await.unwrap();
    let files = data_files(&folder);
    copy().await.unwrap();
    let newest = latest(&folder).await;
    assert_eq!(numbers(&newest).await.unwrap(), [0, 1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(newest.version(), 2);
    assert_eq!(data_files(&folder), files);
}

#[tokio::test]
async fn copies_of_a_merge_that_commit_together_insert_once() {
    for _ in 0..8 {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("t");
        let table = six(&folder, &[]).await;
        let op = RowLevelOperation::Merge;
        let copy = async || {
            change(
                &table,
                op,
                columns(),
                vec![rows(6..8)],
                Some("job"),
                End::Done,
            )
            .await
        };
        let (first, second) = tokio::join!(copy(), copy());
        first.unwrap();
        second.unwrap();
        let newest = latest(&folder).await;
        assert_eq!(numbers(&newest).await.unwrap(), [0, 1, 2, 3, 4, 5, 6, 7]);
        assert_eq!(newest.version(), 2);
    }
}

#[tokio::test]
async fn changes_planned_on_one_version_land_unless_they_touch_the_same_rows() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let table = six(&folder, &[]).await;
    update(&table, &[0]).await.unwrap();
    // Other rows of the same fragment: both changes stay.
    delete(&table, &[1]).await.unwrap();
    let now = latest(&folder).await;
    assert_eq!(numbers(&now).await.unwrap(), [2, 3, 4, 5, 10]);
    // The same row: the second one fails and leaves no data file.
    let files = data_files(&folder);
    update(&table, &[0]).await.unwrap_err();
    let after = latest(&folder).await;
    assert_eq!(after.version(), now.version());
    assert_eq!(data_files(&folder), files);
}

#[tokio::test]
async fn a_failed_update_leaves_the_table_and_no_files() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let table = six(&folder, &[]).await;
    let files = data_files(&folder);
    let op = RowLevelOperation::Update;
    let all = placed(row_level(&table, op).scan().unwrap()).await;
    change(&table, op, all.schema(), vec![all], None, End::Fails)
        .await
        .unwrap_err();
    assert_eq!(latest(&folder).await.version(), 1);
    assert_eq!((data_files(&folder), deletion_files(&folder)), (files, 0));
}

#[tokio::test]
async fn a_scan_of_named_files_reads_those_only() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let table = six(&folder, &[("max_row_per_file", "2")]).await;
    let target = row_level(&table, RowLevelOperation::Update);
    let second = 1_u64.to_be_bytes().to_vec();
    let some = placed(target.scan_files(&[second]).unwrap()).await;
    let a = some.column(0).as_primitive::<engine::Int64Type>();
    assert_eq!(a.values().as_ref(), [2, 3]);
    for unknown in [9_u64.to_be_bytes().to_vec(), b"no".to_vec()] {
        assert!(target.scan_files(&[unknown]).is_err());
    }
}

#[test]
fn a_row_without_its_place_is_an_error() {
    let schema = S::new(vec![
        F::new("a", A::Int64, true),
        F::new(ROW_FILE_COLUMN, A::Binary, true),
        F::new(ROW_POSITION_COLUMN, A::Int64, true),
    ]);
    let batch = |file: Option<&[u8]>, position: Option<i64>| {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(arrow_array::BinaryArray::from(vec![file])),
            Arc::new(Int64Array::from(vec![position])),
        ];
        RecordBatch::try_new(Arc::new(schema.clone()), columns).unwrap()
    };
    let one = 1_u64.to_be_bytes();
    let far = (1_u64 << 32).to_be_bytes();
    let good = crate::row_level::split(&batch(Some(&one), Some(2)), true).unwrap();
    assert_eq!(good.deleted, [(1 << 32) | 2]);
    assert_eq!(good.moved.unwrap().1, [(1 << 32) | 2]);
    assert!(good.fresh.is_none());
    for bad in [
        batch(None, None),
        batch(Some(&one), None),
        batch(None, Some(2)),
        batch(Some(&one), Some(-1)),
        batch(Some(&far), Some(2)),
        batch(Some(b"x"), Some(2)),
    ] {
        assert!(crate::row_level::split(&bad, false).is_err());
    }
}

/// The JSONB of the number `unscaled` / 10^`scale`, stored as a decimal, as other programs do.
fn decimal(unscaled: i128, scale: u8) -> Vec<u8> {
    let number = [&[0x70][..], &unscaled.to_be_bytes(), &[scale]].concat();
    let entry = 0x2000_0000 | u32::try_from(number.len()).unwrap();
    [
        &0x2000_0000_u32.to_be_bytes()[..],
        &entry.to_be_bytes(),
        &number,
    ]
    .concat()
}

/// `a` and the JSON text `j` of every row, sorted.
async fn with_json(table: &LanceTable) -> Vec<(i64, String)> {
    let scan = row_level(table, RowLevelOperation::Update).scan().unwrap();
    let all = placed_with(scan, &["a", "j"]).await;
    let a = all.column(0).as_primitive::<engine::Int64Type>();
    let json = arrow_cast::cast(all.column(1), &A::Utf8).unwrap();
    let json = json.as_string::<i32>().iter();
    let mut rows: Vec<_> = a.values().iter().copied().zip(json).collect();
    rows.sort_unstable();
    rows.into_iter()
        .map(|(a, json)| (a, json.unwrap().to_owned()))
        .collect()
}

/// The name and the bytes of each data file.
fn stored_bytes(folder: &Path) -> Vec<(std::ffi::OsString, Vec<u8>)> {
    let entries = std::fs::read_dir(folder.join("data")).unwrap();
    let mut files: Vec<_> = entries
        .map(|e| e.unwrap())
        .map(|e| (e.file_name(), std::fs::read(e.path()).unwrap()))
        .collect();
    files.sort_unstable();
    files
}

#[tokio::test]
async fn an_update_does_not_round_a_json_number_of_the_row() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let long = "123456789012345678.91";
    let numbers = [decimal(12_345_678_901_234_567_891, 2), decimal(15, 1)];
    let json = Field::new("j", DataType::LargeBinary, true)
        .with_metadata([("ARROW:extension:name".to_owned(), "lance.json".to_owned())].into());
    let fields = vec![Field::new("a", DataType::Int64, true), json];
    let columns: Vec<a59::ArrayRef> = vec![
        Arc::new(a59::Int64Array::from(vec![0, 1])),
        Arc::new(a59::LargeBinaryArray::from_iter_values(&numbers)),
    ];
    let rows = super::RecordBatch::try_new(Arc::new(Schema::new(fields)), columns);
    write(&folder, rows.unwrap()).await;
    let table = latest(&folder).await;
    let before = [(0, long.to_owned()), (1, "1.5".to_owned())];
    assert_eq!(with_json(&table).await, before);

    let op = RowLevelOperation::Update;
    let all = placed_with(row_level(&table, op).scan().unwrap(), &["a", "j"]).await;
    let files = stored_bytes(&folder);
    let new = plus(&only(&all, &[0]), 10);
    let error = change(&table, op, new.schema(), vec![new], None, End::Done)
        .await
        .unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivInvalidArrowData);
    assert!(error.to_string().contains("`j`"), "{error}");
    let after = latest(&folder).await;
    assert_eq!(after.version(), table.version());
    assert_eq!(stored_bytes(&folder), files);
    assert_eq!(deletion_files(&folder), 0);
    assert_eq!(with_json(&after).await, before);

    // The other row's number is one that a float holds.
    let new = plus(&only(&all, &[1]), 10);
    change(&table, op, new.schema(), vec![new], None, End::Done)
        .await
        .unwrap();
    let after = with_json(&latest(&folder).await).await;
    assert_eq!(after, [(0, long.to_owned()), (11, "1.5".to_owned())]);
}
