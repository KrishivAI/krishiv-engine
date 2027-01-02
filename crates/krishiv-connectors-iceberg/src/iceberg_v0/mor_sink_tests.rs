// SPDX-License-Identifier: Apache-2.0
//! Tests of the merge-on-read sink (`mor_sink.rs`, PR-36c part 2): the rows a statement's SQL
//! selects, ending with the row id, through the row-level table's rewriter.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::Schema;
use krishiv_common::error::ErrorClass;
use krishiv_exec::planner::{ROW_WRITE_COLUMN, RowLevelOperation};
use krishiv_exec::{ROW_FILE_COLUMN, ROW_POSITION_COLUMN};
use krishiv_memory::MemoryConfig;

use super::cow_tests::{Dml, append, create, get, live, summary};
use super::provider_tests::{Env, env};
use super::sink_tests::{
    Catalog, PerDriver, create as create_with, expected, parquet_files, range, read_back,
    required_id_schema, run, run_in, settled,
};

const MOR: &[(&str, &str)] = &[
    ("write.delete.mode", "merge-on-read"),
    ("write.update.mode", "merge-on-read"),
    ("write.merge.mode", "merge-on-read"),
];

#[test]
fn a_merge_on_read_delete_writes_a_delete_file_and_no_data() {
    let env = env();
    let t = create(&env, 2, false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    let before = live(&env, &catalog.metadata()).0;
    Dml::open(&env, &catalog, RowLevelOperation::Delete)
        .mor_delete("id < 3")
        .unwrap();
    let m = catalog.metadata();
    assert_eq!(read_back(&env, &catalog), expected(3..10));
    let (data, deletes) = live(&env, &m);
    assert_eq!(data, before, "no data file is rewritten");
    assert_eq!(deletes.len(), 1);
    let (_, s) = summary(&m);
    assert_eq!(get(&s, "added-position-delete-files"), Some("1"));
}

#[test]
fn a_merge_on_read_update_deletes_the_old_row_and_adds_the_new() {
    let env = env();
    let t = create(&env, 2, false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 9));
    Dml::open(&env, &catalog, RowLevelOperation::Update)
        .mor_update("id = 4", "'u'")
        .unwrap();
    let mut want = expected(0..9);
    want.remove(4);
    want.push("4|1|u".to_owned());
    want.sort();
    let mut got = read_back(&env, &catalog);
    got.sort();
    assert_eq!(got, want);
}

#[test]
fn a_merge_on_read_delete_that_hits_nothing_commits_an_overwrite() {
    let env = env();
    let t = create(&env, 2, false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 5));
    let before = catalog.metadata().current_snapshot_id();
    Dml::open(&env, &catalog, RowLevelOperation::Delete)
        .mor_delete("id > 100")
        .unwrap();
    let m = catalog.metadata();
    assert_ne!(m.current_snapshot_id(), before);
    let (op, _) = summary(&m);
    assert_eq!(format!("{op:?}").to_lowercase(), "overwrite");
}

#[test]
fn a_v3_merge_on_read_delete_writes_a_dv() {
    let env = env();
    let t = create(&env, 3, false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    Dml::open(&env, &catalog, RowLevelOperation::Delete)
        .mor_delete("id % 2 = 0")
        .unwrap();
    let m = catalog.metadata();
    assert_eq!(read_back(&env, &catalog).len(), 5);
    let (_, s) = summary(&m);
    assert_eq!(get(&s, "added-dvs"), Some("1"));
}

#[test]
fn an_unknown_row_level_mode_fails_the_statement() {
    for (op, key) in [
        (RowLevelOperation::Delete, "write.delete.mode"),
        (RowLevelOperation::Update, "write.update.mode"),
        (RowLevelOperation::Merge, "write.merge.mode"),
    ] {
        let env = env();
        let t = create(&env, 2, false, &[(key, "mor")]);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(0, 3));
        assert!(Dml::open(&env, &catalog, op).scan_is_refused(), "{key}");
    }
}

/// Every data, delete and puffin file under the table directory.
fn table_files(env: &Env) -> Vec<String> {
    fn walk(dir: &std::path::Path, out: &mut Vec<String>) {
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, out);
            } else if p
                .extension()
                .is_some_and(|x| x == "parquet" || x == "puffin")
            {
                out.push(p.display().to_string());
            }
        }
    }
    let mut out = Vec::new();
    walk(env.dir.path(), &mut out);
    out.sort();
    out
}

/// The same rows as `b`, with the position column replaced by `positions`.
fn with_positions(b: &RecordBatch, positions: Vec<i64>) -> RecordBatch {
    let mut cols = b.columns().to_vec();
    *cols.last_mut().unwrap() = Arc::new(Int64Array::from(positions));
    RecordBatch::try_new(b.schema(), cols).unwrap()
}

fn input(
    schema: arrow_schema::SchemaRef,
    batches: Vec<RecordBatch>,
    stall: bool,
) -> Arc<PerDriver> {
    Arc::new(PerDriver {
        schema,
        batches,
        stall,
    })
}

/// R36c1 m6: the positions and the delete file built in memory are charged to the query's
/// pool: a limit too small for them fails the statement with the memory error class, and
/// nothing is committed or left behind.
#[test]
fn the_positions_of_a_delete_are_charged_to_the_pool() {
    for version in [2, 3] {
        let env = env();
        let t = create(&env, version, false, MOR);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(0, 200));
        let before = table_files(&env);
        let snapshot = catalog.metadata().current_snapshot_id();
        let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
        let select = format!("SELECT {ROW_FILE_COLUMN}, {ROW_POSITION_COLUMN} FROM t");
        let (sink, schema, batches) = dml.mor_parts(&select);
        let config = MemoryConfig {
            limit: Some(64),
            quantum: 8,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        };
        let (out, pool, _runner) = run_in(
            &env,
            sink.unwrap(),
            input(schema, batches, false),
            None,
            &config,
        );
        let e = out.unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnableToAcquireMemory,
            "v{version}: {e}"
        );
        assert_eq!(settled(&pool), 0);
        assert_eq!(catalog.metadata().current_snapshot_id(), snapshot);
        assert_eq!(table_files(&env), before);
    }
}

/// One driver deletes rows while another fails: no commit, and nothing the first wrote is left.
#[test]
fn a_failing_driver_leaves_no_commit_and_no_file() {
    for version in [2, 3] {
        let env = env();
        let t = create(&env, version, false, MOR);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(0, 10));
        let before = table_files(&env);
        let snapshot = catalog.metadata().current_snapshot_id();
        let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
        let select = format!("SELECT {ROW_FILE_COLUMN}, {ROW_POSITION_COLUMN} FROM t WHERE id < 4");
        let (sink, schema, batches) = dml.mor_parts(&select);
        let good = batches.first().unwrap().clone();
        let bad = with_positions(&good, vec![-1; good.num_rows()]);
        let (out, pool, _runner) = run(
            &env,
            sink.unwrap(),
            input(schema, vec![good, bad], false),
            None,
        );
        assert!(out.is_err(), "v{version}");
        assert_eq!(settled(&pool), 0);
        assert_eq!(catalog.metadata().current_snapshot_id(), snapshot);
        // Background deletes of the finished task's file get a moment.
        for _ in 0..500 {
            if table_files(&env) == before {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(table_files(&env), before, "v{version}");
    }
}

/// A statement cancelled before its finalize: no commit, nothing left.
#[test]
fn a_cancelled_merge_on_read_statement_leaves_nothing() {
    let env = env();
    let t = create(&env, 2, false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    let before = table_files(&env);
    let snapshot = catalog.metadata().current_snapshot_id();
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
    let select = format!("SELECT {ROW_FILE_COLUMN}, {ROW_POSITION_COLUMN} FROM t WHERE id < 4");
    let (sink, schema, batches) = dml.mor_parts(&select);
    let (out, pool, _runner) = run(
        &env,
        sink.unwrap(),
        input(schema, batches, true),
        Some(Box::new(|| true)),
    );
    assert!(out.is_err());
    assert_eq!(settled(&pool), 0);
    assert_eq!(catalog.metadata().current_snapshot_id(), snapshot);
    for _ in 0..500 {
        if table_files(&env) == before {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(table_files(&env), before);
}

/// Two drivers deleting rows of one data file: on v2 each task writes a position delete file,
/// on v3 the two merge into one deletion vector; either way the rows are gone.
#[test]
fn two_drivers_deleting_from_one_file_are_merged() {
    for (version, key, want) in [
        (2, "added-position-delete-files", "2"),
        (3, "added-dvs", "1"),
    ] {
        let env = env();
        let t = create(&env, version, false, MOR);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(0, 10));
        let dml = Dml::open(&env, &catalog, RowLevelOperation::Delete);
        let select = format!("SELECT {ROW_FILE_COLUMN}, {ROW_POSITION_COLUMN} FROM t WHERE id < 4");
        let (sink, schema, batches) = dml.mor_parts(&select);
        let all = batches.first().unwrap();
        let split = vec![all.slice(0, 2), all.slice(2, all.num_rows() - 2)];
        let (out, pool, _runner) = run(&env, sink.unwrap(), input(schema, split, false), None);
        out.unwrap();
        assert_eq!(settled(&pool), 0);
        let m = catalog.metadata();
        let (_, s) = summary(&m);
        assert_eq!(get(&s, key), Some(want), "v{version}: {s:?}");
        assert_eq!(read_back(&env, &catalog), expected(4..10), "v{version}");
    }
}

/// A v3 merge-on-read `UPDATE` whose rows lack the lineage columns is refused before it runs,
/// whether or not it hits a row; with them it commits (`summary_golden_tests`).
#[test]
fn a_v3_merge_on_read_update_without_lineage_is_refused_up_front() {
    for cond in ["id = 4", "false"] {
        let env = env();
        let t = create(&env, 3, false, MOR);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(0, 9));
        let snapshot = catalog.metadata().current_snapshot_id();
        let e = Dml::open(&env, &catalog, RowLevelOperation::Update)
            .merge_on_read(&format!(
                "SELECT id, x, 'u' AS name, {ROW_FILE_COLUMN}, {ROW_POSITION_COLUMN} FROM t \
                 WHERE {cond}"
            ))
            .unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{cond}: {e}"
        );
        assert_eq!(catalog.metadata().current_snapshot_id(), snapshot, "{cond}");
        let _ = parquet_files(&env, false);
    }
}

/// An `UPDATE` setting a required column to NULL fails like the copy-on-write one does:
/// `NOT_NULL_ASSERT_VIOLATION`, no new snapshot, no file left.
#[test]
fn a_merge_on_read_update_to_null_in_a_required_column_fails() {
    let env = env();
    let t = create_with(&env, required_id_schema(), false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 5));
    let before = table_files(&env);
    let snapshot = catalog.metadata().current_snapshot_id();
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Update);
    let select = format!(
        "SELECT CAST(NULL AS BIGINT) AS id, x, name, {ROW_FILE_COLUMN}, {ROW_POSITION_COLUMN} \
         FROM t WHERE id = 2"
    );
    let (sink, schema, batches) = dml.mor_parts(&select);
    let (out, pool, _runner) = run(&env, sink.unwrap(), input(schema, batches, false), None);
    let e = out.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::NotNullAssertViolation, "{e}");
    assert_eq!(settled(&pool), 0);
    assert_eq!(catalog.metadata().current_snapshot_id(), snapshot);
    assert_eq!(table_files(&env), before);
}

/// The columns a `MERGE`'s row starts with, then `file`, `position` and `write` as its row id
/// and write column.
pub(super) fn merge_row(columns: &str, file: &str, position: &str, write: &str) -> String {
    format!(
        "SELECT {columns}, {file} AS {ROW_FILE_COLUMN}, {position} AS {ROW_POSITION_COLUMN}, \
         {write} AS {ROW_WRITE_COLUMN} FROM t"
    )
}

/// A `MERGE`'s row over a row of the table: an update when `write` holds, a delete otherwise.
pub(super) fn matched(columns: &str, write: &str) -> String {
    merge_row(columns, ROW_FILE_COLUMN, ROW_POSITION_COLUMN, write)
}

/// The rows of a `MERGE` whose insert has the `id`s of the table plus 100.
const INSERTED: &str = "id + 100 AS id, x, name";

/// Waits for the background deletes of a failed statement, then checks that the table is as
/// it was.
fn unchanged(env: &Env, catalog: &Catalog, snapshot: Option<i64>, files: &[String]) {
    for _ in 0..500 {
        if table_files(env) == files {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(catalog.metadata().current_snapshot_id(), snapshot);
    assert_eq!(table_files(env), files);
}

/// One `MERGE` that updates row 1, deletes row 2 and inserts row 103: the old rows are deleted
/// by position, only the written rows are added, and the committed files stay.
#[test]
fn a_merge_on_read_merge_updates_deletes_and_inserts() {
    let env = env();
    let t = create(&env, 2, false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    let before = live(&env, &catalog.metadata()).0;
    let update = matched("id, x, 'u' AS name", "true");
    let delete = matched("id, x, name", "false");
    let insert = merge_row(
        INSERTED,
        "CAST(NULL AS BINARY)",
        "CAST(NULL AS BIGINT)",
        "true",
    );
    Dml::open(&env, &catalog, RowLevelOperation::Merge)
        .merge_on_read(&format!(
            "{update} WHERE id = 1 UNION ALL {delete} WHERE id = 2 UNION ALL {insert} WHERE id = 3"
        ))
        .unwrap();
    let mut want = expected(0..10);
    want.retain(|r| !r.starts_with("1|") && !r.starts_with("2|"));
    want.extend(["1|1|u".to_owned(), "103|0|n3".to_owned()]);
    want.sort();
    let mut got = read_back(&env, &catalog);
    got.sort();
    assert_eq!(got, want);
    let m = catalog.metadata();
    let (data, _) = live(&env, &m);
    assert!(
        before.iter().all(|f| data.contains(f)),
        "a file was rewritten"
    );
    let (_, s) = summary(&m);
    assert_eq!(get(&s, "added-position-deletes"), Some("2"), "{s:?}");
    assert_eq!(get(&s, "added-records"), Some("2"), "{s:?}");
}

/// Matched and inserted rows in one batch: a null row id is read per row, not per batch.
#[test]
fn a_merge_batch_may_mix_rows_with_and_without_a_row_id() {
    let env = env();
    let t = create(&env, 2, false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 4));
    let select = merge_row(
        "CASE WHEN id < 2 THEN id ELSE id + 100 END AS id, x, name",
        &format!("CASE WHEN id < 2 THEN {ROW_FILE_COLUMN} END"),
        &format!("CASE WHEN id < 2 THEN {ROW_POSITION_COLUMN} END"),
        "id <> 0",
    );
    Dml::open(&env, &catalog, RowLevelOperation::Merge)
        .merge_on_read(&select)
        .unwrap();
    // Row 0 is deleted, row 1 rewritten as it was, rows 2 and 3 inserted again under new ids.
    let mut want = expected(1..4);
    want.extend(["102|2|n2".to_owned(), "103|0|n3".to_owned()]);
    want.sort();
    let mut got = read_back(&env, &catalog);
    got.sort();
    assert_eq!(got, want);
}

/// A `MERGE` that only deletes adds a delete file and no data file.
#[test]
fn a_merge_that_only_deletes_writes_no_data_file() {
    let env = env();
    let t = create(&env, 2, false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 10));
    let before = live(&env, &catalog.metadata()).0;
    let delete = matched("id, x, name", "false");
    Dml::open(&env, &catalog, RowLevelOperation::Merge)
        .merge_on_read(&format!("{delete} WHERE id < 3"))
        .unwrap();
    assert_eq!(read_back(&env, &catalog), expected(3..10));
    let (data, deletes) = live(&env, &catalog.metadata());
    assert_eq!(data, before);
    assert_eq!(deletes.len(), 1);
}

/// A row that is neither an update, a delete nor an insert is a planner fault: the statement
/// fails and nothing is committed or left.
#[test]
fn a_merge_row_with_half_a_row_id_or_nothing_to_do_fails() {
    let no_file = "CAST(NULL AS BINARY)";
    let no_position = "CAST(NULL AS BIGINT)";
    for (file, position, write) in [
        (no_file, ROW_POSITION_COLUMN, "true"),
        (ROW_FILE_COLUMN, no_position, "true"),
        (no_file, ROW_POSITION_COLUMN, "false"),
        (ROW_FILE_COLUMN, no_position, "false"),
        (no_file, no_position, "false"),
        (no_file, no_position, "CAST(NULL AS BOOLEAN)"),
    ] {
        let env = env();
        let t = create(&env, 2, false, MOR);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(0, 5));
        let before = table_files(&env);
        let snapshot = catalog.metadata().current_snapshot_id();
        let e = Dml::open(&env, &catalog, RowLevelOperation::Merge)
            .merge_on_read(&merge_row("id, x, name", file, position, write))
            .unwrap_err();
        let case = format!("{file}, {position}, {write}: {e}");
        assert_eq!(e.error_class(), ErrorClass::InternalError, "{case}");
        unchanged(&env, &catalog, snapshot, &before);
    }
}

/// The request's mark and the rows must agree: rows with a write column are never taken for a
/// copy-on-write rewrite, nor rows without one for a `MERGE`'s.
#[test]
fn a_merge_whose_mark_does_not_match_its_rows_is_refused() {
    let env = env();
    let t = create(&env, 2, false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 5));
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Merge);
    let (sink, marked, _) = dml.mor_parts(&matched("id, x, name", "true"));
    assert!(sink.is_ok());
    let e = dml.mor_rewriter(&marked, false).err().unwrap();
    assert_eq!(e.error_class(), ErrorClass::InternalError, "{e}");
    let n = marked.fields().len();
    let plain = Arc::new(marked.project(&(0..n - 1).collect::<Vec<_>>()).unwrap());
    let e = dml.mor_rewriter(&plain, true).err().unwrap();
    assert_eq!(e.error_class(), ErrorClass::InternalError, "{e}");
    // The same rows in another statement.
    let update = Dml::open(&env, &catalog, RowLevelOperation::Update);
    let e = update.mor_rewriter(&marked, true).err().unwrap();
    assert_eq!(e.error_class(), ErrorClass::InternalError, "{e}");
}

/// A required column is checked on the written rows only: a deleted row's columns hold nothing.
#[test]
fn a_merge_checks_required_columns_on_written_rows_only() {
    for (write, fails) in [("false", false), ("true", true)] {
        let env = env();
        let t = create_with(&env, required_id_schema(), false, MOR);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(0, 5));
        let before = table_files(&env);
        let snapshot = catalog.metadata().current_snapshot_id();
        let rows = matched("CAST(NULL AS BIGINT) AS id, x, name", write);
        let out = Dml::open(&env, &catalog, RowLevelOperation::Merge)
            .merge_on_read(&format!("{rows} WHERE id = 2"));
        if fails {
            let e = out.unwrap_err();
            assert_eq!(e.error_class(), ErrorClass::NotNullAssertViolation, "{e}");
            unchanged(&env, &catalog, snapshot, &before);
        } else {
            out.unwrap();
            assert_eq!(read_back(&env, &catalog).len(), 4);
        }
    }
}

/// The positions of a `MERGE` are charged to the query's pool as a `DELETE`'s are.
#[test]
fn the_positions_of_a_merge_are_charged_to_the_pool() {
    let env = env();
    let t = create(&env, 2, false, MOR);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 200));
    let before = table_files(&env);
    let snapshot = catalog.metadata().current_snapshot_id();
    let dml = Dml::open(&env, &catalog, RowLevelOperation::Merge);
    let (sink, schema, batches) = dml.mor_parts(&matched("id, x, name", "false"));
    let config = MemoryConfig {
        limit: Some(64),
        quantum: 8,
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    };
    let rows = input(schema, batches, false);
    let (out, pool, _runner) = run_in(&env, sink.unwrap(), rows, None, &config);
    let e = out.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory, "{e}");
    assert_eq!(settled(&pool), 0);
    unchanged(&env, &catalog, snapshot, &before);
}

/// A `MERGE` with a failing driver, or cancelled before its finalize, leaves neither its data
/// files nor its delete files.
#[test]
fn a_failed_or_cancelled_merge_leaves_nothing() {
    for cancelled in [false, true] {
        let env = env();
        let t = create(&env, 2, false, MOR);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(0, 10));
        let before = table_files(&env);
        let snapshot = catalog.metadata().current_snapshot_id();
        let dml = Dml::open(&env, &catalog, RowLevelOperation::Merge);
        let (sink, schema, mut batches) = dml.mor_parts(&matched("id, x, 'u' AS name", "true"));
        if !cancelled {
            // A second driver whose rows have a file and no position.
            let good = batches.first().unwrap();
            let mut columns = good.columns().to_vec();
            let at = columns.len() - 2;
            columns[at] = Arc::new(Int64Array::from(vec![None; good.num_rows()]));
            // Nullable, as an insert's row id is: Arrow refuses the nulls otherwise.
            let mut fields = good.schema().fields().to_vec();
            fields[at] = Arc::new(fields[at].as_ref().clone().with_nullable(true));
            let schema = Arc::new(Schema::new(fields));
            batches.push(RecordBatch::try_new(schema, columns).unwrap());
        }
        let stop: Option<Box<dyn Fn() -> bool + Send>> = cancelled.then(|| Box::new(|| true) as _);
        let rows = input(schema, batches, cancelled);
        let (out, pool, _runner) = run(&env, sink.unwrap(), rows, stop);
        assert!(out.is_err(), "cancelled: {cancelled}");
        assert_eq!(settled(&pool), 0);
        unchanged(&env, &catalog, snapshot, &before);
    }
}

/// A v3 merge-on-read `MERGE` whose rows lack the lineage columns is refused before it runs,
/// whether or not it has a row: its updated rows would lose their row ids.
#[test]
fn a_v3_merge_on_read_merge_without_lineage_is_refused_up_front() {
    for cond in ["id = 4", "false"] {
        let env = env();
        let t = create(&env, 3, false, MOR);
        let catalog = Catalog::new(&t);
        append(&env, &catalog, range(0, 9));
        let snapshot = catalog.metadata().current_snapshot_id();
        let rows = matched("id, x, name", "true");
        let e = Dml::open(&env, &catalog, RowLevelOperation::Merge)
            .merge_on_read(&format!("{rows} WHERE {cond}"))
            .unwrap_err();
        let class = e.error_class();
        assert_eq!(class, ErrorClass::KrishivUnsupportedFeature, "{cond}: {e}");
        assert_eq!(catalog.metadata().current_snapshot_id(), snapshot, "{cond}");
    }
}
