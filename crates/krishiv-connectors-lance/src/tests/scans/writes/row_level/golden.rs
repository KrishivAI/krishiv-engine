// SPDX-License-Identifier: Apache-2.0
//! The DELETE, UPDATE and MERGE steps of `DML.json`, which lance-spark 0.9.0 ran.
//!
//! Each statement is written out here as the rows the engine sends for it. After each one the
//! files, the versions, the rows and their places are compared with what lance-spark left.
//!
//! Not compared here:
//! - the errors: the SQL layer refuses those statements before the connector sees them;
//! - `_row_created_at_version` and `_row_last_updated_at_version`;
//! - the "metadata columns" cases, which are about names in SQL.
//!
//! With stable row ids a MERGE differs on purpose: an updated row keeps its `_rowid`, so it is
//! written apart from the inserted rows. The files, places and ids of that case are not those of
//! lance-spark; its rows and versions are.

use arrow_array::{BinaryViewArray, StringArray};
use serde_json::Value;

use super::*;

/// A row of the table: `id`, `s` and `k`.
type Row = (i32, String, Option<i32>);

/// A row with its fragment and its offset.
#[derive(Debug, Clone, PartialEq)]
struct Stored {
    row: Row,
    fragment: u64,
    offset: i64,
}

/// A row of a statement: its values, the place of the row it replaces, and whether to write it.
struct Sent {
    row: Row,
    place: Option<(u64, i64)>,
    write: bool,
}

enum Statement {
    Change(RowLevelOperation, Vec<Sent>),
    Insert(Row),
    /// Refused by the SQL layer with this error class.
    Refused(&'static str),
}

fn row(id: i32, s: &str, k: Option<i32>) -> Row {
    (id, s.to_owned(), k)
}

fn deleted(old: &Stored) -> Sent {
    Sent {
        row: old.row.clone(),
        place: Some((old.fragment, old.offset)),
        write: false,
    }
}

fn updated(old: &Stored, new: Row) -> Sent {
    Sent {
        row: new,
        place: Some((old.fragment, old.offset)),
        write: true,
    }
}

/// `sql`, with `T` for the name of the table, as a change of the rows `all`.
#[expect(
    clippy::panic,
    reason = "a golden case the test does not know fails it"
)]
fn statement(sql: &str, all: &[Stored]) -> Statement {
    let delete = |wanted: &dyn Fn(&Row) -> bool| {
        let rows = all.iter().filter(|old| wanted(&old.row)).map(deleted);
        Statement::Change(RowLevelOperation::Delete, rows.collect())
    };
    let update = |wanted: &dyn Fn(&Row) -> bool, new: &dyn Fn(Row) -> Row| {
        let rows = all.iter().filter(|old| wanted(&old.row));
        let rows = rows.map(|old| updated(old, new(old.row.clone())));
        Statement::Change(RowLevelOperation::Update, rows.collect())
    };
    let merge = |change: &dyn Fn(&Stored) -> Option<Sent>, inserted: Option<Row>| {
        let inserted = inserted.map(|row| Sent {
            row,
            place: None,
            write: true,
        });
        let rows = all.iter().filter_map(change).chain(inserted);
        Statement::Change(RowLevelOperation::Merge, rows.collect())
    };
    match sql {
        "DELETE FROM T WHERE id = 1" => delete(&|row| row.0 == 1),
        "DELETE FROM T WHERE id = 99" => delete(&|row| row.0 == 99),
        "DELETE FROM T WHERE id IN (SELECT 2)" => delete(&|row| row.0 == 2),
        "DELETE FROM T WHERE s LIKE '%3' OR k IS NULL" => {
            delete(&|row| row.1.ends_with('3') || row.2.is_none())
        }
        "DELETE FROM T" => delete(&|_| true),
        "INSERT INTO T VALUES (7,'x',null)" => Statement::Insert(row(7, "x", None)),
        "UPDATE T SET s = 'u' WHERE id = 1" => {
            update(&|row| row.0 == 1, &|old| row(old.0, "u", old.2))
        }
        "UPDATE T SET s = 'u' WHERE id = 99" => {
            update(&|row| row.0 == 99, &|old| row(old.0, "u", old.2))
        }
        "UPDATE T SET s = s" => update(&|_| true, &|old| old),
        "UPDATE T SET id = id + 1 WHERE k = 0" => {
            update(&|row| row.2 == Some(0), &|old| (old.0 + 1, old.1, old.2))
        }
        "UPDATE T SET nope = 1" => Statement::Refused("UNRESOLVED_COLUMN.WITH_SUGGESTION"),
        "UPDATE T SET id = 'x'" => {
            Statement::Refused("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST")
        }
        "MERGE INTO T t USING (SELECT * FROM VALUES (1,'m',1),(9,'n',1) v(id,s,k)) v \
         ON t.id = v.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *" => merge(
            &|old| (old.row.0 == 1).then(|| updated(old, row(1, "m", Some(1)))),
            Some(row(9, "n", Some(1))),
        ),
        "MERGE INTO T t USING (SELECT 2 id) v ON t.id = v.id WHEN MATCHED THEN DELETE \
         WHEN NOT MATCHED BY SOURCE AND t.id > 4 THEN UPDATE SET s = 'nms'" => merge(
            &|old| match old.row.0 {
                2 => Some(deleted(old)),
                5.. => Some(updated(old, row(old.row.0, "nms", old.row.2))),
                _ => None,
            },
            None,
        ),
        "MERGE INTO T t USING (SELECT * FROM VALUES (3,'a'),(3,'b') v(id,s)) v \
         ON t.id = v.id WHEN MATCHED THEN UPDATE SET s = v.s" => {
            Statement::Refused("MERGE_CARDINALITY_VIOLATION")
        }
        "MERGE INTO T t USING (SELECT 50 id) v ON t.id = v.id WHEN MATCHED THEN DELETE" => {
            merge(&|old| (old.row.0 == 50).then(|| deleted(old)), None)
        }
        // The table does not take the new column of the source.
        "MERGE WITH SCHEMA EVOLUTION INTO T t USING (SELECT 3 id, 'e' s, 0 k, 1 extra) v \
         ON t.id = v.id WHEN MATCHED THEN UPDATE SET *" => merge(
            &|old| (old.row.0 == 3).then(|| updated(old, row(3, "e", Some(0)))),
            None,
        ),
        unknown => panic!("DML.json has a new statement: {unknown}"),
    }
}

fn table_columns() -> SchemaRef {
    Arc::new(S::new(vec![
        F::new("id", A::Int32, true),
        F::new("s", A::Utf8, true),
        F::new("k", A::Int32, true),
    ]))
}

fn values<'a>(rows: impl Iterator<Item = &'a Row> + Clone) -> Vec<ArrayRef> {
    vec![
        Arc::new(rows.clone().map(|row| Some(row.0)).collect::<Int32Array>()),
        Arc::new(
            rows.clone()
                .map(|row| Some(row.1.as_str()))
                .collect::<StringArray>(),
        ),
        Arc::new(rows.map(|row| row.2).collect::<Int32Array>()),
    ]
}

/// The batch the engine sends for `rows`: a DELETE sends the places only, a MERGE also a flag.
fn batch(op: RowLevelOperation, rows: &[Sent]) -> RecordBatch {
    let merge = op == RowLevelOperation::Merge;
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    if op != RowLevelOperation::Delete {
        fields.extend(table_columns().fields().iter().map(|f| f.as_ref().clone()));
        columns.extend(values(rows.iter().map(|sent| &sent.row)));
    }
    let fragments = rows
        .iter()
        .map(|sent| sent.place.map(|p| p.0.to_be_bytes()));
    let offsets = rows.iter().map(|sent| sent.place.map(|p| p.1));
    fields.push(F::new(ROW_FILE_COLUMN, A::BinaryView, merge));
    columns.push(Arc::new(fragments.collect::<BinaryViewArray>()));
    fields.push(F::new(ROW_POSITION_COLUMN, A::Int64, merge));
    columns.push(Arc::new(offsets.collect::<Int64Array>()));
    if merge {
        fields.push(F::new(ROW_WRITE_COLUMN, A::Boolean, false));
        let write: Vec<bool> = rows.iter().map(|sent| sent.write).collect();
        columns.push(Arc::new(BooleanArray::from(write)));
    }
    RecordBatch::try_new(Arc::new(S::new(fields)), columns).unwrap()
}

/// The rows of `table`, in table order.
async fn stored(table: &LanceTable) -> Vec<Stored> {
    let scan = row_level(table, RowLevelOperation::Update).scan().unwrap();
    let all = placed(scan).await;
    let int = |i: usize| all.column(i).as_primitive::<engine::Int32Type>();
    let s = arrow_cast::cast(all.column(1), &A::Utf8).unwrap();
    let s = s.as_string::<i32>();
    let fragments = all.column(3).as_binary_view();
    let offsets = all.column(4).as_primitive::<engine::Int64Type>();
    (0..all.num_rows())
        .map(|i| Stored {
            row: row(int(0).value(i), s.value(i), int(2).iter().nth(i).unwrap()),
            fragment: u64::from_be_bytes(fragments.value(i).try_into().unwrap()),
            offset: offsets.value(i),
        })
        .collect()
}

/// The table's files, counted as `gen_lance_fixtures.py` counts them.
fn state(folder: &Path) -> Value {
    let names = |of: &str| -> Vec<String> {
        std::fs::read_dir(folder.join(of)).map_or_else(
            |_| Vec::new(),
            |entries| {
                entries
                    .map(|e| e.unwrap().file_name().into_string().unwrap())
                    .collect()
            },
        )
    };
    let mut versions: Vec<u64> = names("_versions")
        .iter()
        .filter_map(|name| name.strip_suffix(".manifest"))
        .map(|name| {
            let n: u64 = name.parse().unwrap();
            // The names count down, so that the latest version is listed first.
            if name.len() == 20 { u64::MAX - n } else { n }
        })
        .collect();
    versions.sort_unstable();
    serde_json::json!({
        "data": names("data").len(),
        "deletions": names("_deletions").len(),
        "indices": names("_indices").len(),
        "versions": versions,
    })
}

/// The rows of a SELECT step as (row, `_fragid`, `_rowaddr`, `_rowid`).
fn expected(step: &Value) -> Vec<(Row, u64, u64, u64)> {
    let rows = step["rows"].as_array().unwrap().iter();
    rows.map(|r| {
        let int = |name: &str| r[name].as_i64().map(|v| i32::try_from(v).unwrap());
        let long = |name: &str| r[name].as_u64().unwrap();
        (
            row(int("id").unwrap(), r["s"].as_str().unwrap(), int("k")),
            long("_fragid"),
            long("_rowaddr"),
            long("_rowid"),
        )
    })
    .collect()
}

/// Compares the table with a SELECT step.
async fn check_rows(table: &LanceTable, step: &Value, stable: bool, merge: bool, at: &str) {
    let mut found = Vec::new();
    for old in stored(table).await {
        let address = old.fragment << 32 | u64::try_from(old.offset).unwrap();
        let id = if stable {
            stable_id(table, old.fragment, old.offset).await
        } else {
            address
        };
        found.push((old.row, old.fragment, address, id));
    }
    // ORDER BY id, s: no two rows of these tables are equal in both.
    found.sort_unstable();
    let expected = expected(step);
    if !(stable && merge) {
        assert_eq!(found, expected, "{at}");
        return;
    }
    let rows = |all: &[(Row, u64, u64, u64)]| -> Vec<Row> {
        all.iter().map(|(row, ..)| row.clone()).collect()
    };
    assert_eq!(rows(&found), rows(&expected), "{at}");
    // The first six rows were made with their `id` as row id; 9 was inserted after them.
    for (row, _, _, id) in &found {
        let first = if row.0 == 9 { 6 } else { row.0 };
        assert_eq!(
            *id,
            u64::try_from(first).unwrap(),
            "{at}: the id of {row:?}"
        );
    }
}

/// Runs the steps of one case.
#[expect(
    clippy::panic,
    reason = "a golden case the test does not know fails it"
)]
async fn replay(name: &str, steps: &[Value]) {
    let (kind, ids) = name.split_once(", ").unwrap();
    let (stable, suffix) = match ids {
        "stable row ids" => (true, "s"),
        "no stable row ids" => (false, "n"),
        _ => panic!("a new kind of case: {name}"),
    };
    let merge = kind == "merge";
    let sql_name = format!("lance.db.{kind}_{suffix}");
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = table_columns();
    for step in steps {
        let sql = step["step"].as_str().unwrap().replace(&sql_name, "T");
        let at = format!("{name}: {sql}");
        if sql.starts_with("SELECT ") {
            check_rows(&latest(&folder).await, step, stable, merge, &at).await;
            continue;
        }
        let error = step["error"]["class"].as_str();
        if sql == "create" {
            let rows: Vec<Row> = (0..6)
                .map(|i| row(i, &format!("s{i}"), Some(i % 2)))
                .collect();
            let first = RecordBatch::try_new(Arc::clone(&schema), values(rows.iter())).unwrap();
            let mut request = WriteRequest::new(WriteMode::Append, "t", Arc::clone(&schema));
            request
                .options
                .insert("enable_stable_row_ids".to_owned(), stable.to_string());
            let sink = new_table(&folder, &schema).writer(&request).unwrap();
            write_as(sink, Arc::clone(&schema), vec![first], End::Done, query())
                .await
                .unwrap();
            assert_eq!(error, None, "{at}");
        } else {
            let table = latest(&folder).await;
            let mut refused = None;
            match statement(&sql, &stored(&table).await) {
                Statement::Change(op, rows) => {
                    let rows = batch(op, &rows);
                    change(&table, op, rows.schema(), vec![rows], None, End::Done)
                        .await
                        .unwrap();
                }
                Statement::Insert(row) => {
                    let rows = values(std::iter::once(&row));
                    let rows = RecordBatch::try_new(Arc::clone(&schema), rows).unwrap();
                    let provider = table.writable(Handle::current());
                    store(&provider, WriteMode::Append, &schema, vec![rows])
                        .await
                        .unwrap();
                }
                Statement::Refused(class) => refused = Some(class),
            }
            assert_eq!(error, refused, "{at}");
        }
        let found = state(&folder);
        if stable && merge {
            assert_eq!(found["versions"], step["state"]["versions"], "{at}");
        } else {
            assert_eq!(found, step["state"], "{at}");
        }
    }
}

#[tokio::test]
async fn the_dml_steps_of_lance_spark_leave_the_same_table() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/lance-spark-0.9.0/DML.json"
    );
    let cases: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let mut replayed = 0;
    for (name, steps) in cases.as_object().unwrap() {
        if name.starts_with("metadata columns, ") {
            continue;
        }
        replay(name, steps.as_array().unwrap()).await;
        replayed += 1;
    }
    assert_eq!(replayed, 6);
}
