// SPDX-License-Identifier: Apache-2.0
//! `convert_equality_deletes` through SQL: its arguments, its answer and what it refuses. Krishiv SQL writes no
//! equality deletes, so the conversion itself is tested in krishiv-connectors-iceberg (`convert_race_tests.rs`).

use arrow_array::ArrowPrimitiveType;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use serde_json::json;

use super::rewrite_partial_tests::{Table, sql};

const CALL: &str = "CALL lake.system.convert_equality_deletes(table => 'db.t')";

/// A format version 2 table with one position delete file.
fn deleted() -> Table {
    Table::after(&[
        "INSERT INTO lake.db.t VALUES (1, 0), (2, 1)",
        "DELETE FROM lake.db.t WHERE id = 1",
    ])
}

/// Declares the table format version 3, as another writer's upgrade would.
fn upgrade(table: &Table) {
    {
        let mut lake = table.lake.lock().unwrap();
        lake.metadata["format-version"] = json!(3);
        lake.metadata["next-row-id"] = json!(0);
    }
    sql(&table.s, "REFRESH TABLE lake.db.t").unwrap();
}

#[test]
fn a_version_2_table_is_refused_with_the_way_to_upgrade() {
    let table = deleted();
    let before = table.snapshots().len();
    let error = sql(&table.s, CALL).unwrap_err().to_string();
    assert!(
        error.contains("KRISHIV_ICEBERG_PROCEDURE_ARGUMENT"),
        "{error}"
    );
    assert!(error.contains("the table has format version 2"), "{error}");
    assert!(error.contains("'format-version' = '3'"), "{error}");
    assert_eq!(table.snapshots().len(), before);
}

#[test]
fn a_table_without_equality_deletes_answers_zeros_and_commits_nothing() {
    let table = deleted();
    upgrade(&table);
    let before = table.snapshots().len();
    let batches = sql(&table.s, CALL).unwrap();
    assert_eq!(
        batches
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        1
    );
    let batch = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    let schema = batch.schema();
    let columns: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type().clone()))
        .collect();
    assert_eq!(
        columns,
        [
            (
                "converted_equality_delete_files_count",
                Int32Type::DATA_TYPE
            ),
            ("added_deletion_vectors_count", Int32Type::DATA_TYPE),
            ("replaced_delete_files_count", Int32Type::DATA_TYPE),
            ("deleted_rows_count", Int64Type::DATA_TYPE),
            ("failed_batches_count", Int32Type::DATA_TYPE),
        ]
    );
    for i in [0, 1, 2, 4] {
        assert_eq!(batch.column(i).as_primitive::<Int32Type>().value(0), 0);
    }
    assert_eq!(batch.column(3).as_primitive::<Int64Type>().value(0), 0);
    assert_eq!(table.snapshots().len(), before);
}

#[test]
fn an_unknown_option_and_a_where_argument_are_refused() {
    let table = deleted();
    upgrade(&table);
    let call = |rest: &str| {
        sql(
            &table.s,
            &format!("CALL lake.system.convert_equality_deletes(table => 'db.t', {rest})"),
        )
        .unwrap_err()
        .to_string()
    };
    let error = call("options => map('nope', '1')");
    assert!(error.contains("Cannot use options [nope]"), "{error}");
    let error = call("where => 'id = 1'");
    assert!(error.contains("where"), "{error}");
}
