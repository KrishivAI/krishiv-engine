// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE` on tables that hold rows.

use arrow_array::Array as _;
use arrow_schema::{DataType as A, Field as F};

use super::*;
use crate::alter::{AlterAction, AlterRequest, ColumnChange, NewColumn, Position};

fn request(action: AlterAction) -> AlterRequest {
    AlterRequest {
        action,
        table: "`t`".to_owned(),
        case_sensitive: false,
    }
}

fn text(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|&p| p.to_owned()).collect()
}

fn add(parent: &[&str], field: F, position: Option<Position>) -> AlterAction {
    AlterAction::AddColumns(vec![NewColumn {
        parent: text(parent),
        field,
        position,
    }])
}

/// `id BIGINT, s STRUCT<x BIGINT>` with rows 0 to 3.
async fn table(folder: &Path) {
    let ids: a59::ArrayRef = Arc::new(Int64Array::from_iter_values(0..4));
    let inner = Field::new("x", DataType::Int64, true);
    let rows = a59::StructArray::from(vec![(Arc::new(inner), Arc::clone(&ids))]);
    let columns = [("id", ids), ("s", Arc::new(rows) as a59::ArrayRef)];
    write(folder, RecordBatch::try_from_iter(columns).unwrap()).await;
}

async fn open_at(folder: &Path, at: LanceRef) -> LanceTable {
    plan(folder, at, nowhere()).await.unwrap()
}

async fn alter(folder: &Path, action: AlterAction) -> u64 {
    let table = open_at(folder, LanceRef::Latest).await;
    table.alter(&request(action)).await.unwrap()
}

fn names(table: &LanceTable) -> Vec<String> {
    let schema = table.schema();
    schema.fields().iter().map(|f| f.name().clone()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn existing_rows_read_added_columns_as_null() {
    let dir = tempfile::tempdir().unwrap();
    table(dir.path()).await;
    let new = F::new("y", A::Int32, true);
    let version = alter(dir.path(), add(&["s"], new, Some(Position::First))).await;
    assert_eq!(version, 2);
    let new = F::new("n", A::Utf8View, true);
    assert_eq!(alter(dir.path(), add(&[], new, None)).await, 3);

    let latest = open_at(dir.path(), LanceRef::Latest).await;
    assert_eq!(names(&latest), ["id", "s", "n"]);
    let batches = run(&latest, None, &query()).await.unwrap();
    let mut rows = 0;
    for batch in &batches {
        let data = batch.data();
        rows += data.num_rows();
        let s = data.column(1).as_struct();
        assert_eq!(s.column_names(), ["y", "x"]);
        assert_eq!(s.null_count(), 0);
        assert_eq!(s.column(0).null_count(), data.num_rows());
        assert_eq!(s.column(1).null_count(), 0);
        assert_eq!(data.column(2).null_count(), data.num_rows());
    }
    assert_eq!(rows, 4);
    // The old version keeps its columns.
    let old = open_at(dir.path(), LanceRef::Version(1)).await;
    assert_eq!(names(&old), ["id", "s"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn renames_moves_drops_and_comments_keep_the_values() {
    let dir = tempfile::tempdir().unwrap();
    table(dir.path()).await;
    let path = || text(&["id"]);
    let name = "key".to_owned();
    alter(dir.path(), AlterAction::RenameColumn { path: path(), name }).await;
    let change = ColumnChange::Move(Position::After("s".to_owned()));
    let path = || text(&["key"]);
    alter(
        dir.path(),
        AlterAction::ChangeColumn {
            path: path(),
            change,
        },
    )
    .await;
    let change = ColumnChange::Comment("the key".to_owned());
    alter(
        dir.path(),
        AlterAction::ChangeColumn {
            path: path(),
            change,
        },
    )
    .await;
    let latest = open_at(dir.path(), LanceRef::Latest).await;
    assert_eq!(names(&latest), ["s", "key"]);
    let field = krishiv_types::DataType::from_arrow_field(latest.schema().field(1));
    assert!(field.is_ok());
    let metadata = format!("{:?}", latest.schema().field(1).metadata());
    assert!(metadata.contains("the key"), "{metadata}");

    let drop = |if_exists| AlterAction::DropColumns {
        paths: vec![text(&["s"])],
        if_exists,
    };
    assert_eq!(alter(dir.path(), drop(false)).await, 5);
    let latest = open_at(dir.path(), LanceRef::Latest).await;
    let batches = run(&latest, None, &query()).await.unwrap();
    let mut values = Vec::new();
    for batch in &batches {
        let column = batch.data().column(0).as_primitive::<engine::Int64Type>();
        values.extend(column.iter().flatten());
    }
    assert_eq!(values, [0, 1, 2, 3]);
    // Nothing to change makes no version.
    assert_eq!(alter(dir.path(), drop(true)).await, 5);

    // A column with the name of a dropped one does not get its values back.
    alter(dir.path(), add(&[], F::new("s", A::Int64, true), None)).await;
    let latest = open_at(dir.path(), LanceRef::Latest).await;
    for batch in run(&latest, None, &query()).await.unwrap() {
        let column = batch.data().column(1);
        assert_eq!(column.null_count(), column.len());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn properties_and_the_table_comment_are_configuration() {
    let dir = tempfile::tempdir().unwrap();
    table(dir.path()).await;
    let entry = |key: &str, value: Option<&str>| (key.to_owned(), value.map(str::to_owned));
    let set = vec![entry("a", Some("1")), entry("b", Some("2"))];
    assert_eq!(alter(dir.path(), AlterAction::Properties(set)).await, 2);
    let comment = AlterAction::TableComment(Some("c".to_owned()));
    assert_eq!(alter(dir.path(), comment).await, 3);
    // As in Lance's connector, removing a key that is not set makes a version too.
    let unset = vec![entry("a", None), entry("nope", None)];
    assert_eq!(alter(dir.path(), AlterAction::Properties(unset)).await, 4);

    let latest = open_at(dir.path(), LanceRef::Latest).await;
    let table = latest.inner.latest.as_ref().unwrap();
    let config = &table.manifest().config;
    assert_eq!(config.get("a"), None);
    assert_eq!(config.get("b").map(String::as_str), Some("2"));
    assert_eq!(config.get("comment").map(String::as_str), Some("c"));

    let stable = vec![entry("enable_stable_row_ids", Some("true"))];
    let error = latest
        .alter(&request(AlterAction::Properties(stable)))
        .await
        .unwrap_err();
    let expected = ErrorClass::UnsupportedFeatureTableOperation;
    assert_eq!(error.error_class(), expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_planned_on_an_older_version_never_undoes_a_newer_one() {
    let dir = tempfile::tempdir().unwrap();
    table(dir.path()).await;
    let first = open_at(dir.path(), LanceRef::Latest).await;
    let second = open_at(dir.path(), LanceRef::Latest).await;
    let new = |name| request(add(&[], F::new(name, A::Int32, true), None));
    first.alter(&new("a")).await.unwrap();
    let error = second.alter(&new("b")).await.unwrap_err();
    let expected = ErrorClass::KrishivConcurrentCommit;
    assert_eq!(error.error_class(), expected, "{error}");
    let latest = open_at(dir.path(), LanceRef::Latest).await;
    assert_eq!(names(&latest), ["id", "s", "a"]);

    let old = open_at(dir.path(), LanceRef::Version(1)).await;
    let error = old.alter(&new("c")).await.unwrap_err();
    let expected = ErrorClass::UnsupportedFeatureTableOperation;
    assert_eq!(error.error_class(), expected);
}
