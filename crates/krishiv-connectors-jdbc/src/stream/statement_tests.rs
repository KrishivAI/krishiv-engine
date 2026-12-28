// SPDX-License-Identifier: Apache-2.0
use std::sync::Arc;

use arrow_array::{Float64Array, Int32Array, StringArray};
use futures::future::BoxFuture;
use krishiv_kernels::datetime::resolve_zone;

use super::*;
use crate::clock::SparkLine;
use crate::stream::group::{Limits, Texts};
use crate::write::session::CommitError;

/// Keeps what it is sent, each value in its debug form.
#[derive(Default)]
struct Log(Vec<(String, usize, Vec<String>)>);

impl Transactions for Log {
    fn begin<'a>(&'a mut self, _: &'a Limits) -> BoxFuture<'a, Result<(), ServerError>> {
        Box::pin(async { Ok(()) })
    }

    fn ask<'a>(
        &'a mut self,
        _: &'a str,
        _: &'a [Option<&'a str>],
    ) -> BoxFuture<'a, Result<Texts, ServerError>> {
        Box::pin(async { Ok(vec![]) })
    }

    fn apply<'a>(
        &'a mut self,
        text: &'a str,
        types: &'a [Type],
        values: &'a [Parameter<'a>],
    ) -> BoxFuture<'a, Result<u64, ServerError>> {
        let values = values.iter().map(|value| format!("{value:?}")).collect();
        self.0.push((text.to_owned(), types.len(), values));
        Box::pin(async { Ok(1) })
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        Box::pin(async { Ok(()) })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>> {
        Box::pin(async { Ok(()) })
    }
}

fn column(name: &str, column_type: ColumnType, declared: Type, sql_type: &str) -> Column {
    Column {
        name: name.into(),
        column_type,
        declared,
        sql_type: sql_type.into(),
    }
}

fn id_and_name(key: Vec<(usize, KeyForm)>, batch_size: usize) -> Statements {
    Statements::new(
        "\"s\".\"t\"".into(),
        vec![
            column("id", ColumnType::Int, Type::INT4, "integer"),
            column("name", ColumnType::String, Type::VARCHAR, "text"),
        ],
        key,
        batch_size,
    )
}

fn rows(ids: Vec<Option<i32>>, names: Vec<Option<&str>>) -> Vec<ArrayRef> {
    vec![
        Arc::new(Int32Array::from(ids)),
        Arc::new(StringArray::from(names)),
    ]
}

async fn apply(
    statements: &Statements,
    arrays: &[ArrayRef],
    deletes: Option<Vec<Option<bool>>>,
) -> (Counts, Vec<(String, usize, Vec<String>)>) {
    let zone = resolve_zone("UTC").unwrap();
    let mut log = Log::default();
    let deletes = deletes.map(BooleanArray::from);
    let counts = statements
        .apply(
            &mut log,
            arrays,
            deletes.as_ref(),
            arrays[0].len(),
            &Clock::new(&zone, SparkLine::V4),
        )
        .await
        .unwrap();
    (counts, log.0)
}

#[tokio::test]
async fn an_upsert_sends_the_last_row_of_each_key_in_key_order() {
    let statements = id_and_name(vec![(0, KeyForm::Exact)], 1000);
    let arrays = rows(
        vec![Some(2), Some(1), Some(2)],
        vec![Some("old"), Some("one"), Some("new")],
    );
    let (counts, log) = apply(&statements, &arrays, None).await;
    assert_eq!(counts.statements, 1);
    let (text, types, values) = &log[0];
    assert!(
        text.starts_with("INSERT INTO \"s\".\"t\" AS krishiv_target"),
        "{text}"
    );
    assert!(
        text.ends_with(" ON CONFLICT (\"id\") DO UPDATE SET \"name\" = EXCLUDED.\"name\""),
        "{text}"
    );
    assert_eq!(*types, 4);
    assert_eq!(
        values,
        &["Int(1)", "Str(\"one\")", "Int(2)", "Str(\"new\")"]
    );
}

#[tokio::test]
async fn without_a_key_every_row_is_sent_in_its_order() {
    let arrays = rows(vec![Some(2), Some(2), Some(1)], vec![None, None, None]);
    let (counts, log) = apply(&id_and_name(vec![], 2), &arrays, None).await;
    assert_eq!(counts.statements, 2);
    assert!(!log[0].0.contains("ON CONFLICT"));
    assert_eq!(log[0].2, ["Int(2)", "Null", "Int(2)", "Null"]);
    assert_eq!(log[1].2, ["Int(1)", "Null"]);
}

#[tokio::test]
async fn columns_that_are_all_key_do_nothing_on_a_conflict() {
    let statements = id_and_name(vec![(0, KeyForm::Exact), (1, KeyForm::Exact)], 10);
    let arrays = rows(vec![Some(1)], vec![Some("a")]);
    let (_, log) = apply(&statements, &arrays, None).await;
    assert!(
        log[0]
            .0
            .ends_with(" ON CONFLICT (\"id\",\"name\") DO NOTHING"),
        "{}",
        log[0].0
    );
}

#[tokio::test]
async fn a_key_is_deleted_or_written_as_its_last_row_says() {
    let statements = id_and_name(vec![(0, KeyForm::Exact)], 1000);
    let arrays = rows(
        vec![Some(1), Some(1), Some(2), Some(2), Some(3)],
        vec![Some("a"), None, None, Some("b"), Some("c")],
    );
    let deletes = vec![Some(false), Some(true), Some(true), Some(false), None];
    let (counts, log) = apply(&statements, &arrays, Some(deletes)).await;
    assert_eq!(counts.statements, 2);
    assert_eq!(
        log[0].0,
        "DELETE FROM \"s\".\"t\" WHERE (\"id\") IN (VALUES ($1::integer))"
    );
    assert_eq!(log[0].2, ["Int(1)"]);
    // A NULL in the delete column is not a delete.
    assert_eq!(log[1].2, ["Int(2)", "Str(\"b\")", "Int(3)", "Str(\"c\")"]);
}

#[tokio::test]
async fn a_key_with_a_null_is_deleted_by_its_own_statement() {
    let statements = id_and_name(vec![(0, KeyForm::Exact), (1, KeyForm::Exact)], 1000);
    let arrays = rows(vec![Some(1), Some(1)], vec![None, Some("a")]);
    let (_, log) = apply(&statements, &arrays, Some(vec![Some(true); 2])).await;
    assert_eq!(
        log[0].0,
        "DELETE FROM \"s\".\"t\" WHERE \"id\" = $1::integer AND \"name\" IS NULL"
    );
    assert_eq!((log[0].1, log[0].2.len()), (1, 1));
    assert_eq!(
        log[1].0,
        "DELETE FROM \"s\".\"t\" WHERE (\"id\",\"name\") IN (VALUES ($1::integer,$2::text))"
    );
}

#[tokio::test]
async fn a_statement_ends_before_its_values_pass_the_byte_limit() {
    let long = "x".repeat(MAX_INSERT_BYTES / 2 + 1);
    let arrays = rows(vec![Some(1), Some(2)], vec![Some(&long), Some(&long)]);
    let (counts, _) = apply(&id_and_name(vec![], 1000), &arrays, None).await;
    assert_eq!(counts.statements, 2);
}

#[tokio::test]
async fn both_zeros_and_every_nan_are_one_float_key() {
    let statements = Statements::new(
        "t".into(),
        vec![column(
            "x",
            ColumnType::Double,
            Type::FLOAT8,
            "double precision",
        )],
        vec![(0, KeyForm::Float)],
        1000,
    );
    let other_nan = f64::from_bits(f64::NAN.to_bits() | 1);
    let arrays: Vec<ArrayRef> = vec![Arc::new(Float64Array::from(vec![
        0.0,
        -0.0,
        f64::NAN,
        other_nan,
    ]))];
    let (_, log) = apply(&statements, &arrays, None).await;
    assert_eq!(log[0].2.len(), 2);
}

#[test]
fn texts_the_server_holds_equal_are_one_key() {
    let identity = |text: &str, form| {
        let mut out = Vec::new();
        push_identity(&mut out, &Parameter::Str(text), form);
        out
    };
    let same = |a, b, form| identity(a, form) == identity(b, form);
    assert!(same("a", "a  ", KeyForm::Padded));
    assert!(!same("a", "a  ", KeyForm::Exact));
    assert!(same("é ", "é  ", KeyForm::Limited(2)));
    assert!(!same("a", "a ", KeyForm::Limited(2)));
    assert!(same(
        "{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}",
        "a0eebc999c0b4ef8bb6d6bb9bd380a11",
        KeyForm::Uuid
    ));
}

#[test]
fn values_do_not_run_into_each_other_in_a_key() {
    let identity = |values: &[Parameter<'_>]| {
        let mut out = Vec::new();
        for value in values {
            push_identity(&mut out, value, KeyForm::Exact);
        }
        out
    };
    assert_ne!(
        identity(&[Parameter::Str("a"), Parameter::Str("bc")]),
        identity(&[Parameter::Str("ab"), Parameter::Str("c")])
    );
    assert_ne!(
        identity(&[Parameter::Null]),
        identity(&[Parameter::Str("")])
    );
}
