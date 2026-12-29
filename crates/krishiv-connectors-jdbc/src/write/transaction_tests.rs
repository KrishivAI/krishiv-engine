// SPDX-License-Identifier: Apache-2.0
//! The statements of a partition's transaction, against a scripted server.

use std::sync::Arc;

use arrow_array::{Int32Array, StringArray};
use krishiv_kernels::datetime::resolve_zone;

use super::*;
use crate::clock::SparkLine;
use crate::write::scripted::{Answer, Script, client};

fn settings(isolation: Isolation) -> Settings<'static> {
    Settings {
        isolation,
        zone: "Europe/Berlin",
        timeout: None,
    }
}

/// Runs a partition of `values` in inserts of two rows, and gives its end and what the server ran.
async fn write(
    script: Script,
    settings: Settings<'_>,
    values: &[i32],
) -> (Result<u64, TransactionError>, Vec<String>) {
    let (client, log) = client(script).await;
    let types = vec![Some(ColumnType::Int)];
    let insert = Insert {
        dialect: crate::dialect::of("jdbc:postgresql:").unwrap(),
        table: "t".to_owned(),
        names: vec!["a".to_owned()],
        types,
        batch_size: 2,
    };
    let zone = resolve_zone("Europe/Berlin").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    let array: ArrayRef = Arc::new(Int32Array::from(values.to_vec()));
    let result = async {
        let mut open = Transaction::begin(client, Arc::new(insert), settings).await?;
        match open.send(&[array], values.len(), &clock).await {
            Ok(()) => open.commit().await,
            Err(error) => {
                open.rollback().await?;
                Err(error)
            }
        }
    }
    .await;
    let log = log.lock().unwrap().clone();
    (result, log)
}

const ZONE: &str = "SELECT set_config($1, $2, false)";
const BEGIN: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";
const TWO: &str = "INSERT INTO t\n(\"a\") VALUES ($1),($2)";
const ONE: &str = "INSERT INTO t\n(\"a\") VALUES ($1)";

#[tokio::test]
async fn a_partition_is_one_transaction_of_bounded_inserts() {
    let (result, log) = write(&[], settings(Isolation::ReadCommitted), &[1, 2, 3, 4, 5]).await;
    assert_eq!(result.unwrap(), 5);
    assert_eq!(log, [ZONE, BEGIN, TWO, TWO, ONE, "COMMIT"]);
}

#[tokio::test]
async fn without_isolation_each_insert_stands_alone() {
    let (result, log) = write(&[], settings(Isolation::None), &[1, 2, 3]).await;
    assert_eq!(result.unwrap(), 3);
    assert_eq!(log, [ZONE, TWO, ONE]);
}

#[tokio::test]
async fn a_time_limit_covers_the_inserts_and_not_the_commit() {
    let settings = Settings {
        timeout: Some(Duration::from_secs(3)),
        ..settings(Isolation::ReadCommitted)
    };
    let (result, log) = write(&[], settings, &[1]).await;
    assert_eq!(result.unwrap(), 1);
    assert_eq!(
        log,
        [ZONE, ZONE, BEGIN, ONE, "RESET statement_timeout", "COMMIT"]
    );
}

#[tokio::test]
async fn a_refused_insert_rolls_back_and_hides_the_row() {
    let script: Script = &[("INSERT", Answer::Refuse("23505"))];
    let (result, log) = write(script, settings(Isolation::ReadCommitted), &[1, 2]).await;
    let error = result.unwrap_err();
    assert!(matches!(error, TransactionError::Server(_)), "{error:?}");
    assert_eq!(error.to_string(), "refused (SQLSTATE 23505)");
    assert_eq!(log, [ZONE, BEGIN, TWO, "ROLLBACK"]);
}

#[tokio::test]
async fn a_commit_is_sent_once_and_its_answer_is_judged() {
    let refused: Script = &[("COMMIT", Answer::Refuse("23503"))];
    let (result, _) = write(refused, settings(Isolation::ReadCommitted), &[1]).await;
    assert!(matches!(result, Err(TransactionError::Server(_))));

    for script in [
        &[("COMMIT", Answer::HangUp)] as Script,
        &[("COMMIT", Answer::Refuse("57P01"))],
    ] {
        let (result, log) = write(script, settings(Isolation::ReadCommitted), &[1]).await;
        assert!(
            matches!(result, Err(TransactionError::CommitUnknown(_))),
            "{result:?}"
        );
        assert_eq!(log, [ZONE, BEGIN, ONE, "COMMIT"]);
    }
}

#[tokio::test]
async fn a_transaction_with_a_failed_insert_is_never_committed() {
    let (client, log) = client(&[]).await;
    let types = vec![Some(ColumnType::Int)];
    let insert = Insert {
        dialect: crate::dialect::of("jdbc:postgresql:").unwrap(),
        table: "t".to_owned(),
        names: vec!["a".to_owned()],
        types,
        batch_size: 2,
    };
    let zone = resolve_zone("UTC").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    let mut open = Transaction::begin(client, Arc::new(insert), settings(Isolation::ReadCommitted))
        .await
        .unwrap();
    let wrong: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
    let error = open.send(&[wrong], 1, &clock).await.unwrap_err();
    assert!(matches!(error, TransactionError::Encode(_)));
    let right: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let error = open.send(&[right], 1, &clock).await.unwrap_err();
    assert!(matches!(error, TransactionError::Unfinished));
    assert_eq!(open.rows(), 0);
    assert!(matches!(
        open.commit().await,
        Err(TransactionError::Unfinished)
    ));
    assert_eq!(*log.lock().unwrap(), [ZONE, BEGIN]);
}

#[tokio::test]
async fn an_unknown_zone_matters_only_to_arrays_of_timestamps() {
    let script: Script = &[("set_config", Answer::Refuse("22023"))];
    let (result, _) = write(script, settings(Isolation::ReadCommitted), &[1]).await;
    assert_eq!(result.unwrap(), 1);

    let (client, _) = client(script).await;
    let types = vec![Some(ColumnType::Array(Box::new(ColumnType::Timestamp)))];
    let insert = Insert {
        dialect: crate::dialect::of("jdbc:postgresql:").unwrap(),
        table: "t".to_owned(),
        names: vec!["a".to_owned()],
        types,
        batch_size: 2,
    };
    let result =
        Transaction::begin(client, Arc::new(insert), settings(Isolation::ReadCommitted)).await;
    assert!(matches!(result, Err(TransactionError::Server(_))));
}

#[test]
fn offsets_are_spelled_out_for_the_server() {
    for (zone, expected) in [
        ("Europe/Berlin", "Europe/Berlin"),
        ("Etc/GMT+5", "Etc/GMT+5"),
        ("UTC", "UTC"),
        ("Z", "UTC"),
        ("+05:30", "<+05:30:00>-05:30:00"),
        ("GMT-3", "<-03:00:00>+03:00:00"),
        ("UTC+0530", "<+05:30:00>-05:30:00"),
        ("+x", "+x"),
    ] {
        assert_eq!(server_zone(zone), expected, "{zone}");
    }
}
