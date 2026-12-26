// SPDX-License-Identifier: Apache-2.0
//! A session drives its own connection: no test here spawns a task for it.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array};
use krishiv_kernels::datetime::resolve_zone;

use super::*;
use crate::clock::{Clock, SparkLine};
use crate::dialect::ColumnType;
use crate::write::options::Isolation;
use crate::write::scripted::{Answer, Script, session};
use crate::write::transaction::{Transaction, TransactionError};

const ZONE: &str = "SELECT set_config($1, $2, false)";
const BEGIN: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";
const INSERT: &str = "INSERT INTO t\n(\"a\") VALUES ($1)";

/// Writes two batches of one row each, then commits or, after a failure, abandons.
async fn write(script: Script) -> (Result<u64, TransactionError>, Vec<String>) {
    let (session, log) = session(script).await;
    let insert = Arc::new(Insert {
        dialect: crate::dialect::of("jdbc:postgresql:").unwrap(),
        table: "t".to_owned(),
        names: vec!["a".to_owned()],
        types: vec![Some(ColumnType::Int)],
        batch_size: 10,
    });
    let settings = Settings {
        isolation: Isolation::ReadCommitted,
        zone: "UTC",
        timeout: None,
    };
    let zone = resolve_zone("UTC").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    let result = async {
        let mut partition = Transaction::begin(session, insert, settings).await?;
        for value in [1, 2] {
            let array: ArrayRef = Arc::new(Int32Array::from(vec![value]));
            if let Err(error) = partition.send(&[array], 1, &clock).await {
                // The server may be gone, so this may fail too.
                let _ = partition.rollback().await;
                return Err(error);
            }
        }
        assert_eq!(partition.rows(), 2);
        partition.commit().await
    }
    .await;
    let log = log.lock().unwrap().clone();
    (result, log)
}

#[tokio::test]
async fn batches_share_one_transaction() {
    let (result, log) = write(&[]).await;
    assert_eq!(result.unwrap(), 2);
    assert_eq!(log, [ZONE, BEGIN, INSERT, INSERT, "COMMIT"]);
}

#[tokio::test]
async fn a_refused_insert_is_rolled_back() {
    let (result, log) = write(&[("INSERT", Answer::Refuse("23505"))]).await;
    assert!(matches!(result, Err(TransactionError::Server(_))));
    assert_eq!(log, [ZONE, BEGIN, INSERT, "ROLLBACK"]);
}

#[tokio::test]
async fn a_lost_connection_fails_the_insert_and_never_waits() {
    let (result, log) = write(&[("INSERT", Answer::HangUp)]).await;
    assert!(matches!(result, Err(TransactionError::Server(_))));
    assert_eq!(log, [ZONE, BEGIN, INSERT]);
}

#[tokio::test]
async fn a_connection_lost_during_the_commit_leaves_it_unknown() {
    let (result, log) = write(&[("COMMIT", Answer::HangUp)]).await;
    assert!(matches!(result, Err(TransactionError::CommitUnknown(_))));
    assert_eq!(log, [ZONE, BEGIN, INSERT, INSERT, "COMMIT"]);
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
