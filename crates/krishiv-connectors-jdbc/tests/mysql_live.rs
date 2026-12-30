// SPDX-License-Identifier: Apache-2.0
//! Writes to a running MySQL 8.4 server. Run it against an empty one that is thrown away afterwards:
//!
//! ```text
//! docker run --rm -d --name krishiv-mysql-test -e MYSQL_ROOT_PASSWORD=krishiv -e MYSQL_DATABASE=krishiv \
//!     -p 127.0.0.1:33306:3306 mysql:8.4
//! KRISHIV_TEST_MYSQL_URL='jdbc:mysql://127.0.0.1:33306/krishiv?user=root&password=krishiv&sslMode=REQUIRED' \
//!     cargo nextest run -p krishiv-connectors-jdbc --features mysql --test mysql_live --run-ignored only
//! ```
#![cfg(all(test, feature = "mysql"))]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use krishiv_connectors_jdbc::clock::{Clock, SparkLine};
use krishiv_connectors_jdbc::dialect::{self, ColumnType, Dialect, TypeRules};
use krishiv_connectors_jdbc::mysql::session::{ConnectError, MySqlSession, connect};
use krishiv_connectors_jdbc::mysql::url::resolve;
use krishiv_connectors_jdbc::options::Release;
use krishiv_connectors_jdbc::url::Properties;
use krishiv_connectors_jdbc::write::columns::{Field, Names};
use krishiv_connectors_jdbc::write::modes::SaveMode;
use krishiv_connectors_jdbc::write::options::{Isolation, WriteOptions};
use krishiv_connectors_jdbc::write::session::{ServerError, Session as _};
use krishiv_connectors_jdbc::write::target::{Shape, prepare};
use krishiv_connectors_jdbc::write::transaction::{Insert, Settings, Transaction};
use krishiv_kernels::datetime::resolve_zone;

const MAX_MESSAGE: usize = 64 << 20;
const RULES: TypeRules = TypeRules {
    release: Release::V4_2,
    legacy: false,
};

async fn dial(url: &str) -> Result<MySqlSession, ConnectError> {
    let target = resolve(url, &Properties::default()).unwrap();
    let address = target
        .host
        .parse()
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    connect(&target, &[address], &[], MAX_MESSAGE).await
}

fn url() -> String {
    std::env::var("KRISHIV_TEST_MYSQL_URL").unwrap()
}

fn mysql() -> &'static dyn Dialect {
    dialect::of("jdbc:mysql:").unwrap()
}

/// Fails unless `condition` holds: a subquery of two rows is an error where one value is wanted.
async fn check(session: &mut MySqlSession, condition: &str) -> Result<(), ServerError> {
    session
        .run(&format!(
            "SELECT IF(({condition}), 1, (SELECT 1 UNION ALL SELECT 2))"
        ))
        .await
}

fn columns() -> Vec<(ColumnType, ArrayRef)> {
    // 2024-02-29 12:34:56.789012 UTC.
    let moment = 1_709_210_096_789_012;
    vec![
        (
            ColumnType::Boolean,
            Arc::new(BooleanArray::from(vec![Some(true), None])),
        ),
        (
            ColumnType::Byte,
            Arc::new(Int8Array::from(vec![Some(-128), None])),
        ),
        (
            ColumnType::Short,
            Arc::new(Int16Array::from(vec![Some(-32768), None])),
        ),
        (
            ColumnType::Int,
            Arc::new(Int32Array::from(vec![Some(i32::MIN), None])),
        ),
        (
            ColumnType::Long,
            Arc::new(Int64Array::from(vec![Some(i64::MIN), None])),
        ),
        (
            ColumnType::Float,
            Arc::new(Float32Array::from(vec![Some(1.5), None])),
        ),
        (
            ColumnType::Double,
            Arc::new(Float64Array::from(vec![Some(0.1), None])),
        ),
        (
            ColumnType::Decimal(20, 3),
            Arc::new(
                Decimal128Array::from(vec![Some(-12_345_678_901_234_567_890), None])
                    .with_precision_and_scale(20, 3)
                    .unwrap(),
            ),
        ),
        (
            ColumnType::String,
            Arc::new(StringArray::from(vec![Some("a'\\\0\u{1F600}"), None])),
        ),
        (
            ColumnType::Varchar(5),
            Arc::new(StringArray::from(vec![Some("abc"), None])),
        ),
        (
            ColumnType::Binary,
            Arc::new(BinaryArray::from(vec![Some(&[0_u8, 255, 39][..]), None])),
        ),
        (
            ColumnType::Date,
            Arc::new(Date32Array::from(vec![Some(19_782), None])),
        ),
        (
            ColumnType::Timestamp,
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(moment), None]).with_timezone("UTC"),
            ),
        ),
        (
            ColumnType::TimestampNtz,
            Arc::new(TimestampMicrosecondArray::from(vec![Some(moment), None])),
        ),
    ]
}

#[tokio::test]
#[ignore = "needs a MySQL 8.4 server (KRISHIV_TEST_MYSQL_URL)"]
async fn every_type_is_created_and_written() {
    let mut session = dial(&url()).await.unwrap();
    // The check itself must be able to fail.
    check(&mut session, "SELECT 1 = 1").await.unwrap();
    check(&mut session, "SELECT 1 = 2").await.unwrap_err();

    let (types, arrays): (Vec<_>, Vec<_>) = columns().into_iter().unzip();
    let names: Vec<String> = (0..types.len()).map(|at| format!("c`{at}")).collect();
    let fields: Vec<Field> = names
        .iter()
        .zip(&types)
        .map(|(name, column)| Field {
            name: name.clone(),
            column_type: Some(column.clone()),
            nullable: true,
        })
        .collect();
    let given = [("dbtable", "every_type"), ("url", "jdbc:mysql://h/d")];
    let options = WriteOptions::parse(given, Release::V4_2).unwrap();
    for mode in [SaveMode::Overwrite, SaveMode::Overwrite, SaveMode::Append] {
        let shape = Shape {
            fields: &fields,
            given_types: &[],
            names: Names {
                case_sensitive: false,
            },
            rules: RULES,
        };
        prepare(&mut session, mysql(), &options, mode, shape)
            .await
            .unwrap();
    }

    let insert = Insert {
        dialect: mysql(),
        table: "every_type".to_owned(),
        names,
        types: types.into_iter().map(Some).collect(),
        batch_size: 1000,
    };
    let zone = resolve_zone("Asia/Kolkata").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    let settings = Settings {
        isolation: Isolation::ReadCommitted,
        zone: "Asia/Kolkata",
        timeout: None,
    };
    let mut open = Transaction::begin(
        Box::new(dial(&url()).await.unwrap()),
        Arc::new(insert),
        settings,
    )
    .await
    .unwrap();
    open.send(&arrays, 2, &clock).await.unwrap();
    // Nothing shows before the commit.
    check(&mut session, "SELECT count(*) = 0 FROM every_type")
        .await
        .unwrap();
    assert_eq!(open.commit().await.unwrap(), 2);

    let row = "FROM every_type WHERE `c``3` IS NOT NULL";
    for (at, wanted) in [
        (0, "b'1'"),
        (1, "-128"),
        (2, "-32768"),
        (3, "-2147483648"),
        (4, "-9223372036854775808"),
        (5, "1.5"),
        (6, "1e-1"),
        (7, "-12345678901234567.890"),
        (8, "CONVERT(X'61275C00F09F9880' USING utf8mb4)"),
        (9, "'abc'"),
        (10, "X'00FF27'"),
        (11, "DATE'2024-02-29'"),
        // Both types round to whole seconds, as Spark's column types have no fraction. Both show
        // the session zone's wall clock: Spark shifts a TIMESTAMP_NTZ by the zone's offset too.
        (12, "TIMESTAMP'2024-02-29 18:04:57'"),
        (13, "TIMESTAMP'2024-02-29 18:04:57'"),
    ] {
        let condition = format!("SELECT `c``{at}` = {wanted} {row}");
        check(&mut session, &condition)
            .await
            .unwrap_or_else(|error| panic!("column {at}: {error}"));
        let condition = format!("SELECT count(*) = 1 FROM every_type WHERE `c``{at}` IS NULL");
        check(&mut session, &condition)
            .await
            .unwrap_or_else(|error| panic!("null of column {at}: {error}"));
    }
}

#[tokio::test]
#[ignore = "needs a MySQL 8.4 server (KRISHIV_TEST_MYSQL_URL)"]
async fn a_partition_is_kept_whole_or_not_at_all() {
    let mut session = dial(&url()).await.unwrap();
    session.run("DROP TABLE IF EXISTS whole").await.unwrap();
    session
        .run("CREATE TABLE whole (a INT PRIMARY KEY)")
        .await
        .unwrap();
    let insert = Arc::new(Insert {
        dialect: mysql(),
        table: "whole".to_owned(),
        names: vec!["a".to_owned()],
        types: vec![Some(ColumnType::Int)],
        batch_size: 2,
    });
    let zone = resolve_zone("UTC").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    let settings = || Settings {
        isolation: Isolation::default(),
        zone: "UTC",
        timeout: Some(Duration::from_secs(30)),
    };
    // The third insert meets the key of the first.
    let twice: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4, 1]));
    let other = Box::new(dial(&url()).await.unwrap());
    let mut open = Transaction::begin(other, Arc::clone(&insert), settings())
        .await
        .unwrap();
    let error = open.send(&[twice], 5, &clock).await.unwrap_err();
    assert!(error.to_string().contains("Duplicate entry"), "{error}");
    open.rollback().await.unwrap();
    check(&mut session, "SELECT count(*) = 0 FROM whole")
        .await
        .unwrap();

    let once: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]));
    let other = Box::new(dial(&url()).await.unwrap());
    let mut open = Transaction::begin(other, insert, settings()).await.unwrap();
    open.send(&[once], 5, &clock).await.unwrap();
    assert_eq!(open.commit().await.unwrap(), 5);
    check(&mut session, "SELECT count(*) = 5 FROM whole")
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "needs a MySQL 8.4 server (KRISHIV_TEST_MYSQL_URL)"]
async fn one_text_is_one_statement_and_a_missing_table_is_known() {
    let mut session = dial(&url()).await.unwrap();
    let error = session.columns("SELECT * FROM no_such").await.unwrap_err();
    assert_eq!(error.number(), Some(1146), "{error}");
    assert_eq!(error.state(), Some("42S02"));
    let error = session.run("SELECT 1; SELECT 2").await.unwrap_err();
    assert_eq!(error.number(), Some(1064), "{error}");
    let names = session.columns("SELECT 1 AS a, 2 AS `B`").await.unwrap();
    assert_eq!(names, ["a", "B"]);
    // The server is willing and the table is there. A session prepares every statement, and
    // the server refuses this one in that protocol, so it never asks for the file.
    for statement in [
        "SET GLOBAL local_infile = 1",
        "DROP TABLE IF EXISTS no_file",
        "CREATE TABLE no_file (line text)",
    ] {
        session.run(statement).await.unwrap();
    }
    let error = session
        .run("LOAD DATA LOCAL INFILE '/etc/hostname' INTO TABLE no_file")
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "This command is not supported in the prepared statement protocol yet"
    );
    let mut other = dial(&url()).await.unwrap();
    check(&mut other, "SELECT count(*) = 0 FROM no_file")
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "needs a MySQL 8.4 server (KRISHIV_TEST_MYSQL_URL)"]
async fn a_statement_past_its_limit_is_stopped_on_the_server() {
    let mut session = dial(&url()).await.unwrap();
    session.limit(1).await.unwrap();
    let error = session
        .run("SELECT SLEEP(60) /* past its limit */")
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "the statement ran longer than its time limit and was cancelled"
    );
    let mut other = dial(&url()).await.unwrap();
    let running = "SELECT count(*) = 0 FROM information_schema.processlist \
         WHERE info LIKE 'SELECT SLEEP(60)%'";
    let mut stopped = check(&mut other, running).await;
    for _ in 0..50 {
        if stopped.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        stopped = check(&mut other, running).await;
    }
    stopped.unwrap();
}

#[tokio::test]
#[ignore = "needs a MySQL 8.4 server (KRISHIV_TEST_MYSQL_URL)"]
async fn the_server_s_own_certificate_is_not_trusted_when_it_is_checked() {
    for mode in ["VERIFY_CA", "VERIFY_IDENTITY"] {
        let url = url().replace("sslMode=REQUIRED", &format!("sslMode={mode}"));
        assert!(url.contains(mode));
        let Err(error) = dial(&url).await else {
            panic!("{mode} took a certificate nobody signed");
        };
        assert!(matches!(error, ConnectError::Failed(_)), "{error}");
        assert!(!error.to_string().contains("krishiv"), "{error}");
    }
    let wrong = url().replace("password=krishiv", "password=wrong");
    let Err(ConnectError::Failed(error)) = dial(&wrong).await else {
        panic!("a wrong password was taken");
    };
    assert_eq!(error.number(), Some(1045), "{error}");
}
