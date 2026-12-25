// SPDX-License-Identifier: Apache-2.0
//! Tests of the start checks, over scripted answers.

use super::super::client::tests::{Answer, answering};
use super::*;

const UUID: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

fn settings(change: &[(usize, &'static str)]) -> Answer {
    let mut row = vec![
        Some("1"),
        Some("ROW"),
        Some("FULL"),
        Some("FULL"),
        Some(""),
        Some(UUID),
        Some("1"),
        Some("0"),
        Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5,\n 4e11fa47-71ca-11e1-9e33-c80aa9429562:1"),
        Some("CRC32"),
        Some("7200"),
        Some("/usr/"),
    ];
    for &(at, value) in change {
        row[at] = Some(value);
    }
    Ok(vec![row])
}

fn log(logged: &'static str, ignored: &'static str) -> [Answer; 2] {
    [
        Ok(vec![vec![
            Some("binlog.000012"),
            Some("345"),
            Some(logged),
            Some(ignored),
            Some(""),
        ]]),
        Ok(vec![
            vec![Some("binlog.000003"), Some("900"), Some("No")],
            vec![Some("binlog.000012"), Some("345"), Some("No")],
        ]),
    ]
}

async fn read(version: &str, answers: Vec<Answer>) -> Result<ServerStatus, ServerError> {
    ServerStatus::read(&mut answering(version, answers).await.0).await
}

async fn status(
    change: &[(usize, &'static str)],
    filter: (&'static str, &'static str),
) -> ServerStatus {
    let mut answers = vec![settings(change)];
    answers.extend(log(filter.0, filter.1));
    read("8.4.3", answers).await.unwrap()
}

fn orders() -> TableName {
    TableName {
        database: "shop".to_owned(),
        table: "orders".to_owned(),
    }
}

#[tokio::test]
async fn a_server_that_logs_everything_passes() {
    for (version, ask) in [
        ("8.0.40", "SHOW MASTER STATUS"),
        ("8.4.3", "SHOW BINARY LOG STATUS"),
    ] {
        let mut answers = vec![settings(&[])];
        answers.extend(log("", ""));
        let (mut client, asked) = answering(version, answers).await;
        let status = ServerStatus::read(&mut client).await.unwrap();
        assert_eq!(asked.await.unwrap()[1..], [ask, "SHOW BINARY LOGS"]);
        assert_eq!(status.uuid(), UUID);
        assert_eq!(status.names().name(12), "binlog.000012");
        assert_eq!(
            (status.first, status.end),
            (Place::new(3, 4).unwrap(), Place::new(12, 345).unwrap())
        );
        assert_eq!(
            status.gtids(),
            "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5,4e11fa47-71ca-11e1-9e33-c80aa9429562:1"
        );
        assert!(!status.folds_names());
        assert!(status.warnings(&BTreeMap::new()).is_empty());
        assert_ne!(status.random_id(), status.id);
    }
}

#[tokio::test]
async fn a_setting_that_does_not_fit_is_named_with_the_statement() {
    for (at, value, statement) in [
        (1, "MIXED", "SET PERSIST binlog_format = 'ROW'"),
        (2, "MINIMAL", "SET PERSIST binlog_row_image = 'FULL'"),
        (3, "MINIMAL", "SET PERSIST binlog_row_metadata = 'FULL'"),
        (
            4,
            "PARTIAL_JSON",
            "SET PERSIST binlog_row_value_options = ''",
        ),
    ] {
        let error = read("8.4.3", vec![settings(&[(at, value)])])
            .await
            .unwrap_err();
        assert!(error.to_string().contains(statement), "{error}");
    }
    let error = read("8.4.3", vec![settings(&[(0, "0")])]).await;
    assert!(matches!(error, Err(ServerError::LogOff)));
    let error = read("5.7.44-log", vec![]).await;
    assert!(matches!(error, Err(ServerError::Version(_))));
}

#[tokio::test]
async fn a_server_without_its_log_position_is_refused() {
    let error = read("8.4.3", vec![settings(&[]), Ok(vec![])]).await;
    assert!(matches!(error, Err(ServerError::Answer("log position"))));
    let error = read("8.4.3", vec![settings(&[]), Err(1227)])
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ServerError::Client(ClientError::Server { code: 1227, .. })
    ));
    let KrishivError { .. } = error.into();
}

#[tokio::test]
async fn a_table_must_be_one_whose_changes_are_logged() {
    let base = || Ok(vec![vec![Some("BASE TABLE"), Some("InnoDB")]]);
    let status = status(&[], ("", "")).await;
    let check = async |answers, accept| {
        let (mut client, asked) = answering("8.4.3", answers).await;
        let result = status.check_table(&mut client, &orders(), accept).await;
        (result, asked)
    };

    let (result, asked) = check(vec![base(), Ok(vec![])], false).await;
    result.unwrap();
    let asked = asked.await.unwrap();
    assert!(
        asked[0].contains("table_schema = _utf8mb4 x'73686f70'"),
        "{}",
        asked[0]
    );

    let (result, _) = check(vec![Ok(vec![])], false).await;
    assert!(matches!(result, Err(ServerError::NoTable(_))));
    let (result, _) = check(vec![Ok(vec![vec![Some("VIEW"), None]])], false).await;
    assert!(matches!(result, Err(ServerError::NotInnoDb { kind, .. }) if kind == "VIEW"));
    let (result, _) = check(
        vec![Ok(vec![vec![Some("BASE TABLE"), Some("MyISAM")]])],
        false,
    )
    .await;
    assert!(matches!(result, Err(ServerError::NotInnoDb { kind, .. }) if kind == "MyISAM"));

    let key = || Ok(vec![vec![Some("fk_customer")]]);
    let (result, _) = check(vec![base(), key()], false).await;
    assert!(matches!(result, Err(ServerError::Cascade { key, .. }) if key == "fk_customer"));
    let (result, _) = check(vec![base()], true).await;
    result.unwrap();
}

#[tokio::test]
async fn a_database_outside_the_log_is_refused() {
    for (fold, logged, ignored, refused) in [
        ("0", "", "test,shop", true),
        ("0", "", "Shop", false),
        ("1", "", "Shop", true),
        ("0", "other", "", true),
        ("0", "other,shop", "", false),
    ] {
        let status = status(&[(7, fold)], (logged, ignored)).await;
        let answers = vec![Ok(vec![vec![Some("BASE TABLE"), Some("InnoDB")]])];
        let (mut client, _asked) = answering("8.4.3", answers).await;
        let result = status.check_table(&mut client, &orders(), true).await;
        assert_eq!(
            matches!(result, Err(ServerError::Filtered(_))),
            refused,
            "{fold} {logged} {ignored}"
        );
    }
}

#[tokio::test]
async fn a_server_must_have_the_transactions_that_were_read() {
    let status = status(&[], ("", "")).await;
    let answers = vec![Ok(vec![vec![Some("1")]]), Ok(vec![vec![Some("0")]])];
    let (mut client, _asked) = answering("8.4.3", answers).await;
    status.check_gtids(&mut client, "").await.unwrap();
    status.check_gtids(&mut client, "a:1").await.unwrap();
    assert!(matches!(
        status.check_gtids(&mut client, "a:1").await,
        Err(ServerError::MissingTransactions)
    ));
}

#[tokio::test]
async fn an_old_position_and_a_log_without_checksums_are_warned_of() {
    let ages = |seconds| BTreeMap::from([(orders(), Duration::from_secs(seconds))]);
    let plain = status(&[(9, "NONE")], ("", "")).await;
    assert_eq!(plain.warnings(&ages(3599)), [ServerWarning::NoChecksum]);
    let warnings = plain.warnings(&ages(3600));
    assert_eq!(warnings.len(), 2);
    assert!(
        warnings[1]
            .to_string()
            .starts_with("shop.orders was last read 1 hours ago")
    );
    let forever = status(&[(10, "0")], ("", "")).await;
    assert!(forever.warnings(&ages(1 << 40)).is_empty());
}

#[tokio::test]
async fn a_managed_server_is_asked_for_its_own_retention() {
    for (answer, expected) in [
        (Ok(vec![vec![None]]), Retention::Unset),
        (Err(1142), Retention::Unset),
        (
            Ok(vec![vec![Some("24")]]),
            Retention::For(Duration::from_secs(86_400)),
        ),
    ] {
        let mut answers = vec![settings(&[(11, "/rdsdbbin/mysql/")]), answer];
        answers.extend(log("", ""));
        let status = read("8.0.40", answers).await.unwrap();
        assert_eq!(status.retention, expected);
        assert_eq!(
            status.warnings(&BTreeMap::new()).is_empty(),
            expected != Retention::Unset
        );
    }
}
