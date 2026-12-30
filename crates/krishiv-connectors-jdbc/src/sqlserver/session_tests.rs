// SPDX-License-Identifier: Apache-2.0
use super::*;

#[test]
fn states_are_those_of_the_jdbc_driver() {
    for (number, class_state, expected) in [
        (208, 1, "S0002"),
        (2714, 6, "S0001"),
        (2627, 1, "23000"),
        (1205, 45, "40001"),
        (8152, 14, "22001"),
        (102, 1, "S0001"),
        (4060, 12, "S0012"),
    ] {
        assert_eq!(state(number, class_state), expected, "{number}");
    }
}

#[test]
fn only_an_answer_that_says_so_means_rolled_back() {
    for (number, expected) in [
        (Some(1205), true),
        (Some(3902), true),
        (Some(3960), true),
        (Some(9002), false),
        (None, false),
    ] {
        assert_eq!(rolled_back(number), expected, "{number:?}");
    }
}

#[test]
fn errors_of_the_driver_have_our_text() {
    let error = failed(Error::Tls("call Config::trust_cert".to_owned()));
    assert!(!error.to_string().contains("Config"), "{error}");
    assert!(error.state().is_none());
    let error = failed(Error::Conversion("value 'secret'".into()));
    assert!(!error.to_string().contains("secret"), "{error}");
}

#[tokio::test]
async fn a_refused_address_is_never_dialled() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let target = target(port);
    let error = connect(&target, |_| false).await.unwrap_err();
    assert!(
        matches!(error, ConnectError::Dial(DialError::Refused)),
        "{error:?}"
    );
    let waiting = tokio::time::timeout(Duration::from_millis(50), listener.accept()).await;
    assert!(waiting.is_err());
}

#[tokio::test]
async fn a_silent_server_runs_into_the_login_timeout() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut target = target(port);
    target.login_timeout = Duration::from_millis(100);
    let error = connect(&target, |_| true).await.unwrap_err();
    assert!(matches!(error, ConnectError::TimedOut(_)), "{error:?}");
    assert!(!error.to_string().contains("hunter2"), "{error}");
}

fn target(port: u16) -> Target {
    let url = format!("jdbc:sqlserver://127.0.0.1:{port};user=sa;password=hunter2");
    super::super::url::resolve(&url, &crate::url::Properties::default()).unwrap()
}
