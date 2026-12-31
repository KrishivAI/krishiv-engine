// SPDX-License-Identifier: Apache-2.0
//! Tests for the errors a scan raises.

use std::sync::Mutex;
use std::time::Duration;

use krishiv_common::error::ErrorClass;

use super::*;
use crate::options::Release;
use crate::read::tests::{Script, server};
use crate::url::SslMode;

fn target() -> Target {
    Target {
        host: "db.example".to_owned(),
        port: 5432,
        database: Some("sales".to_owned()),
        user: "reader".to_owned(),
        password: Some("marker-password".to_owned()),
        settings: Vec::new(),
        ssl_mode: SslMode::Disable,
        roots: Vec::new(),
        system_roots: false,
        scram_only: false,
        max_message: 1 << 20,
        timeout: Duration::from_secs(20),
    }
}

#[test]
fn a_session_that_does_not_open_is_failed_jdbc_connection() {
    let error = failed(&target(), &ReadError::Session(ConnectError::NoTls));
    assert_eq!(error.error_class(), ErrorClass::FailedJdbcConnection);
    let text = error.to_string();
    assert!(
        text.contains("jdbc:postgresql://db.example:5432/sales"),
        "{text}"
    );
    assert!(!text.contains("marker-password"), "{text}");
}

#[test]
fn any_other_read_error_is_failed_jdbc_unclassified() {
    let error = failed(&target(), &ReadError::NotRows);
    assert_eq!(error.error_class(), ErrorClass::FailedJdbcUnclassified);
    let text = error.to_string();
    assert!(text.contains("returns no rows"), "{text}");
    assert!(!text.contains("marker-password"), "{text}");
}

#[test]
fn a_server_message_over_the_limit_is_message_too_large() {
    let too_large = LimitError::TooLarge {
        length: 2048,
        limit: 1024,
    };
    let error = failed(&target(), &ReadError::Session(too_large.into()));
    assert_eq!(error.error_class(), ErrorClass::KrishivJdbcMessageTooLarge);
    let text = error.to_string();
    assert!(text.contains("2048") && text.contains("1024"), "{text}");
    assert!(!text.contains("marker-password"), "{text}");
}

#[test]
fn a_scan_reads_only_the_projected_columns() {
    let field = |name: &str| Field::new(name, arrow_schema::DataType::Int32, true);
    let schema = Schema::new(vec![field("a"), field("b"), field("c")]);
    let path = |name: &str| ColumnPath(vec![name.to_owned()]);
    let read = |projection: Option<&[ColumnPath]>| chosen(&schema, projection).unwrap();
    let paths = [path("c"), path("a"), path("c")];

    assert_eq!(read(None), [0, 1, 2]);
    assert_eq!(read(Some(&paths)), [2, 0]);
    assert!(read(Some(&[])).is_empty());
}

#[test]
fn an_ipv6_host_is_bracketed_in_the_url_an_error_names() {
    let mut target = target();
    target.host = "::1".to_owned();
    assert_eq!(url(&target), "jdbc:postgresql://[::1]:5432/sales");
}

/// Writes down what becomes of the one session it stands behind.
struct Noted(Arc<Mutex<Vec<String>>>);

impl Noted {
    fn note(&self, what: &str) {
        self.0.lock().unwrap().push(what.to_owned());
    }
}

impl Lease for Noted {
    fn failed(&mut self, error: &ReadError) -> KrishivError {
        self.note(error.reason());
        internal("told by the lease").into()
    }
}

impl Drop for Noted {
    fn drop(&mut self) {
        self.note("closed");
    }
}

struct Free;

impl Memory for Free {
    fn grow(&mut self, _: usize) -> bool {
        true
    }
}

async fn described(
    target: Target,
    allow: bool,
) -> (Result<Vec<Described>, KrishivError>, Vec<String>) {
    let notes = Arc::new(Mutex::new(Vec::new()));
    let granted = Granted {
        target,
        guard: Guard::default(),
        lease: Box::new(Noted(Arc::clone(&notes))),
    };
    assert!(!format!("{granted:?}").contains("marker-password"));
    let given = [("url", "jdbc:postgresql://host/db"), ("dbtable", "t")];
    let options = Options::parse(given, Release::V4_2).unwrap();
    let rule: AddressRule = Arc::new(move |_| allow);
    let described = granted.describe(&rule, Free, &options).await;
    let notes = notes.lock().unwrap().clone();
    (described, notes)
}

#[tokio::test]
async fn a_lease_hears_a_failure_once_and_is_dropped_when_the_session_is_closed() {
    let script = Script {
        rows: 0,
        ends: true,
    };
    let (mut target, _seen) = server(script).await;
    target.password = Some("marker-password".to_owned());

    let (columns, notes) = described(target.clone(), true).await;
    assert_eq!(columns.unwrap()[0].name, "n");
    assert_eq!(notes, ["closed"]);

    let (refused, notes) = described(target, false).await;
    // The caller is told what the lease made of it, not the server's name.
    let text = refused.unwrap_err().to_string();
    assert!(text.contains("told by the lease"), "{text}");
    assert_eq!(notes, ["egress_refused", "closed"]);
}
