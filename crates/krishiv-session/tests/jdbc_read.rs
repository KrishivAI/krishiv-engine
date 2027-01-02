// SPDX-License-Identifier: Apache-2.0
//! What a JDBC read refuses before it dials: each case names a listener of this test as the server, and
//! the listener must see no connection.
#![cfg(all(test, feature = "postgres"))]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::io::{ErrorKind, Read};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use futures::executor::block_on;
use futures::future::Either;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::{
    AccessDecision, AccessPolicy, DataFrameReader, EngineRuntime, Principal, PrincipalKind,
    Privilege, Securable, Session,
};

const PASSWORD: &str = "hunter2-secret";

/// A server that must not be dialled.
struct Untouched(TcpListener);

impl Untouched {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        Self(listener)
    }

    fn url(&self) -> String {
        let port = self.0.local_addr().unwrap().port();
        format!("jdbc:postgresql://127.0.0.1:{port}/d?user=u&password={PASSWORD}")
    }

    /// Runs the read, which must fail without a connection and without naming the password.
    fn refuses(
        &self,
        session: &Session,
        read: impl FnOnce(DataFrameReader) -> DataFrameReader,
    ) -> KrishivError {
        let reader = session
            .read()
            .format("jdbc")
            .option("url", &self.url())
            .option("dbtable", "t");
        let df = read(reader).load(Vec::<String>::new());
        let error = block_on(df.collect()).unwrap_err();
        let dialled = self.0.accept().map(|_| ()).map_err(|e| e.kind());
        assert_eq!(dialled, Err(ErrorKind::WouldBlock), "dialled: {error}");
        assert!(!format!("{error} {error:?}").contains(PASSWORD));
        error
    }
}

fn class(error: &KrishivError) -> &'static str {
    error.error_class().name()
}

fn runtime(settings: &[(&str, &str)]) -> Arc<EngineRuntime> {
    settings
        .iter()
        .fold(EngineRuntime::builder(), |b, &(key, value)| {
            b.config(key, value)
        })
        .build()
        .unwrap()
}

fn enabled() -> Session {
    Session::builder()
        .runtime(runtime(&[("krishiv.experimental.jdbc", "true")]))
        .build()
        .unwrap()
}

#[test]
fn a_read_without_the_experimental_setting_is_refused_before_dialling() {
    let server = Untouched::new();
    let error = server.refuses(&Session::new().unwrap(), |r| r);
    assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE", "{error}");
    assert!(
        error.to_string().contains("krishiv.experimental.jdbc"),
        "{error}"
    );
}

#[test]
fn what_a_jdbc_read_does_not_do_is_refused_before_dialling() {
    let server = Untouched::new();
    let s = enabled();
    for (name, value) in [
        ("sslrootcert", "/etc/hosts"),
        ("hint", "/*+ x */"),
        ("customSchema", "a INT"),
    ] {
        let error = server.refuses(&s, |r| r.option(name, value));
        assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE", "{error}");
        assert!(error.to_string().contains(name), "{error}");
    }
    let error = server.refuses(&s, |r| {
        r.option("partitionColumn", "a")
            .option("lowerBound", "0")
            .option("upperBound", "10")
            .option("numPartitions", "2")
    });
    assert!(error.to_string().contains("partitionColumn"), "{error}");
    let error = server.refuses(&s, |r| r.option("fetchsize", "many"));
    let text = error.to_string();
    assert!(
        text.contains("\"options\"") && text.contains("many"),
        "{text}"
    );
    let error = server.refuses(&s, |r| r.schema_ddl("a INT").unwrap());
    assert!(
        error.to_string().contains("a user-specified schema"),
        "{error}"
    );
}

/// Denies reading anything, and allows the rest.
#[derive(Debug)]
struct NoSelect;

impl AccessPolicy for NoSelect {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _principal: &'a Principal,
        _securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = if privilege == Privilege::Select {
            AccessDecision::Deny {
                reason: "no reads".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

#[test]
fn a_caller_who_may_not_select_reaches_no_server() {
    let server = Untouched::new();
    let s = Session::builder()
        .runtime(runtime(&[("krishiv.experimental.jdbc", "true")]))
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(NoSelect))
        .build()
        .unwrap();
    let error = server.refuses(&s, |r| r);
    assert_eq!(class(&error), "KRISHIV_INSUFFICIENT_PERMISSIONS", "{error}");
}

#[test]
fn a_private_address_is_not_dialled_when_the_runtime_denies_them() {
    let server = Untouched::new();
    let s = Session::builder()
        .runtime(runtime(&[
            ("krishiv.experimental.jdbc", "true"),
            ("krishiv.io.egress.privateAddresses", "deny"),
        ]))
        .build()
        .unwrap();
    server.refuses(&s, |r| r);
}

#[test]
fn a_server_that_cannot_be_reached_is_named_without_the_password() {
    // Bound and dropped, so nothing listens on the port.
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let url = format!("jdbc:postgresql://127.0.0.1:{port}/d?user=u&password={PASSWORD}");
    let df = enabled()
        .read()
        .format("jdbc")
        .option("url", &url)
        .option("dbtable", "t")
        .load(Vec::<String>::new());
    let error = block_on(df.collect()).unwrap_err();
    assert_eq!(class(&error), "FAILED_JDBC.CONNECTION", "{error}");
    assert!(
        error.to_string().contains(&format!("127.0.0.1:{port}")),
        "{error}"
    );
    assert!(!format!("{error} {error:?}").contains(PASSWORD));
}

#[test]
fn the_url_key_is_read_in_any_case_and_an_unreached_host_is_passed_over() {
    let down = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let next = TcpListener::bind("127.0.0.1:0").unwrap();
    let up = next.local_addr().unwrap().port();
    // Takes the connection and hangs up: enough to see it was dialled.
    let dialled = std::thread::spawn(move || next.accept().map(drop).is_ok());
    let url = format!("jdbc:postgresql://127.0.0.1:{down},127.0.0.1:{up}/d?user=u");
    let df = enabled()
        .read()
        .format("jdbc")
        .option("URL", &url)
        .option("dbtable", "t")
        .load(Vec::<String>::new());
    block_on(df.collect()).unwrap_err();
    assert!(dialled.join().unwrap());
}

#[test]
fn dropping_the_action_closes_the_connection_being_opened() {
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = server.local_addr().unwrap().port();
    let (accepted, dialled) = futures::channel::oneshot::channel();
    // Never answers, and reads until the client hangs up.
    let closed = std::thread::spawn(move || {
        let (mut stream, _) = server.accept().unwrap();
        // Well under the client's own connect timeout.
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        accepted.send(()).unwrap();
        stream.read_to_end(&mut Vec::new()).is_ok()
    });
    let url = format!("jdbc:postgresql://127.0.0.1:{port}/d?user=u");
    let df = enabled()
        .read()
        .format("jdbc")
        .option("url", &url)
        .option("dbtable", "t")
        .load(Vec::<String>::new());
    let action = Box::pin(df.collect());
    match block_on(futures::future::select(action, dialled)) {
        Either::Left(_) => panic!("the server never answers"),
        Either::Right((_, action)) => drop(action),
    }
    assert!(closed.join().unwrap(), "the connection stayed open");
}

#[test]
fn a_refused_option_does_not_quote_a_secret_back() {
    let server = Untouched::new();
    let error = server.refuses(&enabled(), |r| {
        r.option("fetchsize", "password=marker-9431")
    });
    assert!(
        !format!("{error} {error:?}").contains("marker-9431"),
        "{error}"
    );
}

#[test]
fn another_principal_does_not_sign_in_as_the_process_user() {
    let server = Untouched::new();
    let url = server.url().replace("user=u&", "");
    let s = Session::builder()
        .runtime(runtime(&[("krishiv.experimental.jdbc", "true")]))
        .principal(Principal::new("ana", PrincipalKind::User))
        .build()
        .unwrap();
    let read = s
        .read()
        .format("jdbc")
        .option("url", &url)
        .option("dbtable", "t")
        .load(Vec::<String>::new());
    let read = block_on(read.collect()).unwrap_err();
    let write = block_on(async {
        s.sql("SELECT 1 AS a")
            .await?
            .write()
            .format("jdbc")
            .option("url", &url)
            .option("dbtable", "t")
            .save("")
            .await
    })
    .unwrap_err();
    for error in [read, write] {
        assert_eq!(
            class(&error),
            "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
            "{error}"
        );
        assert!(error.to_string().contains("\"user\""), "{error}");
    }
    let dialled = server.0.accept().map(|_| ()).map_err(|e| e.kind());
    assert_eq!(dialled, Err(ErrorKind::WouldBlock));
}
