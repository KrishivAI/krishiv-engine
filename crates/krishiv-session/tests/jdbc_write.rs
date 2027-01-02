// SPDX-License-Identifier: Apache-2.0
//! What a JDBC write refuses before it dials: each case names a listener of this test as the server, and
//! the listener must see no connection.
#![cfg(all(test, feature = "jdbc"))]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion, RowColumnPolicy};
use krishiv_session::{
    AccessDecision, AccessPolicy, DataFrameWriter, EngineRuntime, Principal, PrincipalKind,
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

    /// Runs the write, which must fail without a connection and without naming the password.
    fn refuses(
        &self,
        session: &Session,
        write: impl FnOnce(DataFrameWriter) -> DataFrameWriter,
    ) -> KrishivError {
        let df = block_on(session.sql("SELECT 1 AS a")).unwrap();
        let writer = df
            .write()
            .format("jdbc")
            .mode("append")
            .option("url", &self.url())
            .option("dbtable", "t");
        let error = block_on(write(writer).save("")).unwrap_err();
        self.check(&error);
        error
    }

    fn check(&self, error: &KrishivError) {
        let dialled = self.0.accept().map(|_| ()).map_err(|e| e.kind());
        assert_eq!(dialled, Err(ErrorKind::WouldBlock), "dialled: {error}");
        assert!(!format!("{error} {error:?}").contains(PASSWORD));
    }
}

fn class(error: &KrishivError) -> &'static str {
    error.error_class().name()
}

#[test]
fn what_a_jdbc_write_does_not_do_is_refused_before_dialling() {
    let server = Untouched::new();
    let s = Session::new().unwrap();
    let unsupported = "KRISHIV_UNSUPPORTED_FEATURE";
    let error = server.refuses(&s, |w| w.partition_by(["a"]));
    assert_eq!(class(&error), unsupported, "{error}");
    assert!(error.to_string().contains("partitionBy"), "{error}");
    let error = server.refuses(&s, |w| {
        w.option("sslmode", "verify-full")
            .option("sslrootcert", "/etc/hosts")
    });
    assert_eq!(class(&error), unsupported, "{error}");
    assert!(error.to_string().contains("sslrootcert"), "{error}");
    // Spark writes to Oracle; Krishiv has no writer for it.
    let other = format!("jdbc:oracle:thin:scott/{PASSWORD}@//h/d");
    let error = server.refuses(&s, |w| w.option("url", &other));
    assert_eq!(class(&error), unsupported, "{error}");
    let other = format!("jdbc:none://h/d?password={PASSWORD}");
    let error = server.refuses(&s, |w| w.option("url", &other));
    // As in Spark, where no registered driver takes the URL.
    assert_eq!(
        class(&error),
        "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
        "{error}"
    );
    assert!(error.to_string().contains("No suitable driver"), "{error}");
}

/// Each URL is read by its own database's rules, which name what they refuse.
#[test]
fn mysql_and_sql_server_urls_are_read_by_their_own_rules() {
    let server = Untouched::new();
    let s = Session::new().unwrap();
    let port = server.0.local_addr().unwrap().port();
    for (url, named) in [
        (
            format!("jdbc:mysql://127.0.0.1:{port},127.0.0.1/d?user=u&password={PASSWORD}"),
            "MySQL URL with a list of hosts",
        ),
        (
            format!("jdbc:sqlserver://127.0.0.1\\one;user=u;password={PASSWORD}"),
            "SQL Server instance name",
        ),
        (
            format!("jdbc:sqlserver://127.0.0.1:{port};user=u;password={PASSWORD};encrypt=strict"),
            "encrypt",
        ),
    ] {
        let error = server.refuses(&s, |w| w.option("url", &url));
        assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE", "{error}");
        assert!(error.to_string().contains(named), "{error}");
    }
}

/// A key promises that a second run writes nothing, which one transaction per partition cannot keep.
#[test]
fn a_keyed_write_is_refused_before_dialling() {
    let server = Untouched::new();
    let s = Session::new().unwrap();
    let error = server.refuses(&s, |w| w.option("krishiv.write.idempotencyKey", "load-1"));
    assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE", "{error}");
    assert!(error.to_string().contains("idempotency key"), "{error}");
    block_on(s.sql("SET krishiv.write.idempotencyKey=load-1")).unwrap();
    let error = server.refuses(&s, |w| w);
    assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE", "{error}");
    assert!(error.to_string().contains("idempotency key"), "{error}");
}

#[test]
fn a_bad_option_is_refused_before_dialling() {
    let server = Untouched::new();
    let s = Session::new().unwrap();
    let error = server.refuses(&s, |w| w.option("numPartitions", "0"));
    assert!(error.to_string().contains("numPartitions"), "{error}");
    let error = server.refuses(&s, |w| w.option("isolationLevel", "SOMETIMES"));
    assert!(error.to_string().contains("SOMETIMES"), "{error}");
}

#[test]
fn a_jdbc_table_is_not_a_catalog_table() {
    let server = Untouched::new();
    let s = Session::new().unwrap();
    let df = block_on(s.sql("SELECT 1 AS a")).unwrap();
    let writer = df.write().format("jdbc").option("url", &server.url());
    let error = block_on(writer.save_as_table("t")).unwrap_err();
    server.check(&error);
    assert_eq!(class(&error), "DATA_SOURCE_NOT_FOUND", "{error}");
    for (what, columns) in [("TABLE", " (a INT)"), ("TEMPORARY VIEW", "")] {
        let url = server.url();
        let sql =
            format!("CREATE {what} t2{columns} USING jdbc OPTIONS (url '{url}', dbtable 't2')");
        let run = async { s.sql(&sql).await?.collect().await };
        let error = block_on(run).unwrap_err();
        server.check(&error);
        assert_eq!(class(&error), "DATA_SOURCE_NOT_FOUND", "{what}: {error}");
    }
}

/// Refuses `denied` on every path and allows the rest.
struct Without(Privilege);

impl AccessPolicy for Without {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = if matches!(securable, Securable::Path(_)) && privilege == self.0 {
            AccessDecision::Deny {
                reason: "no writes".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

#[test]
fn a_caller_without_either_right_reaches_no_server() {
    let server = Untouched::new();
    for denied in [Privilege::Modify, Privilege::Create] {
        let s = Session::builder()
            .principal(Principal::new("ana", PrincipalKind::User))
            .access_policy(Arc::new(Without(denied)))
            .build()
            .unwrap();
        let error = server.refuses(&s, |w| w);
        assert_eq!(class(&error), "KRISHIV_INSUFFICIENT_PERMISSIONS", "{error}");
    }
}

#[test]
fn a_private_address_is_not_dialled_when_the_runtime_denies_them() {
    let server = Untouched::new();
    let runtime = EngineRuntime::builder()
        .config("krishiv.io.egress.privateAddresses", "deny")
        .build()
        .unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    server.refuses(&s, |w| w);
    let port = server.0.local_addr().unwrap().port();
    for (url, shown) in [
        (
            format!("jdbc:mysql://127.0.0.1:{port}/d?user=u&password={PASSWORD}"),
            format!("mysql://127.0.0.1:{port}/d"),
        ),
        (
            format!("jdbc:sqlserver://127.0.0.1:{port};user=u;password={PASSWORD}"),
            format!("sqlserver://127.0.0.1:{port}/"),
        ),
    ] {
        let error = server.refuses(&s, |w| w.option("url", &url));
        let expected = format!(
            "[FAILED_JDBC.CONNECTION] Failed JDBC {shown} on the operation: \
             Couldn't connect to the database SQLSTATE: HV000"
        );
        assert_eq!(error.to_string(), expected);
    }
}

/// Every privilege allowed; a table is read through the filter `a > 1`.
struct Filtered;

impl AccessPolicy for Filtered {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let read = privilege == Privilege::Select && matches!(securable, Securable::Table(_));
        let decision = if read {
            AccessDecision::AllowWith(RowColumnPolicy {
                row_filter: Some(
                    krishiv_sql::parse_and_lower_named_expression(
                        "a > 1",
                        &krishiv_sql::ParserOptions::default(),
                        krishiv_plan::SourceId(0),
                    )
                    .unwrap(),
                ),
                column_masks: BTreeMap::new(),
            })
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// A write of a table read through a row filter is refused like every other write of one.
#[test]
fn a_write_of_a_filtered_table_is_refused_before_dialling() {
    let server = Untouched::new();
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(Filtered))
        .build()
        .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    s.register_batches("t", schema, Vec::new()).unwrap();
    let df = block_on(s.sql("SELECT a FROM t")).unwrap();
    let writer = df
        .write()
        .format("jdbc")
        .mode("append")
        .option("url", &server.url())
        .option("dbtable", "t");
    let error = block_on(writer.save("")).unwrap_err();
    server.check(&error);
    assert_eq!(class(&error), "KRISHIV_INSUFFICIENT_PERMISSIONS", "{error}");
    assert!(error.to_string().contains("filtered_read"), "{error}");
}

/// The first read of the table `t` is allowed as it is, each later one goes through [`Filtered`],
/// all under one version.
struct FilteredAfterOne(AtomicBool);

impl AccessPolicy for FilteredAfterOne {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let read = privilege == Privilege::Select
            && matches!(securable, Securable::Table(t) if t.name == "t");
        if read && self.0.swap(true, Ordering::SeqCst) {
            return Filtered.check(principal, securable, privilege);
        }
        Box::pin(std::future::ready(Ok(AccessDecision::Allow)))
    }
}

/// The write analyzes its query again for the rows it sends: that analysis is checked too.
#[test]
fn a_jdbc_write_checks_the_analysis_it_runs() {
    let server = Untouched::new();
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(FilteredAfterOne(AtomicBool::new(false))))
        .build()
        .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    s.register_batches("t", schema, Vec::new()).unwrap();
    let df = block_on(s.sql("SELECT a FROM t")).unwrap();
    let writer = df
        .write()
        .format("jdbc")
        .mode("append")
        .option("url", &server.url())
        .option("dbtable", "t")
        .option("connectTimeout", "2");
    let error = block_on(writer.save("")).unwrap_err();
    server.check(&error);
    assert_eq!(class(&error), "KRISHIV_INSUFFICIENT_PERMISSIONS", "{error}");
    assert!(error.to_string().contains("filtered_read"), "{error}");
}
