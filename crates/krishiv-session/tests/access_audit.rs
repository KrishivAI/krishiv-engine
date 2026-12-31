// SPDX-License-Identifier: Apache-2.0
//! Every denial leaves one structured audit record (`krishiv::audit`):
//! principal, the class of what was denied and the denial, never the
//! policy's reason. The subscriber is process-wide, so each test reads only
//! the records of its own principal.
#![cfg(test)]

use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{AccessPolicy, DenyAll, EngineRuntime, Principal, PrincipalKind, Session};
use tracing::field::{Field as TraceField, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

static RECORDS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Keeps the `krishiv::audit` events as `field=value` lines.
struct Capture;

struct Fields(String);

impl Visit for Fields {
    fn record_debug(&mut self, field: &TraceField, value: &dyn std::fmt::Debug) {
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }

    fn record_str(&mut self, field: &TraceField, value: &str) {
        let _ = write!(self.0, "{}={value} ", field.name());
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        if event.metadata().target() == "krishiv::audit" {
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            RECORDS.lock().unwrap().push(fields.0);
        }
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

#[test]
fn each_denial_leaves_one_audit_record() {
    let _ = tracing::subscriber::set_global_default(Capture);
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(DenyAll))
        .build()
        .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .unwrap();
    s.register_batches("t", schema, vec![batch]).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("o");

    // The subscriber is process-wide and `cargo test` runs this file's tests in one process, so the
    // other test's records (principal `vee`) may be in the list: take only this principal's.
    let take = || {
        let mut all = RECORDS.lock().unwrap();
        let (own, rest) = std::mem::take(&mut *all)
            .into_iter()
            .partition(|r: &String| r.contains("principal=ana "));
        *all = rest;
        own
    };
    block_on(s.sql("SELECT * FROM t")).unwrap_err();
    let read = take();
    block_on(s.sql("DROP TABLE t")).unwrap_err();
    let drop = take();
    block_on(s.table("t").collect()).unwrap_err();
    let frame = take();
    let df = block_on(s.sql("SELECT 1 AS a")).unwrap();
    block_on(df.write().parquet(out.to_str().unwrap())).unwrap_err();
    let write = take();
    block_on(s.sql("DROP TABLE IDENTIFIER('a' || 'b')")).unwrap_err();
    let unplaceable = take();
    block_on(s.sql("SET a = b")).unwrap();
    assert!(
        take().is_empty(),
        "allowed statements leave no audit record"
    );

    // A name computed by `IDENTIFIER(...)` is recorded as the name it gives.
    assert_eq!(unplaceable.len(), 1, "{unplaceable:?}");
    assert!(
        unplaceable[0].contains("error_class=KRISHIV_INSUFFICIENT_PERMISSIONS"),
        "{unplaceable:?}"
    );
    assert!(
        unplaceable[0].contains("statement_class=DDL") && unplaceable[0].contains("`ab`"),
        "{unplaceable:?}"
    );

    for (records, class, privilege) in [
        (read, "READ", "SELECT"),
        (drop, "DDL", "DROP"),
        (frame, "READ", "SELECT"),
        (write, "WRITE", "MODIFY"),
    ] {
        assert_eq!(records.len(), 1, "{records:?}");
        let r = &records[0];
        assert!(r.contains("principal=ana"), "{r}");
        assert!(r.contains(&format!("statement_class={class}")), "{r}");
        assert!(
            r.contains("error_class=KRISHIV_INSUFFICIENT_PERMISSIONS"),
            "{r}"
        );
        assert!(r.contains(privilege), "{r}");
        assert!(
            !r.contains("deny-all"),
            "the policy's reason stays out: {r}"
        );
        assert!(
            !r.contains("client_user_id_unverified"),
            "no client id reported, none recorded: {r}"
        );
    }

    // ADR 0046 §5: a client's own `user_id` is recorded beside the principal, marked
    // unverified (review N6).
    s.set_client_info(
        krishiv_session::Transport::Connect,
        None,
        Some("dana"),
        None,
    );
    block_on(s.sql("SELECT * FROM t")).unwrap_err();
    let records = take();
    assert_eq!(records.len(), 1, "{records:?}");
    assert!(records[0].contains("principal=ana "), "{}", records[0]);
    assert!(
        records[0].contains("client_user_id_unverified=dana "),
        "{}",
        records[0]
    );
}

/// `Browse` only: a viewer.
struct BrowseOnly;

impl krishiv_session::AccessPolicy for BrowseOnly {
    fn version(&self) -> krishiv_plan::analyzer::PolicyVersion {
        krishiv_plan::analyzer::PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a krishiv_session::Principal,
        _: &'a krishiv_session::Securable,
        privilege: krishiv_session::Privilege,
    ) -> krishiv_plan::analyzer::BoxFuture<
        'a,
        Result<krishiv_session::AccessDecision, krishiv_common::error::KrishivError>,
    > {
        Box::pin(std::future::ready(Ok(
            if privilege == krishiv_session::Privilege::Browse {
                krishiv_session::AccessDecision::Allow
            } else {
                krishiv_session::AccessDecision::Deny {
                    reason: "viewer".to_owned(),
                }
            },
        )))
    }
}

/// P3 PR-14d: the `Select` trial of a viewer's explain is an answer, not a refusal: no record.
/// A refusal the viewer is shown (`cost`) is one.
#[test]
fn a_withheld_explain_leaves_no_audit_record() {
    let _ = tracing::subscriber::set_global_default(Capture);
    let s = Session::builder()
        .principal(Principal::new("vee", PrincipalKind::User))
        .access_policy(Arc::new(BrowseOnly))
        .build()
        .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    s.register_batches("t", schema, vec![]).unwrap();
    let vee = || -> Vec<String> {
        RECORDS
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.contains("principal=vee"))
            .cloned()
            .collect()
    };
    let text = block_on(
        s.table("t")
            .explain_for_metadata(krishiv_session::ExplainMode::Simple),
    )
    .unwrap();
    assert!(text.contains("Statistics withheld"), "{text}");
    assert!(vee().is_empty(), "{:?}", vee());
    block_on(
        s.table("t")
            .explain_for_metadata(krishiv_session::ExplainMode::Cost),
    )
    .unwrap_err();
    assert_eq!(vee().len(), 1, "{:?}", vee());
}

/// The record of a read refused inside `EXPLAIN` is the read-only copy's alone: a read-only session that
/// is no copy leaves none, as before. The `SELECT` leaves one in both.
#[test]
fn a_withheld_explain_of_a_read_only_session_leaves_no_audit_record() {
    let _ = tracing::subscriber::set_global_default(Capture);
    let base = Session::new().unwrap();
    let s = base.new_read_only_session_as_with_profile(
        Principal::new("ivo", PrincipalKind::User),
        Arc::new(BrowseOnly),
        base.spark_profile(),
    );
    let copy = s.clone_read_only().unwrap();
    let records = |s: &Session, sql: &str| {
        let shown = block_on(async { s.sql(sql).await?.collect().await });
        assert_eq!(
            shown.is_ok(),
            sql.starts_with("EXPLAIN"),
            "{sql}: {shown:?}"
        );
        let mut all = RECORDS.lock().unwrap();
        let (own, rest) = std::mem::take(&mut *all)
            .into_iter()
            .partition::<Vec<String>, _>(|r| r.contains("principal=ivo "));
        *all = rest;
        own.len()
    };
    let query = "SELECT * FROM system.memory";
    let explain = format!("EXPLAIN {query}");
    assert_eq!((records(&s, query), records(&s, &explain)), (1, 0));
    assert_eq!((records(&copy, query), records(&copy, &explain)), (1, 1));
}

/// ON-E1: every refusal the read-only rule makes itself, before any policy is asked (a statement
/// class, a setting through SQL or `conf()`, a temporary view, a drop through the catalog API),
/// leaves one `krishiv::audit` record with provider `read_only`.
#[test]
fn each_read_only_refusal_leaves_one_audit_record() {
    let _ = tracing::subscriber::set_global_default(Capture);
    let base = Session::new().unwrap();
    let s = base.new_read_only_session_as_with_profile(
        Principal::new("rho", PrincipalKind::User),
        Arc::new(krishiv_session::AllowAll),
        base.spark_profile(),
    );
    let take = || {
        let mut all = RECORDS.lock().unwrap();
        let (own, rest) = std::mem::take(&mut *all)
            .into_iter()
            .partition(|r: &String| r.contains("principal=rho "));
        *all = rest;
        own
    };
    let df = block_on(s.sql("SELECT 1 AS a")).unwrap();
    assert!(take().is_empty(), "a read leaves no audit record");
    let check = |what: &str, class: &str, refused: Option<krishiv_common::error::KrishivError>| {
        let e = refused.unwrap_or_else(|| panic!("{what} was not refused"));
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
            "{what}"
        );
        let records = take();
        assert_eq!(records.len(), 1, "{what}: {records:?}");
        let r = &records[0];
        assert!(
            r.contains(&format!("statement_class={class}")),
            "{what}: {r}"
        );
        assert!(
            r.contains("error_class=KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
            "{what}: {r}"
        );
        assert!(r.contains("provider=read_only"), "{what}: {r}");
    };
    check(
        "DROP TABLE",
        "DDL",
        block_on(s.sql("DROP TABLE IF EXISTS t")).err(),
    );
    check("SET", "SESSION", block_on(s.sql("SET a = b")).err());
    check("conf().set", "SESSION", s.conf().set("a", "b").err());
    check("conf().unset", "SESSION", s.conf().unset("a").err());
    check(
        "temp view",
        "SESSION",
        block_on(df.create_temp_view("v")).err(),
    );
    check(
        "drop_global_temp_view",
        "DDL",
        block_on(s.catalog().drop_global_temp_view("g")).err(),
    );
    check(
        "authorize_set_key",
        "SESSION",
        block_on(s.authorize_set_key("a")).err(),
    );
    check("register_udf", "SESSION", s.register_udf(One).err());
    check("register_udaf", "SESSION", s.register_udaf(Count).err());
    check(
        "register_python_udtf",
        "SESSION",
        s.register_python_udtf(krishiv_session::PythonUdtfDef {
            name: "t".to_owned(),
            eval_type: krishiv_plan::PythonEvalType::TableUdf,
            return_type: None,
            deterministic: false,
        })
        .err(),
    );
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    check(
        "register_batches",
        "SESSION",
        s.register_batches("mem", Arc::clone(&schema), Vec::new())
            .err(),
    );
    let source: krishiv_session::BatchSource = Arc::new(|| Ok(Vec::new()));
    check(
        "register_batch_source",
        "SESSION",
        s.register_batch_source("src", "test", schema, source).err(),
    );
    // A temporary view's drop has no error to give: it answers `false`, audited.
    assert!(!s.drop_temp_view("v"));
    let records = take();
    assert_eq!(records.len(), 1, "drop_temp_view: {records:?}");
    assert!(records[0].contains("provider=read_only"), "{records:?}");
}

/// A refusal on a session's read-only copy is audited as the user's own, and the copy's reads are not.
#[test]
fn a_refusal_on_a_read_only_copy_is_audited_under_the_users_name() {
    let _ = tracing::subscriber::set_global_default(Capture);
    let s = Session::builder()
        .principal(Principal::new("cleo", PrincipalKind::User))
        .build()
        .unwrap();
    let take = || {
        let mut all = RECORDS.lock().unwrap();
        let (own, rest) = std::mem::take(&mut *all)
            .into_iter()
            .partition(|r: &String| r.contains("principal=cleo "));
        *all = rest;
        own
    };
    let copy = s.clone_read_only().unwrap();
    block_on(copy.sql("SELECT 1 AS a")).unwrap();
    assert!(take().is_empty(), "a read leaves no audit record");
    block_on(copy.sql("DROP TABLE IF EXISTS t")).unwrap_err();
    let records = take();
    assert_eq!(records.len(), 1, "{records:?}");
    assert!(
        records[0].contains("error_class=KRISHIV_MCP_STATEMENT_NOT_ALLOWED")
            && records[0].contains("provider=read_only"),
        "{records:?}"
    );
}

/// What `EXPLAIN` refuses on a read-only copy leaves one record, as the same `SELECT` does: a path,
/// a table with no grant, a table whose plan alone may be seen, and the query history (ADR 0071 point 3).
#[test]
fn a_refusal_inside_explain_on_a_read_only_copy_leaves_one_audit_record() {
    let _ = tracing::subscriber::set_global_default(Capture);
    let copy_of = |name: &str, policy: Arc<dyn krishiv_session::AccessPolicy>| {
        let s = Session::builder()
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(policy)
            .build()
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        s.register_batches("t", schema, vec![]).unwrap();
        s.clone_read_only().unwrap()
    };
    let path = "SELECT * FROM parquet.`/no/such/file.parquet`";
    for (name, policy, query) in [
        (
            "asha",
            Arc::new(krishiv_session::AllowAll) as Arc<dyn krishiv_session::AccessPolicy>,
            path,
        ),
        ("noor", Arc::new(DenyAll), "SELECT a FROM t"),
        ("wren", Arc::new(BrowseOnly), "SELECT a FROM t"),
        (
            "zita",
            Arc::new(krishiv_session::AllowAll),
            "SELECT query_text FROM system.queries",
        ),
    ] {
        let copy = copy_of(name, policy);
        let take = || {
            let mut all = RECORDS.lock().unwrap();
            let (own, rest) = std::mem::take(&mut *all)
                .into_iter()
                .partition(|r: &String| r.contains(&format!("principal={name} ")));
            *all = rest;
            own
        };
        for explain in [
            "",
            "EXPLAIN",
            "EXPLAIN EXTENDED",
            "EXPLAIN FORMATTED",
            "EXPLAIN COST",
            "EXPLAIN FORMAT JSON",
        ] {
            let sql = format!("{explain} {query}");
            // Refused as an error or as the answer's text; the record is what is checked.
            let _ = block_on(async { copy.sql(&sql).await?.collect().await });
            let records = take();
            assert_eq!(records.len(), 1, "{name}: {sql}: {records:?}");
            assert!(
                records[0].contains("statement_class=READ"),
                "{name}: {sql}: {records:?}"
            );
        }
        let allowed = block_on(async { copy.sql("EXPLAIN SELECT 1 AS a").await?.collect().await });
        allowed.unwrap();
        assert!(take().is_empty(), "{name}: an allowed explain leaves none");
    }
}

/// A query with a column that does not exist leaves as many records under `EXPLAIN` as run by itself.
#[test]
fn explain_of_a_bad_column_on_a_read_only_copy_leaves_the_records_the_query_leaves() {
    let _ = tracing::subscriber::set_global_default(Capture);
    let s = Session::builder()
        .principal(Principal::new("odile", PrincipalKind::User))
        .access_policy(Arc::new(BrowseOnly))
        .build()
        .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    s.register_batches("t", schema, vec![]).unwrap();
    let copy = s.clone_read_only().unwrap();
    let count = |sql: &str| {
        let _ = block_on(async { copy.sql(sql).await?.collect().await });
        let mut all = RECORDS.lock().unwrap();
        let (own, rest): (Vec<String>, Vec<String>) = std::mem::take(&mut *all)
            .into_iter()
            .partition(|r| r.contains("principal=odile "));
        *all = rest;
        own.len()
    };
    let query = "SELECT nosuch FROM t";
    let alone = count(query);
    for explain in ["EXPLAIN", "EXPLAIN EXTENDED", "EXPLAIN FORMATTED"] {
        assert_eq!(count(&format!("{explain} {query}")), alone, "{explain}");
    }
}

/// `EXPLAIN` of a definer view whose definer lost its grant leaves the record the `SELECT` leaves, with
/// the definer and the table; the reader is shown neither.
#[test]
fn explain_of_a_definer_view_on_a_read_only_copy_leaves_the_whole_record() {
    let _ = tracing::subscriber::set_global_default(Capture);
    let dir = tempfile::tempdir().unwrap();
    let rt = EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    let session = |name: &str, admin: bool| {
        let inner: Arc<dyn AccessPolicy> = Arc::new(krishiv_session::AllowAll);
        let policy = Arc::new(GrantsPolicy::new(Arc::clone(&grants), inner, admin));
        Session::builder()
            .runtime(Arc::clone(&rt))
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .grants(policy)
            .build()
            .unwrap()
    };
    let run = |s: &Session, sql: &str| block_on(async { s.sql(sql).await?.collect().await });
    let (root, omar, lena) = (
        session("root", true),
        session("omar", false),
        session("lena", false),
    );
    for (s, sql) in [
        (&root, "CREATE NAMESPACE d"),
        (&root, "CREATE TABLE d.hidden (a INT) USING parquet"),
        (&root, "GRANT CREATE ON SCHEMA d TO user:omar"),
        (&root, "GRANT SELECT ON TABLE d.hidden TO user:omar"),
        (&root, "GRANT BROWSE ON TABLE d.hidden TO user:omar"),
        (&root, "GRANT SELECT ON TABLE d.hidden TO user:lena"),
        (
            &omar,
            "CREATE VIEW d.dv SQL SECURITY DEFINER AS SELECT a FROM d.hidden",
        ),
        (&omar, "GRANT SELECT ON VIEW d.dv TO user:lena"),
        (&root, "REVOKE SELECT ON TABLE d.hidden FROM user:omar"),
    ] {
        run(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let copy = lena.clone_read_only().unwrap();
    let records = |sql: &str| {
        let shown = match run(&copy, sql) {
            Ok(out) => format!("{out:?}"),
            Err(e) => e.to_string(),
        };
        assert!(!shown.contains("omar"), "{sql}: {shown}");
        let mut all = RECORDS.lock().unwrap();
        let (own, rest) = std::mem::take(&mut *all)
            .into_iter()
            .partition::<Vec<String>, _>(|r| r.contains("principal=lena "));
        *all = rest;
        own
    };
    let select = records("SELECT a FROM d.dv");
    assert_eq!(select.len(), 1, "{select:?}");
    assert!(select[0].contains("hidden"), "{select:?}");
    for explain in ["EXPLAIN", "EXPLAIN EXTENDED", "EXPLAIN FORMAT JSON"] {
        let sql = format!("{explain} SELECT a FROM d.dv");
        assert_eq!(records(&sql), select, "{sql}");
    }
}

/// A scalar UDF the read-only session must refuse to register.
#[derive(Debug)]
struct One;

impl krishiv_session::ScalarUdf for One {
    fn name(&self) -> &str {
        "one"
    }
    fn version(&self) -> u32 {
        1
    }
    fn signature(&self) -> &krishiv_session::Signature {
        static SIG: std::sync::OnceLock<krishiv_session::Signature> = std::sync::OnceLock::new();
        SIG.get_or_init(|| krishiv_session::Signature::Exact(Vec::new()))
    }
    fn return_field(
        &self,
        _: &[krishiv_session::ArgField],
    ) -> Result<krishiv_session::ReturnField, krishiv_session::UdfError> {
        Err(krishiv_session::UdfError::new("never called"))
    }
    fn invoke(
        &self,
        _: &[krishiv_session::UdfArg<'_>],
        _: usize,
        _: &krishiv_session::InvokeContext,
    ) -> Result<arrow_array::ArrayRef, krishiv_session::UdfError> {
        Err(krishiv_session::UdfError::new("never called"))
    }
}

/// An aggregate UDF the read-only session must refuse to register (never run).
#[derive(Debug)]
struct Count;

impl krishiv_session::AggregateUdf for Count {
    fn name(&self) -> &str {
        "count_udaf"
    }
    fn version(&self) -> u32 {
        1
    }
    fn signature(&self) -> &krishiv_session::Signature {
        static SIG: std::sync::OnceLock<krishiv_session::Signature> = std::sync::OnceLock::new();
        SIG.get_or_init(|| krishiv_session::Signature::Exact(Vec::new()))
    }
    fn return_field(
        &self,
        _: &[krishiv_session::ArgField],
    ) -> Result<krishiv_session::ReturnField, krishiv_session::UdfError> {
        Err(krishiv_session::UdfError::new("never called"))
    }
    fn state_fields(
        &self,
        _: &[krishiv_session::ArgField],
    ) -> Result<Vec<krishiv_session::StateField>, krishiv_session::UdfError> {
        Err(krishiv_session::UdfError::new("never called"))
    }
    fn accumulator(
        &self,
        _: &[krishiv_session::ArgField],
        _: &krishiv_session::InvokeContext,
    ) -> Result<Box<dyn krishiv_session::GroupsAccumulator>, krishiv_session::UdfError> {
        Err(krishiv_session::UdfError::new("never called"))
    }
}

/// A local read refused after the policy allowed its path as written (a link that leaves the
/// allowed roots) is denied as the policy denies, and leaves one record: met by a listing or by
/// the scan of a frame already analysed.
#[cfg(unix)]
#[test]
fn a_read_refused_by_the_store_leaves_one_audit_record() {
    let _ = tracing::subscriber::set_global_default(Capture);
    let tmp = tempfile::tempdir().unwrap();
    let (allowed, outside) = (tmp.path().join("allowed"), tmp.path().join("outside"));
    std::fs::create_dir_all(allowed.join("t")).unwrap();
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(allowed.join("t/a.csv"), "1\n").unwrap();
    std::fs::write(outside.join("a.csv"), "2\n").unwrap();
    let s = Session::builder()
        .config("krishiv.io.local.allowedRoots", allowed.to_str().unwrap())
        .principal(Principal::new("lin", PrincipalKind::User))
        .build()
        .unwrap();
    let take = || {
        let mut all = RECORDS.lock().unwrap();
        let (own, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut *all)
            .into_iter()
            .partition(|r: &String| r.contains("principal=lin "));
        *all = rest;
        own
    };
    let read = format!("SELECT * FROM csv.`{}`", allowed.join("t").display());
    let df = block_on(s.sql(&read)).unwrap();
    assert!(take().is_empty());

    std::fs::remove_file(allowed.join("t/a.csv")).unwrap();
    std::os::unix::fs::symlink(outside.join("a.csv"), allowed.join("t/a.csv")).unwrap();
    let scanned = block_on(df.collect()).unwrap_err();
    let by_scan = take();
    let listed = block_on(async { s.sql(&read).await?.collect().await }).unwrap_err();
    let by_listing = take();
    for (e, records) in [(scanned, by_scan), (listed, by_listing)] {
        assert_eq!(e.sql_state(), Some("42501"), "{e}");
        assert_eq!(records.len(), 1, "{e}: {records:?}");
        let r = &records[0];
        assert!(r.contains("statement_class=READ"), "{r}");
        assert!(r.contains("SELECT") && r.contains("path 'file:/"), "{r}");
        assert!(!r.contains("outside"), "the link's target stays out: {r}");
    }
}

/// A session limited to built-in functions: `EXPLAIN` analyzes twice, first as a trial, and still
/// leaves one record.
#[test]
fn each_refused_user_function_leaves_one_audit_record() {
    let _ = tracing::subscriber::set_global_default(Capture);
    let dir = tempfile::tempdir().unwrap();
    let rt = krishiv_session::EngineRuntime::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    let base = Session::builder().runtime(rt).build().unwrap();
    let run = |s: &Session, sql: &str| block_on(async { s.sql(sql).await?.collect().await });
    run(&base, "CREATE FUNCTION g(x INT) RETURNS INT RETURN x").unwrap();
    let s = base.new_built_ins_only_session_as_with_profile(
        Principal::new("nia", PrincipalKind::User),
        Arc::new(krishiv_session::AllowAll),
        base.spark_profile(),
    );
    for sql in ["SELECT g(1)", "EXPLAIN SELECT g(1)"] {
        let e = run(&s, sql).expect_err(sql);
        let class = e.error_class().name();
        assert_eq!(class, "KRISHIV_MCP_STATEMENT_NOT_ALLOWED", "{sql}: {e}");
        let mut all = RECORDS.lock().unwrap();
        let (own, rest): (Vec<_>, Vec<_>) = (std::mem::take(&mut *all).into_iter())
            .partition(|r: &String| r.contains("principal=nia "));
        *all = rest;
        assert_eq!(own.len(), 1, "{sql}: {own:?}");
    }
}
