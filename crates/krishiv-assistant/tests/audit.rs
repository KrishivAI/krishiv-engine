// SPDX-License-Identifier: Apache-2.0
//! Each statement the tools or the user's grants refuse leaves one audit record
//! (`krishiv::audit`), and a text that is no statement leaves none (ADR 0071 point 3). The
//! subscriber is process-wide, so this file has one test.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use krishiv_assistant::ReadTools;
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{AccessPolicy, AllowAll, Principal, PrincipalKind, Session};
use serde_json::json;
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

#[tokio::test]
async fn each_refused_statement_leaves_one_audit_record() {
    tracing::subscriber::set_global_default(Capture).unwrap();
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(AllowAll))
        .build()
        .unwrap();
    let t = ReadTools::new(&s).unwrap();
    for (sql, records) in [
        ("CREATE TABLE x (a INT)", 1),
        ("SET a = b", 1),
        ("EXECUTE IMMEDIATE 'SELECT 1'", 1),
        ("SHOW TBLPROPERTIES x", 1),
        ("EXPLAIN ANALYZE SHOW TABLES", 1),
        ("SELEC 1", 0),
        ("SELECT 1", 0),
    ] {
        RECORDS.lock().unwrap().clear();
        let args = json!({"sql": sql});
        let answer = t.call("run_query", args.as_object().unwrap()).await;
        assert_eq!(answer.is_ok(), sql == "SELECT 1", "{sql}: {answer:?}");
        let seen = RECORDS.lock().unwrap().clone();
        assert_eq!(seen.len(), records, "{sql}: {seen:?}");
        assert!(seen.iter().all(|r| r.contains("ana")), "{seen:?}");
    }
    // A statement `explain` cannot take is refused with a record as well.
    RECORDS.lock().unwrap().clear();
    let args = json!({"sql": "DELETE FROM x"});
    let answer = t.call("explain", args.as_object().unwrap()).await;
    assert!(answer.is_err(), "{answer:?}");
    assert_eq!(RECORDS.lock().unwrap().len(), 1);

    // The access policy records its own denial, and the tools add none.
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    let policy = GrantsPolicy::new(grants, Arc::new(AllowAll) as Arc<dyn AccessPolicy>, false);
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(policy))
        .build()
        .unwrap();
    let t = ReadTools::new(&s).unwrap();
    for tool in ["run_query", "explain"] {
        RECORDS.lock().unwrap().clear();
        let args = json!({"sql": "SELECT * FROM hidden"});
        let answer = t.call(tool, args.as_object().unwrap()).await;
        assert!(answer.is_err(), "{tool}: {answer:?}");
        let seen = RECORDS.lock().unwrap().clone();
        assert_eq!(seen.len(), 1, "{tool}: {seen:?}");
    }
}
