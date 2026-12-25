// SPDX-License-Identifier: Apache-2.0
//! The audit event of a refusal ([`super::log_denial`]).

use std::sync::{Arc, Mutex};

use krishiv_sql::StatementClass;

use crate::events::{AuditEventKind, EngineEvent, EventSink};

#[derive(Default)]
struct Collect(Mutex<Vec<AuditEventKind>>);

impl EventSink for Collect {
    fn name(&self) -> &str {
        "c"
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        for e in batch {
            if let EngineEvent::Audit(a) = &**e {
                self.0.lock().unwrap().push(a.kind.clone());
            }
        }
    }
}

#[test]
fn a_check_that_fails_closed_names_its_error_class() {
    // Review finding 4: a refusal that names no securable still says what it was.
    let sink = Arc::new(Collect::default());
    let rt = crate::EngineRuntime::builder()
        .event_sink(Arc::clone(&sink) as Arc<dyn EventSink>)
        .build()
        .unwrap();
    let s = crate::Session::builder()
        .runtime(Arc::clone(&rt))
        .build()
        .unwrap();
    let e = super::lexical_dir(std::path::Path::new("relative/dir")).unwrap_err();
    super::log_denial(&s.state, StatementClass::Write, &e);
    rt.events().shutdown(std::time::Duration::from_secs(5));
    let seen = sink.0.lock().unwrap().clone();
    let [
        AuditEventKind::AccessDenied {
            securable,
            privilege,
            error_class,
            ..
        },
    ] = seen.as_slice()
    else {
        panic!("{seen:?}");
    };
    assert_eq!(
        (securable.as_str(), privilege.as_str(), error_class.as_str()),
        ("", "", "KRISHIV_UNSUPPORTED_FEATURE")
    );
}
