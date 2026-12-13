// SPDX-License-Identifier: Apache-2.0
//! `system.streams` (P4-T057a): the rows the streaming runtime reports to the runtime's registry,
//! the own-rows rule and the NULL of a metric not measured yet.
#![cfg(test)]

use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray, StringViewArray};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::{
    AccessDecision, AccessPolicy, EngineRuntime, Principal, PrincipalKind, Privilege, Securable,
    Session, StreamInfo,
};

/// Allows everything except `MONITOR` on `system`, which only `admin` holds.
struct MonitorForAdmin;

impl AccessPolicy for MonitorForAdmin {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = match (securable, privilege) {
            (Securable::System(_), Privilege::Monitor) if principal.name != "admin" => {
                AccessDecision::Deny {
                    reason: "monitor".to_owned(),
                }
            }
            _ => AccessDecision::Allow,
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

fn session_of(rt: &Arc<EngineRuntime>, who: &str) -> Session {
    Session::builder()
        .runtime(Arc::clone(rt))
        .principal(Principal::new(who, PrincipalKind::User))
        .access_policy(Arc::new(MonitorForAdmin))
        .build()
        .unwrap()
}

fn batches(s: &Session, query: &str) -> Vec<RecordBatch> {
    block_on(block_on(s.sql(query)).unwrap().collect()).unwrap()
}

fn texts(s: &Session, query: &str) -> Vec<String> {
    batches(s, query)
        .iter()
        .flat_map(|b| {
            let c = b.column(0);
            let any = c.as_any();
            (0..c.len())
                .map(|i| match any.downcast_ref::<StringArray>() {
                    Some(a) => a.value(i).to_owned(),
                    None => any
                        .downcast_ref::<StringViewArray>()
                        .unwrap()
                        .value(i)
                        .to_owned(),
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn started(rt: &Arc<EngineRuntime>, id: &str, who: &str, at: i64) -> StreamInfo {
    let _ = rt;
    StreamInfo::new(
        id,
        &Principal::new(who, PrincipalKind::User),
        at,
        "exactly_once",
    )
}

#[test]
fn a_stream_the_runtime_reports_is_listed_with_its_metrics() {
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ann");
    assert!(texts(&s, "SELECT stream_id FROM system.streams").is_empty());

    let mut info = started(&rt, "st-1", "ann", 1_000);
    info.name = Some("orders".into());
    info.state = "running".into();
    info.watermark_lag_ms = Some(250);
    info.late_rows_dropped = 7;
    rt.streams().upsert(info);

    assert_eq!(texts(&s, "SELECT stream_id FROM system.streams"), ["st-1"]);
    assert_eq!(texts(&s, "SELECT name FROM system.streams"), ["orders"]);
    assert_eq!(
        texts(&s, "SELECT delivery_guarantee FROM system.streams"),
        ["exactly_once"]
    );
    let out = batches(
        &s,
        "SELECT watermark_lag_ms, late_rows_dropped, source_lag FROM system.streams",
    );
    let b = &out[0];
    let long = |i: usize| {
        b.column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone()
    };
    assert_eq!(long(0).value(0), 250);
    assert_eq!(long(1).value(0), 7);
    assert!(long(2).is_null(0), "an unmeasured metric is NULL");
}

#[test]
fn a_principal_sees_only_its_own_streams() {
    let rt = EngineRuntime::builder().build().unwrap();
    rt.streams().upsert(started(&rt, "a", "ann", 1));
    rt.streams().upsert(started(&rt, "b", "bob", 2));
    let ann = session_of(&rt, "ann");
    assert_eq!(texts(&ann, "SELECT stream_id FROM system.streams"), ["a"]);
    let admin = session_of(&rt, "admin");
    assert_eq!(
        texts(&admin, "SELECT stream_id FROM system.streams ORDER BY 1"),
        ["a", "b"]
    );
    let admin = session_of(&rt, "admin");
    assert_eq!(
        texts(&admin, "SELECT stream_id FROM system.streams ORDER BY 1"),
        ["a", "b"]
    );
    let bob = session_of(&rt, "bob");
    assert_eq!(texts(&bob, "SELECT stream_id FROM system.streams"), ["b"]);
}
