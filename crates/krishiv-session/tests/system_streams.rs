// SPDX-License-Identifier: Apache-2.0
//! `system.streams` (P4-T057a): the rows the streaming runtime reports to the runtime's registry,
//! the own-rows rule and the NULL of a metric not measured yet.
#![cfg(test)]

use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray, StringViewArray};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::auth::{Role, RolePolicy};
use krishiv_session::{
    AccessDecision, AccessPolicy, DeliveryGuarantee, EngineRuntime, Principal, PrincipalKind,
    Privilege, Securable, Session, StreamInfo, StreamState,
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

fn started(id: &str, who: &str, at: i64) -> StreamInfo {
    StreamInfo::new(
        id,
        &Principal::new(who, PrincipalKind::User),
        at,
        DeliveryGuarantee::ExactlyOnce,
    )
}

#[test]
fn a_stream_the_runtime_reports_is_listed_with_its_metrics() {
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ann");
    assert!(texts(&s, "SELECT stream_id FROM system.streams").is_empty());

    let mut info = started("st-1", "ann", 1_000);
    info.name = Some("orders".into());
    info.state = StreamState::Running;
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
    rt.streams().upsert(started("a", "ann", 1));
    rt.streams().upsert(started("b", "bob", 2));
    let ann = session_of(&rt, "ann");
    assert_eq!(texts(&ann, "SELECT stream_id FROM system.streams"), ["a"]);
    let admin = session_of(&rt, "admin");
    assert_eq!(
        texts(&admin, "SELECT stream_id FROM system.streams ORDER BY 1"),
        ["a", "b"]
    );
    let bob = session_of(&rt, "bob");
    assert_eq!(texts(&bob, "SELECT stream_id FROM system.streams"), ["b"]);
}

fn session_with_role(rt: &Arc<EngineRuntime>, who: &str, role: Role) -> Session {
    Session::builder()
        .runtime(Arc::clone(rt))
        .principal(Principal::new(who, PrincipalKind::User))
        .access_policy(Arc::new(RolePolicy::new(
            Some(role),
            Role::Admin,
            PolicyVersion(1),
        )))
        .build()
        .unwrap()
}

/// ADR 0046 §3: a viewer reads `system.streams` but only its own rows; an operator (`MONITOR`) reads all.
#[test]
fn a_viewer_reads_its_own_streams_and_an_operator_all() {
    let rt = EngineRuntime::builder().build().unwrap();
    rt.streams().upsert(started("a", "ann", 1));
    rt.streams().upsert(started("b", "bob", 2));
    let viewer = session_with_role(&rt, "ann", Role::Viewer);
    assert_eq!(
        texts(&viewer, "SELECT stream_id FROM system.streams"),
        ["a"]
    );
    assert_eq!(
        texts(&viewer, "SELECT stream_id, state FROM system.streams"),
        ["a"]
    );
    let operator = session_with_role(&rt, "ann", Role::Operator);
    assert_eq!(
        texts(&operator, "SELECT stream_id FROM system.streams ORDER BY 1"),
        ["a", "b"]
    );
}

#[test]
fn freshness_and_backfill_are_columns_and_null_until_measured() {
    use arrow_array::Float64Array;
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ann");
    let mut info = started("st-1", "ann", 1_000);
    info.state = StreamState::Running;
    rt.streams().upsert(info.clone());
    let query = "SELECT freshness_ms, backfill_ratio FROM system.streams";
    let out = batches(&s, query);
    assert!(out[0].column(0).is_null(0));
    assert!(out[0].column(1).is_null(0));

    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    // Committed a minute ago with input 2.5 s old: the column is the age of that input now.
    info.record_commit(now - 62_500, now - 60_000);
    info.record_backfill(31, 50);
    rt.streams().upsert(info);
    let out = batches(&s, query);
    let fresh = out[0].column(0).as_any().downcast_ref::<Int64Array>();
    assert!(fresh.unwrap().value(0) >= 62_500);
    let ratio = out[0].column(1).as_any().downcast_ref::<Float64Array>();
    assert!((ratio.unwrap().value(0) - 0.62).abs() < 1e-12);
}

#[test]
fn a_failed_stream_shows_its_error_class_beside_its_error() {
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ann");
    let query = "SELECT error_class FROM system.streams";
    let mut info = started("st-1", "ann", 1_000);
    rt.streams().upsert(info.clone());
    assert!(batches(&s, query)[0].column(0).is_null(0));

    info.state = StreamState::Failed;
    info.error = Some("cannot read 'secret'".to_owned());
    info.error_class = Some("CAST_INVALID_INPUT".to_owned());
    rt.streams().upsert(info);
    assert_eq!(texts(&s, query), ["CAST_INVALID_INPUT"]);
}

#[test]
fn the_runtime_scrape_has_stream_aggregates_and_no_stream_identity() {
    let rt = EngineRuntime::builder().build().unwrap();
    let idle = rt.metrics();
    let count = |snap: &krishiv_session::MetricsSnapshot, state: &str| {
        snap.gauges
            .iter()
            .find(|g| {
                g.name == "krishiv.stream.queries"
                    && g.labels == [("state".to_owned(), state.to_owned())]
            })
            .map(|g| g.value)
    };
    assert_eq!(count(&idle, "running"), Some(0.0));
    assert!(
        !idle
            .gauges
            .iter()
            .any(|g| g.name == "krishiv.stream.source.lag.max"),
        "no sample before a stream reports a lag"
    );

    for (id, who, lag) in [("secret-a", "ann", 12), ("secret-b", "bob", 90)] {
        let mut info = started(id, who, 1);
        info.name = Some(format!("{id}-name"));
        info.state = StreamState::Running;
        info.source_lag = Some(lag);
        info.state_size_bytes = Some(1_024);
        rt.streams().upsert(info);
    }
    let snap = rt.metrics();
    assert_eq!(count(&snap, "running"), Some(2.0));
    assert_eq!(count(&snap, "failed"), Some(0.0));
    let value = |name: &str| snap.gauges.iter().find(|g| g.name == name).map(|g| g.value);
    assert_eq!(value("krishiv.stream.source.lag.max"), Some(90.0));
    assert_eq!(value("krishiv.stream.state.size"), Some(2_048.0));
    for gauge in snap
        .gauges
        .iter()
        .filter(|g| g.name.starts_with("krishiv.stream."))
    {
        for (_, value) in &gauge.labels {
            assert!(
                ["starting", "running", "stopped", "failed"].contains(&value.as_str()),
                "{} is labelled {value}",
                gauge.name
            );
        }
    }
}

#[test]
fn the_state_advisor_hint_is_a_column_and_clears_when_the_state_does() {
    use krishiv_session::StateSample;
    let rt = EngineRuntime::builder().build().unwrap();
    let s = session_of(&rt, "ann");
    let query = "SELECT coalesce(state_hint, 'none') FROM system.streams";
    let mut info = started("st-1", "ann", 1_000);
    let mut sample = StateSample::new("StreamingAggregate");
    sample.max_list_entries = Some(2_000_000);
    info.record_state(&[sample.clone()]);
    rt.streams().upsert(info.clone());
    assert_eq!(
        texts(&s, query),
        [
            "StreamingAggregate: a key holds a list of 2000000 entries and nothing expires them; \
          keep an aggregate or a sketch, or set a TTL"
        ]
    );

    sample.list_expires = true;
    info.record_state(&[sample]);
    rt.streams().upsert(info);
    assert_eq!(texts(&s, query), ["none"]);
}
