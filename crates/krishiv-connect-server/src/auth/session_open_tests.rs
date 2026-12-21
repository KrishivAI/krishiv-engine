// SPDX-License-Identifier: Apache-2.0
//! The gate's rules over a scripted stub `platformd` (r-next §3 rules 3-5; the paused tokio
//! clock stands in for the simulation clock).

#![expect(
    clippy::disallowed_methods,
    reason = "`#[tokio::test]` blocks on a runtime of its own per test, outside any query"
)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::ErrorClass;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_session::auth::{Authenticated, Method, Role};

use super::{
    AccessCheckAnswer, AccessCheckRequest, AnsweredPrincipal, CACHE_TTL, CheckKind, DenyReason,
    PlatformAway, SessionOpenCheck, SessionOpenGate,
};

type Scripted = Result<AccessCheckAnswer, PlatformAway>;

/// Answers from a script, the last one again once it runs out; records every request.
#[derive(Debug, Default)]
struct Stub {
    script: Mutex<VecDeque<Scripted>>,
    seen: Mutex<Vec<AccessCheckRequest>>,
}

impl Stub {
    fn new(answers: impl IntoIterator<Item = Scripted>) -> Arc<Self> {
        Arc::new(Self {
            script: Mutex::new(answers.into_iter().collect()),
            seen: Mutex::default(),
        })
    }

    fn calls(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}

impl SessionOpenCheck for Stub {
    fn check<'a>(&'a self, request: &'a AccessCheckRequest) -> BoxFuture<'a, Scripted> {
        self.seen.lock().unwrap().push(request.clone());
        let mut script = self.script.lock().unwrap();
        let answer = if script.len() > 1 {
            script.pop_front().unwrap()
        } else {
            script.front().cloned().unwrap()
        };
        Box::pin(async move { answer })
    }
}

fn allowed() -> Scripted {
    Ok(AccessCheckAnswer::Allowed {
        principal: None,
        actor: None,
        grant: None,
    })
}

fn denied() -> Scripted {
    Ok(AccessCheckAnswer::Denied(DenyReason::NoRun))
}

fn away() -> Scripted {
    Err(PlatformAway::new("connection refused"))
}

fn caller(name: &str, tenant: Option<&str>) -> Authenticated {
    let mut p = Principal::new(name, PrincipalKind::User);
    p.tenant = tenant.map(str::to_owned);
    Authenticated::new(p, Some(Role::Operator), Method::Token)
}

fn gate(stub: &Arc<Stub>) -> SessionOpenGate {
    SessionOpenGate::new(Arc::clone(stub) as Arc<dyn SessionOpenCheck>, "cmp-1")
}

const S1: &str = "00000000-0000-4000-8000-000000000001";
const S2: &str = "00000000-0000-4000-8000-000000000002";

#[tokio::test(start_paused = true)]
async fn an_allowed_answer_opens_and_the_request_is_the_token_case() {
    let stub = Stub::new([allowed()]);
    let g = gate(&stub);
    g.admit(&caller("alice", Some("acme")), S1).await.unwrap();
    let seen = stub.seen.lock().unwrap();
    let r = &seen[0];
    assert_eq!(r.kind, CheckKind::Token);
    assert_eq!(r.kind.as_str(), "token");
    assert_eq!(r.compute_id, "cmp-1");
    assert_eq!(r.verb, "RUN");
    assert_eq!(r.session_id, S1);
    assert_eq!(r.subject.name, "alice");
    assert_eq!(r.subject.tenant.as_deref(), Some("acme"));
    assert!(r.actor.is_none() && r.jti.is_none() && r.program.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_denial_is_run_required_and_is_never_cached() {
    let stub = Stub::new([denied(), allowed()]);
    let g = gate(&stub);
    let e = g.admit(&caller("alice", None), S1).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivComputeRunRequired);
    assert_eq!(e.sql_state(), Some("42501"));
    assert!(e.to_string().contains("cmp-1"), "{e}");
    // The next open asks again (the denial was not kept) and is allowed.
    g.admit(&caller("alice", None), S2).await.unwrap();
    assert_eq!(stub.calls(), 2);
}

#[tokio::test(start_paused = true)]
async fn an_allowed_answer_is_kept_30_s_per_subject() {
    let stub = Stub::new([allowed()]);
    let g = gate(&stub);
    let alice = caller("alice", None);
    g.admit(&alice, S1).await.unwrap();
    g.admit(&alice, S2).await.unwrap();
    assert_eq!(stub.calls(), 1, "second open served from the cache");
    // Another subject (same name, another tenant) is asked for.
    g.admit(&caller("alice", Some("acme")), S2).await.unwrap();
    assert_eq!(stub.calls(), 2);
    tokio::time::advance(CACHE_TTL - Duration::from_millis(1)).await;
    g.admit(&alice, S1).await.unwrap();
    assert_eq!(stub.calls(), 2, "still fresh just before 30 s");
    tokio::time::advance(Duration::from_millis(1)).await;
    g.admit(&alice, S1).await.unwrap();
    assert_eq!(stub.calls(), 3, "expired at 30 s");
}

#[tokio::test(start_paused = true)]
async fn while_away_a_cached_subject_opens_and_an_uncached_one_is_refused() {
    let stub = Stub::new([allowed(), away()]);
    let g = gate(&stub);
    let alice = caller("alice", None);
    g.admit(&alice, S1).await.unwrap();
    // Away now: alice is cached, bob is not.
    g.admit(&alice, S2).await.unwrap();
    let e = g.admit(&caller("bob", None), S1).await.unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivComputeAccessCheckUnavailable
    );
    assert_eq!(e.sql_state(), Some("08004"));
    // Once alice's answer expires, she is refused too.
    tokio::time::advance(CACHE_TTL).await;
    let e = g.admit(&alice, S1).await.unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivComputeAccessCheckUnavailable
    );
}

#[tokio::test(start_paused = true)]
async fn an_answer_naming_another_principal_is_a_denial() {
    let other = |name: &str, tenant: Option<&str>| -> Scripted {
        Ok(AccessCheckAnswer::Allowed {
            principal: Some(AnsweredPrincipal {
                name: name.to_owned(),
                tenant: tenant.map(str::to_owned),
                groups: vec![],
                role: "user".to_owned(),
            }),
            actor: None,
            grant: None,
        })
    };
    for answer in [other("mallory", None), other("alice", Some("evil"))] {
        let stub = Stub::new([answer]);
        let g = gate(&stub);
        let e = g.admit(&caller("alice", None), S1).await.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivComputeRunRequired);
        // Not kept: asked again.
        let _ = g.admit(&caller("alice", None), S2).await;
        assert_eq!(stub.calls(), 2);
    }
    // The same principal named back is allowed.
    let stub = Stub::new([other("alice", None)]);
    gate(&stub).admit(&caller("alice", None), S1).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn the_cache_is_bounded() {
    let stub = Stub::new([allowed()]);
    let g = gate(&stub).with_cache_capacity(2);
    for name in ["a", "b", "c"] {
        g.admit(&caller(name, None), S1).await.unwrap();
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    assert_eq!(stub.calls(), 3);
    // `a` (soonest to expire) went to make room for `c`; `b` and `c` are kept.
    g.admit(&caller("b", None), S1).await.unwrap();
    g.admit(&caller("c", None), S1).await.unwrap();
    assert_eq!(stub.calls(), 3);
    g.admit(&caller("a", None), S1).await.unwrap();
    assert_eq!(stub.calls(), 4);
    // Capacity 0 keeps nothing.
    let stub = Stub::new([allowed()]);
    let g = gate(&stub).with_cache_capacity(0);
    g.admit(&caller("a", None), S1).await.unwrap();
    g.admit(&caller("a", None), S1).await.unwrap();
    assert_eq!(stub.calls(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_full_cache_first_drops_expired_answers() {
    let stub = Stub::new([allowed()]);
    let g = gate(&stub).with_cache_capacity(2);
    g.admit(&caller("a", None), S1).await.unwrap();
    g.admit(&caller("b", None), S1).await.unwrap();
    tokio::time::advance(CACHE_TTL).await;
    g.admit(&caller("c", None), S1).await.unwrap();
    g.admit(&caller("d", None), S1).await.unwrap();
    assert_eq!(stub.calls(), 4);
    g.admit(&caller("c", None), S1).await.unwrap();
    g.admit(&caller("d", None), S1).await.unwrap();
    assert_eq!(stub.calls(), 4, "both new answers kept");
}

#[test]
fn deny_reasons_round_trip_and_unknown_ones_do_not_parse() {
    for r in [
        DenyReason::NoRun,
        DenyReason::UnknownSubject,
        DenyReason::TokenNotLive,
        DenyReason::ActorMismatch,
        DenyReason::ProgramNotAllowed,
    ] {
        assert_eq!(DenyReason::parse(r.as_str()), Some(r));
    }
    assert_eq!(DenyReason::parse("NO_RUN"), None);
    assert_eq!(DenyReason::parse(""), None);
    assert_eq!(CheckKind::Program.as_str(), "program");
}

#[test]
fn an_unknown_reason_keeps_what_was_sent_cut_at_a_character() {
    let long = "é".repeat(65);
    let r = DenyReason::unrecognized(Some(&long));
    assert_eq!(r, DenyReason::Unrecognized(Some("é".repeat(64))));
    assert_eq!(r.as_str(), "unrecognized");
    assert_eq!(
        DenyReason::unrecognized(None),
        DenyReason::Unrecognized(None)
    );
}
