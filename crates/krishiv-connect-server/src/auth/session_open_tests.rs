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
use krishiv_session::auth::{Authenticated, ConfirmedProgram, Method, Role};

use super::{
    AccessCheckAnswer, AccessCheckRequest, AnsweredPrincipal, CACHE_TTL, CheckKind, DenyReason,
    MAX_ANSWERED_GROUPS, MAX_CHECKS_IN_FLIGHT, PlatformAway, SessionOpenCheck, SessionOpenGate,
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
        delegated_by: None,
        acting_app: None,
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
    assert_eq!(r.subject.method, Some("token"));
    assert_eq!(r.subject.delegated_by, None);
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
            delegated_by: None,
            acting_app: None,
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

const PROGRAM: &str = "spiffe://acme-install/krishiv-dataplane/platform-mcp";

/// Alice, named with an actor and a token id by a confirmed program.
fn program_caller() -> Authenticated {
    let mut p = Principal::new("alice", PrincipalKind::User).with_actor("agent-7");
    p.delegated_by = Some(PROGRAM.to_owned());
    Authenticated::new(p, None, Method::Mtls)
        .with_program(ConfirmedProgram::new(PROGRAM, b"leaf"))
        .with_token_id(Some("jti-1".to_owned()))
}

fn answer(name: &str, role: &str, groups: Vec<String>, actor: Option<&str>) -> Scripted {
    Ok(AccessCheckAnswer::Allowed {
        principal: Some(AnsweredPrincipal {
            name: name.to_owned(),
            tenant: Some("acme".to_owned()),
            groups,
            role: role.to_owned(),
        }),
        actor: actor.map(str::to_owned),
        delegated_by: None,
        acting_app: None,
        grant: None,
    })
}

fn program_answer() -> Scripted {
    answer(
        "alice",
        "user",
        vec!["analysts".to_owned()],
        Some("agent-7"),
    )
}

#[tokio::test(start_paused = true)]
async fn a_program_open_is_built_from_the_answer_and_is_never_cached() {
    let stub = Stub::new([program_answer()]);
    let g = gate(&stub);
    let admitted = g.admit(&program_caller(), S1).await.unwrap().identity;
    assert_eq!(admitted.principal.name, "alice");
    assert_eq!(admitted.principal.tenant.as_deref(), Some("acme"));
    assert_eq!(admitted.principal.groups, ["analysts"]);
    assert_eq!(admitted.principal.actor.as_deref(), Some("agent-7"));
    assert_eq!(admitted.principal.delegated_by.as_deref(), Some(PROGRAM));
    assert_eq!(admitted.role, Some(Role::Viewer));
    g.admit(&program_caller(), S2).await.unwrap();
    assert_eq!(stub.calls(), 2, "one call per open");

    let seen = stub.seen.lock().unwrap();
    let r = &seen[0];
    assert_eq!(r.kind, CheckKind::Program);
    assert_eq!(r.subject.name, "alice");
    assert_eq!(r.subject.tenant, None);
    assert_eq!(r.subject.method, None);
    assert_eq!(r.subject.delegated_by, None);
    assert_eq!(r.actor.as_deref(), Some("agent-7"));
    assert_eq!(r.jti.as_deref(), Some("jti-1"));
    let program = r.program.as_ref().unwrap();
    assert_eq!(program.name, PROGRAM);
    assert_eq!(
        program.sha256,
        ConfirmedProgram::new(PROGRAM, b"leaf").sha256
    );
    assert_eq!(seen[1].session_id, S2);
}

#[tokio::test(start_paused = true)]
async fn a_program_answer_that_does_not_fit_the_request_is_a_denial() {
    let agent = Some("agent-7");
    let many = vec!["g".to_owned(); MAX_ANSWERED_GROUPS + 1];
    let named = |tenant: Option<&str>, group: &str| {
        Ok(AccessCheckAnswer::Allowed {
            principal: Some(AnsweredPrincipal {
                name: "alice".to_owned(),
                tenant: tenant.map(str::to_owned),
                groups: vec!["analysts".to_owned(), group.to_owned()],
                role: "user".to_owned(),
            }),
            actor: agent.map(str::to_owned),
            delegated_by: None,
            acting_app: None,
            grant: None,
        })
    };
    for (what, script) in [
        ("no principal", allowed()),
        ("another person", answer("bob", "user", vec![], agent)),
        (
            "another actor",
            answer("alice", "user", vec![], Some("agent-8")),
        ),
        ("no actor", answer("alice", "user", vec![], None)),
        ("another role", answer("alice", "admin", vec![], agent)),
        ("too many groups", answer("alice", "user", many, agent)),
        ("an empty group", named(Some("acme"), "")),
        (
            "a group with a control character",
            named(Some("acme"), "a\nb"),
        ),
        (
            "a group over 256 bytes",
            named(Some("acme"), &"g".repeat(257)),
        ),
        ("an empty tenant", named(Some(""), "analysts")),
        (
            "a tenant with an invisible character",
            named(Some("ac\u{200b}me"), "analysts"),
        ),
        ("a denial", denied()),
    ] {
        let g = gate(&Stub::new([script]));
        let e = g.admit(&program_caller(), S1).await.expect_err(what);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivComputeRunRequired,
            "{what}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_program_answer_may_use_spaces_non_ascii_and_256_byte_group_names() {
    let groups = vec![
        "Data Team".to_owned(),
        "équipe données".to_owned(),
        "g".repeat(256),
    ];
    let stub = Stub::new([answer("alice", "user", groups.clone(), Some("agent-7"))]);
    let admitted = gate(&stub)
        .admit(&program_caller(), S1)
        .await
        .unwrap()
        .identity;
    assert_eq!(admitted.principal.groups, groups);
}

#[tokio::test(start_paused = true)]
async fn a_program_that_named_no_actor_or_token_is_refused_without_a_call() {
    let stub = Stub::new([program_answer()]);
    let g = gate(&stub);
    let mut no_actor = program_caller();
    no_actor.principal.actor = None;
    for c in [no_actor, program_caller().with_token_id(None)] {
        let e = g.admit(&c, S1).await.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivComputeRunRequired);
    }
    assert_eq!(stub.calls(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_away_platform_refuses_a_program_it_allowed_before() {
    let stub = Stub::new([program_answer(), away()]);
    let g = gate(&stub);
    g.admit(&program_caller(), S1).await.unwrap();
    let e = g.admit(&program_caller(), S2).await.unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivComputeAccessCheckUnavailable
    );
}

#[tokio::test(start_paused = true)]
async fn a_kept_answer_is_for_one_method_and_one_delegate() {
    let stub = Stub::new([allowed()]);
    let g = gate(&stub);
    let token = caller("alice", Some("acme"));
    let mut certificate = token.clone();
    certificate.method = Method::Mtls;
    let mut delegated = certificate.clone();
    delegated.principal.delegated_by = Some("spiffe://acme-install/platformd/statements".into());
    for c in [&token, &certificate, &delegated] {
        g.admit(c, S1).await.unwrap();
        g.admit(c, S2).await.unwrap();
    }
    assert_eq!(stub.calls(), 3);
    let seen = stub.seen.lock().unwrap();
    assert_eq!(seen[1].subject.method, Some("mtls"));
    assert_eq!(
        seen[2].subject.delegated_by.as_deref(),
        Some("spiffe://acme-install/platformd/statements")
    );
}

#[tokio::test(start_paused = true)]
async fn a_kept_answer_is_for_the_person_or_for_one_app() {
    let stub = Stub::new([allowed(), allowed(), denied()]);
    let g = gate(&stub);
    let person = caller("alice", Some("acme"));
    let app = |id: &str| {
        let mut c = person.clone();
        c.principal = c.principal.with_acting_app(id);
        c
    };
    for c in [&person, &app("a")] {
        g.admit(c, S1).await.unwrap();
        g.admit(c, S2).await.unwrap();
    }
    assert_eq!(
        stub.calls(),
        2,
        "one question for the person, one for the app"
    );
    let e = g.admit(&app("b"), S1).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivComputeRunRequired);
    let seen = stub.seen.lock().unwrap();
    let apps: Vec<_> = seen.iter().map(|r| r.acting_app.as_deref()).collect();
    assert_eq!(apps, [None, Some("a"), Some("b")]);
    assert_eq!(seen[0].subject, seen[1].subject);
}

/// Answers a second after it is asked (paused clock), with `answer`.
#[derive(Debug)]
struct Slow {
    calls: Mutex<usize>,
    answer: Scripted,
}

impl Slow {
    fn new(answer: Scripted) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(0),
            answer,
        })
    }

    fn calls(&self) -> usize {
        *self.calls.lock().unwrap()
    }
}

impl SessionOpenCheck for Slow {
    fn check<'a>(&'a self, _: &'a AccessCheckRequest) -> BoxFuture<'a, Scripted> {
        *self.calls.lock().unwrap() += 1;
        Box::pin(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            self.answer.clone()
        })
    }
}

fn slow_gate(stub: &Arc<Slow>) -> SessionOpenGate {
    SessionOpenGate::new(Arc::clone(stub) as Arc<dyn SessionOpenCheck>, "cmp-1")
}

#[tokio::test(start_paused = true)]
async fn opens_of_one_subject_at_once_share_a_call_and_its_answer() {
    let stub = Slow::new(allowed());
    let g = slow_gate(&stub);
    let alice = caller("alice", None);
    let opens = futures::future::join_all((0..100).map(|_| g.admit(&alice, S1))).await;
    assert!(opens.iter().all(Result::is_ok));
    assert_eq!(stub.calls(), 1);

    // A denial is shared by those that waited for it, and asked again by the next.
    let stub = Slow::new(denied());
    let g = slow_gate(&stub);
    let (a, b) = futures::join!(g.admit(&alice, S1), g.admit(&alice, S2));
    assert!(a.is_err() && b.is_err());
    assert_eq!(stub.calls(), 1);
    g.admit(&alice, S1).await.unwrap_err();
    assert_eq!(stub.calls(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_joined_call_outlives_the_open_that_started_it() {
    let stub = Slow::new(allowed());
    let g = slow_gate(&stub);
    let alice = caller("alice", None);
    let mut first = Box::pin(g.admit(&alice, S1));
    assert!(futures::poll!(first.as_mut()).is_pending());
    let mut second = Box::pin(g.admit(&alice, S2));
    assert!(futures::poll!(second.as_mut()).is_pending());
    drop(first);
    second.await.unwrap();
    assert_eq!(stub.calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_check_past_the_cap_is_refused_and_dropped_ones_free_their_slot() {
    let stub = Slow::new(program_answer());
    let g = slow_gate(&stub);
    let program = program_caller();
    let mut running = Vec::new();
    for _ in 0..MAX_CHECKS_IN_FLIGHT {
        let mut open = Box::pin(g.admit(&program, S1));
        assert!(futures::poll!(open.as_mut()).is_pending());
        running.push(open);
    }
    for c in [&program, &caller("bob", None)] {
        let e = g.admit(c, S2).await.unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivComputeAccessCheckUnavailable
        );
    }
    assert_eq!(stub.calls(), MAX_CHECKS_IN_FLIGHT);
    drop(running.pop());
    g.admit(&program, S2).await.unwrap();
}
