// SPDX-License-Identifier: Apache-2.0
//! The grants of admitted sessions over a fake platform that knows which grants are alive
//! (`design/engine-for-platform-0.4.md` §4, "Tests"). The paused tokio clock is the time.

#![expect(
    clippy::disallowed_methods,
    reason = "`#[tokio::test]` blocks on a runtime of its own per test, outside any query"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_common::secret::SecretString;
use krishiv_session::Session;
use krishiv_session::auth::{Authenticated, ConfirmedProgram, Method, Role};
use krishiv_session::session_grant::{
    GrantDenial, GrantError, GrantGuard, GrantKeeper, GrantRef, HeldGrant, SessionGrant,
};
use tokio::time::{Instant, sleep};

use super::super::session_open::{
    AccessCheckAnswer, AccessCheckRequest, AnsweredPrincipal, DenyReason, Grant, PlatformAway,
    SessionOpenCheck, SessionOpenGate,
};

use crate::artifacts::{ArtifactLimits, ArtifactStore};
use crate::manager::{SessionLimits, SessionManager};

const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(60 * 60);

/// The id a client chose; the platform never sees it.
const CLIENT_ID: &str = "00000000-0000-4000-8000-000000000001";

/// How the platform behaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Issues a grant for everyone.
    Issues,
    /// Allows, without a grant.
    NoGrant,
    /// Issues a grant, and its answer names someone else.
    SomeoneElse,
    /// Issues a grant, and its answer leaves out who acts for the person.
    NoDelegator,
    /// Issues a grant after this long.
    Slow(Duration),
    /// Issues a grant, and the answer is lost.
    AnswerLost,
    /// Cannot be reached.
    Away,
    /// Never answers.
    Silent,
    /// Does not know the grant or the session.
    Unknown,
    /// The person may not run here.
    Denies,
    /// The answer leaves out the app that was sent.
    NoApp,
    /// The answer names another app.
    OtherApp,
    /// Allowed, without a grant and without saying for whom.
    Nobody,
    /// Allowed, without a grant and for another actor.
    OtherActor,
}

#[derive(Debug)]
struct State {
    mode: Mode,
    issued: u32,
    /// The grants alive, by session.
    alive: BTreeMap<String, BTreeSet<String>>,
    opens: Vec<String>,
    renewals: Vec<String>,
    closes: Vec<String>,
}

#[derive(Debug)]
struct Platform(Mutex<State>);

impl Platform {
    fn new(mode: Mode) -> Arc<Self> {
        Arc::new(Self(Mutex::new(State {
            mode,
            issued: 0,
            alive: BTreeMap::new(),
            opens: Vec::new(),
            renewals: Vec::new(),
            closes: Vec::new(),
        })))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }

    fn set(&self, mode: Mode) {
        self.state().mode = mode;
    }

    fn mode(&self) -> Mode {
        self.state().mode
    }

    fn issue(&self, session: &str) -> SessionGrant {
        let mut state = self.state();
        state.issued += 1;
        let id = format!("grant-{:020}", state.issued);
        state
            .alive
            .entry(session.to_owned())
            .or_default()
            .insert(id.clone());
        SessionGrant::new(SecretString::from(id), 15 * 60, Instant::now().into_std()).unwrap()
    }

    fn alive(&self) -> usize {
        self.state().alive.values().map(BTreeSet::len).sum()
    }

    fn sessions_alive(&self) -> usize {
        self.state().alive.len()
    }

    async fn open(&self, request: &AccessCheckRequest) -> Result<AccessCheckAnswer, PlatformAway> {
        let session = &request.session_id;
        self.state().opens.push(session.clone());
        let mode = self.mode();
        let grant = match mode {
            Mode::Issues | Mode::SomeoneElse | Mode::NoDelegator | Mode::NoApp | Mode::OtherApp => {
                Some(self.issue(session))
            }
            Mode::NoGrant | Mode::Nobody | Mode::OtherActor => None,
            Mode::Slow(wait) => {
                sleep(wait).await;
                Some(self.issue(session))
            }
            Mode::AnswerLost => {
                self.issue(session);
                return Err(PlatformAway::new("timeout"));
            }
            Mode::Away => return Err(PlatformAway::new("connection refused")),
            Mode::Silent => return std::future::pending().await,
            Mode::Unknown => return Ok(AccessCheckAnswer::Denied(DenyReason::UnknownGrant)),
            Mode::Denies => return Ok(AccessCheckAnswer::Denied(DenyReason::Deactivated)),
        };
        let subject = &request.subject;
        let (name, delegated_by) = match mode {
            Mode::SomeoneElse => ("mallory".to_owned(), subject.delegated_by.clone()),
            Mode::NoDelegator => (subject.name.clone(), None),
            _ => (subject.name.clone(), subject.delegated_by.clone()),
        };
        Ok(AccessCheckAnswer::Allowed {
            principal: (mode != Mode::Nobody).then(|| AnsweredPrincipal {
                name,
                // The platform's own; not compared with the subject's.
                tenant: Some("platform".to_owned()),
                groups: Vec::new(),
                role: "user".to_owned(),
            }),
            actor: match mode {
                Mode::OtherActor => Some("agent-8".to_owned()),
                _ => request.actor.clone(),
            },
            delegated_by,
            acting_app: match mode {
                Mode::NoApp => None,
                Mode::OtherApp => Some("billing".to_owned()),
                _ => request.acting_app.clone(),
            },
            grant: grant.map(Grant::new),
        })
    }

    async fn renewal(&self, session: &str, grant: &str) -> Result<SessionGrant, GrantError> {
        self.state().renewals.push(session.to_owned());
        match self.mode() {
            Mode::Slow(wait) => sleep(wait).await,
            Mode::AnswerLost => {
                self.issue(session);
                return Err(GrantError::Away);
            }
            Mode::Away | Mode::SomeoneElse | Mode::NoDelegator | Mode::NoApp | Mode::OtherApp => {
                return Err(GrantError::Away);
            }
            Mode::Silent => return std::future::pending().await,
            Mode::Unknown => return Err(GrantError::Denied(GrantDenial::Unknown)),
            Mode::Denies => return Err(GrantError::Denied(GrantDenial::NotAllowed)),
            Mode::Issues | Mode::NoGrant | Mode::Nobody | Mode::OtherActor => {}
        }
        let known = self
            .state()
            .alive
            .get(session)
            .is_some_and(|ids| ids.contains(grant));
        if known {
            Ok(self.issue(session))
        } else {
            Err(GrantError::Denied(GrantDenial::Unknown))
        }
    }
}

impl SessionOpenCheck for Platform {
    fn check<'a>(
        &'a self,
        request: &'a AccessCheckRequest,
    ) -> BoxFuture<'a, Result<AccessCheckAnswer, PlatformAway>> {
        Box::pin(self.open(request))
    }
}

impl GrantKeeper for Platform {
    fn renew<'a>(&'a self, of: GrantRef<'a>) -> BoxFuture<'a, Result<SessionGrant, GrantError>> {
        Box::pin(self.renewal(of.session, of.grant.expose_secret()))
    }

    /// Ends every grant of the session, whichever grant is named.
    fn close<'a>(
        &'a self,
        session: &'a str,
        _grant: Option<&'a SessionGrant>,
    ) -> BoxFuture<'a, Result<(), GrantError>> {
        Box::pin(async move {
            self.state().closes.push(session.to_owned());
            match self.mode() {
                Mode::Silent => std::future::pending().await,
                Mode::Away => Err(GrantError::Away),
                _ => {
                    self.state().alive.remove(session);
                    Ok(())
                }
            }
        })
    }
}

fn gate(platform: &Arc<Platform>) -> SessionOpenGate {
    let check = Arc::clone(platform) as Arc<dyn SessionOpenCheck>;
    SessionOpenGate::new(check, "cmp-1")
        .with_grant_keeper(Arc::clone(platform) as Arc<dyn GrantKeeper>)
}

fn person(name: &str) -> Authenticated {
    let mut p = Principal::new(name, PrincipalKind::User);
    p.tenant = Some("acme".to_owned());
    Authenticated::new(p, Some(Role::Operator), Method::Token)
}

fn program() -> Authenticated {
    let mut p = Principal::new("ada", PrincipalKind::User).with_actor("agent-7");
    p.delegated_by = Some("runner".to_owned());
    Authenticated::new(p, None, Method::Mtls)
        .with_program(ConfirmedProgram::new("runner", b"leaf"))
        .with_token_id(Some("jti-1".to_owned()))
}

async fn open(gate: &SessionOpenGate, caller: &Authenticated) -> GrantGuard {
    let admitted = gate.admit(caller, CLIENT_ID).await.unwrap();
    admitted.guard.unwrap()
}

fn held(guard: &GrantGuard) -> Option<String> {
    let grant = guard.slot().current()?;
    Some(grant.expose_secret().to_owned())
}

fn live(guard: &GrantGuard) -> bool {
    let grant = guard.slot().current();
    grant.is_some_and(|g| g.is_live(Instant::now().into_std()))
}

#[tokio::test(start_paused = true)]
async fn a_grant_is_renewed_every_three_minutes() {
    let platform = Platform::new(Mode::Issues);
    let gate = gate(&platform);
    let guard = open(&gate, &person("ada")).await;
    let first = held(&guard).unwrap();
    sleep(10 * MINUTE).await;
    assert_eq!(platform.state().renewals.len(), 3);
    assert_eq!(platform.state().opens.len(), 1);
    assert_ne!(held(&guard).unwrap(), first);
    assert!(live(&guard));
}

#[tokio::test(start_paused = true)]
async fn a_grant_that_expired_while_the_platform_was_away_is_renewed_when_it_returns() {
    for away in [20 * MINUTE, 22 * HOUR] {
        let platform = Platform::new(Mode::Issues);
        let gate = gate(&platform);
        let guard = open(&gate, &person("ada")).await;
        platform.set(Mode::Away);
        sleep(away).await;
        assert!(!live(&guard), "a grant outlives its time");
        assert!(!guard.slot().has_ended(), "the session goes on");
        platform.set(Mode::Issues);
        sleep(MINUTE).await;
        assert!(live(&guard), "after {away:?}");
        assert_eq!(platform.state().opens.len(), 1, "renewed, not opened again");
    }
}

#[tokio::test(start_paused = true)]
async fn after_a_day_away_a_token_session_asks_the_open_check_and_a_certificate_session_ends() {
    let platform = Platform::new(Mode::Issues);
    let gate = gate(&platform);
    let token = open(&gate, &person("ada")).await;
    let certificate = open(&gate, &program()).await;
    platform.set(Mode::Away);
    sleep(25 * HOUR).await;
    assert!(certificate.slot().has_ended());
    assert!(!token.slot().has_ended());
    assert_eq!(held(&token), None);
    let renewals = platform.state().renewals.len();
    platform.set(Mode::Issues);
    sleep(HOUR).await;
    assert!(live(&token));
    assert!(
        platform.state().renewals.len() > renewals,
        "the new grant is renewed"
    );
}

#[tokio::test(start_paused = true)]
async fn a_denied_person_loses_the_session_and_the_next_open_asks_again() {
    let platform = Platform::new(Mode::Issues);
    let gate = gate(&platform);
    let first = open(&gate, &person("ada")).await;
    platform.set(Mode::Denies);
    // Opens on the answer kept from the first open, and asks for its own grant at once.
    let second = open(&gate, &person("ada")).await;
    sleep(Duration::from_secs(1)).await;
    assert!(second.slot().has_ended());
    // Still inside the 30 s the first answer was kept for.
    assert!(gate.admit(&person("ada"), CLIENT_ID).await.is_err());
    assert!(!first.slot().has_ended());
    sleep(4 * MINUTE).await;
    assert!(first.slot().has_ended(), "the renewal is denied too");
}

#[tokio::test(start_paused = true)]
async fn a_session_whose_grant_is_unknown_asks_the_open_check_for_a_new_one() {
    let platform = Platform::new(Mode::Issues);
    let gate = gate(&platform);
    let guard = open(&gate, &person("ada")).await;
    let first = held(&guard);
    // The platform lost its grants: it answers a renewal with "unknown", an open check with a grant.
    platform.state().alive.clear();
    sleep(10 * MINUTE).await;
    assert!(live(&guard));
    assert_ne!(held(&guard), first);
    assert_eq!(platform.state().opens.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn an_unknown_session_ends_at_the_fourth_answer_and_not_at_the_first() {
    let platform = Platform::new(Mode::NoGrant);
    let gate = gate(&platform);
    let guard = open(&gate, &person("ada")).await;
    platform.set(Mode::Unknown);
    while platform.state().opens.len() < 2 {
        sleep(Duration::from_secs(1)).await;
    }
    platform.set(Mode::Issues);
    sleep(MINUTE).await;
    assert!(live(&guard), "unknown once, then allowed");

    platform.set(Mode::NoGrant);
    let guard = open(&gate, &person("grace")).await;
    platform.set(Mode::Unknown);
    let before = platform.state().opens.len();
    sleep(HOUR).await;
    assert!(guard.slot().has_ended());
    assert!(platform.state().opens.len() >= before + 4);
}

#[tokio::test(start_paused = true)]
async fn a_person_deactivated_while_the_session_has_no_grant_loses_it_at_the_next_probe() {
    let platform = Platform::new(Mode::NoGrant);
    let gate = gate(&platform);
    let guard = open(&gate, &person("ada")).await;
    assert_eq!(held(&guard), None);
    platform.set(Mode::Denies);
    sleep(HOUR).await;
    assert!(guard.slot().has_ended());
    assert_eq!(platform.state().opens.len(), 2, "one probe was enough");
}

/// What would not admit a program does not keep its session: it ends a day after the last answer that did.
#[tokio::test(start_paused = true)]
async fn a_probe_answered_for_nobody_or_another_actor_does_not_keep_a_program_session() {
    for mode in [Mode::Nobody, Mode::OtherActor] {
        let platform = Platform::new(Mode::NoGrant);
        let gate = gate(&platform);
        let guard = open(&gate, &program()).await;
        sleep(25 * HOUR).await;
        assert!(!guard.slot().has_ended(), "allowed without a grant");
        platform.set(mode);
        assert!(gate.admit(&program(), CLIENT_ID).await.is_err());
        sleep(25 * HOUR).await;
        assert!(guard.slot().has_ended(), "{mode:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_grant_for_someone_else_is_not_kept() {
    let platform = Platform::new(Mode::SomeoneElse);
    let gate = gate(&platform);
    assert!(gate.admit(&person("ada"), CLIENT_ID).await.is_err());
    sleep(Duration::from_secs(1)).await;
    assert_eq!(platform.alive(), 0, "the refused open's grant is closed");

    platform.set(Mode::NoDelegator);
    let mut caller = person("ada");
    caller.principal.delegated_by = Some("svc-notebooks".to_owned());
    let guard = open(&gate, &caller).await;
    assert_eq!(held(&guard), None);
    drop(guard);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(platform.alive(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_ended_session_reports_one_close() {
    let platform = Platform::new(Mode::Issues);
    let gate = gate(&platform);
    let guard = open(&gate, &person("ada")).await;
    let slot = guard.slot();
    assert_eq!(platform.alive(), 1);
    drop(guard);
    sleep(HOUR).await;
    assert_eq!(platform.alive(), 0);
    assert!(slot.current().is_none());
    let state = platform.state();
    assert_eq!(state.closes, state.opens);
    assert!(state.renewals.is_empty(), "a closed grant is not renewed");
}

#[tokio::test(start_paused = true)]
async fn a_refused_open_reports_no_close_and_an_abandoned_one_does() {
    let platform = Platform::new(Mode::Denies);
    let gate = gate(&platform);
    assert!(gate.admit(&person("ada"), CLIENT_ID).await.is_err());
    sleep(MINUTE).await;
    assert!(platform.state().closes.is_empty());

    platform.set(Mode::Slow(Duration::from_secs(2)));
    let caller = person("ada");
    let admit = gate.admit(&caller, CLIENT_ID);
    let gave_up = tokio::time::timeout(Duration::from_secs(1), admit).await;
    assert!(gave_up.is_err());
    sleep(MINUTE).await;
    assert_eq!(platform.alive(), 0, "no grant is left without a session");
    assert_eq!(platform.state().closes.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_abandoned_open_whose_check_goes_on_for_another_leaves_no_grant() {
    let platform = Platform::new(Mode::Slow(Duration::from_secs(2)));
    let gate = gate(&platform);
    let caller = person("ada");
    let first = tokio::time::timeout(Duration::from_secs(1), gate.admit(&caller, CLIENT_ID));
    let second = async {
        sleep(Duration::from_millis(500)).await;
        open(&gate, &caller).await
    };
    let (gave_up, guard) = tokio::join!(first, second);
    assert!(gave_up.is_err());
    sleep(MINUTE).await;
    assert!(live(&guard), "the second open asked for a grant of its own");
    assert_eq!(platform.sessions_alive(), 1, "only the second session's");
    assert_eq!(platform.state().closes.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_renewal_that_ends_after_the_session_leaves_no_grant() {
    for mode in [Mode::Slow(Duration::from_secs(2)), Mode::AnswerLost] {
        let platform = Platform::new(Mode::Issues);
        let gate = gate(&platform);
        let guard = open(&gate, &person("ada")).await;
        platform.set(mode);
        while platform.state().renewals.is_empty() {
            sleep(Duration::from_millis(500)).await;
        }
        let slot = guard.slot();
        drop(guard);
        sleep(MINUTE).await;
        assert!(slot.current().is_none(), "{mode:?}");
        assert_eq!(platform.alive(), 0, "{mode:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn two_sessions_of_one_person_have_two_grants() {
    let platform = Platform::new(Mode::Issues);
    let gate = gate(&platform);
    let first = open(&gate, &person("ada")).await;
    let second = open(&gate, &person("ada")).await;
    sleep(Duration::from_secs(1)).await;
    assert!(live(&first) && live(&second));
    assert_ne!(held(&first), held(&second));
    let opens = platform.state().opens.clone();
    assert_eq!(opens.len(), 2);
    assert_ne!(opens[0], opens[1]);
    assert!(
        opens.iter().all(|s| s != CLIENT_ID),
        "the client's id is not sent"
    );
}

#[tokio::test(start_paused = true)]
async fn a_client_session_id_used_again_by_another_person_shares_nothing() {
    let platform = Platform::new(Mode::Issues);
    let gate = gate(&platform);
    let first = open(&gate, &person("ada")).await;
    let second = open(&gate, &person("grace")).await;
    let before = held(&second);
    drop(first);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(platform.alive(), 1);
    assert_eq!(held(&second), before);
    sleep(4 * MINUTE).await;
    assert!(
        live(&second),
        "the first one's close did not end the second one's grant"
    );
    assert_eq!(platform.state().opens.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_stopping_server_closes_every_grant_within_its_limit() {
    let limit = Duration::from_secs(3);
    let platform = Platform::new(Mode::Issues);
    let one = gate(&platform);
    let mut guards = Vec::new();
    for name in ["ada", "grace", "edsger"] {
        guards.push(open(&one, &person(name)).await);
    }
    assert!(one.close_grants(limit).await);
    assert_eq!(platform.alive(), 0);

    let other = gate(&platform);
    guards.push(open(&other, &person("ada")).await);
    platform.set(Mode::Silent);
    let began = Instant::now();
    assert!(!other.close_grants(limit).await);
    assert!(began.elapsed() < limit + Duration::from_millis(50));
}

#[tokio::test(start_paused = true)]
async fn no_debug_text_shows_a_grant() {
    let platform = Platform::new(Mode::Issues);
    let gate = gate(&platform);
    let guard = open(&gate, &person("ada")).await;
    let id = held(&guard).unwrap();
    let grant = guard.slot().current().unwrap();
    let texts = [
        format!("{guard:?}"),
        format!("{:?}", guard.slot()),
        format!("{grant:?}"),
        format!("{:?}", Grant::new(platform.issue("other"))),
    ];
    for text in texts {
        assert!(!text.contains(&id) && !text.contains("grant-0"), "{text}");
    }
}

/// The id of a clone.
const CLONE_ID: &str = "00000000-0000-4000-8000-000000000002";

fn manager(platform: &Arc<Platform>) -> SessionManager {
    SessionManager::from_base(Session::new().unwrap(), SessionLimits::default())
        .with_open_gate(Arc::new(gate(platform)))
}

fn session_grant(session: &Session) -> String {
    match session.held_grant() {
        HeldGrant::Live(grant) => grant.expose_secret().to_owned(),
        other => panic!("no live grant: {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_clone_holds_its_own_grant_and_outlives_its_source() {
    let platform = Platform::new(Mode::Issues);
    let m = manager(&platform);
    let store = Arc::new(ArtifactStore::new(ArtifactLimits::default()));
    let ada = person("ada");
    let source = m
        .open_declared(&ada, CLIENT_ID, None, "u", None)
        .await
        .unwrap();
    let clone = m
        .clone_session(&store, &ada, &source, CLONE_ID)
        .await
        .unwrap();
    sleep(Duration::from_secs(1)).await;
    let own = session_grant(clone.session());
    assert_ne!(session_grant(source.session()), own);
    assert_eq!(platform.sessions_alive(), 2);

    m.release(&ada, CLIENT_ID, false).unwrap();
    sleep(Duration::from_secs(1)).await;
    assert_eq!(platform.sessions_alive(), 1, "only the source's grant ends");
    assert_eq!(session_grant(clone.session()), own);
}

#[tokio::test(start_paused = true)]
async fn a_clone_of_a_closed_source_leaves_no_grant() {
    let platform = Platform::new(Mode::Issues);
    let m = manager(&platform);
    let store = Arc::new(ArtifactStore::new(ArtifactLimits::default()));
    let ada = person("ada");
    let source = m
        .open_declared(&ada, CLIENT_ID, None, "u", None)
        .await
        .unwrap();
    m.release(&ada, CLIENT_ID, false).unwrap();
    m.clone_session(&store, &ada, &source, CLONE_ID)
        .await
        .unwrap_err();
    sleep(Duration::from_secs(1)).await;
    assert_eq!(platform.sessions_alive(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_loser_of_a_create_race_gives_its_grant_back() {
    let platform = Platform::new(Mode::Slow(Duration::from_secs(1)));
    let m = manager(&platform);
    let ada = person("ada");
    let (a, b) = futures::future::join(
        m.open_declared(&ada, CLIENT_ID, None, "u", None),
        m.open_declared(&ada, CLIENT_ID, None, "u", None),
    )
    .await;
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(Arc::ptr_eq(&a, &b));
    sleep(5 * Duration::from_secs(1)).await;
    assert_eq!(platform.sessions_alive(), 1);
    session_grant(a.session());
}

#[tokio::test(start_paused = true)]
async fn a_grant_without_the_app_or_for_another_app_is_not_kept() {
    for mode in [Mode::NoApp, Mode::OtherApp] {
        let platform = Platform::new(mode);
        let gate = gate(&platform);
        let mut caller = person("ada");
        caller.principal = caller.principal.with_acting_app("orders");
        let guard = open(&gate, &caller).await;
        assert_eq!(held(&guard), None);
    }
}
