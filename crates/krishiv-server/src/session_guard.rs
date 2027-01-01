// SPDX-License-Identifier: Apache-2.0
//! [`SessionGuard`]: the admin listener's [`Guard`] when authentication is configured (P3-T002
//! design §3.1; ADR 0046 §3, §3c, §8).
//!
//! The presented token goes to the server's one authenticator (`ServerAuth`, the same one the
//! Spark Connect listener uses); the authenticated role is then checked against the ADR 0046
//! matrix through [`RolePolicy`], so there is no second role table here. An authentication
//! failure is logged and counted by the authenticator; a denial writes one `krishiv::audit`
//! record (principal, role, surface, securable, privilege; never a reason).
//!
//! On a compute the platform runs, a role from a platform token holds on every compute of the
//! install, so the role alone does not say that the caller may see *this* one. With a
//! [`ComputeCheck`] ([`SessionGuard::with_compute_check`]) the guard also asks whether the caller
//! holds `RUN` here, after the role check passed:
//!
//! - a route that needs `Monitor`, `Operate` or `Manage`: no `RUN` is a denial like a missing role;
//! - a route open to any authenticated caller (`krishiv.admin.v1`, which decides by role per
//!   call): no `RUN` takes the role away, so the caller sees and ends only its own work;
//! - `/metrics` is not asked: aggregate counters without query text or principals (ADR 0046 §3c),
//!   scraped by a service principal that runs nothing;
//! - a client certificate is not asked: its role comes from this compute's own configuration, and
//!   it is how the platform itself reaches the compute.
//!
//! A "no" is kept for five seconds, so a console page that polls without `RUN` does not send
//! the platform a request each time. This guard keeps it, not the check: opening a session after a
//! grant is never held back by it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_session::auth::{
    Authenticated, Authenticator, Credentials, DeniedCounts, Method, Role, RolePolicy, Surface,
};
use krishiv_session::{PolicyVersion, Privilege, Securable};
use tokio::time::Instant;

use crate::guard::{Access, Caller, Guard, GuardRequest, GuardSurface, Refusal};

/// Whether an authenticated caller may use this compute at all: `Ok`, [`Refusal::Denied`], or
/// [`Refusal::Unavailable`] when that cannot be told now. A closure, so the platform's client stays
/// out of this feature.
pub type ComputeCheck =
    dyn for<'a> Fn(&'a Authenticated) -> BoxFuture<'a, Result<(), Refusal>> + Send + Sync;

/// How long a compute check's "no" is kept: a new grant opens the console within this time.
const DENIAL_KEPT: Duration = Duration::from_secs(5);
/// The most callers whose "no" is kept; past it the check is asked again each time.
const DENIALS_KEPT: usize = 1_024;

/// Who was refused: the principal with its groups, the service acting for it, and how it signed in.
type CallerKey = (String, Option<String>, Method);

fn caller_key(caller: &Authenticated) -> CallerKey {
    let principal = &caller.principal;
    (
        principal.id(),
        principal.delegated_by.clone(),
        caller.method,
    )
}

/// The callers the compute check refused in the last [`DENIAL_KEPT`], by when that ends.
#[derive(Default)]
struct RecentDenials(Mutex<HashMap<CallerKey, Instant>>);

impl RecentDenials {
    fn holds(&self, caller: &CallerKey) -> bool {
        let kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        kept.get(caller).is_some_and(|end| Instant::now() < *end)
    }

    fn keep(&self, caller: CallerKey) {
        let now = Instant::now();
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if kept.len() >= DENIALS_KEPT {
            kept.retain(|_, end| now < *end);
        }
        if kept.len() < DENIALS_KEPT {
            kept.insert(caller, now + DENIAL_KEPT);
        }
    }
}

/// Authenticates through an [`Authenticator`] and checks the role.
#[derive(Clone)]
pub struct SessionGuard {
    auth: Arc<dyn Authenticator>,
    denials: Option<Arc<DeniedCounts>>,
    compute: Option<Arc<ComputeCheck>>,
    refused: Arc<RecentDenials>,
}

impl std::fmt::Debug for SessionGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionGuard").finish_non_exhaustive()
    }
}

impl SessionGuard {
    /// A guard over `auth` (normally the server's `ServerAuth`).
    #[must_use]
    pub fn new(auth: Arc<dyn Authenticator>) -> Self {
        Self {
            auth,
            denials: None,
            compute: None,
            refused: Arc::default(),
        }
    }

    /// The same, counting its denials into `denials` (`krishiv_auth_denied_total`, ADR 0046
    /// §8; normally `ServerAuth::denials`).
    #[must_use]
    pub fn with_denials(mut self, denials: Arc<DeniedCounts>) -> Self {
        self.denials = Some(denials);
        self
    }

    /// The same, asking `check` about each caller whose role would show or change other
    /// principals' work (module docs).
    #[must_use]
    pub fn with_compute_check(mut self, check: Arc<ComputeCheck>) -> Self {
        self.compute = Some(check);
        self
    }

    /// Asks the compute check, if there is one that applies to `caller`.
    async fn may_use_compute(&self, caller: &Authenticated) -> Result<(), Refusal> {
        let Some(check) = &self.compute else {
            return Ok(());
        };
        if caller.method == Method::Mtls {
            return Ok(());
        }
        let key = caller_key(caller);
        if self.refused.holds(&key) {
            return Err(Refusal::Denied);
        }
        let answer = check(caller).await;
        if answer == Err(Refusal::Denied) {
            self.refused.keep(key);
        }
        answer
    }
}

/// The securable and privilege an [`Access`] asks for; `None` for any authenticated caller.
fn requirement(access: Access) -> Option<(Securable, Privilege)> {
    let system = |name: &str| Securable::System(name.to_owned());
    match access {
        Access::Authenticated => None,
        Access::Metrics => Some((system("metrics"), Privilege::Monitor)),
        Access::Monitor => Some((system("system"), Privilege::Monitor)),
        Access::Operate => Some((system("queries"), Privilege::Operate)),
        Access::Manage => Some((system("settings"), Privilege::Manage)),
    }
}

/// Whether `role` reaches other principals' work (any of `Monitor`, `Operate`, `Manage`).
fn is_elevated(role: Option<Role>) -> bool {
    let policy = RolePolicy::new(role, Role::Admin, PolicyVersion(0));
    [Access::Monitor, Access::Operate, Access::Manage]
        .into_iter()
        .filter_map(requirement)
        .any(|(securable, privilege)| policy.allows(&securable, privilege))
}

fn surface(s: GuardSurface) -> Surface {
    match s {
        GuardSurface::Metrics => Surface::Metrics,
        GuardSurface::Ui => Surface::Ui,
        GuardSurface::Admin => Surface::Admin,
    }
}

impl Guard for SessionGuard {
    fn check<'a>(&'a self, request: GuardRequest<'a>) -> BoxFuture<'a, Result<(), Refusal>> {
        Box::pin(async move { self.run(request, false).await.map(|_| ()) })
    }

    fn authenticate<'a>(
        &'a self,
        request: GuardRequest<'a>,
    ) -> BoxFuture<'a, Result<Caller, Refusal>> {
        Box::pin(async move {
            let authenticated = self.run(request, true).await?;
            Ok(Caller {
                principal: authenticated.principal.name.clone(),
                role: authenticated.role.map(|r| r.as_str().to_owned()),
                method: format!("{:?}", authenticated.method).to_ascii_lowercase(),
                identity: Some(Arc::new(authenticated)),
            })
        })
    }
}

impl SessionGuard {
    /// Authenticates and checks the route's requirement; the authenticated caller on success.
    /// `identity_used`: the route decides by the returned identity.
    async fn run(
        &self,
        request: GuardRequest<'_>,
        identity_used: bool,
    ) -> Result<Authenticated, Refusal> {
        {
            let surface = surface(request.surface);
            let Some(peer) = request.peer else {
                tracing::error!(
                    target: "krishiv::auth",
                    surface = surface.as_str(),
                    "no peer address recorded for an authenticated route; refusing"
                );
                return Err(Refusal::Misconfigured);
            };
            let mut credentials = Credentials::new(peer, surface);
            credentials.malformed = request.malformed;
            credentials.peer_leaf = request.peer_leaf.as_deref();
            if let Some(token) = request.token {
                credentials = credentials.with_bearer(token);
            }
            let mut authenticated = match self.auth.authenticate(&credentials).await {
                Ok(a) => a,
                Err(f) if f.is_retryable() => return Err(Refusal::Unavailable),
                Err(_) => return Err(Refusal::Unauthenticated),
            };
            // An app session (DP-E2) runs statements, and has no use for the console, the admin
            // APIs or the metrics, whatever role the person holds: every route, reads included.
            if let Some(app) = &authenticated.principal.acting_app {
                tracing::warn!(
                    target: "krishiv::audit",
                    principal = %authenticated.principal.name,
                    acting_app = %app,
                    surface = surface.as_str(),
                    error_class = "KRISHIV_INSUFFICIENT_PERMISSIONS",
                    "an app session is refused this surface"
                );
                if let Some(d) = &self.denials {
                    d.record(surface, Privilege::Usage);
                }
                return Err(Refusal::Denied);
            }
            // A confirmed program is only as good as the platform's answer for the person it names,
            // and no route here asks for one: where any caller will do, it is held to `MONITOR`,
            // which it never has (it has no role), so the refusal is recorded like every other.
            let access = match request.access {
                Access::Authenticated if authenticated.program.is_some() => Access::Monitor,
                other => other,
            };
            let Some((securable, privilege)) = requirement(access) else {
                // `check` drops the caller, so only `authenticate` has a role to narrow.
                if identity_used && is_elevated(authenticated.role) {
                    match self.may_use_compute(&authenticated).await {
                        Ok(()) => {}
                        Err(Refusal::Denied) => authenticated.role = None,
                        Err(other) => return Err(other),
                    }
                }
                return Ok(authenticated);
            };
            // Client code is not reachable from these routes, so the UDF role does not matter;
            // the strictest value keeps it from ever widening a decision.
            let policy = RolePolicy::new(authenticated.role, Role::Admin, PolicyVersion(0));
            if policy.allows(&securable, privilege) {
                if request.access == Access::Metrics {
                    return Ok(authenticated);
                }
                match self.may_use_compute(&authenticated).await {
                    Ok(()) => return Ok(authenticated),
                    // Recorded and counted below, as a missing role is.
                    Err(Refusal::Denied) => {}
                    Err(other) => return Err(other),
                }
            }
            tracing::warn!(
                target: "krishiv::audit",
                principal = %authenticated.principal.name,
                role = authenticated.role.map_or("none", Role::as_str),
                surface = surface.as_str(),
                securable = %securable,
                privilege = %privilege,
                error_class = "KRISHIV_INSUFFICIENT_PERMISSIONS",
                "access denied"
            );
            if let Some(d) = &self.denials {
                d.refused(surface, &authenticated.principal, &securable, privilege);
            }
            Err(Refusal::Denied)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use krishiv_session::auth::{AuthFailure, ConfirmedProgram};
    use krishiv_session::{Principal, PrincipalKind};

    use super::*;

    /// Accepts `viewer`, `operator` and `admin` as tokens naming their role; `none` maps to no
    /// role; `program` is a confirmed program; `slow` is unavailable; anything else is invalid.
    struct Fake;

    impl Authenticator for Fake {
        fn authenticate<'a>(
            &'a self,
            c: &'a Credentials<'a>,
        ) -> BoxFuture<'a, Result<Authenticated, AuthFailure>> {
            let result = match c.bearer {
                None => Err(AuthFailure::Missing),
                Some("slow") => Err(AuthFailure::Unavailable),
                Some("none") => Ok(Authenticated::new(
                    Principal::new("n", PrincipalKind::User),
                    None,
                    Method::Token,
                )),
                Some("program") => Ok(Authenticated::new(
                    Principal::new("spiffe://i/p/r", PrincipalKind::Service),
                    None,
                    Method::Mtls,
                )
                .with_program(ConfirmedProgram::new("spiffe://i/p/r", b"leaf"))),
                Some("app") => Ok(Authenticated::new(
                    Principal::new("ana", PrincipalKind::User).with_acting_app("sales"),
                    Some(Role::Admin),
                    Method::Oidc,
                )),
                Some(t) => Role::parse(t)
                    .map(|r| {
                        Authenticated::new(
                            Principal::new(t, PrincipalKind::User),
                            Some(r),
                            Method::Token,
                        )
                    })
                    .ok_or(AuthFailure::Invalid),
            };
            Box::pin(std::future::ready(result))
        }
    }

    async fn check(token: Option<&str>, access: Access) -> Result<(), Refusal> {
        let peer: SocketAddr = ([127, 0, 0, 1], 9).into();
        let guard = SessionGuard::new(Arc::new(Fake));
        let request = GuardRequest::new(GuardSurface::Ui, access)
            .with_token(token)
            .with_peer(Some(peer));
        guard.check(request).await
    }

    #[tokio::test]
    async fn roles_meet_the_matrix() {
        use Access::{Authenticated as Any, Manage, Metrics, Monitor, Operate};
        for (token, access, expected) in [
            ("viewer", Any, Ok(())),
            ("viewer", Metrics, Ok(())),
            ("viewer", Monitor, Err(Refusal::Denied)),
            ("viewer", Operate, Err(Refusal::Denied)),
            ("operator", Metrics, Ok(())),
            ("operator", Monitor, Ok(())),
            ("operator", Operate, Ok(())),
            ("admin", Operate, Ok(())),
            ("viewer", Manage, Err(Refusal::Denied)),
            ("operator", Manage, Err(Refusal::Denied)),
            ("admin", Manage, Ok(())),
            ("none", Any, Ok(())),
            ("none", Metrics, Err(Refusal::Denied)),
        ] {
            assert_eq!(
                check(Some(token), access).await,
                expected,
                "{token} {access:?}"
            );
        }
    }

    /// Every route of this listener refuses a confirmed program, the UI editor's included.
    #[tokio::test]
    async fn a_confirmed_program_is_refused_on_every_route() {
        for access in [
            Access::Authenticated,
            Access::Metrics,
            Access::Monitor,
            Access::Operate,
            Access::Manage,
        ] {
            assert_eq!(
                check(Some("program"), access).await,
                Err(Refusal::Denied),
                "{access:?}"
            );
        }
    }

    /// Not even where the person it acts for is an administrator.
    #[tokio::test]
    async fn an_app_is_refused_on_every_route() {
        for access in [
            Access::Authenticated,
            Access::Metrics,
            Access::Monitor,
            Access::Operate,
            Access::Manage,
        ] {
            assert_eq!(
                check(Some("app"), access).await,
                Err(Refusal::Denied),
                "{access:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_refused_route_is_counted_and_an_access_denied_event() {
        // Review finding 3: the role check of these routes is a denial like a session's.
        use krishiv_session::events::{AuditEventKind, EngineEvent, EventBus, EventSink};
        #[derive(Default)]
        struct Collect(std::sync::Mutex<Vec<AuditEventKind>>);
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
        let bus = Arc::new(EventBus::new("c".into(), 100, 100));
        let sink = Arc::new(Collect::default());
        bus.register(Arc::clone(&sink) as Arc<dyn EventSink>);
        let denials = Arc::new(DeniedCounts::new());
        assert!(denials.send_events_to(Arc::clone(&bus)));
        let guard = SessionGuard::new(Arc::new(Fake)).with_denials(Arc::clone(&denials));
        let peer: SocketAddr = ([127, 0, 0, 1], 9).into();
        let request = GuardRequest::new(GuardSurface::Ui, Access::Manage)
            .with_token(Some("viewer"))
            .with_peer(Some(peer));
        assert_eq!(guard.check(request).await, Err(Refusal::Denied));
        bus.shutdown(std::time::Duration::from_secs(5));
        assert_eq!(denials.counts().iter().map(|c| c.count).sum::<u64>(), 1);
        let seen = sink.0.lock().unwrap().clone();
        let [
            AuditEventKind::AccessDenied {
                principal,
                privilege,
                provider,
                session_id,
                ..
            },
        ] = seen.as_slice()
        else {
            panic!("{seen:?}");
        };
        assert_eq!(
            (principal.as_str(), privilege.as_str(), provider.as_str()),
            ("viewer", "MANAGE", "roles")
        );
        assert!(session_id.is_none());
    }

    #[tokio::test]
    async fn failures_map_to_refusals() {
        assert_eq!(
            check(None, Access::Metrics).await,
            Err(Refusal::Unauthenticated)
        );
        assert_eq!(
            check(Some("bogus"), Access::Metrics).await,
            Err(Refusal::Unauthenticated)
        );
        assert_eq!(
            check(Some("slow"), Access::Metrics).await,
            Err(Refusal::Unavailable)
        );
    }

    /// Every caller is a program with the `admin` role, by client certificate.
    struct Certified;

    impl Authenticator for Certified {
        fn authenticate<'a>(
            &'a self,
            _: &'a Credentials<'a>,
        ) -> BoxFuture<'a, Result<Authenticated, AuthFailure>> {
            Box::pin(std::future::ready(Ok(Authenticated::new(
                Principal::new("spiffe://install/platformd/api", PrincipalKind::Service),
                Some(Role::Admin),
                Method::Mtls,
            ))))
        }
    }

    /// A guard whose compute check always gives `answer`, and the number of times it was asked.
    fn checked(
        auth: Arc<dyn Authenticator>,
        answer: Result<(), Refusal>,
    ) -> (SessionGuard, Arc<AtomicUsize>, Arc<DeniedCounts>) {
        let asked = Arc::new(AtomicUsize::new(0));
        let denials = Arc::new(DeniedCounts::default());
        let count = Arc::clone(&asked);
        let guard = SessionGuard::new(auth)
            .with_denials(Arc::clone(&denials))
            .with_compute_check(Arc::new(move |_| {
                count.fetch_add(1, Ordering::SeqCst);
                Box::pin(std::future::ready(answer))
            }));
        (guard, asked, denials)
    }

    fn ask(token: &str, access: Access) -> GuardRequest<'_> {
        GuardRequest::new(GuardSurface::Ui, access)
            .with_token(Some(token))
            .with_peer(Some(([127, 0, 0, 1], 9).into()))
    }

    /// An operator or admin role is not enough on a compute the caller may not run on.
    #[tokio::test]
    async fn a_role_without_the_compute_is_denied() {
        for (answer, expected) in [
            (Ok(()), Ok(())),
            (Err(Refusal::Denied), Err(Refusal::Denied)),
            (Err(Refusal::Unavailable), Err(Refusal::Unavailable)),
        ] {
            for access in [Access::Monitor, Access::Operate, Access::Manage] {
                let (guard, asked, denials) = checked(Arc::new(Fake), answer);
                assert_eq!(guard.check(ask("admin", access)).await, expected);
                let got = guard.authenticate(ask("admin", access)).await;
                assert_eq!(got.map(|_| ()), expected, "{access:?}");
                // Only a "no" is kept; each refused request still counts.
                let (times, denied) = if expected == Err(Refusal::Denied) {
                    (1, 2)
                } else {
                    (2, 0)
                };
                assert_eq!(asked.load(Ordering::SeqCst), times);
                let (_, privilege) = requirement(access).unwrap();
                let counted: u64 = denials
                    .counts()
                    .iter()
                    .filter(|c| c.surface == Surface::Ui && c.privilege == privilege)
                    .map(|c| c.count)
                    .sum();
                assert_eq!(counted, denied, "{access:?}");
            }
        }
    }

    /// A polling page costs the platform one question per [`DENIAL_KEPT`], and per caller.
    #[tokio::test(start_paused = true)]
    async fn a_denial_is_kept_briefly_per_caller() {
        let (guard, asked, _) = checked(Arc::new(Fake), Err(Refusal::Denied));
        let clone = guard.clone();
        for guard in [&guard, &clone, &guard] {
            let refused = guard.check(ask("admin", Access::Monitor)).await;
            assert_eq!(refused, Err(Refusal::Denied));
        }
        assert_eq!(asked.load(Ordering::SeqCst), 1);
        let other = guard.check(ask("operator", Access::Monitor)).await;
        assert_eq!(other, Err(Refusal::Denied));
        assert_eq!(asked.load(Ordering::SeqCst), 2);

        tokio::time::advance(DENIAL_KEPT).await;
        let again = guard.check(ask("admin", Access::Monitor)).await;
        assert_eq!(again, Err(Refusal::Denied));
        assert_eq!(asked.load(Ordering::SeqCst), 3);
    }

    /// The key tells apart callers the platform may answer differently.
    #[test]
    fn a_kept_denial_is_for_one_identity() {
        let user =
            |method| Authenticated::new(Principal::new("ana", PrincipalKind::User), None, method);
        let direct = user(Method::Token);
        let mut tenant = user(Method::Token);
        tenant.principal.tenant = Some("t2".to_owned());
        let mut delegated = user(Method::Token);
        delegated.principal.delegated_by = Some("bi".to_owned());
        let refused = RecentDenials::default();
        refused.keep(caller_key(&direct));
        assert!(refused.holds(&caller_key(&user(Method::Token))));
        for other in [tenant, delegated, user(Method::Oidc)] {
            assert!(!refused.holds(&caller_key(&other)));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn kept_denials_are_bounded() {
        let refused = RecentDenials::default();
        let key = |i: usize| (i.to_string(), None, Method::Token);
        for i in 0..=DENIALS_KEPT {
            refused.keep(key(i));
        }
        assert!(refused.holds(&key(0)));
        assert!(!refused.holds(&key(DENIALS_KEPT)), "full: not kept");
        tokio::time::advance(DENIAL_KEPT).await;
        refused.keep(key(DENIALS_KEPT));
        assert!(refused.holds(&key(DENIALS_KEPT)));
        assert_eq!(refused.0.lock().unwrap().len(), 1, "ended ones are dropped");
    }

    /// Routes that decide by the caller's role get a caller without one.
    #[tokio::test]
    async fn an_open_route_loses_the_role_without_the_compute() {
        for role in ["operator", "admin"] {
            let (guard, asked, _) = checked(Arc::new(Fake), Err(Refusal::Denied));
            let caller = guard
                .authenticate(ask(role, Access::Authenticated))
                .await
                .unwrap();
            assert_eq!(caller.role, None);
            assert_eq!(caller.principal, role);
            let identity = caller.identity.unwrap();
            let identity = identity.downcast_ref::<Authenticated>().unwrap();
            assert_eq!(identity.role, None);
            assert_eq!(asked.load(Ordering::SeqCst), 1);

            let (guard, _, _) = checked(Arc::new(Fake), Ok(()));
            let caller = guard
                .authenticate(ask(role, Access::Authenticated))
                .await
                .unwrap();
            assert_eq!(caller.role.as_deref(), Some(role));

            let (guard, _, _) = checked(Arc::new(Fake), Err(Refusal::Unavailable));
            let refused = guard.authenticate(ask(role, Access::Authenticated)).await;
            assert_eq!(refused.map(|_| ()), Err(Refusal::Unavailable));
        }
    }

    #[tokio::test]
    async fn the_compute_is_asked_only_when_the_answer_matters() {
        let (guard, asked, _) = checked(Arc::new(Fake), Err(Refusal::Denied));
        // The role already refuses.
        assert_eq!(
            guard.check(ask("viewer", Access::Monitor)).await,
            Err(Refusal::Denied)
        );
        // A viewer, or no role, sees only its own work.
        for token in ["viewer", "none"] {
            let caller = guard.authenticate(ask(token, Access::Authenticated)).await;
            assert!(caller.is_ok(), "{token}");
        }
        // Nothing is decided by the identity.
        assert_eq!(
            guard.check(ask("admin", Access::Authenticated)).await,
            Ok(())
        );
        // Aggregate counters (ADR 0046 §3c).
        assert_eq!(guard.check(ask("viewer", Access::Metrics)).await, Ok(()));
        assert_eq!(guard.check(ask("admin", Access::Metrics)).await, Ok(()));
        assert_eq!(asked.load(Ordering::SeqCst), 0);
    }

    /// The platform manages the compute by certificate; this compute's configuration gave the role.
    #[tokio::test]
    async fn a_client_certificate_keeps_its_configured_role() {
        let (guard, asked, _) = checked(Arc::new(Certified), Err(Refusal::Denied));
        assert_eq!(guard.check(ask("x", Access::Manage)).await, Ok(()));
        let caller = guard
            .authenticate(ask("x", Access::Authenticated))
            .await
            .unwrap();
        assert_eq!(caller.role.as_deref(), Some("admin"));
        assert_eq!(asked.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn no_peer_fails_closed() {
        let guard = SessionGuard::new(Arc::new(Fake));
        let request =
            GuardRequest::new(GuardSurface::Metrics, Access::Metrics).with_token(Some("admin"));
        assert_eq!(guard.check(request).await, Err(Refusal::Misconfigured));
    }
}
