// SPDX-License-Identifier: Apache-2.0
//! [`SessionGuard`]: the admin listener's [`Guard`] when authentication is configured (P3-T002
//! design §3.1; ADR 0046 §3, §3c, §8).
//!
//! The presented token goes to the server's one authenticator (`ServerAuth`, the same one the
//! Spark Connect listener uses); the authenticated role is then checked against the ADR 0046
//! matrix through [`RolePolicy`], so there is no second role table here. An authentication
//! failure is logged and counted by the authenticator; a denial writes one `krishiv::audit`
//! record (principal, role, surface, securable, privilege; never a reason).

use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_session::auth::{
    Authenticated, Authenticator, Credentials, DeniedCounts, Role, RolePolicy, Surface,
};
use krishiv_session::{PolicyVersion, Privilege, Securable};

use crate::guard::{Access, Caller, Guard, GuardRequest, GuardSurface, Refusal};

/// Authenticates through an [`Authenticator`] and checks the role.
#[derive(Clone)]
pub struct SessionGuard {
    auth: Arc<dyn Authenticator>,
    denials: Option<Arc<DeniedCounts>>,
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
        }
    }

    /// The same, counting its denials into `denials` (`krishiv_auth_denied_total`, ADR 0046
    /// §8; normally `ServerAuth::denials`).
    #[must_use]
    pub fn with_denials(mut self, denials: Arc<DeniedCounts>) -> Self {
        self.denials = Some(denials);
        self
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

fn surface(s: GuardSurface) -> Surface {
    match s {
        GuardSurface::Metrics => Surface::Metrics,
        GuardSurface::Ui => Surface::Ui,
        GuardSurface::Admin => Surface::Admin,
    }
}

impl Guard for SessionGuard {
    fn check<'a>(&'a self, request: GuardRequest<'a>) -> BoxFuture<'a, Result<(), Refusal>> {
        Box::pin(async move { self.run(request).await.map(|_| ()) })
    }

    fn authenticate<'a>(
        &'a self,
        request: GuardRequest<'a>,
    ) -> BoxFuture<'a, Result<Caller, Refusal>> {
        Box::pin(async move {
            let authenticated = self.run(request).await?;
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
    async fn run(&self, request: GuardRequest<'_>) -> Result<Authenticated, Refusal> {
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
            let authenticated = match self.auth.authenticate(&credentials).await {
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
                return Ok(authenticated);
            };
            // Client code is not reachable from these routes, so the UDF role does not matter;
            // the strictest value keeps it from ever widening a decision.
            let policy = RolePolicy::new(authenticated.role, Role::Admin, PolicyVersion(0));
            if policy.allows(&securable, privilege) {
                return Ok(authenticated);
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

    use krishiv_session::auth::{AuthFailure, Authenticated, ConfirmedProgram, Method};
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
                    Principal::new("ana", PrincipalKind::User).with_acting_app("app:sales"),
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

    #[tokio::test]
    async fn no_peer_fails_closed() {
        let guard = SessionGuard::new(Arc::new(Fake));
        let request =
            GuardRequest::new(GuardSurface::Metrics, Access::Metrics).with_token(Some("admin"));
        assert_eq!(guard.check(request).await, Err(Refusal::Misconfigured));
    }
}
