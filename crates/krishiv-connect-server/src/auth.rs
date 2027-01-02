// SPDX-License-Identifier: Apache-2.0
//! Authentication and request classes of the Spark Connect listener (P3-T002; design
//! `design/P3-T002-authentication.md` §3.1 and §3.6, ADR 0046 §2, §3b and §5).
//!
//! - [`AuthLayer`] authenticates **every RPC** from its headers alone, in front of the tonic
//!   service, so nothing of an unauthenticated request's body is read or decoded. Once per
//!   RPC, not per connection: tokens expire and an HTTP/2 connection outlives them.
//!   [`ConnectAuth::authenticate`] hands the bearer token of the `authorization` header and
//!   the peer address (the failure throttle's key) to the server's one [`Authenticator`]. A
//!   failure is `UNAUTHENTICATED` with Spark's messages; a throttled peer or an unreachable
//!   OIDC provider is `UNAVAILABLE`, which clients retry; a request without a peer address is
//!   refused (fail closed). A caller that authenticates but maps to **no role** is refused
//!   before any session exists (`PERMISSION_DENIED`, `KRISHIV_INSUFFICIENT_PERMISSIONS`, ADR
//!   0046 §2), with one `krishiv::audit` record. The result rides in the request extensions;
//!   [`ConnectAuth::caller`] reads it there and fails closed when it is missing. With
//!   authentication off every request is the server's local user, which the loopback-only
//!   listener rule keeps to this machine.
//! - [`SessionOwner`] is what a Connect session is bound to: the method, the principal's kind,
//!   tenant and name, **without its groups** (one OIDC issuer per server, so the method stands
//!   for it). An OIDC user whose group claim changes between two tokens keeps its sessions,
//!   and a static token and an OIDC subject with the same name never share one (design §7,
//!   open question; this is the proposed answer). A session's policy is fixed for its life,
//!   so a caller whose **role** differs from the role its session was built with does not get
//!   that session: the session manager replaces it (`crate::manager`). A session keeps the
//!   principal (groups included) of the caller that created it. An impersonated principal's
//!   owner also holds its delegator and its groups (P3-T061 note A4, §4.2 rule 5): the end user
//!   through one front end is its own owner, and a changed act-as identity finds no session.
//! - Act-as metadata (`x-krishiv-act-as-*`) is decided in the layer too, per RPC, by the
//!   server's `ServerAuth` ([`ConnectAuth::with_impersonation`]; `act_as` module).
//! - [`check_rpc`] and [`check_command`] give every RPC and every `Command` arm its ADR 0046
//!   §3b class. Neither has a wildcard arm, so a proto update that adds an RPC or a command
//!   does not compile until the new arm is classified.
//! - [`role_sessions`] builds each caller's session as `krishiv server` does:
//!   `PathPrefixPolicy(RolePolicy(role))` (design §3.6).

mod act_as;
pub(crate) mod app;
mod layer;
pub(crate) mod read_only;
mod session_grant;
pub mod session_open;

use std::net::SocketAddr;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_common::error::{KrishivError, KrishivMcpStatementNotAllowed};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_connect::proto::v4_3 as pb;
use krishiv_connect::proto::v4_3::command::CommandType;
use krishiv_connect::proto::v4_3::ml_command::Command as MlCommandType;
use krishiv_connect::proto::v4_3::pipeline_command::CommandType as PipelineCommandType;
use krishiv_plan::analyzer::{SparkProfile, insufficient_permissions};
use krishiv_session::auth::{
    AuthFailure, Authenticated, Authenticator, BasicHeader, Credentials, DeniedCounts, Method,
    Role, RolePolicy, ServerAuth, Surface, basic_header,
};
use krishiv_session::{
    AccessPolicy, IntersectionPolicy, PathPrefixPolicy, PolicyVersion, Privilege, Securable,
    Session, StatementClass, SystemOnlyPolicy, Transport,
};
use tonic::codegen::http::HeaderMap;
use tonic::codegen::http::header::AUTHORIZATION;
use tonic::{Request, Status};

pub use act_as::{ACT_AS_GROUPS, ACT_AS_TENANT, ACT_AS_TOKEN, ACT_AS_USER};
pub use layer::{AuthLayer, AuthService, surface_of_path};
pub use session_open::{Admitted, SessionOpenCheck, SessionOpenGate};

use crate::manager::SessionFactory;
use crate::status::status_of;

/// The `system` securable a principal needs `Usage` on to send code the server runs (ADR
/// 0046 §4).
const SYSTEM_UDF: &str = "udf";

/// The catalog the `global_temp` namespace belongs to, whatever catalog is current.
const SESSION_CATALOG: &str = "spark_catalog";

/// The namespace global temporary views live in.
const GLOBAL_TEMP: &str = "global_temp";

/// Who each Connect request acts for.
pub struct ConnectAuth {
    authenticator: Option<Arc<dyn Authenticator>>,
    local: Principal,
    denials: Option<Arc<DeniedCounts>>,
    /// Who decides act-as requests (P3-T061): normally the same `ServerAuth` as
    /// `authenticator`. Without it every act-as request is refused.
    impersonation: Option<Arc<ServerAuth>>,
}

impl std::fmt::Debug for ConnectAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectAuth")
            .field("enabled", &self.is_enabled())
            .field("local", &self.local)
            .finish()
    }
}

impl Default for ConnectAuth {
    fn default() -> Self {
        Self::off()
    }
}

impl ConnectAuth {
    /// Authentication off: every request is the server's local user (loopback only).
    #[must_use]
    pub fn off() -> Self {
        Self {
            authenticator: None,
            local: Principal::local_user(),
            denials: None,
            impersonation: None,
        }
    }

    /// Every request authenticated by `authenticator` (the server's one `ServerAuth`, shared
    /// with the admin listener).
    #[must_use]
    pub fn new(authenticator: Arc<dyn Authenticator>) -> Self {
        Self {
            authenticator: Some(authenticator),
            local: Principal::local_user(),
            denials: None,
            impersonation: None,
        }
    }

    /// The same, counting its refusals of callers with no role into `denials`
    /// (`krishiv_auth_denied_total`, ADR 0046 §8; normally `ServerAuth::denials`).
    #[must_use]
    pub fn with_denials(mut self, denials: Arc<DeniedCounts>) -> Self {
        self.denials = Some(denials);
        self
    }

    /// The same, with act-as requests (`x-krishiv-act-as-*` metadata, P3-T061 §4) decided by
    /// `server`, the server's `ServerAuth` (the authenticator itself in `krishiv server`).
    #[must_use]
    pub fn with_impersonation(mut self, server: Arc<ServerAuth>) -> Self {
        self.impersonation = Some(server);
        self
    }

    /// Whether requests are authenticated.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.authenticator.is_some()
    }

    fn local(&self) -> Authenticated {
        Authenticated::new(self.local.clone(), None, Method::None)
    }

    /// Authenticates one request from its `headers`, `peer` address and, over TLS, the client
    /// certificate rustls verified (`peer_leaf`) ([`AuthLayer`] calls
    /// it before the body is read). `surface` is the service the request is for
    /// ([`AuthLayer`] reads it from the path: `Connect` or `FlightSql`, P3-T101 §2 H2): the
    /// credentials, the failure, no-role and impersonation records and the denial counter carry it.
    ///
    /// # Errors
    /// `UNAUTHENTICATED` for a missing, malformed, wrong or expired credential (and for a
    /// request without a peer address); `UNAVAILABLE` for a throttled peer or a credential that
    /// cannot be checked now; `PERMISSION_DENIED` (`KRISHIV_INSUFFICIENT_PERMISSIONS`) for a
    /// caller with no role.
    pub async fn authenticate(
        &self,
        headers: &HeaderMap,
        peer: Option<SocketAddr>,
        peer_leaf: Option<&[u8]>,
        surface: Surface,
    ) -> Result<Authenticated, Status> {
        self.authenticate_refusal(headers, peer, peer_leaf, surface)
            .await
            .map_err(|r| r.status())
    }

    /// [`Self::authenticate`] with the refusal kept as what it is (an authentication failure, or
    /// an error for a caller whose credentials were good), for a surface that answers in its own
    /// terms (the statement API's HTTP answers). On [`Surface::Statement`] act-as metadata is
    /// refused (ADR 0067 §1: no statement on behalf of another principal in v1).
    ///
    /// # Errors
    /// The [`Refusal`].
    pub(crate) async fn authenticate_refusal(
        &self,
        headers: &HeaderMap,
        peer: Option<SocketAddr>,
        peer_leaf: Option<&[u8]>,
        surface: Surface,
    ) -> Result<Authenticated, Refusal> {
        // The caller first, so a request with no credentials is unauthenticated whatever its
        // headers say, and counted as such.
        let caller = self
            .authenticate_caller(headers, peer, peer_leaf, surface)
            .await?;
        let read_only = match read_only::asks(headers) {
            read_only::Asked::Absent => false,
            read_only::Asked::ReadOnly => true,
            read_only::Asked::Unreadable => {
                let error: KrishivError = KrishivMcpStatementNotAllowed {
                    statement_class: format!(
                        "unknown: the {} header must be exactly true",
                        read_only::READ_ONLY
                    ),
                }
                .into();
                return Err(Refusal::Invalid(error));
            }
        };
        let no_paths = match read_only::asks_header(headers, read_only::NO_PATHS) {
            read_only::Asked::Absent => false,
            read_only::Asked::ReadOnly => true,
            read_only::Asked::Unreadable => {
                let error: KrishivError = krishiv_common::error::KrishivSessionModeNotAllowed {
                    mode: "no-paths".to_owned(),
                    what: format!("a {} header that is not exactly true", read_only::NO_PATHS),
                }
                .into();
                return Err(Refusal::Invalid(error));
            }
        };
        Ok(caller.with_read_only(read_only).with_no_paths(no_paths))
    }

    /// [`Self::authenticate`] before the read-only header is applied.
    async fn authenticate_caller(
        &self,
        headers: &HeaderMap,
        peer: Option<SocketAddr>,
        peer_leaf: Option<&[u8]>,
        surface: Surface,
    ) -> Result<Authenticated, Refusal> {
        let Some(authenticator) = &self.authenticator else {
            if act_as::asks(headers) {
                return Err(self.no_impersonation(&self.local(), peer, surface));
            }
            return Ok(self.local());
        };
        let Some(peer) = peer else {
            tracing::warn!(
                target: "krishiv::auth",
                surface = surface.as_str(),
                "refused a request without a peer address"
            );
            return Err(Refusal::Failure(AuthFailure::Missing));
        };
        let mut values = headers.get_all(AUTHORIZATION).iter();
        // `Ok(None)`: no header; `Err(())`: one that cannot be used (two entries: which one a
        // proxy or the client meant is unknown; not text).
        let header: Result<Option<&str>, ()> = match (values.next(), values.next()) {
            (None, _) => Ok(None),
            (Some(value), None) => value.to_str().map(Some).map_err(|_| ()),
            (Some(_), Some(_)) => Err(()),
        };
        // `Basic` is decoded on the Flight SQL surface only (P3-T101 note §3.1, owner item 5);
        // anywhere else it stays a malformed `Bearer` header. Declared before the credentials
        // that borrow it.
        let basic = match header {
            Ok(Some(text)) if surface == Surface::FlightSql => basic_header(text),
            _ => BasicHeader::NotBasic,
        };
        let mut credentials = Credentials::new(peer, surface);
        credentials.peer_leaf = peer_leaf;
        match (header, &basic) {
            (Ok(None), _) => {}
            (Err(()), _) | (Ok(Some(_)), BasicHeader::Malformed) => credentials.malformed = true,
            (Ok(Some(_)), BasicHeader::Credentials(b)) => credentials = credentials.with_basic(b),
            // One header, readable as text: its `Bearer` token, if it is one.
            (Ok(Some(text)), BasicHeader::NotBasic) => {
                credentials = credentials.with_authorization_header(text);
            }
        }
        let caller = authenticator
            .authenticate(&credentials)
            .await
            .map_err(Refusal::Failure)?;
        if caller.program.is_some() {
            // A confirmed program never acts as itself: it names a person and an agent, and the
            // platform answers who they are when the session opens. The statement API takes none,
            // as it takes no act-as: a kept statement is read back without a session opening.
            let server = self.impersonation.as_ref();
            return match server.filter(|_| surface != Surface::Statement) {
                Some(server) => {
                    act_as::named(server, headers, peer, caller, surface).map_err(Refusal::Error)
                }
                None => Err(self.no_impersonation(&caller, Some(peer), surface)),
            };
        }
        if caller.role.is_none() {
            // ADR 0046 §2: no role, no session. `Browse` is the least any role holds.
            let error = insufficient_permissions(
                &caller.principal,
                &Securable::System("cluster".to_owned()),
                Privilege::Browse,
            );
            tracing::warn!(
                target: "krishiv::audit",
                principal = %caller.principal.name,
                method = caller.method.as_str(),
                surface = surface.as_str(),
                error_class = error.error_class().name(),
                "refused a caller with no role"
            );
            if let Some(d) = &self.denials {
                d.refused(
                    surface,
                    &caller.principal,
                    &Securable::System("cluster".to_owned()),
                    Privilege::Browse,
                );
            }
            return Err(Refusal::Error(error));
        }
        if !act_as::asks(headers) {
            return Ok(caller);
        }
        // The statement API takes no act-as in v1 (ADR 0067 §1, design HQ17).
        let Some(server) = self
            .impersonation
            .as_ref()
            .filter(|_| surface != Surface::Statement)
        else {
            return Err(self.no_impersonation(&caller, Some(peer), surface));
        };
        act_as::resolve(server, headers, peer, caller, surface)
            .await
            .map_err(Refusal::Error)
    }

    /// The refusal of act-as metadata on a listener that decides none (authentication off, or
    /// no [`ConnectAuth::with_impersonation`]) or on a surface that takes none
    /// ([`Surface::Statement`]): never ignored (P3-T061 §4.2 rule 1).
    fn no_impersonation(
        &self,
        caller: &Authenticated,
        peer: Option<SocketAddr>,
        surface: Surface,
    ) -> Refusal {
        tracing::warn!(
            target: "krishiv::audit",
            listener = surface.as_str(),
            caller = %caller.principal.name,
            decision = "denied",
            reason_code = "no_impersonation",
            remote_addr = peer.map(tracing::field::display),
            "impersonation"
        );
        if let Some(d) = &self.denials {
            d.impersonation_refused(&caller.principal.name);
        }
        Refusal::Error(krishiv_session::auth::Denial::NoPrivilege.error())
    }

    /// The caller of `request`: what [`AuthLayer`] attached to it, or the local user with
    /// authentication off. The refusal's log line names the request's surface
    /// ([`request_surface`]).
    ///
    /// # Errors
    /// `UNAUTHENTICATED` when authentication is on and nothing was attached (the service runs
    /// without the layer): fail closed.
    pub fn caller<T>(&self, request: &Request<T>) -> Result<Authenticated, Status> {
        if !self.is_enabled() {
            return Ok(self.local());
        }
        request
            .extensions()
            .get::<Authenticated>()
            .cloned()
            .ok_or_else(|| {
                tracing::error!(
                    target: "krishiv::auth",
                    surface = request_surface(request).as_str(),
                    "a request reached the service without authentication"
                );
                failure_status(AuthFailure::Missing)
            })
    }
}

/// The surface [`AuthLayer`] recorded for `request` (P3-T101 §2 H2, §15 m6): `Connect` when the
/// request did not pass the layer (Connect's own unit tests).
#[must_use]
pub fn request_surface<T>(request: &Request<T>) -> Surface {
    request
        .extensions()
        .get::<Surface>()
        .copied()
        .unwrap_or(Surface::Connect)
}

/// Why [`ConnectAuth::authenticate_refusal`] refused a request.
#[derive(Debug)]
pub(crate) enum Refusal {
    /// The credentials: missing or bad (`UNAUTHENTICATED`), or not checkable now (retryable).
    Failure(AuthFailure),
    /// A caller whose credentials were good, refused for who it is or asks to be: no role,
    /// act-as. The error's class and SQLSTATE are the answer's.
    Error(KrishivError),
    /// A caller whose credentials were good, refused for a malformed request header (an
    /// unreadable read-only header): the client's request is wrong, not its identity.
    Invalid(KrishivError),
}

impl Refusal {
    /// The gRPC status of the refusal.
    pub(crate) fn status(&self) -> Status {
        match self {
            Self::Failure(f) => failure_status(*f),
            Self::Error(e) | Self::Invalid(e) => status_of(e),
        }
    }
}

/// The gRPC status of an authentication failure (the failure is logged and counted by the
/// authenticator; the status never carries the credential).
fn failure_status(failure: AuthFailure) -> Status {
    if failure.is_retryable() {
        Status::unavailable(failure.message())
    } else {
        Status::unauthenticated(failure.message())
    }
}

/// The session factory of an authenticated server (design §3.6): each caller's session acts
/// for its principal under `PathPrefixPolicy(RolePolicy(role))` on `base`'s runtime. Client
/// code needs admin until the T014b sandbox merges (ADR 0046 N1). The path confinement of
/// `config` (`krishiv.io.local.allowedRoots`, `krishiv.io.objectStore.allowedPrefixes`) is
/// checked once here, so a bad root fails at startup. Each session counts its denials into
/// `denials` under the surface of the transport it is built for (`connect` or `flight-sql`,
/// `Surface::of`; `krishiv_auth_denied_total`, ADR 0046 §8, P3-T101 §2 H3).
///
/// # Errors
/// What `PathPrefixPolicy::from_config` refuses (`KRISHIV_INVALID_CONFIG_VALUE`).
pub fn role_sessions(
    base: Session,
    config: &Config,
    denials: Arc<DeniedCounts>,
) -> Result<Box<SessionFactory>, KrishivError> {
    provider_sessions(base, config, denials, None)
}

/// A provider that joins the role matrix in each caller's policy (ADR 0049 §1): `policy` builds
/// one session's member, and `roles_decide_data` says whether the role matrix still decides data
/// securables (`roles` is listed) or only the server's own objects ([`SystemOnlyPolicy`]).
#[derive(Clone)]
pub struct ExtraProvider {
    /// One session's member.
    pub policy: Arc<dyn Fn() -> Arc<dyn AccessPolicy> + Send + Sync>,
    /// Whether the role matrix decides data securables too.
    pub roles_decide_data: bool,
}

impl std::fmt::Debug for ExtraProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtraProvider")
            .field("roles_decide_data", &self.roles_decide_data)
            .finish_non_exhaustive()
    }
}

/// The policy of one caller's session, by its role: `PathPrefixPolicy` over the role matrix, joined
/// with the extra provider when there is one.
fn caller_policy(
    base: &Session,
    config: &Config,
    extra: Option<ExtraProvider>,
) -> impl Fn(Option<Role>) -> Result<PathPrefixPolicy, KrishivError> + Send + Sync + use<> {
    let config = config.clone();
    let operator_scopes = base.runtime().operator_secret_scopes();
    move |role: Option<Role>| {
        let roles: Arc<dyn AccessPolicy> = Arc::new(
            RolePolicy::new(role, Role::Admin, PolicyVersion(0))
                .with_operator_scopes(Arc::clone(&operator_scopes)),
        );
        let inner = match &extra {
            None => roles,
            Some(extra) => {
                let roles: Arc<dyn AccessPolicy> = if extra.roles_decide_data {
                    roles
                } else {
                    Arc::new(SystemOnlyPolicy::new(roles))
                };
                Arc::new(IntersectionPolicy::new(vec![roles, (extra.policy)()]))
            }
        };
        PathPrefixPolicy::from_config(&config, inner)
    }
}

/// Builds the session of one MCP tool call, for the principal and role of its token.
pub type McpSessionFactory = dyn Fn(Principal, Role) -> Result<Session, KrishivError> + Send + Sync;

/// The session factory of the MCP HTTP route: each call's session acts for the token's principal
/// under the policy [`provider_sessions`] gives the same caller over Connect. It only reads, runs
/// built-in functions only, and leaves `${...}` in a statement as written, whatever
/// `krishiv.server.sql.substituteEnvironment` says. Denials are counted under the admin
/// listener's surface, which serves the route.
///
/// # Errors
/// As [`role_sessions`].
pub fn mcp_sessions(
    base: Session,
    config: &Config,
    denials: Arc<DeniedCounts>,
    extra: Option<ExtraProvider>,
) -> Result<Box<McpSessionFactory>, KrishivError> {
    mcp_factory(
        base,
        config,
        denials,
        extra,
        Session::new_built_ins_only_session_as_with_profile,
    )
}

/// The session factory of the MCP write tool: a session of [`mcp_sessions`] that may also write,
/// where the same policy allows it. It reads and writes no file path a statement names. A
/// read-only `base` gives read-only sessions.
///
/// # Errors
/// As [`role_sessions`].
pub fn mcp_write_sessions(
    base: Session,
    config: &Config,
    denials: Arc<DeniedCounts>,
    extra: Option<ExtraProvider>,
) -> Result<Box<McpSessionFactory>, KrishivError> {
    mcp_factory(
        base,
        config,
        denials,
        extra,
        Session::new_built_ins_only_no_paths_session_as_with_profile,
    )
}

/// The factory over `open`, the constructor that sets what the session may do.
fn mcp_factory(
    base: Session,
    config: &Config,
    denials: Arc<DeniedCounts>,
    extra: Option<ExtraProvider>,
    open: fn(&Session, Principal, Arc<dyn AccessPolicy>, SparkProfile) -> Session,
) -> Result<Box<McpSessionFactory>, KrishivError> {
    let policy = caller_policy(&base, config, extra);
    policy(None)?;
    Ok(Box::new(move |principal: Principal, role: Role| {
        let policy: Arc<dyn AccessPolicy> = Arc::new(policy(Some(role))?);
        let session = open(&base, principal, policy, base.spark_profile());
        session.count_denials(Arc::clone(&denials), Surface::Admin);
        Ok(session)
    }))
}

/// [`role_sessions`] with another provider: each caller's policy is then
/// `PathPrefixPolicy(IntersectionPolicy[role matrix, extra])`, so the caller needs both to allow
/// (owner Q6), and the path confinement is still asked first.
///
/// # Errors
/// As [`role_sessions`].
pub fn provider_sessions(
    base: Session,
    config: &Config,
    denials: Arc<DeniedCounts>,
    extra: Option<ExtraProvider>,
) -> Result<Box<SessionFactory>, KrishivError> {
    let policy = caller_policy(&base, config, extra);
    policy(None)?;
    Ok(Box::new(
        move |caller: &Authenticated, transport: Transport, profile: Option<SparkProfile>| {
            let policy: Arc<dyn AccessPolicy> = Arc::new(policy(caller.role)?);
            let profile = profile.unwrap_or_else(|| base.spark_profile());
            // Read-only (ON-E1), no-paths (WR-1) and data-only are the session's for its life.
            let session = base.new_session_for(caller, policy, profile);
            // The manager builds sessions for its listener's services only (Connect, Flight SQL).
            let surface = Surface::of(transport).unwrap_or(Surface::Connect);
            session.count_denials(Arc::clone(&denials), surface);
            Ok(session)
        },
    ))
}

/// Opens a session for a principal that no request brought: the owner of a materialized view whose
/// scheduled refresh runs.
pub type OwnerSessionFactory = dyn Fn(Principal) -> Result<Session, KrishivError> + Send + Sync;

/// The sessions of an authenticated server for a principal known by name only, under the policy
/// [`provider_sessions`] gives the same principal; `None` when that policy also takes the caller's
/// role, which comes with a token and is not known here.
///
/// # Errors
/// As [`role_sessions`].
pub fn owner_sessions(
    base: Session,
    config: &Config,
    denials: Arc<DeniedCounts>,
    extra: Option<ExtraProvider>,
) -> Result<Option<Arc<OwnerSessionFactory>>, KrishivError> {
    let Some(extra) = extra.filter(|e| !e.roles_decide_data) else {
        return Ok(None);
    };
    let policy = caller_policy(&base, config, Some(extra));
    policy(None)?;
    Ok(Some(Arc::new(move |principal: Principal| {
        // Without a role the server's own objects are refused; the provider decides the data.
        let session = base.new_session_as(principal, Arc::new(policy(None)?));
        session.count_denials(Arc::clone(&denials), Surface::Connect);
        Ok(session)
    })))
}

/// What a Connect session is bound to (module docs): the session manager's key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SessionOwner {
    method: Method,
    kind: PrincipalKind,
    tenant: Option<String>,
    name: String,
    /// The service acting for the principal (P3-T061 note A4): a front end acting for alice
    /// and alice herself, or two front ends acting for her, never share a session.
    delegated_by: Option<String>,
    /// An impersonated principal's groups, sorted and without repeats (the act-as identity
    /// pinned per session, P3-T061 §4.2 rule 5); empty for a principal that authenticated
    /// itself, whose groups may change between two tokens.
    act_as_groups: Vec<String>,
    /// Whether the session only reads (ON-E1): a read-only and a writable session of one caller
    /// never share a session id.
    read_only: bool,
    /// Whether the session is a no-paths one (WR-1), for the same reason.
    no_paths: bool,
    /// The agent a confirmed program acts for: two agents of one person never share a session.
    actor: Option<String>,
    /// The app the session acts for (DP-E1): two apps of one person, or an app and the person,
    /// never share a session.
    acting_app: Option<String>,
    /// The id of the token a confirmed program checked: a new token is a new session, and a new
    /// check with the platform.
    token_id: Option<String>,
    /// Whether the session is a data-only one (`impersonationDataOnly`), for the same reason.
    data_only: bool,
}

impl SessionOwner {
    /// The owner `caller`'s sessions belong to.
    #[must_use]
    pub fn of(caller: &Authenticated) -> Self {
        Self {
            method: caller.method,
            kind: caller.principal.kind,
            tenant: caller.principal.tenant.clone(),
            name: caller.principal.name.clone(),
            delegated_by: caller.principal.delegated_by.clone(),
            act_as_groups: if caller.principal.delegated_by.is_some() {
                let mut groups = caller.principal.groups.clone();
                groups.sort_unstable();
                groups.dedup();
                groups
            } else {
                Vec::new()
            },
            read_only: caller.read_only,
            no_paths: caller.no_paths,
            actor: caller.principal.actor.clone(),
            acting_app: caller.principal.acting_app.clone(),
            // Other callers have a token id too, which changes at each refresh of one session.
            token_id: caller.program.as_ref().and(caller.token_id.clone()),
            data_only: caller.data_only,
        }
    }

    /// The owner a statement of the statement API belongs to: every part but the token id, which
    /// changes while a program polls one statement. Another front end's groups, another agent and
    /// a caller with other modes (read-only, no paths) are other owners. So is the app: it never reads or
    /// replays the person's own statements, nor another app's, and the person never replays an app's.
    #[must_use]
    pub(crate) fn statement_key(&self) -> Self {
        Self {
            token_id: None,
            ..self.clone()
        }
    }

    /// A digest of [`Self::statement_key`] that names the same owner in another process: what a
    /// kept result in object storage records (ADR 0067 §8). It starts with a version tag, so a
    /// record written under another digest matches no caller and is answered as unknown.
    #[must_use]
    pub(crate) fn fingerprint(&self) -> String {
        use sha2::{Digest as _, Sha256};
        // Every field is named, so a new one cannot be left out of the digest by accident.
        let Self {
            method,
            kind,
            tenant,
            name,
            delegated_by,
            act_as_groups,
            read_only,
            no_paths,
            data_only,
            actor,
            acting_app,
            token_id: _,
        } = self;
        let method = format!("{method:?}");
        let kind = format!("{kind:?}");
        let mut hash = Sha256::new();
        hash.update(b"krishiv.statement.owner.v2\0");
        // Each part is tagged and length-prefixed, so no two owners hash the same bytes.
        let part = |hash: &mut Sha256, p: Option<&str>| match p {
            Some(p) => {
                hash.update([1]);
                hash.update((p.len() as u64).to_le_bytes());
                hash.update(p.as_bytes());
            }
            None => hash.update([0]),
        };
        for p in [
            Some(method.as_str()),
            Some(kind.as_str()),
            tenant.as_deref(),
            Some(name.as_str()),
            delegated_by.as_deref(),
            actor.as_deref(),
        ] {
            part(&mut hash, p);
        }
        hash.update([
            u8::from(*read_only),
            u8::from(*no_paths),
            u8::from(*data_only),
        ]);
        hash.update((act_as_groups.len() as u64).to_le_bytes());
        for group in act_as_groups {
            part(&mut hash, Some(group));
        }
        // Only when there is one, so a digest kept before there were apps still matches.
        if let Some(app) = acting_app {
            part(&mut hash, Some(app));
        }
        hash.finalize().iter().map(|b| format!("{b:02x}")).collect()
    }

    /// The owner `krishiv.connect.maxSessionsPerPrincipal` counts under: this one without the
    /// act-as groups, which are the front end's own claim (review m1), so one front end acting
    /// for one user has one cap whatever groups it sends. Flight SQL's per-principal handle caps
    /// count under it too (P3-T101 §2 H6, §4.1). The read-only flag is dropped too: a caller's
    /// read-only and writable sessions count under one cap. So is the app: its own, smaller share
    /// of that cap is counted beside it ([`Self::acting_app`]).
    #[must_use]
    pub fn cap_key(&self) -> Self {
        Self {
            act_as_groups: Vec::new(),
            read_only: false,
            no_paths: false,
            actor: None,
            acting_app: None,
            token_id: None,
            data_only: false,
            ..self.clone()
        }
    }

    /// Whose slot an idempotency key of `/api/sql/v1` takes: [`Self::cap_key`] with the app, so one
    /// person's callers share a key (and are answered with a conflict when they differ, by
    /// [`Self::statement_key`]) while an app's keys are its own.
    #[must_use]
    pub(crate) fn key_owner(&self) -> Self {
        Self {
            acting_app: self.acting_app.clone(),
            ..self.cap_key()
        }
    }

    /// The app the owner's sessions act for, if any.
    #[must_use]
    pub fn acting_app(&self) -> Option<&str> {
        self.acting_app.as_deref()
    }
}

/// A Spark Connect RPC (`spark.connect.SparkConnectService`, Spark 4.3.0).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Rpc {
    /// `ExecutePlan`; its commands are classified by [`check_command`].
    ExecutePlan,
    /// `AnalyzePlan`: `Browse` on what the plan names for most analyses; its `persist` /
    /// `unpersist` subtypes are [`Check::SideEffect`] (`analyze` enforces it) and `input_files` is
    /// `Select` on the paths (ADR 0046 §3b).
    AnalyzePlan,
    /// `Config`.
    Config,
    /// `AddArtifacts`.
    AddArtifacts,
    /// `ArtifactStatus`.
    ArtifactStatus,
    /// `Interrupt`.
    Interrupt,
    /// `ReattachExecute`.
    ReattachExecute,
    /// `ReleaseExecute`.
    ReleaseExecute,
    /// `ReleaseSession`.
    ReleaseSession,
    /// `FetchErrorDetails`.
    FetchErrorDetails,
    /// `CloneSession`.
    CloneSession,
    /// `GetStatus`.
    GetStatus,
}

/// What a request is checked as (ADR 0046 §3b).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Check {
    /// Nothing beyond the session lookup, which is keyed by the caller: its own sessions and
    /// operations, every role.
    OwnSession,
    /// The securables of the resolved plan, which the session's analyzer asks the policy
    /// about when it runs the plan (and, for SQL text, the statement classifier, statement by
    /// statement).
    Plan,
    /// A non-durable side effect (`checkpoint_command`; `AnalyzePlan` `persist` / `unpersist`):
    /// the plan's securables plus the operator floor of the ADR 0046 §3 side-effect row
    /// (a viewer is refused even for a plan that reads no table): [`enforce`] asks `Operate` on
    /// `System("cache")` before anything is registered or held.
    SideEffect,
    /// `StartRun`: [`Check::SideEffect`], except in a no-paths session, which
    /// runs it without the operator floor (its policy refuses `Operate` to
    /// every role): the deploy and the run ask the caller's grants about each
    /// dataset, and the pipeline's own statements keep the no-path rule.
    PipelineRun,
    /// The `Write` class: `Modify` on the target, plus `Create` when the save mode makes one,
    /// plus the source plan's securables, through the session's write path (P3-T012 runs it).
    Write,
    /// `privilege` on `securable`, recorded as `class` when denied, before anything runs.
    Privilege {
        /// What is asked about.
        securable: Securable,
        /// The privilege needed.
        privilege: Privilege,
        /// The statement class an audit record names.
        class: StatementClass,
    },
    /// Refused for every role: not supported in P3 (ADR 0046 §3b); `what` names it.
    Unsupported(&'static str),
}

/// The `System` securable of the session's cache, which the side-effect floor asks `Operate` on.
const SYSTEM_CACHE: &str = "cache";

/// The class of client code: `Usage` on `System("udf")` (ADR 0046 §3b, §4).
pub(crate) fn client_code() -> Check {
    Check::Privilege {
        securable: Securable::System(SYSTEM_UDF.to_owned()),
        privilege: Privilege::Usage,
        class: StatementClass::Session,
    }
}

/// The class of `rpc` (ADR 0046 §3b). `ExecutePlan` and `AnalyzePlan` are [`Check::Plan`]: a
/// command is classified further by [`check_command`].
#[must_use]
pub fn check_rpc(rpc: Rpc) -> Check {
    match rpc {
        Rpc::ExecutePlan | Rpc::AnalyzePlan => Check::Plan,
        // Code the server may run: `Usage` on `System("udf")`.
        Rpc::AddArtifacts => client_code(),
        // A `Config.set` of an admin key needs `Manage` on the cluster: the key's
        // `SettableBy`, checked by the same path as SQL `SET`.
        Rpc::Config
        | Rpc::ArtifactStatus
        | Rpc::Interrupt
        | Rpc::ReattachExecute
        | Rpc::ReleaseExecute
        | Rpc::ReleaseSession
        | Rpc::FetchErrorDetails
        | Rpc::CloneSession
        | Rpc::GetStatus => Check::OwnSession,
    }
}

/// The class of `command` (ADR 0046 §3b). A command without a type is [`Check::Plan`]: the
/// translation refuses it.
#[must_use]
pub fn check_command(command: &pb::Command) -> Check {
    let Some(command) = &command.command_type else {
        return Check::Plan;
    };
    match command {
        CommandType::SqlCommand(_) => Check::Plan,
        CommandType::CheckpointCommand(_) => Check::SideEffect,
        CommandType::WriteOperation(_)
        | CommandType::WriteOperationV2(_)
        | CommandType::MergeIntoTableCommand(_) => Check::Write,
        CommandType::CreateDataframeView(view) => {
            if view.is_global {
                // A shared object: the `Ddl` class, as `CREATE GLOBAL TEMPORARY VIEW`.
                Check::Privilege {
                    securable: Securable::Namespace(vec![
                        SESSION_CATALOG.to_owned(),
                        GLOBAL_TEMP.to_owned(),
                    ]),
                    privilege: Privilege::Create,
                    class: StatementClass::Ddl,
                }
            } else {
                // A local temporary view: its plan is checked when it is read.
                Check::OwnSession
            }
        }
        CommandType::RegisterFunction(_)
        | CommandType::RegisterTableFunction(_)
        | CommandType::RegisterDataSource(_) => client_code(),
        CommandType::GetResourcesCommand(_) | CommandType::RemoveCachedRemoteRelationCommand(_) => {
            Check::OwnSession
        }
        CommandType::MlCommand(ml) => match &ml.command {
            // A stock client sends it before every test and at exit: nothing to clean.
            Some(MlCommandType::CleanCache(_)) => Check::OwnSession,
            Some(
                MlCommandType::Fit(_)
                | MlCommandType::Fetch(_)
                | MlCommandType::Delete(_)
                | MlCommandType::Write(_)
                | MlCommandType::Read(_)
                | MlCommandType::Evaluate(_)
                | MlCommandType::GetCacheInfo(_)
                | MlCommandType::CreateSummary(_)
                | MlCommandType::GetModelSize(_),
            )
            | None => Check::Unsupported("ml_command"),
        },
        CommandType::CreateResourceProfileCommand(_) => {
            Check::Unsupported("create_resource_profile_command")
        }
        CommandType::ExecuteExternalCommand(_) => Check::Unsupported("execute_external_command"),
        // A query writes to its sink; the session checks what it reads and where it writes.
        #[cfg(feature = "streaming")]
        CommandType::WriteStreamOperationStart(_) => Check::Write,
        // The session's own queries.
        #[cfg(feature = "streaming")]
        CommandType::StreamingQueryCommand(_) | CommandType::StreamingQueryManagerCommand(_) => {
            Check::OwnSession
        }
        // Defining a graph only changes the session; running one writes its datasets, whose own
        // privileges the deploy and the run check.
        CommandType::PipelineCommand(c) => match &c.command_type {
            Some(
                PipelineCommandType::CreateDataflowGraph(_)
                | PipelineCommandType::DropDataflowGraph(_)
                | PipelineCommandType::DefineOutput(_)
                | PipelineCommandType::DefineFlow(_)
                | PipelineCommandType::DefineSqlGraphElements(_),
            ) => Check::OwnSession,
            Some(PipelineCommandType::StartRun(_)) => Check::PipelineRun,
            _ => Check::Unsupported("pipeline_command"),
        },
        #[cfg(not(feature = "streaming"))]
        CommandType::WriteStreamOperationStart(_)
        | CommandType::StreamingQueryCommand(_)
        | CommandType::StreamingQueryManagerCommand(_) => Check::Unsupported("streaming commands"),
        CommandType::StreamingQueryListenerBusCommand(_) => {
            Check::Unsupported("streaming commands")
        }
        // `PersistPythonFunction` keeps client code another session will run: the class of `register_function`.
        // Any other command extension has no declared class and is refused.
        CommandType::Extension(any)
            if any.type_url
                == format!(
                    "{}PersistPythonFunction",
                    krishiv_connect::extension::TYPE_URL_PREFIX
                ) =>
        {
            client_code()
        }
        CommandType::Extension(_) => Check::Unsupported("extension"),
    }
}

/// Applies the part of `check` that is decided before a request runs: a
/// [`Check::Privilege`] is asked of `session`'s policy. The other classes are applied where
/// the request runs (the session lookup, the analyzer, the write path) or refused by it.
///
/// # Errors
/// `KRISHIV_INSUFFICIENT_PERMISSIONS` (42501) when the session's principal lacks the
/// privilege.
pub async fn enforce(check: &Check, session: &Session) -> Result<(), KrishivError> {
    read_only::allows(check, session)?;
    match check {
        Check::Privilege {
            securable,
            privilege,
            class,
        } => {
            session
                .authorize_privilege(securable, *privilege, *class)
                .await
        }
        // The operator floor of the non-durable side-effect row: `Operate` on the session's cache
        // (an operator and an admin hold it, a viewer does not, whatever the plan reads).
        Check::PipelineRun if session.is_no_paths() => Ok(()),
        Check::SideEffect | Check::PipelineRun => {
            session
                .authorize_privilege(
                    &Securable::System(SYSTEM_CACHE.to_owned()),
                    Privilege::Operate,
                    StatementClass::Session,
                )
                .await
        }
        Check::OwnSession | Check::Plan | Check::Write | Check::Unsupported(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests;
