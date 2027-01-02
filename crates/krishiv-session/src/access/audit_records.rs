// SPDX-License-Identifier: Apache-2.0
//! The `krishiv::audit` records of `access`: a refusal (and its audit event) and a change an
//! access-control statement made.

use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::access_control::{AccessCommand, GrantPrivileges};
use krishiv_sql::StatementClass;

use super::no_paths::refusal_provider;
use super::statement_context;
use crate::session::{QueryEnv, Session, SessionState};

/// Logs `result`'s denial, if it is one, as a structured audit record
/// (target `krishiv::audit`): the principal, the class of what was denied,
/// and the denial (privilege and securable; never the policy's reason).
pub(crate) fn audit<T>(
    session: &Session,
    class: StatementClass,
    result: Result<T, KrishivError>,
) -> Result<T, KrishivError> {
    result.map_err(|e| {
        if e.error_class() == ErrorClass::KrishivInsufficientPermissions {
            log_denial(&session.state, class, &e);
        }
        session.read_only_refusal(class, e)
    })
}

/// [`audit`] of a query's read check, unless `env` is a trial analysis
/// ([`QueryEnv::quiet_denials`]), whose denials are not logged.
pub(crate) fn audit_read<T>(
    session: &Session,
    env: &QueryEnv,
    result: Result<T, KrishivError>,
) -> Result<T, KrishivError> {
    if env.quiet_denials() {
        return result;
    }
    audit(session, StatementClass::Read, result)
}

/// The audit record of the denial `e` (see [`audit`]): also written when
/// an access check fails closed because it cannot name what a statement
/// touches (`KRISHIV_UNSUPPORTED_FEATURE`).
///
/// It is the one record of a refusal (review M4): a provider only counts it. `provider` is the
/// `krishiv_access_denied_total` label of who decided: with the grants provider `grants` or
/// `roles` (the role matrix decides `System(..)` and the `system` catalog), without it `roles`;
/// `policy_epoch` is the policy's version (the grants epoch mixed in); the query id is the
/// enclosing span's.
pub(crate) fn log_denial(session: &SessionState, class: StatementClass, e: &KrishivError) {
    log_denial_by(session, class, e, None);
}

/// The `provider` label of a refusal the read-only rule of a read-only session made itself, before
/// any policy was asked (ON-E1): a statement class, a setting, a temporary view.
pub(super) const READ_ONLY_PROVIDER: &str = "read_only";

/// ON-E1: writes the one `krishiv::audit` record of `e`, a `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` the
/// read-only rule of `session` made itself (no policy was asked, so [`audit`] never sees it), with
/// `provider` `read_only`, and returns `e`. It is not counted: the session's denial counts are by
/// privilege, and no privilege was asked.
pub(crate) fn audit_read_only(
    session: &SessionState,
    class: StatementClass,
    e: KrishivError,
) -> KrishivError {
    log_denial_by(session, class, &e, Some(refusal_provider(session.mode)));
    e
}

/// [`log_denial`] with the `provider` label given (`None`: the policy that decided).
pub(super) fn log_denial_by(
    session: &SessionState,
    class: StatementClass,
    e: &KrishivError,
    provider: Option<&'static str>,
) {
    // A check asks what a statement would need: its refusals are no one's denied access.
    if session.mode == crate::session::SessionMode::Check {
        return;
    }
    if e.error_class() == ErrorClass::KrishivInsufficientPermissions
        && let Some((counts, surface)) = session.denials.get()
        && let Some((_, privilege)) = e
            .message_parameters()
            .iter()
            .find(|(name, _)| *name == "privilege")
    {
        counts.record_named(*surface, privilege);
    }
    // ADR 0046 §5: the client's own `user_id` is recorded, marked unverified, never used.
    let client_user_id = session.activity.client_user_id();
    let provider = if let Some(provider) = provider {
        provider
    } else if session.grants.is_some() {
        crate::grants::denial_provider(e).as_str()
    } else {
        // Another provider in a list (`external`, ADR 0049 §3) names itself; the role matrix otherwise.
        session
            .policy
            .refusal_label()
            .unwrap_or(crate::grants::DecidedBy::Roles.as_str())
    };
    // A refusal of a principal acting for this one (the definer of a `SQL SECURITY DEFINER` view
    // the session read, P3-T062 §2.4) names it: the record shows both.
    let own = krishiv_common::names::quote_parts(std::slice::from_ref(&session.principal.name));
    let acting_as = e
        .message_parameters()
        .iter()
        .find(|(name, _)| *name == "principal")
        .map(|(_, p)| p.clone())
        .filter(|p| *p != own);
    tracing::warn!(
        target: "krishiv::audit",
        principal = %session.principal.name,
        acting_as = acting_as.as_deref(),
        delegated_by = session.principal.delegated_by.as_deref(),
        actor = session.principal.actor.as_deref(),
        acting_app = session.principal.acting_app.as_deref(),
        definer_for = session.principal.definer_for.as_deref(),
        client_user_id_unverified = client_user_id.as_deref(),
        statement_class = class.name(),
        error_class = e.error_class().name(),
        denial = %e,
        decision = "deny",
        provider,
        policy_epoch = session.policy.version().0,
        "access denied"
    );
    // The same refusal as an audit event (SN3; design P3-E9 §3.2), for a host's sink.
    let param = |name: &str| {
        e.message_parameters()
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.clone())
            .unwrap_or_default()
    };
    session
        .runtime
        .events()
        .audit(crate::events::AuditEventKind::AccessDenied {
            principal: session.principal.name.clone(),
            acting_as,
            delegated_by: session.principal.delegated_by.clone(),
            securable: param("securable"),
            privilege: param("privilege"),
            provider: provider.to_owned(),
            error_class: e.error_class().name().to_owned(),
            session_id: Some(session.queries.session_id().to_owned()),
            query_id: statement_context::StatementContext::current().and_then(|c| c.query_id()),
        });
}

/// Writes the one `krishiv::audit` record of an access-control statement that changed something
/// (a grant, a role or a role's members): who ran it, on what `object`, and what it asked for. A
/// statement that changed nothing leaves none. `policy_epoch` is the version after the change.
///
/// At `WARN`, as the refusals: a server that logs only warnings keeps both.
pub(crate) fn log_access_change(
    session: &SessionState,
    class: StatementClass,
    command: &AccessCommand,
    object: &str,
) {
    let mut privileges = None;
    let mut grant_option = None;
    let mut to = &[][..];
    match command {
        AccessCommand::Grant {
            privileges: p,
            grantees,
            with_grant_option,
            ..
        } => {
            privileges = Some(p);
            grant_option = Some(*with_grant_option);
            to = grantees;
        }
        AccessCommand::Revoke {
            privileges: p,
            grantees,
            grant_option_only,
            ..
        } => {
            privileges = Some(p);
            grant_option = Some(*grant_option_only);
            to = grantees;
        }
        AccessCommand::GrantRole { grantees, .. } | AccessCommand::RevokeRole { grantees, .. } => {
            to = grantees;
        }
        _ => {}
    }
    let privileges = privileges.map(privileges_text);
    let grantees = to
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let client_user_id = session.activity.client_user_id();
    tracing::warn!(
        target: "krishiv::audit",
        principal = %session.principal.name,
        delegated_by = session.principal.delegated_by.as_deref(),
        definer_for = session.principal.definer_for.as_deref(),
        client_user_id_unverified = client_user_id.as_deref(),
        statement_class = class.name(),
        statement = command.name(),
        object,
        privileges = privileges.as_deref(),
        grant_option,
        grantees = (!grantees.is_empty()).then_some(grantees.as_str()),
        decision = "allow",
        policy_epoch = session.policy.version().0,
        "access changed"
    );
}

/// The privileges of a `GRANT` / `REVOKE` as written: `SELECT (a, b), MODIFY`.
fn privileges_text(privileges: &GrantPrivileges) -> String {
    match privileges {
        GrantPrivileges::List(list) => list
            .iter()
            .map(|p| {
                if p.columns.is_empty() {
                    p.privilege.to_string()
                } else {
                    format!(
                        "{} ({})",
                        p.privilege,
                        p.columns
                            .iter()
                            .map(|c| krishiv_common::names::quote_parts(std::slice::from_ref(c)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                }
            })
            .collect::<Vec<_>>()
            .join(", "),
        _ => "ALL PRIVILEGES".to_owned(),
    }
}
