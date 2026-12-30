// SPDX-License-Identifier: Apache-2.0
//! The platform's say in who opens a session on this server (MCP-E3): the gate built from
//! `krishiv.platform.accessCheck.*`, how the session manager and the admin listener ask it, and
//! the start-up check that programs which need its word have it.

use std::sync::Arc;

use krishiv_common::config::{Config, ConfigValue};
use krishiv_common::error::ErrorClass;
use krishiv_connect_server::SessionManager;
use krishiv_connect_server::auth::SessionOpenGate;
use krishiv_server::access_check::{AccessCheckConfig, HttpAccessCheck};
use krishiv_server::guard::Refusal;
use krishiv_server::session_guard::ComputeCheck;
use krishiv_session::auth::AuthConfig;

/// Asks the platform before every new Connect, Flight SQL and statement-API session when there is a
/// `gate` ([`open_gate`]; MCP-E3 PR 1, SES-E1a: a compute the platform runs).
pub(super) fn with_open_gate(
    manager: SessionManager,
    gate: Option<&Arc<SessionOpenGate>>,
) -> SessionManager {
    match gate {
        Some(gate) => manager.with_open_gate(Arc::clone(gate)),
        None => manager,
    }
}

/// The admin listener's question to the same `gate`: may this caller use the compute at all? A
/// platform token's role holds on every compute of the install, so it does not answer that. Any
/// failure but a refusal is "cannot tell now", never a yes.
pub(super) fn compute_check(gate: Arc<SessionOpenGate>) -> Arc<ComputeCheck> {
    Arc::new(move |caller| {
        let gate = Arc::clone(&gate);
        Box::pin(async move {
            // No session is opened: the label only tells the audit records apart.
            match gate.admit(caller, "admin-listener").await {
                Ok(_) => Ok(()),
                Err(e) if e.error_class() == ErrorClass::KrishivComputeRunRequired => {
                    Err(Refusal::Denied)
                }
                Err(_) => Err(Refusal::Unavailable),
            }
        })
    })
}

/// A program of `krishiv.auth.program.confirmedRoles` may open a session only on the platform's word
/// (MCP-E3), so naming one without the access check stops the start.
///
/// # Errors
/// Confirmed roles are set and `krishiv.platform.accessCheck.url` is not.
pub(super) fn check_confirmed_programs(auth: &AuthConfig, config: &Config) -> Result<(), String> {
    let url = &krishiv_common::config::PLATFORM_ACCESS_CHECK_URL;
    let checked = config
        .get(url)
        .and_then(ConfigValue::as_str)
        .is_some_and(|u| !u.is_empty());
    if checked || auth.mtls.program.confirmed.is_empty() {
        return Ok(());
    }
    Err(format!(
        "krishiv.auth.program.confirmedRoles needs {}: the platform confirms each session such a program opens",
        url.key
    ))
}

/// The platform's session-open check, when `krishiv.platform.accessCheck.url` is set.
///
/// # Errors
/// A bad URL, a missing token file or compute id, an unreadable CA file: the server does not start.
pub(super) fn open_gate(config: &Config) -> Result<Option<Arc<SessionOpenGate>>, String> {
    let Some(settings) = AccessCheckConfig::from_config(config).map_err(|e| e.to_string())? else {
        return Ok(None);
    };
    let check = Arc::new(HttpAccessCheck::new(&settings).map_err(|e| e.to_string())?);
    let grants = settings.grants;
    let gate = SessionOpenGate::new(Arc::<HttpAccessCheck>::clone(&check), settings.compute_id);
    let gate = if grants {
        gate.with_grant_keeper(check)
    } else {
        gate
    };
    Ok(Some(Arc::new(gate)))
}

#[cfg(test)]
mod tests {
    use krishiv_connect_server::SessionLimits;
    use krishiv_session::Session;

    use super::*;

    fn config(pairs: &[(&str, &str)]) -> Config {
        let mut c = Config::new();
        for (k, v) in pairs {
            c.set(k, v).unwrap();
        }
        c
    }

    /// MCP-E3: `krishiv.platform.accessCheck.url` puts the gate on the session manager (a create
    /// that skipped it is refused, so it is observable without a platform); a bad setting stops the
    /// start; unset, sessions open as before.
    #[test]
    fn the_access_check_url_gates_new_sessions() {
        let caller = krishiv_session::auth::Authenticated::new(
            krishiv_common::principal::Principal::new(
                "u",
                krishiv_common::principal::PrincipalKind::User,
            ),
            Some(krishiv_session::auth::Role::Admin),
            krishiv_session::auth::Method::Token,
        );
        let id = "00112233-4455-6677-8899-aabbccddeeff";
        let manager =
            || SessionManager::from_base(Session::new().unwrap(), SessionLimits::default());
        let open = with_open_gate(manager(), open_gate(&config(&[])).unwrap().as_ref());
        open.get_or_create(&caller, id, None, "u").unwrap();
        let gate = open_gate(&config(&[
            (
                "krishiv.platform.accessCheck.url",
                "http://127.0.0.1:9/access:check",
            ),
            (
                "krishiv.platform.accessCheck.tokenFile",
                "/nonexistent/token",
            ),
            ("krishiv.compute.id", "cmp-1"),
        ]))
        .unwrap();
        let gated = with_open_gate(manager(), gate.as_ref());
        let e = gated.get_or_create(&caller, id, None, "u").unwrap_err();
        assert_eq!(
            e.error_class(),
            krishiv_common::error::ErrorClass::KrishivComputeAccessCheckUnavailable
        );
        let e = open_gate(&config(&[
            (
                "krishiv.platform.accessCheck.url",
                "http://10.1.2.3/access:check",
            ),
            ("krishiv.platform.accessCheck.tokenFile", "/t"),
            ("krishiv.compute.id", "cmp-1"),
        ]))
        .unwrap_err();
        assert!(e.contains("krishiv.platform.accessCheck.url"), "{e}");
    }
}
