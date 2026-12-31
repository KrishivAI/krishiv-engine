// SPDX-License-Identifier: Apache-2.0
//! The server's schedule of materialized views with `REFRESH EVERY`.

use std::sync::Arc;

use krishiv_common::config::{Config, IVM_SESSION_STATEMENTS_ENABLED};
use krishiv_common::principal::Principal;
use krishiv_connect_server::owner_sessions;
use krishiv_session::Session;
use krishiv_session::auth::DeniedCounts;
use krishiv_session::mv::{OwnerSessions, ViewSchedule};

use super::{extra_provider, flag};

/// Starts the schedule. `None`, with a line on standard error when stored views wait for one, where the
/// server cannot tell what a view's owner may do without the role in the owner's token, or where only
/// pipelines refresh views.
#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
pub(super) fn start(
    base: &Session,
    config: &Config,
    authenticated: bool,
    denials: Arc<DeniedCounts>,
) -> Result<Option<ViewSchedule>, String> {
    let (sessions, why): (Option<Arc<OwnerSessions>>, _) =
        if !flag(config, &IVM_SESSION_STATEMENTS_ENABLED, true) {
            (None, "krishiv.ivm.sessionStatements.enabled is false")
        } else if authenticated {
            let extra = extra_provider(base.runtime(), config)?;
            let sessions =
                owner_sessions(base.clone(), config, denials, extra).map_err(|e| e.to_string())?;
            (
                sessions,
                "it needs a server without authentication or with krishiv.access.provider=external",
            )
        } else {
            // Every caller of this server is its local user, under the base session's policy.
            let base = base.clone();
            let sessions = move |_: Principal| Ok(base.new_session());
            (Some(Arc::new(sessions)), "")
        };
    if let Some(sessions) = sessions {
        return base
            .start_view_schedule(sessions)
            .map(Some)
            .map_err(|e| e.to_string());
    }
    if base.has_scheduled_views().map_err(|e| e.to_string())? {
        eprintln!(
            "krishiv server: materialized views with REFRESH EVERY are not refreshed on a schedule: {why}"
        );
    }
    Ok(None)
}
