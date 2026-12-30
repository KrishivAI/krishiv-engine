// SPDX-License-Identifier: Apache-2.0

//! The admin listener's router: health, `/metrics`, `krishiv.admin.v1` and the web UI.

use std::net::SocketAddr;
use std::sync::Arc;

use krishiv_common::config::{
    Config, ConfigValue, METRICS_ENABLED, SERVER_MEMBER_ID, UI_ALLOWED_HOSTS, UI_ALLOWED_ORIGINS,
    UI_EMBED_HIDE_ATTRIBUTION, UI_EMBED_LINK_TTL, UI_ENABLED,
};
use krishiv_connect_server::auth::SessionOpenGate;
use krishiv_server::guard::Guard;
use krishiv_server::udf_workers::UdfWorkersProvider;
use krishiv_session::auth::{Authenticated, ServerAuth};
use krishiv_session::{EngineRuntime, Session, Transport};

use super::{allowed_hosts, caller_sessions, flag, metrics_need_token, profile_choice, profiled};

/// Samples another service adds to `/metrics` once it exists (the Flight SQL service is built
/// after the admin router).
pub(super) type LateMetrics =
    Arc<std::sync::OnceLock<Box<dyn Fn() -> krishiv_session::MetricsSnapshot + Send + Sync>>>;

/// How the admin listener opens an authenticated caller's session, for the SQL editor and the admin API's
/// pipeline calls, and the id of the session they are built from, which no client runs in.
fn ui_sessions(
    runtime: &Arc<EngineRuntime>,
    config: &Config,
    denials: Arc<krishiv_session::auth::DeniedCounts>,
) -> Result<(Arc<krishiv_server::session_source::CallerSessions>, String), String> {
    let base = profiled(
        Session::builder().runtime(Arc::clone(runtime)),
        profile_choice(config)?,
    )
    .build()
    .map_err(|e| e.to_string())?;
    let template = base.id().to_owned();
    // These are UI sessions: their denials count under the `ui` surface, where the call arrived (P3-T101 §2 H3).
    let factory = caller_sessions(base, config, denials)?;
    let open = Arc::new(move |caller: &Authenticated| {
        let session = factory(caller, Transport::Ui, None)?;
        // `system.sessions` shows the transport the denials count under.
        session.set_client_info(Transport::Ui, None, None, None);
        Ok(session)
    });
    Ok((open, template))
}

/// The platform's session-open check for those sessions, asked through `gate`.
fn session_admission(
    gate: Arc<SessionOpenGate>,
) -> Arc<krishiv_server::session_source::SessionAdmission> {
    Arc::new(move |caller, session_id| {
        let gate = Arc::clone(&gate);
        let caller = caller.clone();
        let session_id = session_id.to_owned();
        Box::pin(async move {
            // The session is built from the caller, not from the answer, so a confirmed program (whose
            // identity is the answer) gets none here.
            if caller.program.is_some() {
                return Err(gate.refuse_program(&caller, &session_id));
            }
            gate.admit(&caller, &session_id)
                .await
                .map(|admitted| admitted.guard)
        })
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "the admin listener's parts, each built by `run`"
)]
pub(super) fn admin_router(
    runtime: &Arc<EngineRuntime>,
    config: &Config,
    guard: Arc<dyn Guard>,
    auth: Option<Arc<ServerAuth>>,
    ops: &Arc<krishiv_server::admin_v1::DrainOps>,
    startup_auth: Vec<(String, String)>,
    bound: SocketAddr,
    tls: bool,
    late: LateMetrics,
    udf_workers: Option<UdfWorkersProvider>,
    mut templates: Vec<String>,
    editor_gate: Option<Arc<SessionOpenGate>>,
) -> Result<axum::Router, String> {
    let authenticated = auth.is_some();
    let revocable = auth.clone();
    let denials = auth.as_ref().map(|a| a.denials());
    let metrics_on = flag(config, &METRICS_ENABLED, false);
    // With authentication configured every scrape authenticates (ADR 0046 §3c: a viewer
    // service principal); `krishiv.server.metrics.public` opens it only without.
    let public = metrics_on && !authenticated && !metrics_need_token(config, bound);
    // Denials of the admin API count into the same counters as every other surface.
    let admin_denials = auth.as_ref().map_or_else(
        || Arc::new(krishiv_session::auth::DeniedCounts::default()),
        |a| a.denials(),
    );
    let snapshot_runtime = Arc::clone(runtime);
    let metrics = krishiv_server::metrics::metrics_route_guarded(
        metrics_on,
        // With authentication on, the auth counters ride along (ADR 0046 §8).
        Arc::new(move || {
            let mut snapshot = snapshot_runtime.metrics();
            if let Some(auth) = &auth {
                snapshot.merge(&auth.metrics());
            }
            if let Some(more) = late.get() {
                snapshot.merge(&more());
            }
            snapshot
        }),
        (!public).then(|| Arc::clone(&guard)),
    );
    // `krishiv.admin.v1`: gRPC and REST on the admin listener, behind the same guard.
    let member_id = config
        .get(&SERVER_MEMBER_ID)
        .and_then(ConfigValue::as_str)
        .unwrap_or_default();
    let alias_guard = Arc::clone(&guard);
    let mut admin_api = krishiv_server::admin_v1::SessionAdmin::new(Arc::clone(runtime))
        .with_denials(admin_denials)
        .with_startup_auth(startup_auth)
        .with_member_id(member_id)
        .with_ops(Arc::clone(ops));
    if let Some(denials) = &denials {
        let (open, template) = ui_sessions(runtime, config, Arc::clone(denials))?;
        templates.push(template);
        admin_api = admin_api.with_sessions(open);
    }
    if let Some(auth) = &revocable {
        // `CheckStatement` starts from the catalogs and defaults a new session gets (ADR 0077).
        let base = profiled(
            Session::builder().runtime(Arc::clone(runtime)),
            profile_choice(config)?,
        )
        .build()
        .map_err(|e| e.to_string())?;
        templates.push(base.id().to_owned());
        admin_api = admin_api.with_statement_checks(base, Arc::clone(auth));
    }
    if let Some(auth) = revocable {
        admin_api = admin_api.with_auth(auth);
    }
    // MCP-E3: the admin API's and the editor's sessions ask the platform as Connect's do.
    if let Some(gate) = &editor_gate {
        admin_api = admin_api.with_session_admission(session_admission(Arc::clone(gate)));
    }
    let admin_v1 = krishiv_server::admin_v1::router(
        Arc::new(admin_api),
        Arc::clone(&guard),
        krishiv_server::admin_v1::AdminConfig::for_listener(bound.ip(), allowed_hosts(config)),
    );
    let base = if cfg!(feature = "ui") && flag(config, &UI_ENABLED, true) {
        let source = krishiv_server::session_source::SessionSource::new(Arc::clone(runtime))
            .map_err(|e| e.to_string())?;
        let mut source = with_stored_history(source, config);
        if let Some(read) = udf_workers {
            source = source.with_udf_workers(read);
        }
        if let Some(denials) = denials {
            // The editor runs a statement as the authenticated caller, in the session a Spark Connect session of
            // that caller gets: the same role matrix and path confinement.
            let (open, template) = ui_sessions(runtime, config, denials)?;
            templates.push(template);
            source = source.with_caller_sessions(open);
        }
        let mut source = source.with_template_sessions(templates);
        if let Some(gate) = editor_gate {
            source = source.with_session_admission(session_admission(gate));
        }
        // The `Host` allowlist (DNS rebinding, T-W5): on a loopback address the loopback names and
        // `krishiv.ui.allowedHosts`; on another address only when names are configured. The environment variable
        // `KRISHIV_UI_ALLOWED_HOSTS` adds names to either.
        let configured = config
            .get(&UI_ALLOWED_HOSTS)
            .and_then(ConfigValue::as_str)
            .unwrap_or("")
            .to_owned();
        let from_env = std::env::var("KRISHIV_UI_ALLOWED_HOSTS").unwrap_or_default();
        // Who may frame the embeddable views (T071): invalid origins stop the start, as a bad host would not.
        let origins = krishiv_server::embed::parse_origins(
            config
                .get(&UI_ALLOWED_ORIGINS)
                .and_then(ConfigValue::as_str)
                .unwrap_or(""),
        )?;
        let embed = krishiv_server::embed::EmbedPolicy::new(
            origins,
            config
                .get(&UI_EMBED_HIDE_ATTRIBUTION)
                .and_then(ConfigValue::as_bool)
                .unwrap_or(false),
            match config.get(&UI_EMBED_LINK_TTL) {
                Some(ConfigValue::Duration(d)) => *d,
                _ => match UI_EMBED_LINK_TTL.default {
                    Some(ConfigValue::Duration(d)) => d,
                    _ => std::time::Duration::from_secs(300),
                },
            },
        );
        let policy = krishiv_server::pages::UiPolicy::for_listener(
            bound.ip().is_loopback(),
            configured.split(',').chain(from_env.split(',')),
        )
        // The session cookie holds the bearer token: over TLS it never travels in the clear.
        .secure_cookie(tls)
        .with_embed(embed);
        krishiv_server::internal::router_with_ui_policy(Arc::new(source), guard, policy)
    } else {
        krishiv_server::api_router()
    };
    let app = base
        .merge(krishiv_server::admin::health_routes_cached(Arc::clone(
            &ops.readiness,
        )))
        .merge(admin_v1)
        .merge(metrics);
    // With authentication configured the deprecated version alias needs a credential like
    // `GetVersion` (design P3-T066 D6, ADR 0046 section 3c).
    let app = if authenticated {
        krishiv_server::admin_v1::guard_version_alias(app, alias_guard)
    } else {
        app
    };
    Ok(krishiv_server::admin::with_limits(
        app,
        krishiv_server::admin::HttpLimits::default(),
    ))
}

/// `source` with the history of earlier runs of the server, read from the store this run writes to
/// (`krishiv.history.path`). A store that does not read costs the old history, not the server.
#[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
fn with_stored_history(
    source: krishiv_server::session_source::SessionSource,
    config: &Config,
) -> krishiv_server::session_source::SessionSource {
    let Some(dir) = config
        .get(&krishiv_common::config::HISTORY_PATH)
        .and_then(ConfigValue::as_str)
        .filter(|p| !p.is_empty())
    else {
        return source;
    };
    match krishiv_session::read_profile_history(std::path::Path::new(dir)) {
        Ok(stored) => source.with_stored_history(&stored),
        Err(e) => {
            eprintln!(
                "warning: the stored query history was not read ({e}); the console lists this run only"
            );
            source
        }
    }
}
