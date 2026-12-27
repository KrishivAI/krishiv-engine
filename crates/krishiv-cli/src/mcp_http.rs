// SPDX-License-Identifier: Apache-2.0
//! MCP over HTTP on the admin listener of `krishiv server` (design 0.4-mcp-http): the token checks, one session per
//! caller, and the routes `krishiv_server::mcp_http` serves.

use std::net::SocketAddr;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_connect_server::{mcp_sessions, mcp_write_sessions};
use krishiv_server::guard::Guard;
use krishiv_server::mcp_http::{MCP_PATH, McpRoutes, SessionTools, router};
use krishiv_session::Session;
use krishiv_session::auth::{
    AuthConfig, DeniedCounts, McpAuth, McpHttpConfig, McpLimits, ServerAuth,
};

use crate::server::extra_provider;

/// The endpoint, opened: every file it needs was read, nothing is served yet.
pub(crate) struct Endpoint {
    auth: Arc<McpAuth>,
    tools: Arc<SessionTools>,
    limits: McpLimits,
    template: String,
}

impl Endpoint {
    /// Opens the keys and the revocation file and prepares the callers' sessions. No statement runs in `base`: every
    /// caller's session is made from it, with the access policy a Spark Connect session of that caller gets.
    pub(crate) fn open(
        mcp: McpHttpConfig,
        auth_config: &AuthConfig,
        auth: &Arc<ServerAuth>,
        base: Session,
        config: &Config,
        denials: &Arc<DeniedCounts>,
    ) -> Result<Self, String> {
        let template = base.id().to_owned();
        let streams = Arc::clone(base.runtime().streams());
        let extra = extra_provider(base.runtime(), config)?;
        // Where the role matrix decides data, only its admins may change a table that lasts.
        let admin_only = extra.as_ref().is_none_or(|e| e.roles_decide_data);
        let writes = (mcp.run_write)
            .then(|| mcp_write_sessions(base.clone(), config, Arc::clone(denials), extra.clone()))
            .transpose()
            .map_err(|e| e.to_string())?;
        let sessions =
            mcp_sessions(base, config, Arc::clone(denials), extra).map_err(|e| e.to_string())?;
        let mut tools = SessionTools::new(sessions, &mcp.limits).with_streams(streams);
        if let Some(writes) = writes {
            tools = tools.with_writes(writes, admin_only);
        }
        let auth = McpAuth::new(&mcp, auth_config, Arc::clone(auth)).map_err(|e| e.to_string())?;
        Ok(Self {
            auth: Arc::new(auth),
            tools: Arc::new(tools),
            limits: mcp.limits,
            template,
        })
    }

    /// The session the callers' sessions are made from, which the console does not list.
    pub(crate) fn template(&self) -> &str {
        &self.template
    }

    /// The routes, for the admin listener bound to `bound`, and the count of their running requests.
    #[expect(
        clippy::print_stdout,
        reason = "CLI binary: the endpoint's address is its output"
    )]
    pub(crate) fn router(
        self,
        guard: Arc<dyn Guard>,
        bound: SocketAddr,
        allowed_hosts: Vec<String>,
    ) -> (axum::Router, Box<dyn Fn() -> usize + Send + Sync>) {
        let mut routes = McpRoutes::new(self.auth, guard, self.tools, self.limits);
        if bound.ip().is_loopback() {
            routes = routes.on_loopback(allowed_hosts);
        }
        println!("krishiv server: MCP on {bound}{MCP_PATH}");
        let running = Box::new(routes.running());
        (router(routes), running)
    }
}
