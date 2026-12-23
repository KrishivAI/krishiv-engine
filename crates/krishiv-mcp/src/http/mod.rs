// SPDX-License-Identifier: Apache-2.0
//! MCP over streamable HTTP (feature `http`), stateless.
//!
//! This module is the protocol only. It knows no tokens: the HTTP server checks the caller before a
//! request gets here and leaves what it found in the request's extensions, which every tool call
//! hands to [`CallerTools`]. There is no `Mcp-Session-Id` and no `GET` stream, so nothing outlives
//! the token that opened it, and each `POST` is checked again.

use std::borrow::Cow;
use std::sync::Arc;

use futures::future::BoxFuture;
use http::request::Parts;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
    PaginatedRequestParams, ProtocolVersion, ServerConfig, Tool, ToolAnnotations,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::never::NeverSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData as McpError, ServerHandler};
use serde_json::{Map, Value};

use crate::protocol::SUPPORTED_PROTOCOL_VERSIONS;
use crate::server::{KrishivMcpServer, TOOL_SERVER_STATUS, server_status_payload, status_tool};
use crate::tools::{Answer, definitions};

/// The largest request body: a tool call is a statement and a few options.
pub const MAX_REQUEST_BODY_BYTES: usize = 1024 * 1024;

/// Runs a tool for the caller of one HTTP request.
pub trait CallerTools: Send + Sync + 'static {
    /// Runs the tool `name`. `parts` is the head of the HTTP request; its extensions hold what the
    /// HTTP server put there about the caller. Every call comes here, `server_status` included
    /// ([`status_answer`]), so that one place can record them all.
    fn call<'a>(
        &'a self,
        parts: &'a Parts,
        name: &'a str,
        args: &'a Map<String, Value>,
    ) -> BoxFuture<'a, Answer>;

    /// Told of a call that names no tool, which is refused without [`CallerTools::call`]. The name
    /// is left out: it is the client's own text.
    fn unknown_tool(&self, parts: &Parts);
}

/// The answer of the `server_status` tool: the same for every caller.
#[must_use]
pub fn status_answer() -> Answer {
    let payload = server_status_payload();
    Answer {
        text: payload.to_string(),
        is_error: false,
        structured: Some(payload),
        not_run: false,
    }
}

/// The MCP handler behind `/mcp`.
#[derive(Clone)]
pub struct HttpServer {
    tools: Arc<dyn CallerTools>,
}

impl std::fmt::Debug for HttpServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpServer").finish_non_exhaustive()
    }
}

/// The HTTP service [`service`] returns.
pub type Service = StreamableHttpService<HttpServer, NeverSessionManager>;

/// The service to mount at `/mcp`: one JSON answer for each `POST`, no sessions, any `Origin`
/// header refused (browsers send one, agents do not).
///
/// It does not check `Host`: rmcp's own list allows loopback names only, so the HTTP server applies
/// its rule instead.
#[must_use]
pub fn service(tools: Arc<dyn CallerTools>) -> Service {
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_max_request_body_bytes(MAX_REQUEST_BODY_BYTES)
        .with_allowed_origins(Vec::<String>::new())
        .enforce_origin_validation()
        .disable_allowed_hosts();
    let server = HttpServer { tools };
    StreamableHttpService::new(
        move || Ok(server.clone()),
        Arc::new(NeverSessionManager::default()),
        config,
    )
}

/// Every tool served over HTTP, with its read-only hint.
fn tool_list() -> Vec<Tool> {
    let mut tools = vec![status_tool()];
    tools.extend(definitions().into_iter().map(|(name, doc, schema)| {
        Tool::new(name, doc, Arc::new(schema)).annotate(ToolAnnotations::new().read_only(true))
    }));
    tools
}

impl ServerHandler for HttpServer {
    fn get_info(&self) -> ServerConfig {
        KrishivMcpServer::default().get_info()
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(SUPPORTED_PROTOCOL_VERSIONS)
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(tool_list()))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        // Without the request's head the caller is unknown, so nothing may run.
        let Some(parts) = context.extensions.get::<Parts>() else {
            return Err(McpError::internal_error("no HTTP request", None));
        };
        let name = request.name.as_ref();
        if name != TOOL_SERVER_STATUS && !definitions().iter().any(|(known, ..)| *known == name) {
            self.tools.unknown_tool(parts);
            return Err(McpError::invalid_params("tool not found", None));
        }
        let args = request.arguments.unwrap_or_default();
        // This task outlives the connection. Dropping the call cancels its query and frees the
        // caller's place.
        let answer = tokio::select! {
            answer = self.tools.call(parts, name, &args) => answer,
            () = context.ct.cancelled() => {
                return Err(McpError::internal_error("the client went away", None));
            }
        };
        let content = vec![ContentBlock::text(answer.text)];
        let mut result = if answer.is_error {
            CallToolResult::error(content)
        } else {
            CallToolResult::success(content)
        };
        result.structured_content = answer.structured;
        Ok(result.into())
    }
}
