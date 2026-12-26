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
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock,
    ListResourceTemplatesResult, ListResourcesResult, ListToolsResult, PaginatedRequestParams,
    ProtocolVersion, ReadResourceRequestParams, ReadResourceResponse, ServerCapabilities,
    ServerConfig, Tool, ToolAnnotations,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::never::NeverSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData as McpError, ServerHandler};
use serde_json::{Map, Value};

use crate::protocol::SUPPORTED_PROTOCOL_VERSIONS;
use crate::resources;
use crate::server::{TOOL_SERVER_STATUS, info, server_status_payload, status_tool};
use crate::tools::{Answer, definitions, write};

/// The largest request body: a tool call is a statement and a few options.
pub const MAX_REQUEST_BODY_BYTES: usize = 1024 * 1024;

/// Runs a tool for the caller of one HTTP request.
pub trait CallerTools: Send + Sync + 'static {
    /// Runs the tool `name`. `parts` is the head of the HTTP request; its extensions hold what the
    /// HTTP server put there about the caller. Every call comes here, `server_status` included
    /// ([`status_answer`]), so that one place can record them all. Listing the resources is a call
    /// of `list_tables` and reading one is a call of `describe_table`.
    fn call<'a>(
        &'a self,
        parts: &'a Parts,
        name: &'a str,
        args: &'a Map<String, Value>,
    ) -> BoxFuture<'a, Answer>;

    /// Whether the caller has the write tool. It is listed for, and accepted from, such a caller only.
    fn can_write(&self, parts: &Parts) -> bool {
        let _ = parts;
        false
    }

    /// Told of a call that names no tool, or of a read whose URI names no table: both are refused
    /// without [`CallerTools::call`]. The name is left out: it is the client's own text.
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

/// Every tool served over HTTP to a caller, with its hints.
fn tool_list(can_write: bool) -> Vec<Tool> {
    let mut tools = vec![status_tool()];
    tools.extend(definitions().into_iter().map(|(name, doc, schema)| {
        Tool::new(name, doc, Arc::new(schema)).annotate(ToolAnnotations::new().read_only(true))
    }));
    if can_write {
        let (name, doc, schema) = write::definition();
        let hints = ToolAnnotations::new().read_only(false).destructive(true);
        tools.push(Tool::new(name, doc, Arc::new(schema)).annotate(hints));
    }
    tools
}

/// The head of the request. Without it the caller is unknown, so nothing may run.
fn head(context: &RequestContext<RoleServer>) -> Result<&Parts, McpError> {
    (context.extensions.get::<Parts>())
        .ok_or_else(|| McpError::internal_error("no HTTP request", None))
}

impl HttpServer {
    /// Runs the tool `name` for the caller of the request.
    async fn answer(
        &self,
        context: &RequestContext<RoleServer>,
        name: &str,
        args: &Map<String, Value>,
    ) -> Result<Answer, McpError> {
        // This task outlives the connection. Dropping the call cancels its query and frees the
        // caller's place.
        tokio::select! {
            answer = self.tools.call(head(context)?, name, args) => Ok(answer),
            () = context.ct.cancelled() => {
                Err(McpError::internal_error("the client went away", None))
            }
        }
    }
}

impl ServerHandler for HttpServer {
    fn get_info(&self) -> ServerConfig {
        info(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .build(),
        )
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(SUPPORTED_PROTOCOL_VERSIONS)
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        let can_write = self.tools.can_write(head(&context)?);
        Ok(ListToolsResult::with_all_items(tool_list(can_write)))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let parts = head(&context)?;
        let name = request.name.as_ref();
        let known = name == TOOL_SERVER_STATUS
            || definitions().iter().any(|(known, ..)| *known == name)
            || (name == write::TOOL_NAME && self.tools.can_write(parts));
        if !known {
            self.tools.unknown_tool(parts);
            return Err(McpError::invalid_params("tool not found", None));
        }
        let args = request.arguments.unwrap_or_default();
        let answer = self.answer(&context, name, &args).await?;
        let content = vec![ContentBlock::text(answer.text)];
        let mut result = if answer.is_error {
            CallToolResult::error(content)
        } else {
            CallToolResult::success(content)
        };
        result.structured_content = answer.structured;
        Ok(result.into())
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, McpError> {
        let args = Map::new();
        let answer = self.answer(&context, resources::LIST_TOOL, &args).await?;
        resources::list(&answer)
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, McpError> {
        Ok(resources::templates())
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, McpError> {
        let Some(args) = resources::read_args(&request.uri) else {
            self.tools.unknown_tool(head(&context)?);
            return Err(resources::not_found());
        };
        let answer = self.answer(&context, resources::READ_TOOL, &args).await?;
        Ok(resources::read(&request.uri, answer)?.into())
    }
}
