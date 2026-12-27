// SPDX-License-Identifier: Apache-2.0
//! Read-only MCP server pinned to [`PINNED_PROTOCOL_VERSION`].
//!
//! Lifecycle handling is delegated to [`rmcp`]'s default `initialize`
//! implementation, which echoes a requested revision only when this server
//! lists it in [`ServerHandler::supported_protocol_versions`]; anything
//! else over `initialize` falls back to [`HANDSHAKE_VERSION`](crate::protocol::HANDSHAKE_VERSION),
//! and per-request `_meta` versions outside the supported list are rejected
//! with `UNSUPPORTED_PROTOCOL_VERSION`. That is the spec's negotiation rule,
//! not a local reimplementation: this crate only narrows the supported set.
//!
//! Tools are pure functions of the request: the server holds no session
//! state, so the stateless `2026-07-28` revision and the session-based
//! `2025-11-25` revision behave identically. Identity, caps and audit must
//! come from the request or the transport, never from stored state.

use std::borrow::Cow;
use std::sync::Arc;

use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    ListResourceTemplatesResult, ListResourcesResult, ListToolsResult, PaginatedRequestParams,
    ProgressNotificationParam, ProtocolVersion, ReadResourceRequestParams, ReadResourceResponse,
    ServerCapabilities, ServerConfig, Tool, ToolAnnotations,
};
use rmcp::service::{RequestContext, RoleServer, RunningService, ServerInitializeError};
use rmcp::{ErrorData as McpError, ServerHandler, ServiceExt};

use crate::protocol::{PINNED_PROTOCOL_VERSION, SUPPORTED_PROTOCOL_VERSIONS};
use crate::resources;
use crate::tools::{INBOUND_TRACE, McpConfig, Tools, definitions};

/// Name this server reports in `initialize` results.
pub const SERVER_NAME: &str = "krishiv-mcp";

/// Version this server reports in `initialize` results.
pub const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// The single read-only tool served in this change.
///
/// Later phases add the catalog and query tools from ADR 0025; each of
/// those must stay a pure function of its arguments to keep the stateless
/// guarantee.
pub const TOOL_SERVER_STATUS: &str = "server_status";

/// Read-only MCP server. Holds no per-client state: safe to share across
/// connections and to serve revisions with and without sessions.
#[derive(Debug, Clone, Default)]
pub struct KrishivMcpServer {
    tools: Option<Arc<Tools>>,
}

impl KrishivMcpServer {
    /// A server that also serves the read-only query tools over `config`.
    #[must_use]
    pub fn with_tools(config: McpConfig) -> Self {
        Self {
            tools: Some(Arc::new(Tools::new(config))),
        }
    }

    /// Serve this server on stdio (`initialize` then framed JSON-RPC).
    ///
    /// # Errors
    ///
    /// Returns [`ServerInitializeError`] when the transport closes before
    /// the handshake completes or the handshake itself fails.
    #[expect(
        clippy::result_large_err,
        reason = "rmcp owns the error type and callers match on its variants; keep it unboxed"
    )]
    pub async fn serve_stdio(
        self,
    ) -> Result<RunningService<RoleServer, Self>, ServerInitializeError> {
        self.serve(rmcp::transport::stdio()).await
    }
}

/// The `server_status` tool definition: no input, read-only hint set.
#[must_use]
pub fn status_tool() -> Tool {
    let mut schema = serde_json::Map::new();
    schema.insert(
        "type".to_owned(),
        serde_json::Value::String("object".to_owned()),
    );
    schema.insert(
        "properties".to_owned(),
        serde_json::Value::Object(serde_json::Map::new()),
    );
    Tool::new(
        TOOL_SERVER_STATUS,
        "Report this server's name, version and pinned MCP revision. Read-only.",
        Arc::new(schema),
    )
    .annotate(ToolAnnotations::new().read_only(true))
}

/// The `server_status` payload. Pure: identical for every caller.
#[must_use]
pub fn server_status_payload() -> serde_json::Value {
    serde_json::json!({
        "name": SERVER_NAME,
        "version": SERVER_VERSION,
        "protocolVersion": PINNED_PROTOCOL_VERSION.as_str(),
        "supportedVersions": SUPPORTED_PROTOCOL_VERSIONS
            .iter()
            .map(ProtocolVersion::as_str)
            .collect::<Vec<_>>(),
        "readOnly": true,
    })
}

/// Run one tool by name. Pure: no session lookup, no stored state.
///
/// # Errors
///
/// Returns `INVALID_PARAMS` (`tool not found`, as in [`rmcp`]'s router)
/// for any name other than [`TOOL_SERVER_STATUS`].
pub fn dispatch_tool(name: &str) -> Result<CallToolResponse, McpError> {
    if name != TOOL_SERVER_STATUS {
        return Err(McpError::invalid_params("tool not found", None));
    }
    let payload = server_status_payload();
    let mut result = CallToolResult::success(vec![ContentBlock::text(format!(
        "{SERVER_NAME} {SERVER_VERSION} protocol {}",
        PINNED_PROTOCOL_VERSION.as_str()
    ))]);
    result.structured_content = Some(payload);
    Ok(result.into())
}

/// What a server with `capabilities` says about itself.
pub(crate) fn info(capabilities: ServerCapabilities) -> ServerConfig {
    ServerConfig::new(capabilities)
        .with_protocol_version(PINNED_PROTOCOL_VERSION.clone())
        .with_server_info(Implementation::new(SERVER_NAME, SERVER_VERSION))
        .with_instructions(
            "Read-only Krishiv adapter. Tools hold no session state: identity, \
             caps and audit come from the request or the transport.",
        )
}

impl ServerHandler for KrishivMcpServer {
    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder().enable_tools();
        // Resources are the tables, and without the query tools there are none.
        info(if self.tools.is_some() {
            capabilities.enable_resources().build()
        } else {
            capabilities.build()
        })
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(SUPPORTED_PROTOCOL_VERSIONS)
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        let mut tools = vec![status_tool()];
        if self.tools.is_some() {
            tools.extend(definitions().into_iter().map(|(name, doc, schema)| {
                Tool::new(name, doc, Arc::new(schema))
                    .annotate(ToolAnnotations::new().read_only(true))
            }));
        }
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let name = request.name.as_ref();
        let Some(tools) = self.tools.as_ref().filter(|_| name != TOOL_SERVER_STATUS) else {
            return dispatch_tool(name);
        };
        let args = request.arguments.unwrap_or_default();
        let text = |key: &str| context.meta.get(key)?.as_str().map(str::to_owned);
        let trace = (text("traceparent"), text("baggage"));
        let token = context
            .meta
            .get_progress_token()
            .filter(|_| crate::progress::TOOLS.contains(&name));
        let answer = match token {
            None => {
                INBOUND_TRACE
                    .scope(trace, Box::pin(tools.call(name, &args)))
                    .await
            }
            Some(token) => {
                let peer = context.peer;
                crate::progress::report(
                    Box::pin(INBOUND_TRACE.scope(trace, tools.call(name, &args))),
                    |progress, message| {
                        let param = ProgressNotificationParam::new(token.clone(), progress)
                            .with_message(message);
                        let peer = peer.clone();
                        // A client that has gone away is not the query's error.
                        async move {
                            let _ = peer.notify_progress(param).await;
                        }
                    },
                )
                .await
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

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, McpError> {
        let Some(tools) = &self.tools else {
            return Ok(ListResourcesResult::default());
        };
        let args = serde_json::Map::new();
        resources::list(&Box::pin(tools.call(resources::LIST_TOOL, &args)).await)
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, McpError> {
        Ok(if self.tools.is_some() {
            resources::templates()
        } else {
            ListResourceTemplatesResult::default()
        })
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, McpError> {
        let (Some(tools), Some(args)) = (&self.tools, resources::read_args(&request.uri)) else {
            return Err(resources::not_found());
        };
        let answer = Box::pin(tools.call(resources::READ_TOOL, &args)).await;
        Ok(resources::read(&request.uri, answer)?.into())
    }
}

#[cfg(test)]
mod tests {
    use rmcp::model::{ClientCapabilities, ErrorCode, InitializeRequestParams};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    use crate::protocol::HANDSHAKE_VERSION;

    use super::*;

    fn init_params(version: ProtocolVersion) -> InitializeRequestParams {
        InitializeRequestParams::new(
            ClientCapabilities::default(),
            Implementation::new("test-client", "0.0.0"),
        )
        .with_protocol_version(version)
    }

    fn negotiated(requested: ProtocolVersion) -> ProtocolVersion {
        KrishivMcpServer::default()
            .negotiate_initialize(&init_params(requested))
            .expect("negotiation over a handshake revision must succeed")
            .protocol_version
    }

    #[test]
    fn supported_handshake_version_is_echoed() {
        assert_eq!(
            negotiated(ProtocolVersion::V_2025_11_25),
            ProtocolVersion::V_2025_11_25
        );
    }

    #[test]
    fn stateless_pin_falls_back_to_handshake_over_initialize() {
        // 2026-07-28 dropped the handshake, so agreeing to it here would
        // leave the peers on a revision with no handshake at all.
        assert_eq!(negotiated(ProtocolVersion::V_2026_07_28), HANDSHAKE_VERSION);
    }

    #[test]
    fn older_revisions_are_moved_to_the_handshake_version() {
        for older in [
            ProtocolVersion::V_2024_11_05,
            ProtocolVersion::V_2025_03_26,
            ProtocolVersion::V_2025_06_18,
        ] {
            let agreed = negotiated(older.clone());
            assert_eq!(agreed, HANDSHAKE_VERSION, "client asked for {older}");
            assert_ne!(agreed, older, "older revisions must not be echoed");
        }
    }

    #[test]
    fn unknown_revision_falls_back_to_the_handshake_version() {
        let unknown: ProtocolVersion =
            serde_json::from_str(r#""1999-01-01""#).expect("version literal must deserialize");
        assert_eq!(negotiated(unknown), HANDSHAKE_VERSION);
    }

    #[test]
    fn info_advertises_pin_tools_and_identity() {
        let info = KrishivMcpServer::default().get_info();
        assert_eq!(info.protocol_version, PINNED_PROTOCOL_VERSION);
        assert_eq!(info.server_info.name, SERVER_NAME);
        assert!(
            info.capabilities.tools.is_some(),
            "tools/list must be advertised"
        );
        // Tables need the query tools.
        assert!(info.capabilities.resources.is_none());
        let info = KrishivMcpServer::with_tools(McpConfig::new(".")).get_info();
        assert!(info.capabilities.resources.is_some());
    }

    #[test]
    fn status_tool_is_read_only() {
        let tool = status_tool();
        assert_eq!(tool.name.as_ref(), TOOL_SERVER_STATUS);
        assert_eq!(
            tool.annotations
                .as_ref()
                .and_then(|annotations| annotations.read_only_hint),
            Some(true)
        );
    }

    #[test]
    fn status_call_reports_the_pin() {
        let response = dispatch_tool(TOOL_SERVER_STATUS).expect("known tool must run");
        let rmcp::model::CallToolResponse::Complete(result) = response else {
            panic!("stateless tools must complete inline, without follow-ups");
        };
        // `success` marks non-errors explicitly as `Some(false)`.
        assert_eq!(result.is_error, Some(false));
        let text = result
            .content
            .iter()
            .filter_map(rmcp::model::ContentBlock::as_text)
            .map(|block| block.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            text.contains(PINNED_PROTOCOL_VERSION.as_str()),
            "tool output must name the pin, got: {text}"
        );
        assert_eq!(result.structured_content, Some(server_status_payload()));
    }

    #[test]
    fn unknown_tool_is_invalid_params() {
        let error = dispatch_tool("drop_table").expect_err("unknown tool must fail");
        assert_eq!(error.code, ErrorCode::INVALID_PARAMS);
    }

    #[test]
    fn tools_hold_no_session_state() {
        // Two instances (as two connections would see) agree exactly.
        let (first, second) = (KrishivMcpServer::default(), KrishivMcpServer::default());
        assert_eq!(
            first.get_info().protocol_version,
            second.get_info().protocol_version
        );
        assert_eq!(status_tool(), status_tool());
        assert_eq!(
            server_status_payload(),
            serde_json::json!({
                "name": SERVER_NAME,
                "version": SERVER_VERSION,
                "protocolVersion": "2026-07-28",
                "supportedVersions": ["2025-11-25", "2026-07-28"],
                "readOnly": true,
            })
        );
    }

    /// Sends `line` and reads lines until the response to `id`, returning everything read.
    async fn exchange(
        stream: &mut tokio::io::BufReader<tokio::io::DuplexStream>,
        message: serde_json::Value,
        id: u64,
    ) -> Vec<serde_json::Value> {
        stream
            .get_mut()
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
        let mut read = Vec::new();
        loop {
            let mut line = String::new();
            assert!(stream.read_line(&mut line).await.unwrap() > 0, "closed");
            let value: serde_json::Value = serde_json::from_str(&line).unwrap();
            let done = value["id"] == id;
            read.push(value);
            if done {
                return read;
            }
        }
    }

    /// Serves `server` in a task and returns the client's end, after the handshake.
    async fn connect(server: KrishivMcpServer) -> tokio::io::BufReader<tokio::io::DuplexStream> {
        let (near, far) = tokio::io::duplex(1 << 16);
        tokio::spawn(async move {
            server
                .serve(tokio::io::split(far))
                .await
                .unwrap()
                .waiting()
                .await
                .unwrap()
        });
        let mut client = tokio::io::BufReader::new(near);
        let init = serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-11-25", "capabilities": {},
            "clientInfo": {"name": "t", "version": "0"}}});
        exchange(&mut client, init, 1).await;
        client
            .get_mut()
            .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
            .await
            .unwrap();
        client
    }

    #[tokio::test]
    async fn tables_are_listed_and_read_as_resources() {
        use serde_json::{Value, json};

        async fn ask(
            client: &mut tokio::io::BufReader<tokio::io::DuplexStream>,
            method: &str,
            params: Value,
        ) -> Value {
            let message = json!({"jsonrpc": "2.0", "id": 9, "method": method, "params": params});
            exchange(client, message, 9).await.pop().unwrap()
        }

        let dir = tempfile::tempdir().unwrap();
        let session = krishiv_session::Session::new().unwrap();
        let rows = session.sql("SELECT 1 AS id, 'secret' AS word").await;
        let nums = dir.path().join("nums");
        (rows.unwrap().write().format("parquet"))
            .save(nums.to_str().unwrap())
            .await
            .unwrap();
        let mut client = connect(KrishivMcpServer::with_tools(McpConfig::new(dir.path()))).await;
        let listed = ask(&mut client, "resources/list", json!({})).await;
        let resources = listed["result"]["resources"].as_array().unwrap();
        assert_eq!(resources.len(), 1, "{listed}");
        assert_eq!(resources[0]["uri"], "krishiv://tables/nums");
        assert_eq!(resources[0]["_meta"]["x-untrusted"], true);

        let templates = ask(&mut client, "resources/templates/list", json!({})).await;
        let templates = templates["result"]["resourceTemplates"].as_array().unwrap();
        assert_eq!(templates.len(), 3);

        let uri = json!({"uri": "krishiv://tables/nums"});
        let read = ask(&mut client, "resources/read", uri).await;
        let contents = &read["result"]["contents"][0];
        let text = contents["text"].as_str().unwrap();
        assert!(text.contains("word"), "{text}");
        assert!(!text.contains("secret"), "a row was shown: {text}");
        assert_eq!(contents["_meta"]["x-untrusted"], true);

        for uri in ["krishiv://tables/none", "krishiv://tables/", "file:///etc"] {
            let read = ask(&mut client, "resources/read", json!({"uri": uri})).await;
            assert_eq!(read["error"]["message"], "resource not found", "{read}");
        }
    }

    #[tokio::test]
    async fn a_slow_query_sends_progress_before_its_result() {
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let server = KrishivMcpServer::with_tools(McpConfig::new(dir.path()));
        let tools = Arc::clone(server.tools.as_ref().unwrap());
        let mut client = connect(server).await;

        // The query waits for its turn for longer than two seconds.
        let slot = tools.occupy().await.unwrap();
        let call = |id: u64, meta: serde_json::Value| {
            json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {
                "name": "run_query", "arguments": {"sql": "SELECT 1"}, "_meta": meta}})
        };
        let release = async {
            tokio::time::sleep(std::time::Duration::from_millis(2_200)).await;
            drop(slot);
        };
        let ((), read) = tokio::join!(
            release,
            exchange(&mut client, call(2, json!({"progressToken": "p"})), 2)
        );
        let (result, notes) = read.split_last().unwrap();
        assert_eq!(result["result"]["isError"], false, "{result}");
        assert!(notes.len() >= 2, "{read:?}");
        let progress: Vec<f64> = notes
            .iter()
            .map(|n| {
                assert_eq!(n["method"], "notifications/progress");
                assert_eq!(n["params"]["progressToken"], "p");
                assert!(n["params"].get("total").is_none());
                n["params"]["progress"].as_f64().unwrap()
            })
            .collect();
        assert!(progress.windows(2).all(|w| w[0] < w[1]), "{progress:?}");

        // Without a token nothing but the result comes back.
        assert_eq!(exchange(&mut client, call(3, json!({})), 3).await.len(), 1);
    }
}
