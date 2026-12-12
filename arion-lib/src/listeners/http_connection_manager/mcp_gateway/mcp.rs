// Copyright 2025-2026 The arion-gateway Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use arion_configuration::config::network_filters::http_connection_manager::http_filters::mcp_gateway::{
    McpGateway as McpGatewayConfig, McpGatewayMode as ConfigGatewayMode,
};
use arion_http_header::MCP_SESSION_ID;
use arion_interner::InternedStr;
use atomic_time::AtomicInstant;
use bytes::Bytes;
use http::{HeaderValue, Method, Response, StatusCode};
use http_body_util::{BodyExt, Empty, Full};
use papaya::HashMap as PapayaMap;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use smol_str::{SmolStr, ToSmolStr, format_smolstr};
use std::sync::{
    Arc as StdArc, LazyLock,
    atomic::{AtomicBool, Ordering},
};
use tracing::{debug, info};
use uuid::Uuid;

use rmcp::model::{
    self, CallToolRequestMethod, ConstString, Implementation, InitializeRequestParams, InitializeResult,
    InitializeResultMethod, InitializedNotificationMethod, ListResourceTemplatesRequestMethod,
    ListResourceTemplatesResult, ListResourcesRequestMethod, ListResourcesResult, ListToolsRequestMethod,
    NumberOrString, PingRequestMethod, ReadResourceRequestMethod, ReadResourceResult, ResourceContents,
    ServerCapabilities, Tool,
};

use crate::{
    ArionRequestBody, ArionResponseBody, PolyBody,
    body::timeout_body::TimeoutBody,
    listeners::{
        http_connection_manager::{
            RequestCtx,
            mcp_gateway::{
                embeddings,
                skills::{SKILLS_EXTENSION_ID, SkillRegistry},
                tools::{
                    CallToolError, TOOL_SEARCH_TOOL_NAME, ToolBuilderError, ToolCallContext, ToolId, ToolSearchRequest,
                    ToolSearchScope, ToolsRegistry, serialize_json_rpc_response,
                },
                transport::{AcceptedMime, MIME_APPLICATION_JSON, RequestExt, SessionId},
                upstream_client::McpUpstreamClient,
            },
        },
        http_filters::{FilterDecision, FilterFactory},
        listener::FilterListenerContext,
    },
};

#[cfg(feature = "codemode")]
use crate::listeners::http_connection_manager::mcp_gateway::codemode::CodeMode;

const MCP_MESSAGE_ENDPOINT: &str = "/mcp";
const MCP_SEARCH_ENDPOINT: &str = "/mcp/search";
const SESSION_IDLE_TIMEOUT: tokio::time::Duration = tokio::time::Duration::from_secs(300);
const TOOL_SEARCH_DESCRIPTION_NAME_LIMIT: usize = 256;
const SKILLS_LIST_METHOD: &str = "skills/list";
const SKILLS_GET_METHOD: &str = "skills/get";
const RESOURCES_DIRECTORY_READ_METHOD: &str = "resources/directory/read";
const CONNECTION_KEEP_ALIVE: HeaderValue = HeaderValue::from_static("keep-alive");
const CONTENT_TYPE_JSON: HeaderValue = HeaderValue::from_static(MIME_APPLICATION_JSON);

static TOOL_SEARCH_INPUT_SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    json!({
        "type": "object",
        "properties": {
            "query": {
                "type": "string",
                "minLength": 1,
                "description": "Natural-language description of the capability to find."
            },
            "namespace": {
                "type": "string",
                "minLength": 1,
                "description": "Optional namespace to search within."
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "description": "Optional requested result count; values above the configured maximum are clamped."
            }
        },
        "required": ["query"],
        "additionalProperties": false
    })
});

/// Single-pass JSON-RPC 2.0 envelope deserializer for incoming requests on `POST /mcp`.
///
/// `rmcp::model::JsonRpcMessage` uses `#[serde(untagged)]` combined with two nested
/// `#[serde(flatten)]` structs (`JsonRpcRequest` and `WithMeta`), which forces `serde` to
/// buffer the entire JSON payload into `serde::__private::de::Content` heap trees up to 3 times.
/// Deserializing all top-level fields in a single flat struct eliminates that intermediate
/// buffering while preserving full compatibility with `rmcp::model::JsonRpcMessage`.
fn deserialize_optional_params<'de, D>(deserializer: D) -> Result<Option<Option<model::JsonObject>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<model::JsonObject>::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
struct InboundJsonRpcEnvelope {
    jsonrpc: model::JsonRpcVersion2_0,
    #[serde(default)]
    id: Option<model::RequestId>,
    #[serde(default)]
    method: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_params")]
    params: Option<Option<model::JsonObject>>,
    #[serde(default)]
    result: Option<model::JsonObject>,
    #[serde(default)]
    error: Option<model::ErrorData>,
}

impl InboundJsonRpcEnvelope {
    #[inline]
    fn into_json_rpc_message(self) -> Result<model::JsonRpcMessage, &'static str> {
        let Self { jsonrpc, id, method, params, result, error } = self;
        let params_obj = match params {
            None => None,
            Some(None) => return Self::into_null_params_message(jsonrpc, method, result, error),
            Some(Some(map)) => Some(map),
        };
        match (id, method, result, error) {
            (Some(id), Some(method), None, None) => {
                let mut request = model::Request::new(params_obj.unwrap_or_default());
                request.method = method;
                Ok(model::JsonRpcMessage::Request(model::JsonRpcRequest { jsonrpc, id, request }))
            },
            (None, Some(method), None, None) => {
                let mut notification = model::Notification::new(params_obj.unwrap_or_default());
                notification.method = method;
                Ok(model::JsonRpcMessage::Notification(model::JsonRpcNotification { jsonrpc, notification }))
            },
            (Some(id), None, Some(result), None) => {
                Ok(model::JsonRpcMessage::Response(model::JsonRpcResponse { jsonrpc, id, result }))
            },
            (id, None, None, Some(error)) => {
                Ok(model::JsonRpcMessage::Error(model::JsonRpcError { jsonrpc, id, error }))
            },
            // JSON-RPC 2.0 responses with `"result": null` deserialize `result` as `None` when
            // typed as `Option<JsonObject>`; if `id` is present and neither `method` nor `error`
            // is set, treat it as an empty-object response.
            (Some(id), None, None, None) if params_obj.is_none() => {
                Ok(model::JsonRpcMessage::Response(model::JsonRpcResponse {
                    jsonrpc,
                    id,
                    result: model::JsonObject::new(),
                }))
            },
            _ => Err("invalid JSON-RPC 2.0 message envelope"),
        }
    }

    #[cold]
    fn into_null_params_message(
        jsonrpc: model::JsonRpcVersion2_0,
        method: Option<String>,
        result: Option<model::JsonObject>,
        error: Option<model::ErrorData>,
    ) -> Result<model::JsonRpcMessage, &'static str> {
        match (method, result, error) {
            (Some(method), None, None) => {
                let mut notification = model::Notification::new(model::JsonObject::new());
                notification.method = method;
                Ok(model::JsonRpcMessage::Notification(model::JsonRpcNotification { jsonrpc, notification }))
            },
            _ => Err("invalid JSON-RPC 2.0 message envelope"),
        }
    }
}

#[cfg(test)]
fn parse_json_rpc_message(body: &[u8]) -> Result<model::JsonRpcMessage, String> {
    serde_json::from_slice::<InboundJsonRpcEnvelope>(body)
        .map_err(|e| e.to_string())
        .and_then(|env| env.into_json_rpc_message().map_err(str::to_owned))
}

/// `tools/call` arguments are optional in MCP; like rmcp, a missing value means
/// no arguments, i.e. an empty object, before schema validation.
#[inline]
fn take_tool_call_arguments(params: &mut model::JsonObject) -> Value {
    params.remove("arguments").unwrap_or_else(|| Value::Object(model::JsonObject::new()))
}

#[allow(clippy::struct_field_names)]
pub struct Session {
    pub listener_name: InternedStr,
    pub session_id: SessionId,
    pub session_id_header: HeaderValue,
    pub last_activity: AtomicInstant,
    /// Upstream MCP clients cached for this session, keyed by `(cluster, path)`.
    ///
    /// Keying by `path` alone is not sufficient: `path` is just a request path (e.g. `"/mcp"`)
    /// and does not identify the upstream host, so two MCP servers fronted by different clusters
    /// that happen to expose the same path would collide in the cache and one would be called
    /// through a client connected to the wrong upstream.
    pub mcp_upstreams: PapayaMap<(InternedStr, SmolStr), StdArc<McpUpstreamClient>, ahash::RandomState>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("listener_name", &self.listener_name)
            .field("session_id", &self.session_id)
            .field("last_activity", &self.last_activity.load(std::sync::atomic::Ordering::Relaxed))
            .field("mcp_upstreams", &self.mcp_upstreams)
            .finish()
    }
}

#[cfg(test)]
impl Default for Session {
    fn default() -> Self {
        Self {
            listener_name: "".into(),
            session_id: SessionId::default(),
            session_id_header: HeaderValue::from_static(""),
            last_activity: AtomicInstant::now(),
            mcp_upstreams: PapayaMap::with_hasher(ahash::RandomState::default()),
        }
    }
}

#[derive(Debug)]
pub struct McpGatewayListenerContext {
    session_map: StdArc<PapayaMap<SessionId, StdArc<Session>, ahash::RandomState>>,
    cleanup_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    cleanup_task_started: AtomicBool,
}

impl McpGatewayListenerContext {
    const MAX_SESSIONS_LIMIT: usize = 65536;

    fn cleanup(session_map: &PapayaMap<SessionId, StdArc<Session>, ahash::RandomState>) {
        let now = std::time::Instant::now();
        session_map.pin().retain(|_, session| {
            let last_activity = session.last_activity.load(std::sync::atomic::Ordering::Relaxed);
            let idle = now.saturating_duration_since(last_activity);
            let retain = idle < SESSION_IDLE_TIMEOUT;
            if !retain {
                debug!(target: "mcp_gateway", "Session {} has been idle for {} seconds (dropped)", session.session_id, idle.as_secs());
            }
            retain
        });
    }

    pub fn start_cleanup_task(&self) {
        if !self.cleanup_task_started.load(Ordering::Acquire) {
            let mut clean_task = self.cleanup_task.lock();
            if clean_task.is_none() {
                let session_map = StdArc::clone(&self.session_map);
                let task = tokio::spawn(async move {
                    loop {
                        pingora_timeout::sleep(SESSION_IDLE_TIMEOUT / 2).await;
                        Self::cleanup(&session_map);
                    }
                });
                *clean_task = Some(task);
                self.cleanup_task_started.store(true, Ordering::Release);
            }
        }
    }

    pub fn create_session(&self, listener_name: InternedStr) -> Option<StdArc<Session>> {
        if self.session_map.len() >= Self::MAX_SESSIONS_LIMIT {
            debug!(target: "mcp_gateway", "create_session: session limit reached");
            return None;
        }

        let session_id = SessionId(Uuid::new_v4().to_smolstr());
        let session_id_header = HeaderValue::from_str(session_id.as_str()).ok()?;

        let session = StdArc::new(Session {
            listener_name,
            session_id: session_id.clone(),
            session_id_header,
            last_activity: AtomicInstant::now(),
            mcp_upstreams: PapayaMap::with_hasher(ahash::RandomState::default()),
        });
        self.session_map.pin().insert(session_id, StdArc::clone(&session));
        Some(session)
    }

    #[inline]
    pub fn delete_session(&self, session_id: &str) -> bool {
        self.session_map.pin().remove(session_id).is_some()
    }
}

impl Default for McpGatewayListenerContext {
    fn default() -> Self {
        Self {
            session_map: StdArc::new(PapayaMap::with_hasher(ahash::RandomState::new())),
            cleanup_task: Mutex::new(None),
            cleanup_task_started: AtomicBool::new(false),
        }
    }
}

#[derive(Debug)]
pub struct McpGatewayInner {
    tools: StdArc<ToolsRegistry>,
    skills: StdArc<SkillRegistry>,
    mode: GatewayMode,
    tds_registration: Option<TdsRegistration>,
    initialize_result: InitializeResult,
}

#[derive(Debug)]
struct ToolsMode {
    tools: StdArc<ToolsRegistry>,
}

#[derive(Debug)]
enum GatewayMode {
    Tools(ToolsMode),
    #[cfg(feature = "codemode")]
    Code(CodeMode),
}

impl GatewayMode {
    fn exposes_rest_search(&self) -> bool {
        matches!(self, Self::Tools(_))
    }

    async fn list_tools(
        &self,
        req_ext: &http::Extensions,
        req_ctx: &RequestCtx,
    ) -> Result<model::ListToolsResult, CallToolError> {
        match self {
            Self::Tools(mode) => mode.list_tools(req_ext, req_ctx).await,
            #[cfg(feature = "codemode")]
            Self::Code(mode) => mode.list_tools(req_ext, req_ctx).await,
        }
    }

    async fn call_tool(
        &self,
        cx: ToolCallContext<'_>,
        name: &str,
        arguments: Value,
    ) -> Result<model::CallToolResult, CallToolError> {
        let result = match self {
            Self::Tools(mode) => mode.call_tool(cx, name, arguments).await,
            #[cfg(feature = "codemode")]
            Self::Code(mode) => mode.call_tool(cx, name, arguments).await,
        };
        result.or_else(CallToolError::into_tool_execution_error)
    }
}

impl ToolsMode {
    async fn list_tools(
        &self,
        req_ext: &http::Extensions,
        req_ctx: &RequestCtx,
    ) -> Result<model::ListToolsResult, CallToolError> {
        self.tools.ensure_tools_current(req_ctx).await?;
        let (mut tools, progressive_names) = self.tools.list_disclosed_tools(req_ext);
        if !progressive_names.is_empty() {
            let Value::Object(input_schema) = &*TOOL_SEARCH_INPUT_SCHEMA else { unreachable!() };
            tools.push(Tool::new(
                TOOL_SEARCH_TOOL_NAME,
                Self::tool_search_description(progressive_names),
                StdArc::new(input_schema.clone()),
            ));
            tools.sort_by(|left, right| left.name.cmp(&right.name));
        }
        Ok(model::ListToolsResult {
            tools,
            next_cursor: None,
            meta: None,
            ttl_ms: None,
            result_type: None,
            cache_scope: None,
        })
    }

    fn tool_search_description(mut names: Vec<SmolStr>) -> String {
        let total = names.len();
        names.truncate(TOOL_SEARCH_DESCRIPTION_NAME_LIMIT);
        let names_json = serde_json::to_string(&names).unwrap_or_else(|_| "[]".to_owned());
        let availability = if total > names.len() {
            format!(
                "Available tool names (truncated; showing {} of {total}; more are available, try searching by describing what you need): {names_json}",
                names.len()
            )
        } else {
            format!("Available tool names: {names_json}")
        };
        format!(
            "Search for additional tools using `query`, optionally filter by `namespace`, and limit the returned results with `limit`. Returns full MCP tool definitions. When you find a relevant tool, use the exact returned `name` and follow its `inputSchema`; never invent or normalize names. {availability}"
        )
    }

    async fn call_tool(
        &self,
        cx: ToolCallContext<'_>,
        name: &str,
        arguments: Value,
    ) -> Result<model::CallToolResult, CallToolError> {
        if name == TOOL_SEARCH_TOOL_NAME {
            self.tools.ensure_tools_current(cx.request).await?;
            if !self.tools.has_progressive_tools(cx.extensions) {
                return Err(CallToolError::ToolNotFound(TOOL_SEARCH_TOOL_NAME.to_owned()));
            }
            let request: ToolSearchRequest = serde_json::from_value(arguments)
                .map_err(|error| CallToolError::ValidationError(format!("invalid tool_search arguments: {error}")))?;
            let tools =
                self.tools.search_tools(cx.extensions, cx.request, request, ToolSearchScope::Progressive).await?;
            let text = serde_json::to_string_pretty(&tools).unwrap_or_else(|_| "[]".to_owned());
            let content = model::ContentBlock::text(text);
            return Ok(model::CallToolResult::success(vec![content]));
        }

        let id = ToolId::parse_qualified(name).ok_or_else(|| CallToolError::ToolNotFound(name.to_owned()))?;
        self.tools.invoke_tool(cx, &id, arguments).await
    }
}

// Drop-tied so listener removal/replacement releases the uniqueness claim and
// unsubscribes from the xDS handler, avoiding zombie registrations.
#[derive(Debug)]
struct TdsRegistration {
    runtime_id: usize,
    server_name: InternedStr,
    scope: SmolStr,
}

impl Drop for McpGatewayInner {
    fn drop(&mut self) {
        if let Some(reg) = self.tds_registration.take() {
            super::xds_handler::unsubscribe_from_updates(&reg.scope, &self.tools);
            super::uniqueness::release(reg.runtime_id, reg.server_name);
        }
    }
}

#[allow(clippy::large_enum_variant)]
pub enum MessageResult {
    Nothing,
    JsonRpcError(model::JsonRpcError),
    JsonRpcResponse(Bytes),
    JsonRpcResponseNewSession(Bytes, StdArc<Session>),
}

/// `McpGateway` filter
#[derive(Debug, Clone)]
pub struct McpGateway {
    inner: StdArc<McpGatewayInner>,
    request_id: model::RequestId,
    version: http::Version,
}

impl McpGateway {
    fn with_inner(inner: StdArc<McpGatewayInner>) -> Self {
        Self { inner, request_id: model::RequestId::Number(0), version: http::Version::default() }
    }
}

impl TryFrom<McpGatewayConfig> for McpGateway {
    type Error = ToolBuilderError;

    fn try_from(config: McpGatewayConfig) -> Result<Self, Self::Error> {
        #[cfg(not(feature = "codemode"))]
        if matches!(&config.mode, ConfigGatewayMode::Code(_)) {
            return Err(ToolBuilderError::CodeModeFeatureDisabled);
        }

        let embeddings_client = match config.search.embeddings.clone() {
            Some(cfg) => {
                let cfg = cfg.normalized().map_err(ToolBuilderError::InvalidEmbeddingsConfig)?;
                Some(StdArc::new(embeddings::EmbeddingsClient::from_config(cfg)))
            },
            None => None,
        };

        let tools = ToolsRegistry::with_config(
            config.tools.clone(),
            config.dynamic_mcp_servers.clone(),
            config.search.clone(),
            config.upstream_limits.clone(),
            embeddings_client,
        )?
        .with_open_api_sources(config.open_api_tool_sources.clone())?;
        let tools = StdArc::new(tools);

        let skills = StdArc::new(SkillRegistry::with_config(StdArc::clone(&tools), config.skills.clone())?);

        let mode = match &config.mode {
            ConfigGatewayMode::Tools(_) => GatewayMode::Tools(ToolsMode { tools: StdArc::clone(&tools) }),
            ConfigGatewayMode::Code(code_mode) => {
                #[cfg(feature = "codemode")]
                {
                    GatewayMode::Code(CodeMode::try_new(code_mode, StdArc::clone(&tools), StdArc::clone(&skills))?)
                }
                #[cfg(not(feature = "codemode"))]
                {
                    let _ = code_mode;
                    unreachable!("codemode configuration was rejected above")
                }
            },
        };

        let tds_registration = if let Some(tds) = &config.tds {
            let runtime_id = crate::runtime_context::get_runtime_id();
            let server_name = config.server_info.name;
            super::uniqueness::claim(runtime_id, server_name)
                .map_err(|name| ToolBuilderError::DuplicateServerName(name.as_str().into()))?;
            let scope = format_smolstr!("{server_name}/{config_name}", config_name = tds.config_name);
            super::xds_handler::subscribe_for_updates(scope.clone(), &tools, &skills);
            Some(TdsRegistration { runtime_id, server_name, scope })
        } else {
            None
        };

        let mut extensions = model::ExtensionCapabilities::new();
        extensions.insert(
            SKILLS_EXTENSION_ID.to_owned(),
            serde_json::Map::from_iter([("directoryRead".to_owned(), Value::Bool(true))]),
        );
        let capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_tool_list_changed()
            .enable_resources()
            .enable_extensions_with(extensions)
            .build();
        let server_info =
            Implementation::new(config.server_info.name.to_string(), config.server_info.version.to_string());
        let initialize_result = InitializeResult::new(capabilities).with_server_info(server_info);
        #[cfg(feature = "codemode")]
        let initialize_result = match &mode {
            GatewayMode::Tools(_) => initialize_result,
            GatewayMode::Code(_) => initialize_result.with_instructions(CodeMode::instructions()),
        };

        Ok(Self::with_inner(StdArc::new(McpGatewayInner { tools, skills, mode, tds_registration, initialize_result })))
    }
}

impl FilterFactory for McpGateway {
    fn new_from(&self) -> Self {
        Self::with_inner(StdArc::clone(&self.inner))
    }
}

impl McpGateway {
    pub async fn apply_request(
        &mut self,
        request: &mut http::Request<ArionRequestBody>,
        req_ctx: &RequestCtx,
    ) -> FilterDecision {
        //debug!(target: "mcp_gateway", "apply_request: {:?}", request);

        self.version = request.version();

        let listener_name = req_ctx.conn.listener_name();

        // get global context for this listener
        let ctx = McpGatewayListenerContext::get_filter_context(listener_name);

        // ensure cleanup task is running
        ctx.start_cleanup_task();

        match (request.method(), request.uri().path()) {
            (_, MCP_SEARCH_ENDPOINT) if !self.inner.mode.exposes_rest_search() => {
                FilterDecision::no_route_found("Route not found", request.version())
            },
            (&Method::POST, MCP_SEARCH_ENDPOINT) => self.handle_search_post_endpoint(request, req_ctx).await,
            (_, MCP_SEARCH_ENDPOINT) => FilterDecision::method_not_allowed("Method not allowed", request.version()),
            (&Method::GET, MCP_MESSAGE_ENDPOINT) => {
                FilterDecision::method_not_allowed("Method not allowed", request.version())
            },
            // (&Method::OPTIONS, SSE_MESSAGE_ENDPOINT) | (&Method::OPTIONS, MCP_MESSAGE_ENDPOINT) => {
            //     self.handle_cors_options(request).await
            // },
            (&Method::POST, MCP_MESSAGE_ENDPOINT) => {
                self.handle_mcp_post_endpoint(&ctx, request, req_ctx, listener_name).await
            },
            (&Method::DELETE, MCP_MESSAGE_ENDPOINT) => self.handle_mcp_delete_endpoint(&ctx, request),
            _ => {
                debug!(target: "mcp_gateway", "apply_request: no route found");
                FilterDecision::no_route_found("Route not found", self.version)
            },
        }
    }

    async fn handle_search_post_endpoint(
        &self,
        request: &mut http::Request<ArionRequestBody>,
        req_ctx: &RequestCtx,
    ) -> FilterDecision {
        let body = match request.body_mut().collect().await {
            Ok(body) => body.to_bytes(),
            Err(error) => {
                debug!(target: "mcp_gateway", "failed to collect /mcp/search body: {error}");
                return FilterDecision::bad_request("Invalid request body", request.version());
            },
        };
        let search_request = match serde_json::from_slice::<ToolSearchRequest>(&body) {
            Ok(search_request) => search_request,
            Err(error) => {
                debug!(target: "mcp_gateway", "failed to parse /mcp/search body: {error}");
                return FilterDecision::bad_request("Malformed or invalid search request", request.version());
            },
        };

        if let Err(error) = self.inner.tools.ensure_tools_current(req_ctx).await {
            debug!(target: "mcp_gateway", "/mcp/search registry refresh failed: {error:#}");
            return FilterDecision::internal_server_error("Tool search failed", request.version());
        }
        let tools = match self
            .inner
            .tools
            .search_tools(request.extensions(), req_ctx, search_request, ToolSearchScope::All)
            .await
        {
            Ok(tools) => tools,
            Err(CallToolError::ValidationError(error)) => {
                return FilterDecision::bad_request(&error, request.version());
            },
            Err(error) => {
                debug!(target: "mcp_gateway", "/mcp/search failed: {error:#}");
                return FilterDecision::internal_server_error("Tool search failed", request.version());
            },
        };

        let body = match serde_json::to_vec(&json!({ "tools": tools })) {
            Ok(body) => Bytes::from(body),
            Err(error) => {
                debug!(target: "mcp_gateway", "failed to serialize /mcp/search response: {error}");
                return FilterDecision::internal_server_error("Tool search failed", request.version());
            },
        };
        let response = self.build_mcp_http_response(
            StatusCode::OK,
            Self::build_mcp_response_body(Some(body)),
            None,
            Some(CONTENT_TYPE_JSON),
        );
        FilterDecision::DirectResponse(Box::new(response))
    }

    #[allow(clippy::unused_self)]
    pub fn apply_response(&mut self, _response: &mut Response<ArionResponseBody>) -> FilterDecision {
        FilterDecision::Continue
    }

    fn handle_mcp_delete_endpoint(
        &mut self,
        ctx: &McpGatewayListenerContext,
        request: &mut http::Request<ArionRequestBody>,
    ) -> FilterDecision {
        let Some(session_header) = request.headers().get(MCP_SESSION_ID).cloned() else {
            debug!(target: "mcp_gateway", "handle_mcp_delete_endpoint: session ID but none found in request");
            return FilterDecision::bad_request("Missing session ID", request.version());
        };
        let Ok(session_id) = session_header.to_str() else {
            debug!(target: "mcp_gateway", "handle_mcp_delete_endpoint: invalid session ID header");
            return FilterDecision::bad_request("Missing session ID", request.version());
        };

        if !ctx.delete_session(session_id) {
            debug!(target: "mcp_gateway", "handle_mcp_delete_endpoint: StreamableHttp session {session_id} not found in session map");
            return FilterDecision::not_found("Session not found", request.version());
        }

        let mut response: Response<ArionResponseBody> =
            Response::new(TimeoutBody::new(None, PolyBody::from(Empty::new())).into());
        *response.version_mut() = self.version;
        *response.status_mut() = StatusCode::ACCEPTED;
        response.headers_mut().insert(http::header::CONNECTION, CONNECTION_KEEP_ALIVE);
        response.headers_mut().insert(MCP_SESSION_ID, session_header);

        FilterDecision::DirectResponse(Box::new(response))
    }

    async fn handle_mcp_post_endpoint(
        &mut self,
        ctx: &McpGatewayListenerContext,
        request: &mut http::Request<ArionRequestBody>,
        req_ctx: &RequestCtx,
        listener_name: InternedStr,
    ) -> FilterDecision {
        let accept = request.get_mcp_accepted_mime();
        if !matches!(accept, Some(AcceptedMime::EventStreamAndJson)) {
            debug!(target: "mcp_gateway", "handle_mcp_post_endpoint: unsupported MIME type");
            return self.rpc_error_decision(
                model::ErrorData::invalid_request("Unsupported MIME type", None),
                FilterDecision::bad_request,
            );
        }

        // collect the body of the request...
        //

        let Ok(body) = request.body_mut().collect().await else {
            debug!(target: "mcp_gateway", "handle_mcp_post_endpoint: failed to collect request body");
            return self.rpc_error_decision(
                model::ErrorData::internal_error("Failed to collect request body", None),
                FilterDecision::internal_server_error,
            );
        };

        let body = body.to_bytes();

        let json_rpc_message = match serde_json::from_slice::<InboundJsonRpcEnvelope>(&body)
            .map_err(|e| e.to_string())
            .and_then(|env| env.into_json_rpc_message().map_err(str::to_owned))
        {
            Ok(message) => message,
            Err(err) => {
                info!(target: "mcp_gateway", "handle_rpc_json_message: failed to parse json message: {body:?} ({err})");
                return self.rpc_error_decision(
                    model::ErrorData::parse_error("Parse error", None),
                    FilterDecision::bad_request,
                );
            },
        };

        self.request_id = match &json_rpc_message {
            model::JsonRpcMessage::Request(json_rpc_request) => json_rpc_request.id.clone(),
            model::JsonRpcMessage::Response(json_rpc_response) => json_rpc_response.id.clone(),
            model::JsonRpcMessage::Error(json_rcp_error) => {
                json_rcp_error.id.clone().unwrap_or(NumberOrString::Number(0))
            },
            model::JsonRpcMessage::Notification(_) => NumberOrString::Number(0),
        };

        // get session ID from the request. It may return None, in which case we create a new session id in the "initialize" method
        //
        let session = if let Some(session_id) = request.get_mcp_session_id() {
            let Some(session) = Self::get_valid_session(ctx, session_id) else {
                return self.rpc_error_decision(
                    model::ErrorData::invalid_request("Session not found", None),
                    FilterDecision::not_found,
                );
            };
            Some(session)
        } else {
            None
        };

        debug!(target: "mcp_gateway", "handle_mcp_post_endpoint: previous session: {session:?}");

        // handle the JSON RPC message
        //

        let msg_result = match self
            .handle_rpc_json_message(
                ctx,
                request.extensions(),
                request.headers(),
                req_ctx,
                json_rpc_message,
                listener_name,
                session.as_ref(),
            )
            .await
        {
            Ok(msg_result) => msg_result,
            Err(decision) => {
                return decision;
            },
        };

        // annotate the current_session...
        //

        let current_session = match &msg_result {
            MessageResult::JsonRpcResponseNewSession(_, new_session) => Some(StdArc::clone(new_session)),
            _ => session,
        };
        debug!(target: "mcp_gateway", "handle_mcp_post_endpoint: current session: {current_session:?}");

        let (status, body) = match msg_result {
            MessageResult::JsonRpcError(json_rpc_error) => {
                debug!(target: "mcp_gateway", "handle_mcp_post_endpoint: return ({json_rpc_error:?})");
                (StatusCode::OK, Some(Bytes::from(serde_json::to_vec(&json_rpc_error).unwrap_or_default())))
            },
            MessageResult::JsonRpcResponse(bytes) | MessageResult::JsonRpcResponseNewSession(bytes, _) => {
                debug!(target: "mcp_gateway", "handle_mcp_post_endpoint: return ({} bytes)", bytes.len());
                (StatusCode::OK, Some(bytes))
            },
            MessageResult::Nothing => {
                debug!(target: "mcp_gateway", "handle_mcp_post_endpoint: return Nothing response.");
                (StatusCode::ACCEPTED, None)
            },
        };

        let session_header = current_session.as_deref().map(|s| &s.session_id_header);
        let content_type = body.is_some().then_some(CONTENT_TYPE_JSON);
        let resp =
            self.build_mcp_http_response(status, Self::build_mcp_response_body(body), session_header, content_type);
        FilterDecision::DirectResponse(Box::new(resp))
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_rpc_json_message(
        &mut self,
        ctx: &McpGatewayListenerContext,
        req_ext: &http::Extensions,
        req_headers: &http::HeaderMap,
        req_ctx: &RequestCtx,
        json_rpc_message: model::JsonRpcMessage,
        listener_name: InternedStr,
        session: Option<&StdArc<Session>>,
    ) -> Result<MessageResult, FilterDecision> {
        debug!(target: "mcp_gateway", "handle_rpc_json_message: session: {session:?}, listener: {listener_name}");

        match json_rpc_message {
            model::JsonRpcMessage::Request(json_rpc_request) => {
                debug!(target: "mcp_gateway", "handle_rpc_json_message: json rpc Request, session_id: {}...", session.as_ref().map(|s| s.session_id.clone()).unwrap_or_default());
                self.handle_rpc_json_request(
                    ctx,
                    req_ext,
                    req_headers,
                    req_ctx,
                    json_rpc_request,
                    listener_name,
                    session,
                )
                .await
            },
            message @ (model::JsonRpcMessage::Notification(_)
            | model::JsonRpcMessage::Response(_)
            | model::JsonRpcMessage::Error(_)) => {
                debug!(target: "mcp_gateway", "handle_rpc_json_message: {message:#?}");
                if session.is_none() {
                    return Err(self.rpc_error_decision(
                        model::ErrorData::invalid_request("Missing or invalid mcp-session-id", None),
                        FilterDecision::bad_request,
                    ));
                }
                Ok(MessageResult::Nothing)
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_lines)]
    async fn handle_rpc_json_request(
        &mut self,
        ctx: &McpGatewayListenerContext,
        req_ext: &http::Extensions,
        req_headers: &http::HeaderMap,
        req_ctx: &RequestCtx,
        rpc: model::JsonRpcRequest,
        listener_name: InternedStr,
        session: Option<&StdArc<Session>>,
    ) -> Result<MessageResult, FilterDecision> {
        if matches!(rpc.request.method.as_str(), InitializeResultMethod::VALUE) {
            debug!(target: "mcp_gateway", "handle_rpc_json_request: 'initialize' method received");
            if session.is_some() {
                info!(target: "mcp_gateway", "handle_rpc_json_request: session already initialized!");
                return Err(self.rpc_error_decision(
                    model::ErrorData::invalid_request("Initialize already called for this session", None),
                    FilterDecision::bad_request,
                ));
            }

            // validate the params (their content is not used yet)
            if serde_json::from_value::<InitializeRequestParams>(Value::Object(rpc.request.params)).is_err() {
                info!(target: "mcp_gateway", "handle_rpc_json_request: invalid params!");
                return Ok(MessageResult::JsonRpcError(
                    self.build_json_rpc_error(model::ErrorData::invalid_params("invalid params", None)),
                ));
            }

            let Some(new_session) = ctx.create_session(listener_name) else {
                info!(target: "mcp_gateway", "handle_rpc_json_request: failed to create new session!");
                return Ok(MessageResult::JsonRpcError(
                    self.build_json_rpc_error(model::ErrorData::parse_error("Failed to create new session", None)),
                ));
            };

            debug!(target: "mcp_gateway", "handle_rpc_json_request: new session: {new_session:?}");

            let response =
                serialize_json_rpc_response(&self.request_id, &self.inner.initialize_result).unwrap_or_default();

            return Ok(MessageResult::JsonRpcResponseNewSession(response, new_session));
        }

        // check integrity session...

        let Some(session) = session else {
            return Err(self.rpc_error_decision(
                model::ErrorData::invalid_request("Missing or invalid mcp-session-id", None),
                FilterDecision::bad_request,
            ));
        };

        match rpc.request.method.as_str() {
            InitializedNotificationMethod::VALUE => {
                debug!(target: "mcp_gateway", "handle_rpc_json_request: 'notification/initialized'");
                Ok(MessageResult::Nothing)
            },
            PingRequestMethod::VALUE => {
                debug!(target: "mcp_gateway", "handle_rpc_json_request: 'ping' received");
                let bytes = serialize_json_rpc_response(&self.request_id, &serde_json::Map::new()).unwrap_or_default();
                Ok(MessageResult::JsonRpcResponse(bytes))
            },
            ListToolsRequestMethod::VALUE => {
                debug!(target: "mcp_gateway", "handle_rpc_json_request: 'tools/list'");
                let tools = match self.inner.mode.list_tools(req_ext, req_ctx).await {
                    Ok(tools) => tools,
                    Err(err) => {
                        debug!(target: "mcp_gateway", "handle_rpc_json_request: 'tools/list' failed: {err:#}");
                        return Ok(MessageResult::JsonRpcError(
                            self.build_json_rpc_error(model::ErrorData::internal_error(err.to_string(), None)),
                        ));
                    },
                };
                let bytes = serialize_json_rpc_response(&self.request_id, &tools).unwrap_or_default();
                Ok(MessageResult::JsonRpcResponse(bytes))
            },
            CallToolRequestMethod::VALUE => {
                debug!(target: "mcp_gateway", "handle_rpc_json_request: 'tools/call'");

                let mut params = rpc.request.params;
                let Some(name) = params.get("name").and_then(Value::as_str).map(str::to_owned) else {
                    return Ok(MessageResult::JsonRpcError(
                        self.build_json_rpc_error(CallToolError::NameNotString.into()),
                    ));
                };
                let arguments = take_tool_call_arguments(&mut params);

                let cx = ToolCallContext { extensions: req_ext, headers: req_headers, request: req_ctx, session };
                let result = self.inner.mode.call_tool(cx, &name, arguments).await;

                match result.and_then(|result| {
                    serialize_json_rpc_response(&self.request_id, &result).map_err(CallToolError::from)
                }) {
                    Ok(bytes) => Ok(MessageResult::JsonRpcResponse(bytes)),
                    Err(err) => {
                        debug!(target: "mcp_gateway", "handle_rpc_json_request: 'tools/call' failed: {err:#}");
                        Ok(MessageResult::JsonRpcError(self.build_json_rpc_error(err.into())))
                    },
                }
            },
            method => match self.handle_skills_or_resources(req_ext, req_ctx, method, &rpc.request.params).await {
                Ok(bytes) => Ok(MessageResult::JsonRpcResponse(bytes)),
                Err(err) => Ok(MessageResult::JsonRpcError(self.build_json_rpc_error(err))),
            },
        }
    }

    fn json_rpc_ok<T: serde::Serialize>(&self, result: &T) -> Bytes {
        serialize_json_rpc_response(&self.request_id, result).unwrap_or_default()
    }

    async fn ensure_tools_current(&self, req_ctx: &RequestCtx) -> Result<(), model::ErrorData> {
        self.inner
            .tools
            .ensure_tools_current(req_ctx)
            .await
            .map_err(|err| model::ErrorData::internal_error(err.to_string(), None))
    }

    async fn handle_skills_or_resources(
        &self,
        req_ext: &http::Extensions,
        req_ctx: &RequestCtx,
        method: &str,
        params: &model::JsonObject,
    ) -> Result<Bytes, model::ErrorData> {
        let require_uri = || {
            params
                .get("uri")
                .and_then(Value::as_str)
                .ok_or_else(|| model::ErrorData::invalid_params("'uri' parameter is required", None))
        };
        match method {
            SKILLS_LIST_METHOD => {
                self.ensure_tools_current(req_ctx).await?;
                Ok(self.json_rpc_ok(&self.inner.skills.mcp_list(req_ext)))
            },
            SKILLS_GET_METHOD => {
                let uri = require_uri()?;
                self.ensure_tools_current(req_ctx).await?;
                let res = self
                    .inner
                    .skills
                    .mcp_get(req_ext, uri)
                    .ok_or_else(|| model::ErrorData::invalid_params(format!("Skill not found: {uri}"), None))?;
                Ok(self.json_rpc_ok(&res))
            },
            ListResourcesRequestMethod::VALUE => {
                Ok(self.json_rpc_ok(&ListResourcesResult { result_type: None, ..Default::default() }))
            },
            ListResourceTemplatesRequestMethod::VALUE => {
                Ok(self.json_rpc_ok(&ListResourceTemplatesResult { result_type: None, ..Default::default() }))
            },
            ReadResourceRequestMethod::VALUE => {
                let uri = require_uri()?;
                self.ensure_tools_current(req_ctx).await?;
                let file = self.inner.skills.mcp_read_resource(req_ext, uri).ok_or_else(|| {
                    model::ErrorData::resource_not_found("Resource not found", Some(json!({ "uri": uri })))
                })?;
                let contents = vec![ResourceContents::text(file.content, file.uri).with_mime_type(file.mime_type)];
                let mut res = ReadResourceResult::new(contents);
                res.result_type = None;
                Ok(self.json_rpc_ok(&res))
            },
            RESOURCES_DIRECTORY_READ_METHOD => {
                let uri = require_uri()?;
                self.ensure_tools_current(req_ctx).await?;
                let res = self.inner.skills.mcp_read_directory(req_ext, uri).ok_or_else(|| {
                    model::ErrorData::invalid_params(format!("Skill directory not found: {uri}"), None)
                })?;
                Ok(self.json_rpc_ok(&res))
            },
            _ => {
                info!(target: "mcp_gateway", "handle_rpc_json_request: '{method}' method unsupported.");
                Err(model::ErrorData::new(model::ErrorCode::METHOD_NOT_FOUND, "Method not found", None))
            },
        }
    }

    fn get_valid_session(ctx: &McpGatewayListenerContext, session_id: &str) -> Option<StdArc<Session>> {
        let Some(session) = ctx.session_map.pin().get(session_id).map(StdArc::clone) else {
            debug!(target: "mcp_gateway", "get_valid_session: valid session {session_id} not found in session map");
            return None;
        };

        session.last_activity.store(std::time::Instant::now(), std::sync::atomic::Ordering::Relaxed);
        debug!(target: "mcp_gateway", "get_valid_session: {session_id} -> {session:?}");
        Some(session)
    }

    /// Serialize a JSON-RPC error into the body of a `FilterDecision` built by `f`.
    fn rpc_error_decision(
        &self,
        error: model::ErrorData,
        f: impl FnOnce(String, http::Version) -> FilterDecision,
    ) -> FilterDecision {
        let body = serde_json::to_string(&self.build_json_rpc_error(error)).unwrap_or_default();
        f(body, self.version)
    }

    #[inline]
    fn build_mcp_response_body(body: Option<Bytes>) -> TimeoutBody<PolyBody> {
        match body {
            Some(b) => TimeoutBody::new(None, PolyBody::from(Full::from(b))),
            None => TimeoutBody::new(None, PolyBody::from(Empty::new())),
        }
    }

    fn build_mcp_http_response(
        &self,
        status: StatusCode,
        body: TimeoutBody<PolyBody>,
        session_header: Option<&HeaderValue>,
        content_type: Option<HeaderValue>,
    ) -> Response<ArionResponseBody> {
        let mut resp = Response::new(body.into());
        *resp.version_mut() = self.version;
        *resp.status_mut() = status;
        let headers = resp.headers_mut();
        headers.reserve(3);
        headers.insert(http::header::CONNECTION, CONNECTION_KEEP_ALIVE);
        if let Some(session_header) = session_header {
            headers.insert(MCP_SESSION_ID, session_header.clone());
        }
        if let Some(content_type) = content_type {
            headers.insert(http::header::CONTENT_TYPE, content_type);
        }
        resp
    }

    #[inline]
    fn build_json_rpc_error(&self, error: model::ErrorData) -> model::JsonRpcError {
        model::JsonRpcError { jsonrpc: model::JsonRpcVersion2_0, id: Some(self.request_id.clone()), error }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tools::{CODEMODE_EXECUTE_TOOL_NAME, TestCallContext};
    use super::*;
    use arion_configuration::config::network_filters::http_connection_manager::http_filters::mcp_gateway::{
        DisclosureMode, EmbeddingVector, HttpUpstreamPolicy, McpCodeMode, McpGatewayMode, McpServerInfo, McpSkill,
        McpSkillToolRef, McpTool, McpToolSearch, McpToolsMode, UpstreamBackend, UpstreamLimits,
    };

    #[test]
    fn params_less_request_is_normalized_before_rmcp_deserialization() {
        let message =
            parse_json_rpc_message(br#"{"method":"tools/list","jsonrpc":"2.0","id":1}"#).expect("params-less request");

        let model::JsonRpcMessage::Request(request) = message else {
            panic!("expected JSON-RPC request");
        };
        assert_eq!(request.id, NumberOrString::Number(1));
        assert_eq!(request.request.method, "tools/list");
        assert!(request.request.params.is_empty());
    }

    #[test]
    fn existing_request_params_are_preserved() {
        let message =
            parse_json_rpc_message(br#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"cursor":"next"}}"#)
                .expect("request with params");

        let model::JsonRpcMessage::Request(request) = message else {
            panic!("expected JSON-RPC request");
        };
        assert_eq!(request.request.params, serde_json::Map::from_iter([("cursor".to_owned(), json!("next"))]));
    }

    #[test]
    fn params_less_notification_remains_a_notification() {
        let message = parse_json_rpc_message(br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
            .expect("params-less notification");

        let model::JsonRpcMessage::Notification(notification) = message else {
            panic!("expected JSON-RPC notification");
        };
        assert_eq!(notification.notification.method, "notifications/initialized");
        assert!(notification.notification.params.is_empty());
    }

    #[test]
    fn response_with_an_id_is_not_normalized_as_a_request() {
        let message =
            parse_json_rpc_message(br#"{"jsonrpc":"2.0","id":1,"result":{"status":"ok"}}"#).expect("JSON-RPC response");

        let model::JsonRpcMessage::Response(response) = message else {
            panic!("expected JSON-RPC response");
        };
        assert_eq!(response.id, NumberOrString::Number(1));
        assert_eq!(response.result.get("status"), Some(&json!("ok")));
    }

    #[test]
    fn explicit_null_params_are_not_normalized() {
        let message = parse_json_rpc_message(br#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":null}"#)
            .expect("explicit null params retain rmcp behavior");

        assert!(matches!(message, model::JsonRpcMessage::Notification(_)));
    }

    #[test]
    fn malformed_json_and_invalid_params_remain_parse_errors() {
        parse_json_rpc_message(br#"{"jsonrpc":"2.0""#).unwrap_err();
        parse_json_rpc_message(br#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":[]}"#).unwrap_err();
    }

    #[test]
    fn missing_tool_call_arguments_become_an_empty_object() {
        let arguments_of = |params: Value| {
            let Value::Object(mut params) = params else { panic!("expected object params") };
            take_tool_call_arguments(&mut params)
        };
        assert_eq!(arguments_of(json!({ "name": "t" })), json!({}));
        assert_eq!(arguments_of(json!({ "name": "t", "arguments": { "a": 1 } })), json!({ "a": 1 }));
    }

    fn config_with_codemode() -> McpGatewayConfig {
        McpGatewayConfig {
            server_info: McpServerInfo { name: "test".into(), version: "1".into() },
            tools: Vec::new(),
            open_api_tool_sources: Vec::new(),
            skills: Vec::new(),
            dynamic_mcp_servers: Vec::new(),
            tds: None,
            search: McpToolSearch::default(),
            mode: McpGatewayMode::Code(McpCodeMode::default()),
            upstream_limits: UpstreamLimits::default(),
        }
    }

    #[cfg(feature = "codemode")]
    #[tokio::test]
    async fn codemode_invocation_runs_as_a_normal_tool_call_result() {
        let gateway = McpGateway::try_from(config_with_codemode()).expect("codemode-enabled gateway");
        let GatewayMode::Code(mode) = &gateway.inner.mode else { panic!("codemode") };
        let cx = TestCallContext::default();
        let result = mode
            .call_tool(cx.context(), CODEMODE_EXECUTE_TOOL_NAME, json!({ "code": "return { answer: 42 as number }" }))
            .await
            .expect("execute result");

        let structured = result.structured_content.expect("structured execute result");
        assert_eq!(structured["status"], "completed");
        assert_eq!(structured["result"], json!({ "answer": 42 }));
        assert_eq!(structured["toolCalls"], json!([]));
        assert_eq!(result.is_error, Some(false));
    }

    #[cfg(not(feature = "codemode"))]
    #[test]
    fn enabled_codemode_requires_the_build_feature() {
        assert!(matches!(McpGateway::try_from(config_with_codemode()), Err(ToolBuilderError::CodeModeFeatureDisabled)));
    }

    fn config_with_tools_mode() -> McpGatewayConfig {
        McpGatewayConfig {
            server_info: McpServerInfo { name: "test".into(), version: "1".into() },
            tools: Vec::new(),
            open_api_tool_sources: Vec::new(),
            skills: Vec::new(),
            dynamic_mcp_servers: Vec::new(),
            tds: None,
            search: McpToolSearch::default(),
            mode: McpGatewayMode::Tools(McpToolsMode),
            upstream_limits: UpstreamLimits::default(),
        }
    }

    fn actual_tool(name: &str, disclosure_mode: DisclosureMode) -> McpTool {
        McpTool {
            namespace: "crm".into(),
            name: name.into(),
            description: format!("Tool {name}").into(),
            input_schema: serde_json::Map::new(),
            output_schema: serde_json::Map::new(),
            backend: UpstreamBackend::Rest {
                method: http::Method::GET,
                path: "/test".into(),
                query_params: Vec::new(),
                cluster: "test".into(),
                upstream_policy: Box::new(HttpUpstreamPolicy::default()),
                body_template: None,
                body_json: None,
            },
            rbac: None,
            embedding: EmbeddingVector::default(),
            disclosure_mode,
            upstream_code: None,
        }
    }

    #[tokio::test]
    async fn tools_mode_exposes_tool_search_only_when_progressive_tools_exist() {
        let mut config = config_with_tools_mode();
        config.tools = vec![actual_tool("eager_only", DisclosureMode::Eager)];
        let gateway = McpGateway::try_from(config).expect("tools gateway");
        let listed =
            gateway.inner.mode.list_tools(&http::Extensions::new(), &RequestCtx::default()).await.expect("tools/list");
        assert_eq!(listed.tools.iter().map(|tool| tool.name.as_ref()).collect::<Vec<_>>(), ["crm.eager_only"]);

        let mut config = config_with_tools_mode();
        config.tools = vec![
            actual_tool("eager_one", DisclosureMode::Eager),
            actual_tool("hidden_one", DisclosureMode::Progressive),
        ];
        let gateway = McpGateway::try_from(config).expect("tools gateway");
        let listed =
            gateway.inner.mode.list_tools(&http::Extensions::new(), &RequestCtx::default()).await.expect("tools/list");
        assert_eq!(
            listed.tools.iter().map(|tool| tool.name.as_ref()).collect::<Vec<_>>(),
            ["crm.eager_one", TOOL_SEARCH_TOOL_NAME]
        );
        let search_tool = listed.tools.iter().find(|tool| tool.name == TOOL_SEARCH_TOOL_NAME).unwrap();
        let description = search_tool.description.as_deref().unwrap();
        assert!(description.contains("crm.hidden_one"));
        assert!(!description.contains("crm.eager_one"));
    }

    #[tokio::test]
    async fn gateway_advertises_skills_extension_and_serves_verbatim_skill() {
        const SKILL_MD: &str =
            "---\nname: customer-intake\ndescription: Intake a customer request\n---\nLook up the customer first.";
        let mut config = config_with_tools_mode();
        config.tools = vec![actual_tool("find_customer", DisclosureMode::Eager)];
        config.skills = vec![McpSkill {
            name: Some("customer-intake".into()),
            skill_md: SKILL_MD.into(),
            tools: vec![McpSkillToolRef { namespace: "crm".into(), name: "find_customer".into() }],
            files: Vec::new(),
            rbac: None,
        }];
        let gateway = McpGateway::try_from(config).expect("tools gateway");
        assert!(
            gateway
                .inner
                .initialize_result
                .capabilities
                .extensions
                .as_ref()
                .is_some_and(|ext| ext.contains_key(SKILLS_EXTENSION_ID))
        );
        let resources = gateway.inner.initialize_result.capabilities.resources.as_ref().expect("resources capability");
        assert_eq!(resources.list_changed, None);

        let listed_tools =
            gateway.inner.mode.list_tools(&http::Extensions::new(), &RequestCtx::default()).await.expect("tools/list");
        assert_eq!(listed_tools.tools.iter().map(|tool| tool.name.as_ref()).collect::<Vec<_>>(), ["crm.find_customer"]);

        let read = gateway.inner.skills.mcp_read_resource(&http::Extensions::new(), "skill://customer-intake/SKILL.md");
        assert_eq!(read.expect("SKILL.md").content, SKILL_MD);
    }

    #[tokio::test]
    async fn tool_search_returns_pretty_json_definitions_for_progressive_tools() {
        let mut config = config_with_tools_mode();
        config.tools = vec![
            actual_tool("eager_one", DisclosureMode::Eager),
            actual_tool("find_customer", DisclosureMode::Progressive),
        ];
        let gateway = McpGateway::try_from(config).expect("tools gateway");
        let cx = TestCallContext::default();
        let result = gateway
            .inner
            .mode
            .call_tool(cx.context(), TOOL_SEARCH_TOOL_NAME, json!({ "query": "find customer" }))
            .await
            .expect("tool_search call");
        let text = result.content.first().and_then(|block| block.as_text()).expect("text block");
        let tools: Vec<Value> = serde_json::from_str(&text.text).expect("JSON tool definitions");
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["name"], "crm.find_customer");
    }

    #[tokio::test]
    async fn input_validation_failures_are_tool_execution_errors() {
        let mut tool = actual_tool("find_customer", DisclosureMode::Eager);
        tool.input_schema = serde_json::from_value(json!({
            "type": "object",
            "properties": { "customer_id": { "type": "string" } },
            "required": ["customer_id"]
        }))
        .unwrap();
        let mut config = config_with_tools_mode();
        config.tools = vec![tool];
        let gateway = McpGateway::try_from(config).expect("tools gateway");
        let cx = TestCallContext::default();

        let result = gateway
            .inner
            .mode
            .call_tool(cx.context(), "crm.find_customer", json!({}))
            .await
            .expect("validation failures are tool results, not JSON-RPC errors");

        assert_eq!(result.is_error, Some(true));
        let structured = result.structured_content.expect("structured error");
        assert_eq!(structured["error"]["code"], "invalid_input");
        assert!(structured["error"]["message"].as_str().is_some_and(|message| message.contains("customer_id")));
    }
}
