// Copyright 2025 The kmesh Authors
// Copyright 2026 The arion-gateway Authors
//
// Modified by arion-gateway Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::time::Duration;

use arion_data_plane_api::envoy_data_plane_api::{
    arion::extensions::filters::http::mcp::mcp_gateway::v3::{
        CodeMode, DisclosureMode, DynamicMcpServer, HttpUpstreamPolicy, JwtClaimMatcher, JwtHeaderMatcher, McpGateway,
        McpServerBackend, OpenApiToolSource, Permission, QueryParam, RemoteEmbeddings, RestBackend, ServerInfo, Skill,
        SkillFile, SkillToolRef, TdsSpecifier, Tool, ToolRbac, ToolSearch, ToolsMode, UpstreamCode, mcp_gateway,
        mcp_server_backend, permission::PermissionType, rest_backend, tool, tool_rbac, upstream_code,
    },
    envoy::{
        config::core::v3::{DataSource, data_source::Specifier},
        extensions::filters::network::http_connection_manager::v3::{
            HttpFilter, http_filter::ConfigType as HttpFilterConfigType,
        },
        service::discovery::v3::Resource as XdsResource,
    },
    google::protobuf::{Any, Duration as ProstDuration},
    prost::Message,
};

use super::{
    bootstrap::BootstrapBuilder, cluster::Cluster, cluster::ClusterBuilder, endpoint::EndpointBuilder,
    filter_chain::FilterChainBuilder, hcm::HcmBuilder, listener::ListenerBuilder, route::RouteBuilder,
    route_config::RouteConfigBuilder, virtual_host::VirtualHostBuilder,
};

pub const DEFAULT_MCP_ROUTE_CONFIG_NAME: &str = "mcp_routes";
pub const DEFAULT_MCP_VHOST_NAME: &str = "mcp";
pub const DEFAULT_MCP_FILTER_CHAIN_NAME: &str = "main";

const DEFAULT_MCP_LISTENER_NAME: &str = "http";

pub const MCP_GATEWAY_FILTER_NAME: &str = "envoy.filters.http.mcp_gateway";
pub const MCP_GATEWAY_TYPE_URL: &str =
    "type.googleapis.com/arion.extensions.filters.http.mcp.mcp_gateway.v3.McpGateway";
pub const MCP_TOOL_TYPE_URL: &str = "type.googleapis.com/arion.extensions.filters.http.mcp.mcp_gateway.v3.Tool";
pub const MCP_DYNAMIC_SERVER_TYPE_URL: &str =
    "type.googleapis.com/arion.extensions.filters.http.mcp.mcp_gateway.v3.DynamicMcpServer";
pub const MCP_SKILL_TYPE_URL: &str = "type.googleapis.com/arion.extensions.filters.http.mcp.mcp_gateway.v3.Skill";
pub const MCP_OPEN_API_SOURCE_TYPE_URL: &str =
    "type.googleapis.com/arion.extensions.filters.http.mcp.mcp_gateway.v3.OpenApiToolSource";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum McpTransport {
    Sse,
    #[default]
    StreamableHttp,
}

impl McpTransport {
    fn to_proto(self) -> i32 {
        match self {
            Self::Sse => mcp_server_backend::TransportUpstream::Sse.into(),
            Self::StreamableHttp => mcp_server_backend::TransportUpstream::StreamableHttp.into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct McpGatewayBuilder {
    proto: McpGateway,
}

impl McpGatewayBuilder {
    #[must_use]
    pub fn new(server_name: impl Into<String>, server_version: impl Into<String>) -> Self {
        Self {
            proto: McpGateway {
                server_info: Some(ServerInfo { name: server_name.into(), version: server_version.into() }),
                mode: Some(mcp_gateway::Mode::ToolsMode(ToolsMode {})),
                ..Default::default()
            },
        }
    }

    #[must_use]
    pub fn upstream_timeout(mut self, timeout: ProstDuration) -> Self {
        self.proto.upstream_timeout = Some(timeout);
        self
    }

    #[must_use]
    pub fn max_upstream_response_bytes(mut self, max_upstream_response_bytes: u64) -> Self {
        self.proto.max_upstream_response_bytes = Some(max_upstream_response_bytes);
        self
    }

    #[must_use]
    pub fn tool(mut self, tool: impl Into<Tool>) -> Self {
        self.proto.tools.push(tool.into());
        self
    }

    #[must_use]
    pub fn tools<I, T>(mut self, tools: I) -> Self
    where
        I: IntoIterator<Item = T>,
        T: Into<Tool>,
    {
        self.proto.tools.extend(tools.into_iter().map(Into::into));
        self
    }

    #[must_use]
    pub fn dynamic_server(mut self, server: impl Into<DynamicMcpServer>) -> Self {
        self.proto.dynamic_mcp_servers.push(server.into());
        self
    }

    #[must_use]
    pub fn dynamic_servers<I, S>(mut self, servers: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<DynamicMcpServer>,
    {
        self.proto.dynamic_mcp_servers.extend(servers.into_iter().map(Into::into));
        self
    }

    #[must_use]
    pub fn open_api_tool_source(mut self, source: impl Into<OpenApiToolSource>) -> Self {
        self.proto.open_api_tool_sources.push(source.into());
        self
    }

    #[must_use]
    pub fn skill(mut self, skill: impl Into<Skill>) -> Self {
        self.proto.skills.push(skill.into());
        self
    }

    #[must_use]
    pub fn skills<I, S>(mut self, skills: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<Skill>,
    {
        self.proto.skills.extend(skills.into_iter().map(Into::into));
        self
    }

    #[must_use]
    pub fn tds(mut self, config_name: impl Into<String>) -> Self {
        self.proto.tds = Some(TdsSpecifier { config_name: config_name.into() });
        self
    }

    #[must_use]
    pub fn search(mut self, search: impl Into<ToolSearch>) -> Self {
        self.proto.search = Some(search.into());
        self
    }

    #[must_use]
    pub fn code_mode(mut self, code_mode: impl Into<CodeMode>) -> Self {
        self.proto.mode = Some(mcp_gateway::Mode::CodeMode(code_mode.into()));
        self
    }

    #[must_use]
    pub fn with_proto<F: FnOnce(&mut McpGateway)>(mut self, f: F) -> Self {
        f(&mut self.proto);
        self
    }

    #[must_use]
    pub fn build(self) -> McpGateway {
        self.proto
    }
}

impl From<McpGatewayBuilder> for McpGateway {
    fn from(builder: McpGatewayBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone)]
pub struct McpToolBuilder {
    proto: Tool,
}

impl McpToolBuilder {
    #[must_use]
    pub fn new(namespace: impl Into<String>, name: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            proto: Tool {
                namespace: namespace.into(),
                name: name.into(),
                description: description.into(),
                ..Default::default()
            },
        }
    }

    #[must_use]
    pub fn input_schema(mut self, schema: impl Into<DataSource>) -> Self {
        self.proto.input_schema = Some(schema.into());
        self
    }

    #[must_use]
    pub fn output_schema(mut self, schema: impl Into<DataSource>) -> Self {
        self.proto.output_schema = Some(schema.into());
        self
    }

    #[must_use]
    pub fn rest_backend(mut self, backend: impl Into<RestBackend>) -> Self {
        self.proto.upstream_backend = Some(tool::UpstreamBackend::RestBackend(backend.into()));
        self
    }

    #[must_use]
    pub fn mcp_server_backend(mut self, backend: impl Into<McpServerBackend>) -> Self {
        self.proto.upstream_backend = Some(tool::UpstreamBackend::McpServerBackend(backend.into()));
        self
    }

    #[must_use]
    pub fn rbac(mut self, rbac: impl Into<ToolRbac>) -> Self {
        self.proto.rbac = Some(rbac.into());
        self
    }

    #[must_use]
    pub fn embedding<I>(mut self, embedding: I) -> Self
    where
        I: IntoIterator<Item = f32>,
    {
        self.proto.embedding = embedding.into_iter().collect();
        self
    }

    #[must_use]
    pub fn eager(mut self) -> Self {
        self.proto.disclosure_mode = DisclosureMode::Eager.into();
        self
    }

    #[must_use]
    pub fn upstream_code(mut self, code: impl Into<UpstreamCode>) -> Self {
        self.proto.upstream_code = Some(code.into());
        self
    }

    #[must_use]
    pub fn with_proto<F: FnOnce(&mut Tool)>(mut self, f: F) -> Self {
        f(&mut self.proto);
        self
    }

    #[must_use]
    pub fn build(self) -> Tool {
        self.proto
    }
}

impl From<McpToolBuilder> for Tool {
    fn from(builder: McpToolBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone)]
pub struct McpRestBackendBuilder {
    proto: RestBackend,
}

impl McpRestBackendBuilder {
    #[must_use]
    pub fn new(cluster: impl Into<String>, method: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            proto: RestBackend {
                cluster: cluster.into(),
                method: method.into(),
                path: path.into(),
                ..Default::default()
            },
        }
    }

    #[must_use]
    pub fn query_param(mut self, name: impl Into<String>, source: impl Into<String>) -> Self {
        self.proto.query_params.push(QueryParam { name: name.into(), source: source.into() });
        self
    }

    #[must_use]
    pub fn query_params<I, N, S>(mut self, params: I) -> Self
    where
        I: IntoIterator<Item = (N, S)>,
        N: Into<String>,
        S: Into<String>,
    {
        self.proto
            .query_params
            .extend(params.into_iter().map(|(name, source)| QueryParam { name: name.into(), source: source.into() }));
        self
    }

    #[must_use]
    pub fn body_template(mut self, template: impl Into<DataSource>) -> Self {
        self.proto.body = Some(rest_backend::Body::BodyTemplate(template.into()));
        self
    }

    #[must_use]
    pub fn body_json(mut self, source: impl Into<String>) -> Self {
        self.proto.body = Some(rest_backend::Body::BodyJson(source.into()));
        self
    }

    #[must_use]
    pub fn authority(mut self, authority: impl Into<String>) -> Self {
        self.proto.upstream_policy.get_or_insert_default().authority = Some(authority.into());
        self
    }

    #[must_use]
    pub fn upstream_policy(mut self, policy: HttpUpstreamPolicy) -> Self {
        self.proto.upstream_policy = Some(policy);
        self
    }

    #[must_use]
    pub fn with_proto<F: FnOnce(&mut RestBackend)>(mut self, f: F) -> Self {
        f(&mut self.proto);
        self
    }

    #[must_use]
    pub fn build(self) -> RestBackend {
        self.proto
    }
}

impl From<McpRestBackendBuilder> for RestBackend {
    fn from(builder: McpRestBackendBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone)]
pub struct UpstreamCodeBuilder {
    proto: UpstreamCode,
}

impl UpstreamCodeBuilder {
    #[must_use]
    pub fn new(language: upstream_code::Language) -> Self {
        Self { proto: UpstreamCode { language: language.into(), ..Default::default() } }
    }

    #[must_use]
    pub fn build(self) -> UpstreamCode {
        self.proto
    }
}

impl From<UpstreamCodeBuilder> for UpstreamCode {
    fn from(builder: UpstreamCodeBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone)]
pub struct McpServerBackendBuilder {
    proto: McpServerBackend,
}

impl McpServerBackendBuilder {
    /// `cluster` is the Arion cluster used to reach the MCP server (endpoints, TLS, h1/h2,
    /// Host/:authority); `path` is the request path (and query) sent upstream.
    #[must_use]
    pub fn new(cluster: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            proto: McpServerBackend {
                transport: McpTransport::StreamableHttp.to_proto(),
                cluster: cluster.into(),
                path: path.into(),
            },
        }
    }

    #[must_use]
    pub fn sse(self) -> Self {
        self.transport(McpTransport::Sse)
    }

    #[must_use]
    pub fn streamable_http(self) -> Self {
        self.transport(McpTransport::StreamableHttp)
    }

    #[must_use]
    pub fn transport(mut self, transport: McpTransport) -> Self {
        self.proto.transport = transport.to_proto();
        self
    }

    #[must_use]
    pub fn with_proto<F: FnOnce(&mut McpServerBackend)>(mut self, f: F) -> Self {
        f(&mut self.proto);
        self
    }

    #[must_use]
    pub fn build(self) -> McpServerBackend {
        self.proto
    }
}

impl From<McpServerBackendBuilder> for McpServerBackend {
    fn from(builder: McpServerBackendBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone)]
pub struct DynamicMcpServerBuilder {
    proto: DynamicMcpServer,
}

impl DynamicMcpServerBuilder {
    /// `cluster` is the Arion cluster used to reach the MCP server (endpoints, TLS, h1/h2,
    /// Host/:authority); `path` is the request path (and query) sent upstream.
    #[must_use]
    pub fn new(
        namespace: impl Into<String>,
        description: impl Into<String>,
        cluster: impl Into<String>,
        path: impl Into<String>,
    ) -> Self {
        Self {
            proto: DynamicMcpServer {
                namespace: namespace.into(),
                description: description.into(),
                transport: McpTransport::StreamableHttp.to_proto(),
                cluster: cluster.into(),
                path: path.into(),
                ..Default::default()
            },
        }
    }

    #[must_use]
    pub fn sse(self) -> Self {
        self.transport(McpTransport::Sse)
    }

    #[must_use]
    pub fn streamable_http(self) -> Self {
        self.transport(McpTransport::StreamableHttp)
    }

    #[must_use]
    pub fn transport(mut self, transport: McpTransport) -> Self {
        self.proto.transport = transport.to_proto();
        self
    }

    #[must_use]
    pub fn cache_duration(mut self, duration: Duration) -> Self {
        self.proto.cache_duration = Some(ProstDuration {
            seconds: i64::try_from(duration.as_secs()).unwrap_or(i64::MAX),
            nanos: i32::try_from(duration.subsec_nanos()).unwrap_or(0),
        });
        self
    }

    #[must_use]
    pub fn rbac(mut self, rbac: impl Into<ToolRbac>) -> Self {
        self.proto.rbac = Some(rbac.into());
        self
    }

    #[must_use]
    pub fn eager_tools(mut self) -> Self {
        self.proto.disclosure_mode = DisclosureMode::Eager.into();
        self
    }

    #[must_use]
    pub fn with_proto<F: FnOnce(&mut DynamicMcpServer)>(mut self, f: F) -> Self {
        f(&mut self.proto);
        self
    }

    #[must_use]
    pub fn build(self) -> DynamicMcpServer {
        self.proto
    }
}

impl From<DynamicMcpServerBuilder> for DynamicMcpServer {
    fn from(builder: DynamicMcpServerBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone)]
pub struct McpOpenApiToolSourceBuilder {
    proto: OpenApiToolSource,
}

impl McpOpenApiToolSourceBuilder {
    #[must_use]
    pub fn new(namespace: impl Into<String>, cluster: impl Into<String>, spec: impl Into<DataSource>) -> Self {
        Self {
            proto: OpenApiToolSource {
                namespace: namespace.into(),
                cluster: cluster.into(),
                spec: Some(spec.into()),
                ..Default::default()
            },
        }
    }

    #[must_use]
    pub fn skip_unsupported_operations(mut self) -> Self {
        self.proto.skip_unsupported_operations = true;
        self
    }

    #[must_use]
    pub fn include_operations<I, S>(mut self, patterns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.proto.include_operations.extend(patterns.into_iter().map(Into::into));
        self
    }

    #[must_use]
    pub fn exclude_operations<I, S>(mut self, patterns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.proto.exclude_operations.extend(patterns.into_iter().map(Into::into));
        self
    }

    #[must_use]
    pub fn path_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.proto.path_prefix = Some(prefix.into());
        self
    }

    #[must_use]
    pub fn eager_tools(mut self) -> Self {
        self.proto.disclosure_mode = DisclosureMode::Eager.into();
        self
    }

    #[must_use]
    pub fn with_proto<F: FnOnce(&mut OpenApiToolSource)>(mut self, f: F) -> Self {
        f(&mut self.proto);
        self
    }

    #[must_use]
    pub fn build(self) -> OpenApiToolSource {
        self.proto
    }
}

impl From<McpOpenApiToolSourceBuilder> for OpenApiToolSource {
    fn from(builder: McpOpenApiToolSourceBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone, Default)]
pub struct McpCodeModeBuilder {
    proto: CodeMode,
}

impl McpCodeModeBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_proto<F: FnOnce(&mut CodeMode)>(mut self, f: F) -> Self {
        f(&mut self.proto);
        self
    }

    #[must_use]
    pub fn build(self) -> CodeMode {
        self.proto
    }
}

impl From<McpCodeModeBuilder> for CodeMode {
    fn from(builder: McpCodeModeBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone)]
pub struct McpSkillBuilder {
    proto: Skill,
}

impl McpSkillBuilder {
    #[must_use]
    pub fn new(skill_md: impl Into<DataSource>) -> Self {
        Self {
            proto: Skill {
                name: String::new(),
                skill_md: Some(skill_md.into()),
                tools: Vec::new(),
                files: Vec::new(),
                rbac: None,
            },
        }
    }

    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.proto.name = name.into();
        self
    }

    #[must_use]
    pub fn tool(mut self, namespace: impl Into<String>, name: impl Into<String>) -> Self {
        self.proto.tools.push(SkillToolRef { namespace: namespace.into(), name: name.into() });
        self
    }

    #[must_use]
    pub fn file(mut self, path: impl Into<String>, content: impl Into<DataSource>) -> Self {
        self.proto.files.push(SkillFile { path: path.into(), content: Some(content.into()) });
        self
    }

    #[must_use]
    pub fn rbac(mut self, rbac: impl Into<ToolRbac>) -> Self {
        self.proto.rbac = Some(rbac.into());
        self
    }

    #[must_use]
    pub fn build(self) -> Skill {
        self.proto
    }
}

impl From<McpSkillBuilder> for Skill {
    fn from(builder: McpSkillBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone)]
pub struct McpToolRbacBuilder {
    proto: ToolRbac,
}

impl McpToolRbacBuilder {
    #[must_use]
    pub fn allow() -> Self {
        Self { proto: ToolRbac { action: tool_rbac::Action::Allow.into(), permissions: Vec::new() } }
    }

    #[must_use]
    pub fn deny() -> Self {
        Self { proto: ToolRbac { action: tool_rbac::Action::Deny.into(), permissions: Vec::new() } }
    }

    #[must_use]
    pub fn jwt_claim(self, field: impl Into<String>, value: impl Into<String>) -> Self {
        self.permission(Permission {
            permission_type: Some(PermissionType::JwtClaim(JwtClaimMatcher {
                field: field.into(),
                value: value.into(),
            })),
        })
    }

    #[must_use]
    pub fn jwt_header(self, field: impl Into<String>, value: impl Into<String>) -> Self {
        self.permission(Permission {
            permission_type: Some(PermissionType::JwtHeader(JwtHeaderMatcher {
                field: field.into(),
                value: value.into(),
            })),
        })
    }

    #[must_use]
    pub fn permission(mut self, permission: impl Into<Permission>) -> Self {
        self.proto.permissions.push(permission.into());
        self
    }

    #[must_use]
    pub fn permissions<I, P>(mut self, permissions: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<Permission>,
    {
        self.proto.permissions.extend(permissions.into_iter().map(Into::into));
        self
    }

    #[must_use]
    pub fn with_proto<F: FnOnce(&mut ToolRbac)>(mut self, f: F) -> Self {
        f(&mut self.proto);
        self
    }

    #[must_use]
    pub fn build(self) -> ToolRbac {
        self.proto
    }
}

impl From<McpToolRbacBuilder> for ToolRbac {
    fn from(builder: McpToolRbacBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone)]
pub struct McpToolSearchBuilder {
    proto: ToolSearch,
}

impl McpToolSearchBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self { proto: ToolSearch::default() }
    }

    #[must_use]
    pub fn remote_embeddings(mut self, cluster: impl Into<String>, model_id: impl Into<String>) -> Self {
        self.proto.embeddings =
            Some(RemoteEmbeddings { cluster: cluster.into(), model_id: model_id.into(), ..Default::default() });
        self
    }

    #[must_use]
    pub fn embeddings_path(mut self, path: impl Into<String>) -> Self {
        self.proto.embeddings.get_or_insert_with(RemoteEmbeddings::default).path = path.into();
        self
    }

    #[must_use]
    pub fn embeddings_timeout(mut self, duration: Duration) -> Self {
        self.proto.embeddings.get_or_insert_with(RemoteEmbeddings::default).timeout = Some(ProstDuration {
            seconds: i64::try_from(duration.as_secs()).unwrap_or(i64::MAX),
            nanos: i32::try_from(duration.subsec_nanos()).unwrap_or(0),
        });
        self
    }

    #[must_use]
    pub fn embeddings_dimensions(mut self, dimensions: u32) -> Self {
        self.proto.embeddings.get_or_insert_with(RemoteEmbeddings::default).dimensions = dimensions;
        self
    }

    #[must_use]
    pub fn embeddings_max_batch_size(mut self, max_batch_size: u32) -> Self {
        self.proto.embeddings.get_or_insert_with(RemoteEmbeddings::default).max_batch_size = Some(max_batch_size);
        self
    }

    #[must_use]
    pub fn max_allowable_results(mut self, max_allowable_results: u32) -> Self {
        self.proto.max_allowable_results = Some(max_allowable_results);
        self
    }

    #[must_use]
    pub fn with_proto<F: FnOnce(&mut ToolSearch)>(mut self, f: F) -> Self {
        f(&mut self.proto);
        self
    }

    #[must_use]
    pub fn build(self) -> ToolSearch {
        self.proto
    }
}

impl Default for McpToolSearchBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl From<McpToolSearchBuilder> for ToolSearch {
    fn from(builder: McpToolSearchBuilder) -> Self {
        builder.build()
    }
}

#[derive(Debug, Clone)]
struct McpGatewayJwtAuthConfig {
    jwks_inline: String,
    audiences: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct McpGatewayHttpConfigBuilder {
    gateway: McpGateway,
    listener_name: String,
    listener_port: u16,
    route_config_name: String,
    filter_chain_name: String,
    jwt_auth: Option<McpGatewayJwtAuthConfig>,
}

impl McpGatewayHttpConfigBuilder {
    #[must_use]
    pub fn new(gateway: impl Into<McpGateway>) -> Self {
        Self {
            gateway: gateway.into(),
            listener_name: DEFAULT_MCP_LISTENER_NAME.to_owned(),
            listener_port: 0,
            route_config_name: DEFAULT_MCP_ROUTE_CONFIG_NAME.to_owned(),
            filter_chain_name: DEFAULT_MCP_FILTER_CHAIN_NAME.to_owned(),
            jwt_auth: None,
        }
    }

    #[must_use]
    pub fn listener(mut self, name: impl Into<String>, port: u16) -> Self {
        self.listener_name = name.into();
        self.listener_port = port;
        self
    }

    #[must_use]
    pub fn route_config_name(mut self, name: impl Into<String>) -> Self {
        self.route_config_name = name.into();
        self
    }

    #[must_use]
    pub fn filter_chain_name(mut self, name: impl Into<String>) -> Self {
        self.filter_chain_name = name.into();
        self
    }

    #[must_use]
    pub fn jwt_auth<I, A>(mut self, jwks_inline: impl Into<String>, audiences: I) -> Self
    where
        I: IntoIterator<Item = A>,
        A: Into<String>,
    {
        self.jwt_auth = Some(McpGatewayJwtAuthConfig {
            jwks_inline: jwks_inline.into(),
            audiences: audiences.into_iter().map(Into::into).collect(),
        });
        self
    }

    #[must_use]
    pub fn build_listener(self) -> ListenerBuilder {
        let route_config = mcp_gateway_route_config(self.route_config_name);
        let mut hcm = HcmBuilder::new().route_config(route_config);

        if let Some(jwt_auth) = self.jwt_auth {
            hcm = hcm.with_jwt_auth(jwt_auth.jwks_inline, jwt_auth.audiences);
        }

        ListenerBuilder::new(self.listener_name)
            .port(self.listener_port)
            .filter_chain(FilterChainBuilder::new(self.filter_chain_name).hcm(hcm.mcp_gateway(self.gateway)))
    }

    #[must_use]
    pub fn build_bootstrap<C>(self, clusters: impl IntoIterator<Item = C>) -> BootstrapBuilder
    where
        C: Into<Cluster>,
    {
        BootstrapBuilder::new()
            .listener(self.build_listener())
            .cluster(ClusterBuilder::new("dummy").endpoint(EndpointBuilder::new("127.0.0.1", 1)))
            .clusters(clusters)
            .admin("127.0.0.1", crate::TEST_ADMIN_PORT)
    }
}

#[must_use]
pub fn inline_string_data_source(value: impl Into<String>) -> DataSource {
    DataSource { specifier: Some(Specifier::InlineString(value.into())), watched_directory: None }
}

#[must_use]
pub fn mcp_gateway_any(config: impl Into<McpGateway>) -> Any {
    let config = config.into();
    Any { type_url: MCP_GATEWAY_TYPE_URL.to_owned(), value: config.encode_to_vec() }
}

#[must_use]
pub fn mcp_gateway_http_filter(config: impl Into<McpGateway>) -> HttpFilter {
    HttpFilter {
        name: MCP_GATEWAY_FILTER_NAME.to_owned(),
        config_type: Some(HttpFilterConfigType::TypedConfig(mcp_gateway_any(config))),
        ..Default::default()
    }
}

#[must_use]
pub fn mcp_gateway_route_config(route_config_name: impl Into<String>) -> RouteConfigBuilder {
    RouteConfigBuilder::new(route_config_name).virtual_host(
        VirtualHostBuilder::new(DEFAULT_MCP_VHOST_NAME).route(RouteBuilder::new().match_prefix("/").cluster("dummy")),
    )
}

#[must_use]
pub fn mcp_resource_id(server_name: &str, config_name: &str, resource_name: &str) -> String {
    format!("{server_name}/{config_name}/{resource_name}")
}

#[must_use]
pub fn mcp_tool_xds_resource(resource_id: impl Into<String>, tool: &Tool) -> XdsResource {
    let any = Any { type_url: MCP_TOOL_TYPE_URL.to_owned(), value: tool.encode_to_vec() };
    XdsResource { name: resource_id.into(), resource: Some(any), ..Default::default() }
}

#[must_use]
pub fn dynamic_mcp_server_xds_resource(resource_id: impl Into<String>, server: &DynamicMcpServer) -> XdsResource {
    let any = Any { type_url: MCP_DYNAMIC_SERVER_TYPE_URL.to_owned(), value: server.encode_to_vec() };
    XdsResource { name: resource_id.into(), resource: Some(any), ..Default::default() }
}

#[must_use]
pub fn mcp_open_api_source_xds_resource(resource_id: impl Into<String>, source: &OpenApiToolSource) -> XdsResource {
    let any = Any { type_url: MCP_OPEN_API_SOURCE_TYPE_URL.to_owned(), value: source.encode_to_vec() };
    XdsResource { name: resource_id.into(), resource: Some(any), ..Default::default() }
}

#[must_use]
pub fn mcp_skill_xds_resource(resource_id: impl Into<String>, skill: &Skill) -> XdsResource {
    let any = Any { type_url: MCP_SKILL_TYPE_URL.to_owned(), value: skill.encode_to_vec() };
    XdsResource { name: resource_id.into(), resource: Some(any), ..Default::default() }
}
