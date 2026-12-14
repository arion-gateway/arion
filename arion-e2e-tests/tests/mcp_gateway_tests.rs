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

//! MCP Gateway E2E Integration Tests
//!
//! This test suite covers:
//! - Basic MCP protocol (initialize, ping, tools/list)
//! - REST backend transcoding (path, query params, body templating)
//! - MCP backend (mock MCP server)
//! - Tool RBAC with JWT claims and headers

#![allow(
    clippy::let_underscore_must_use,
    clippy::indexing_slicing,
    clippy::uninlined_format_args,
    clippy::assertions_on_result_states,
    clippy::expect_used
)]

use std::time::Duration;

use arion_data_plane_api::envoy_data_plane_api::{
    arion::extensions::filters::http::mcp::mcp_gateway::v3::{HttpUpstreamPolicy, Tool as ArionMcpTool},
    envoy::config::route::v3::RetryPolicy as EnvoyRetryPolicy,
    google::protobuf::{Duration as ProstDuration, UInt32Value},
};
use arion_e2e_tests::config_builder::{
    ClusterBuilder, EndpointBuilder, McpGatewayBuilder, McpGatewayHttpConfigBuilder, McpOpenApiToolSourceBuilder,
    McpRestBackendBuilder, McpServerBackendBuilder, McpSkillBuilder, McpToolBuilder, McpToolRbacBuilder,
    inline_string_data_source,
};
use arion_e2e_tests::{
    ArionInstance, CallToolResult, JwtKeyPair, McpJsonRpcRequest, McpTestClient, MockMcpServer, PreConfiguredResponse,
    SpawnOptions, TestBackend, TestJwtClaims, generate_jwt_token,
};
use http::StatusCode;
use serde_json::json;

const SERVER_NAME: &str = "test-gateway";
const SERVER_VERSION: &str = "1.0.0";
const JWT_AUDIENCE: &str = "mcp-gateway";
const TEST_TOOL_NAMESPACE: &str = "test";

fn empty_schema() -> arion_data_plane_api::envoy_data_plane_api::envoy::config::core::v3::DataSource {
    inline_string_data_source(r#"{"type":"object","properties":{}}"#)
}

fn rest_tool(name: &str, description: &str, cluster: &str, method: &str, path: &str) -> ArionMcpTool {
    McpToolBuilder::new(TEST_TOOL_NAMESPACE, name, description)
        .input_schema(empty_schema())
        .rest_backend(McpRestBackendBuilder::new(cluster, method, path))
        .eager()
        .build()
}

fn mcp_server_tool(name: &str, description: &str, cluster: &str, path: impl Into<String>) -> ArionMcpTool {
    McpToolBuilder::new(TEST_TOOL_NAMESPACE, name, description)
        .input_schema(inline_string_data_source("{}"))
        .mcp_server_backend(McpServerBackendBuilder::new(cluster, path))
        .eager()
        .build()
}

fn mcp_gateway_test_config(tools: Vec<ArionMcpTool>) -> McpGatewayHttpConfigBuilder {
    McpGatewayHttpConfigBuilder::new(McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION).tools(tools))
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_initialize_and_ping() {
    let backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"status": "ok"}"#)).await;

    let tool = rest_tool("test_tool", "A simple test tool", "test_cluster", "GET", "/api/test");

    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("test_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());

    let init_result = client.initialize().await.expect("Failed to initialize");
    assert!(!init_result.is_null());

    client.ping().await.expect("Failed to ping");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_tools_list() {
    let weather_backend = TestBackend::start().await.expect("Failed to start weather backend");
    let user_backend = TestBackend::start().await.expect("Failed to start user backend");

    weather_backend
        .set_default_response(PreConfiguredResponse::with_body(r#"{"temp": 25, "condition": "sunny"}"#))
        .await;
    user_backend.set_default_response(PreConfiguredResponse::with_body(r#"{"name": "John", "id": "123"}"#)).await;

    let weather_tool = rest_tool("get_weather", "Get weather forecast", "weather_cluster", "GET", "/weather");
    let user_tool = rest_tool("get_user", "Get user profile", "user_cluster", "GET", "/user");

    let bootstrap = mcp_gateway_test_config(vec![weather_tool, user_tool]).build_bootstrap(vec![
        ClusterBuilder::new("weather_cluster").endpoint(EndpointBuilder::from_socket_addr(weather_backend.addr())),
        ClusterBuilder::new("user_cluster").endpoint(EndpointBuilder::from_socket_addr(user_backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let tools = client.list_tools().await.expect("Failed to list tools");
    assert_eq!(tools.tools.len(), 2);

    let tool_names: Vec<&str> = tools.tools.iter().map(|t| t.name.as_str()).collect();
    assert!(tool_names.contains(&"test.get_weather"));
    assert!(tool_names.contains(&"test.get_user"));

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rest_path_templating() {
    let mut backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"result": "success"}"#)).await;

    let tool = McpToolBuilder::new(TEST_TOOL_NAMESPACE, "fetch_item", "Fetch an item by ID")
        .input_schema(inline_string_data_source(
            r#"{"type":"object","properties":{"item_id":{"type":"string"}},"required":["item_id"]}"#,
        ))
        .rest_backend(McpRestBackendBuilder::new("backend_cluster", "GET", "/api/items/{{item_id}}"))
        .build();

    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let result = client
        .call_tool(
            "test.fetch_item",
            json!({
                "item_id": "12345"
            }),
        )
        .await
        .expect("Failed to call tool");

    assert!(!result.is_error.unwrap_or(false), "Tool call should succeed with valid arguments");

    let request = backend.await_request().await.expect("No request received");
    assert_eq!(request.path(), "/api/items/12345", "Path template should substitute item_id variable");
    assert_eq!(request.method, "GET", "Request method should be GET");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rest_query_params() {
    let mut backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"users": []}"#)).await;

    let tool = McpToolBuilder::new(TEST_TOOL_NAMESPACE, "search_users", "Search users with filters")
        .input_schema(inline_string_data_source(
            r#"{"type":"object","properties":{"name":{"type":"string"},"age":{"type":"integer"},"is_active":{"type":"boolean"}}}"#,
        ))
        .rest_backend(
            McpRestBackendBuilder::new("backend_cluster", "GET", "/api/users")
                .query_param("name", "name")
                .query_param("age", "age")
                .query_param("active", "is_active"),
        )
        .build();

    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    client
        .call_tool(
            "test.search_users",
            json!({
                "name": "John",
                "age": 30,
                "is_active": true
            }),
        )
        .await
        .expect("Failed to call tool");

    let request = backend.await_request().await.expect("No request received");
    let path_and_query = request.path_and_query();
    assert!(path_and_query.starts_with("/api/users"), "Path should start with /api/users, got: {}", path_and_query);
    assert!(path_and_query.contains("name=John"), "Query params should include name=John, got: {}", path_and_query);
    assert!(path_and_query.contains("age=30"), "Query params should include age=30, got: {}", path_and_query);
    assert!(
        path_and_query.contains("active=true"),
        "Query params should map is_active to active=true, got: {}",
        path_and_query
    );

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rest_body_templating() {
    let mut backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"id": "123"}"#)).await;

    let tool = McpToolBuilder::new(TEST_TOOL_NAMESPACE, "create_user", "Create a new user")
        .input_schema(inline_string_data_source(
            r#"{"type":"object","properties":{"username":{"type":"string"},"email":{"type":"string"},"age":{"type":"integer"}},"required":["username","email"]}"#,
        ))
        .rest_backend(
            McpRestBackendBuilder::new("backend_cluster", "POST", "/api/users")
                .body_template(inline_string_data_source(
                    r#"{"username": "{{username}}", "email": "{{email}}", "age": {{age}}}"#,
                )),
        )
        .build();

    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    client
        .call_tool(
            "test.create_user",
            json!({
                "username": "johndoe",
                "email": "john@example.com",
                "age": 30
            }),
        )
        .await
        .expect("Failed to call tool");

    let request = backend.await_request().await.expect("No request received");
    assert_eq!(request.method, "POST", "Request method should be POST");

    let body = request.body_str().expect("Request has no body");
    let body_json: serde_json::Value = serde_json::from_str(body).expect("Invalid JSON body");

    assert_eq!(body_json["username"], "johndoe", "Body should contain templated username");
    assert_eq!(body_json["email"], "john@example.com", "Body should contain templated email");
    assert_eq!(body_json["age"], 30, "Body should contain templated age as number");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rest_full_transcoding() {
    let mut backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"updated": true}"#)).await;

    let tool = McpToolBuilder::new(TEST_TOOL_NAMESPACE, "update_resource", "Update a resource")
        .input_schema(inline_string_data_source(
            r#"{"type":"object","properties":{"resource_id":{"type":"string"},"force_update":{"type":"boolean"},"content":{"type":"string"},"version":{"type":"integer"}},"required":["resource_id","content"]}"#,
        ))
        .rest_backend(
            McpRestBackendBuilder::new("backend_cluster", "PUT", "/api/resources/{{resource_id}}")
                .query_param("force", "force_update")
                .body_template(inline_string_data_source(
                    r#"{
                    "data": "{{content}}",
                    "metadata": {
                        "version": {{ version }}
                    }
                }"#,
                )),
        )
        .build();

    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    client
        .call_tool(
            "test.update_resource",
            json!({
                "resource_id": "res-123",
                "force_update": true,
                "content": "new data",
                "version": 2
            }),
        )
        .await
        .expect("Failed to call tool");

    let request = backend.await_request().await.expect("No request received");
    assert_eq!(request.method, "PUT", "Request method should be PUT");
    assert!(request.path().starts_with("/api/resources/res-123"), "Path should include templated resource_id");
    assert!(
        request.path_and_query().contains("force=true"),
        "Query params should include force_update mapped to force=true"
    );

    let body = request.body_str().expect("Request has no body");
    let body_json: serde_json::Value = serde_json::from_str(body).expect("Invalid JSON body");
    assert_eq!(body_json["data"], "new data", "Body should contain templated content");
    assert_eq!(body_json["metadata"]["version"], 2, "Body should contain nested templated version");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rest_authority_override() {
    let mut backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"status":"ok"}"#)).await;

    let override_tool =
        McpToolBuilder::new(TEST_TOOL_NAMESPACE, "authority_test", "Verify the configured upstream authority")
            .input_schema(empty_schema())
            .rest_backend(
                McpRestBackendBuilder::new("backend_cluster", "GET", "/authority")
                    .authority("tools.internal.example:8443"),
            )
            .build();
    let default_tool =
        rest_tool("authority_default", "Use the endpoint authority", "backend_cluster", "GET", "/authority");

    let bootstrap = mcp_gateway_test_config(vec![override_tool, default_tool]).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);
    let config_path = bootstrap.build_to_temp().expect("Failed to build config");
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");
    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let result = client.call_tool("test.authority_test", json!({})).await.expect("Failed to call tool");
    assert_eq!(result.is_error, Some(false));
    assert_eq!(result.structured_content, None);
    assert_eq!(result.content.len(), 1);
    assert_eq!(result.content[0].text, r#"{"status":"ok"}"#);

    let result = client.call_tool("test.authority_default", json!({})).await.expect("Failed to call tool");
    assert_eq!(result.is_error, Some(false));

    // The configured authority wins; without one the endpoint address is used.
    let overridden = backend.await_request().await.expect("No request received");
    assert_eq!(overridden.header("host"), Some("tools.internal.example:8443"));
    let defaulted = backend.await_request().await.expect("No request received");
    let endpoint_authority = backend.addr().to_string();
    assert_eq!(defaulted.header("host"), Some(endpoint_authority.as_str()));

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[allow(clippy::cast_possible_truncation)]
#[ignore]
async fn test_mcp_gateway_tool_response_limit() {
    const LIMIT: u64 = 16;
    const AT_LIMIT: &str = "1234567890abcdef";
    const OVER_LIMIT: &str = "1234567890abcdefg";

    let at_limit_backend = TestBackend::start().await.expect("Failed to start at-limit backend");
    at_limit_backend.set_default_response(PreConfiguredResponse::with_body(AT_LIMIT)).await;
    let over_limit_backend = TestBackend::start().await.expect("Failed to start over-limit backend");
    over_limit_backend.set_default_response(PreConfiguredResponse::with_body(OVER_LIMIT)).await;

    assert_eq!(AT_LIMIT.len(), LIMIT as usize);
    assert_eq!(OVER_LIMIT.len(), LIMIT as usize + 1);

    let at_limit_tool = rest_tool("at_limit", "Return exactly the response limit", "at_limit", "GET", "/exact");
    let over_limit_tool = rest_tool("over_limit", "Exceed the response limit", "over_limit", "GET", "/large");
    let gateway = McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION)
        .max_upstream_response_bytes(LIMIT)
        .tools([at_limit_tool, over_limit_tool]);
    let bootstrap = McpGatewayHttpConfigBuilder::new(gateway).build_bootstrap(vec![
        ClusterBuilder::new("at_limit").endpoint(EndpointBuilder::from_socket_addr(at_limit_backend.addr())),
        ClusterBuilder::new("over_limit").endpoint(EndpointBuilder::from_socket_addr(over_limit_backend.addr())),
    ]);
    let config_path = bootstrap.build_to_temp().expect("Failed to build config");
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");
    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let at_limit = client.call_tool("test.at_limit", json!({})).await.expect("Failed to call at-limit tool");
    assert_eq!(at_limit.is_error, Some(false));
    assert_eq!(at_limit.content.len(), 1);
    assert_eq!(at_limit.content[0].text, AT_LIMIT);

    let result = client.call_tool("test.over_limit", json!({})).await.expect("Failed to call over-limit tool");
    assert_eq!(result.is_error, Some(true));
    let error = result.structured_content.as_ref().and_then(|value| value.get("error")).expect("missing error");
    assert_eq!(error.get("code"), Some(&json!("response_too_large")));
    assert_eq!(error.get("status"), Some(&json!(413)));
    assert_eq!(error.get("retryable"), Some(&json!(false)));

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_invalid_rest_output() {
    let backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"value":"not an integer"}"#)).await;

    let tool =
        McpToolBuilder::new(TEST_TOOL_NAMESPACE, "invalid_output", "Reject output that does not match its schema")
            .input_schema(empty_schema())
            .output_schema(inline_string_data_source(
                r#"{"type":"object","required":["value"],"properties":{"value":{"type":"integer"}}}"#,
            ))
            .rest_backend(McpRestBackendBuilder::new("backend_cluster", "GET", "/invalid-output"))
            .build();
    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);
    let config_path = bootstrap.build_to_temp().expect("Failed to build config");
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");
    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let result = client.call_tool("test.invalid_output", json!({})).await.expect("Failed to call tool");
    assert_eq!(result.is_error, Some(true));
    let error = result.structured_content.as_ref().and_then(|value| value.get("error")).expect("missing error");
    assert_eq!(error.get("code"), Some(&json!("invalid_output")));
    assert_eq!(error.get("status"), Some(&json!(200)));
    assert_eq!(error.get("retryable"), Some(&json!(false)));

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rest_retry_503_then_200() {
    let mut backend = TestBackend::start().await.expect("Failed to start test backend");
    backend
        .enqueue_response(PreConfiguredResponse::with_status(StatusCode::SERVICE_UNAVAILABLE).body("retry me"))
        .await;
    backend.enqueue_response(PreConfiguredResponse::with_body("recovered").header("connection", "close")).await;

    let retry_policy = EnvoyRetryPolicy {
        retry_on: "5xx".to_owned(),
        num_retries: Some(UInt32Value { value: 2 }),
        ..Default::default()
    };
    let tool =
        McpToolBuilder::new(TEST_TOOL_NAMESPACE, "retry", "Retry one transient upstream failure")
            .input_schema(empty_schema())
            .rest_backend(McpRestBackendBuilder::new("backend_cluster", "GET", "/retry").upstream_policy(
                HttpUpstreamPolicy { authority: None, timeout: None, retry_policy: Some(retry_policy) },
            ))
            .build();
    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster")
            .endpoint(EndpointBuilder::from_socket_addr(backend.addr()))
            .circuit_breaker_max_retries(2),
    ]);
    let config_path = bootstrap.build_to_temp().expect("Failed to build config");
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");
    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let result = client.call_tool("test.retry", json!({})).await.expect("Failed to call retry tool");
    let first = backend.await_request().await.expect("Missing initial request");
    let retry = backend.await_request().await.expect("Missing retry request");
    assert_eq!(first.path(), "/retry");
    assert_eq!(retry.path(), "/retry");
    assert_eq!(result.is_error, Some(false), "unexpected tool result: {result:?}");
    assert_eq!(result.content.len(), 1);
    assert_eq!(result.content[0].text, "recovered");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_tool_timeout() {
    let backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body("late").delay(Duration::from_millis(200))).await;

    let tool = rest_tool("slow", "Return after the tool deadline", "backend_cluster", "GET", "/slow");
    let gateway = McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION)
        .upstream_timeout(ProstDuration { seconds: 0, nanos: 50_000_000 })
        .tool(tool);
    let bootstrap = McpGatewayHttpConfigBuilder::new(gateway).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);
    let config_path = bootstrap.build_to_temp().expect("Failed to build config");
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");
    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let result = client.call_tool("test.slow", json!({})).await.expect("Failed to call tool");
    assert_eq!(result.is_error, Some(true));
    let error = result.structured_content.as_ref().and_then(|value| value.get("error")).expect("missing error");
    assert_eq!(error.get("code"), Some(&json!("upstream_timeout")));
    assert_eq!(error.get("status"), Some(&json!(504)));
    assert_eq!(error.get("retryable"), Some(&json!(true)));

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rest_policy_timeout_overrides_global_timeout() {
    let backend = TestBackend::start().await.expect("Failed to start test backend");
    backend
        .set_default_response(PreConfiguredResponse::with_body("within tool timeout").delay(Duration::from_millis(100)))
        .await;

    let tool = McpToolBuilder::new(TEST_TOOL_NAMESPACE, "policy_timeout", "Use the per-tool timeout")
        .input_schema(empty_schema())
        .rest_backend(McpRestBackendBuilder::new("backend_cluster", "GET", "/policy-timeout").upstream_policy(
            HttpUpstreamPolicy {
                authority: None,
                timeout: Some(ProstDuration { seconds: 0, nanos: 500_000_000 }),
                retry_policy: None,
            },
        ))
        .build();
    let gateway = McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION)
        .upstream_timeout(ProstDuration { seconds: 0, nanos: 50_000_000 })
        .tool(tool);
    let bootstrap = McpGatewayHttpConfigBuilder::new(gateway).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);
    let config_path = bootstrap.build_to_temp().expect("Failed to build config");
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");
    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let result = client.call_tool("test.policy_timeout", json!({})).await.expect("Failed to call tool");
    assert_eq!(result.is_error, Some(false));
    assert_eq!(result.content.len(), 1);
    assert_eq!(result.content[0].text, "within tool timeout");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_mcp_backend() {
    let mut mock_mcp = MockMcpServer::start().await.expect("Failed to start mock MCP server");

    let tool = mcp_server_tool("mock_echo", "Call remote echo tool", "mcp_backend_cluster", "/mcp");

    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("mcp_backend_cluster").endpoint(EndpointBuilder::from_socket_addr(mock_mcp.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let result = client
        .call_tool(
            "test.mock_echo",
            json!({
                "message": "Hello, MCP!"
            }),
        )
        .await
        .expect("Failed to call tool");

    assert!(!result.is_error.unwrap_or(false), "Tool call returned error");
    let content_text = result.content.first().map(|c| c.text.clone()).unwrap_or_default();
    assert!(content_text.contains("Hello, MCP!"), "Expected echoed message in response, got: {}", content_text);

    mock_mcp.shutdown();
    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rbac_jwt_claim_allow() {
    let mut backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"secret": "data"}"#)).await;

    let jwt_keys = JwtKeyPair::generate();

    let tool = McpToolBuilder::new(TEST_TOOL_NAMESPACE, "admin_only_tool", "Tool for admins only")
        .input_schema(empty_schema())
        .rest_backend(McpRestBackendBuilder::new("backend_cluster", "GET", "/admin/secret"))
        .rbac(McpToolRbacBuilder::allow().jwt_claim("role", "admin"))
        .build();

    let bootstrap =
        mcp_gateway_test_config(vec![tool]).jwt_auth(jwt_keys.get_jwks_inline(), [JWT_AUDIENCE]).build_bootstrap(vec![
            ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
        ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    // Test 1: Access with admin role should succeed
    let admin_claims = TestJwtClaims::new("user1", "admin");
    let admin_token = generate_jwt_token(&admin_claims, &jwt_keys.private_key).expect("Failed to generate token");

    let mut admin_client = McpTestClient::new(arion.listener_addr().unwrap()).with_jwt(&admin_token);
    admin_client.initialize().await.expect("Failed to initialize");

    let result = admin_client.call_tool("test.admin_only_tool", json!({})).await.expect("Failed to call tool");
    assert!(!result.is_error.unwrap_or(false), "Admin should have access to tool");

    let _ = backend.await_request().await.expect("No request received");

    // Test 2: Access with user role should fail
    let user_claims = TestJwtClaims::new("user2", "user");
    let user_token = generate_jwt_token(&user_claims, &jwt_keys.private_key).expect("Failed to generate token");

    let mut user_client = McpTestClient::new(arion.listener_addr().unwrap()).with_jwt(&user_token);
    user_client.initialize().await.expect("Failed to initialize");

    let result = user_client.call_tool("test.admin_only_tool", json!({})).await;
    assert!(result.is_err(), "User without admin role should be denied access");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rbac_jwt_claim_deny() {
    let mut backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"data": "value"}"#)).await;

    let jwt_keys = JwtKeyPair::generate();

    let tool = McpToolBuilder::new(TEST_TOOL_NAMESPACE, "premium_tool", "Tool for non-guests")
        .input_schema(empty_schema())
        .rest_backend(McpRestBackendBuilder::new("backend_cluster", "GET", "/api/premium"))
        .rbac(McpToolRbacBuilder::deny().jwt_claim("role", "guest"))
        .build();

    let bootstrap =
        mcp_gateway_test_config(vec![tool]).jwt_auth(jwt_keys.get_jwks_inline(), [JWT_AUDIENCE]).build_bootstrap(vec![
            ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
        ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    // Test 1: Regular user should have access
    let user_claims = TestJwtClaims::new("user1", "user");
    let user_token = generate_jwt_token(&user_claims, &jwt_keys.private_key).expect("Failed to generate token");

    let mut user_client = McpTestClient::new(arion.listener_addr().unwrap()).with_jwt(&user_token);
    user_client.initialize().await.expect("Failed to initialize");

    let result = user_client.call_tool("test.premium_tool", json!({})).await.expect("Failed to call tool");
    assert!(!result.is_error.unwrap_or(false), "User with non-guest role should have access");

    let _ = backend.await_request().await.expect("No request received");

    // Test 2: Guest should be denied
    let guest_claims = TestJwtClaims::new("user2", "guest");
    let guest_token = generate_jwt_token(&guest_claims, &jwt_keys.private_key).expect("Failed to generate token");

    let mut guest_client = McpTestClient::new(arion.listener_addr().unwrap()).with_jwt(&guest_token);
    guest_client.initialize().await.expect("Failed to initialize");

    // Guest can initialize (not protected) but should be denied tool access
    let result = guest_client.call_tool("test.premium_tool", json!({})).await;
    assert!(result.is_err(), "Guest should be denied access to premium_tool");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rbac_multiple_permissions() {
    let mut backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"data": "ok"}"#)).await;

    let jwt_keys = JwtKeyPair::generate();

    let tool = McpToolBuilder::new(TEST_TOOL_NAMESPACE, "multi_perm_tool", "Tool with multiple permission options")
        .input_schema(empty_schema())
        .rest_backend(McpRestBackendBuilder::new("backend_cluster", "GET", "/api/multi"))
        .rbac(
            McpToolRbacBuilder::allow()
                .jwt_claim("role", "admin")
                .jwt_claim("role", "moderator")
                .jwt_claim("department", "security"),
        )
        .build();

    let bootstrap =
        mcp_gateway_test_config(vec![tool]).jwt_auth(jwt_keys.get_jwks_inline(), [JWT_AUDIENCE]).build_bootstrap(vec![
            ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
        ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    // Test with different roles - all should work
    for role in ["admin", "moderator"] {
        let claims = TestJwtClaims::new("user", role);
        let token = generate_jwt_token(&claims, &jwt_keys.private_key).expect("Failed to generate token");

        let mut client = McpTestClient::new(arion.listener_addr().unwrap()).with_jwt(&token);
        client.initialize().await.expect("Failed to initialize");

        let result = client.call_tool("test.multi_perm_tool", json!({})).await.expect("Failed to call tool");
        assert!(!result.is_error.unwrap_or(false), "User with role '{}' should have access", role);

        let _ = backend.await_request().await.expect("No request received");
    }

    // Test with department claim
    let dept_claims = TestJwtClaims::new("user", "user").with_claim("department", "security");
    let dept_token = generate_jwt_token(&dept_claims, &jwt_keys.private_key).expect("Failed to generate token");

    let mut dept_client = McpTestClient::new(arion.listener_addr().unwrap()).with_jwt(&dept_token);
    dept_client.initialize().await.expect("Failed to initialize");

    let result = dept_client.call_tool("test.multi_perm_tool", json!({})).await.expect("Failed to call tool");
    assert!(!result.is_error.unwrap_or(false), "User with department 'security' should have access");

    // Test with regular user - should fail
    let regular_claims = TestJwtClaims::new("user", "user");
    let regular_token = generate_jwt_token(&regular_claims, &jwt_keys.private_key).expect("Failed to generate token");

    let mut regular_client = McpTestClient::new(arion.listener_addr().unwrap()).with_jwt(&regular_token);
    regular_client.initialize().await.expect("Failed to initialize");

    let result = regular_client.call_tool("test.multi_perm_tool", json!({})).await;
    assert!(result.is_err(), "Regular user without any matching permissions should be denied");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_rbac_jwt_header() {
    let backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"data": "ok"}"#)).await;

    let jwt_keys = JwtKeyPair::generate();

    let tool = McpToolBuilder::new(TEST_TOOL_NAMESPACE, "header_protected_tool", "Tool protected by JWT header")
        .input_schema(empty_schema())
        .rest_backend(McpRestBackendBuilder::new("backend_cluster", "GET", "/api/protected"))
        .rbac(McpToolRbacBuilder::allow().jwt_header("kid", jwt_keys.kid.clone()))
        .build();

    let bootstrap =
        mcp_gateway_test_config(vec![tool]).jwt_auth(jwt_keys.get_jwks_inline(), [JWT_AUDIENCE]).build_bootstrap(vec![
            ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
        ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    // Test with valid token (has correct kid in header)
    let claims = TestJwtClaims::new("user", "admin");
    let token = generate_jwt_token(&claims, &jwt_keys.private_key).expect("Failed to generate token");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap()).with_jwt(&token);
    client.initialize().await.expect("Failed to initialize");

    let result = client.call_tool("test.header_protected_tool", json!({})).await.expect("Failed to call tool");
    assert!(!result.is_error.unwrap_or(false), "Tool call should succeed with valid JWT kid header");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_tool_without_rbac() {
    let backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"result": "ok"}"#)).await;

    let jwt_keys = JwtKeyPair::generate();

    let tool =
        rest_tool("public_tool", "Tool accessible to all authenticated users", "backend_cluster", "GET", "/api/public");

    let bootstrap =
        mcp_gateway_test_config(vec![tool]).jwt_auth(jwt_keys.get_jwks_inline(), [JWT_AUDIENCE]).build_bootstrap(vec![
            ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
        ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    // Any authenticated user should be able to access
    let claims = TestJwtClaims::new("user", "any_role");
    let token = generate_jwt_token(&claims, &jwt_keys.private_key).expect("Failed to generate token");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap()).with_jwt(&token);
    client.initialize().await.expect("Failed to initialize");

    let result = client.call_tool("test.public_tool", json!({})).await.expect("Failed to call tool");
    assert!(!result.is_error.unwrap_or(false), "Any authenticated user should access public tool");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_tool_not_found() {
    let backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"result": "ok"}"#)).await;

    let tool = rest_tool("existing_tool", "An existing tool", "backend_cluster", "GET", "/api/existing");

    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    // Try to call a non-existent tool
    let result = client.call_tool("test.non_existent_tool", json!({})).await;
    assert!(result.is_err(), "Calling non-existent tool should return an error");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_invalid_arguments() {
    let backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"result": "ok"}"#)).await;

    let tool = McpToolBuilder::new(TEST_TOOL_NAMESPACE, "param_tool", "Tool requiring parameters")
        .input_schema(inline_string_data_source(
            r#"{
                "type": "object",
                "properties": {
                    "required_param": { "type": "string" }
                },
                "required": ["required_param"]
            }"#,
        ))
        .rest_backend(McpRestBackendBuilder::new("backend_cluster", "GET", "/api/param"))
        .build();

    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    // Call with missing required parameter
    let result = client.call_tool("test.param_tool", json!({})).await.expect("Failed to call tool");
    // Should fail validation as a tool execution error the model can act on, not a JSON-RPC error
    assert_eq!(result.is_error, Some(true), "Calling tool with missing required parameter should return an error");
    assert_eq!(result.structured_content.unwrap()["error"]["code"], "invalid_input");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_tool_call_without_arguments() {
    let backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"result": "ok"}"#)).await;

    let tool = rest_tool("no_args_tool", "Tool without parameters", "backend_cluster", "GET", "/api/no-args");

    let bootstrap = mcp_gateway_test_config(vec![tool]).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    // `arguments` is optional in tools/call, so omitting it must pass input schema validation
    let request = McpJsonRpcRequest {
        jsonrpc: "2.0".to_owned(),
        id: Some(3),
        method: "tools/call".to_owned(),
        params: json!({ "name": "test.no_args_tool" }),
    };
    let (response, _) = client.send_request(&request).await.expect("Failed to call tool");
    assert!(response.error.is_none(), "Unexpected JSON-RPC error: {:?}", response.error);
    let result: CallToolResult = serde_json::from_value(response.result.unwrap()).expect("Failed to parse tool result");
    assert_eq!(result.is_error, Some(false), "Unexpected tool result: {:?}", result);

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_mixed_backends() {
    let mut rest_backend = TestBackend::start().await.expect("Failed to start REST backend");
    let mut mock_mcp = MockMcpServer::start().await.expect("Failed to start mock MCP server");

    rest_backend.set_default_response(PreConfiguredResponse::with_body(r#"{"source": "rest"}"#)).await;

    let rest_tool = rest_tool("rest_tool", "REST backend tool", "rest_cluster", "GET", "/api/rest");

    let mcp_tool = mcp_server_tool("mock_echo", "MCP backend tool", "mcp_cluster", "/mcp");

    let bootstrap = mcp_gateway_test_config(vec![rest_tool, mcp_tool]).build_bootstrap(vec![
        ClusterBuilder::new("rest_cluster").endpoint(EndpointBuilder::from_socket_addr(rest_backend.addr())),
        ClusterBuilder::new("mcp_cluster").endpoint(EndpointBuilder::from_socket_addr(mock_mcp.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");

    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let tools = client.list_tools().await.expect("Failed to list tools");
    assert!(tools.tools.len() >= 2, "Should have at least 2 tools, got {}", tools.tools.len());

    let tool_names: Vec<&str> = tools.tools.iter().map(|t| t.name.as_str()).collect();
    assert!(tool_names.contains(&"test.rest_tool"), "rest_tool should be present");
    assert!(tool_names.contains(&"test.mock_echo"), "test.mock_echo should be present");

    // Call REST backend tool
    let rest_result = client.call_tool("test.rest_tool", json!({})).await.expect("Failed to call REST tool");
    assert!(!rest_result.is_error.unwrap_or(false), "REST tool call should succeed");

    let _ = rest_backend.await_request().await.expect("No request to REST backend");

    let mcp_result =
        client.call_tool("test.mock_echo", json!({"message": "test"})).await.expect("Failed to call MCP tool");
    assert!(!mcp_result.is_error.unwrap_or(false), "MCP tool call should succeed");
    let mcp_content = mcp_result.content.first().map(|c| c.text.clone()).unwrap_or_default();
    assert!(mcp_content.contains("test"), "MCP response should echo the message");

    mock_mcp.shutdown();
    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

const OPENAPI_SPEC: &str = r#"
servers:
  - url: /api/v3
paths:
  /pets/{petId}:
    get:
      operationId: getPet
      summary: Get one pet
      parameters:
        - { name: petId, in: path, required: true, schema: { type: string } }
        - { name: verbose, in: query, schema: { type: boolean } }
  /pets:
    post:
      operationId: createPet
      summary: Create a pet
      requestBody:
        required: true
        content:
          application/json:
            schema: { type: object, properties: { name: { type: string } } }
  /admin:
    delete:
      operationId: dropDatabase
      summary: Dangerous admin operation
"#;

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_open_api_source_derives_and_invokes_tools() {
    let mut backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"status": "ok"}"#)).await;

    let source =
        McpOpenApiToolSourceBuilder::new("petstore", "backend_cluster", inline_string_data_source(OPENAPI_SPEC))
            .exclude_operations(["dropDatabase"])
            .eager_tools();
    let gateway = McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION).open_api_tool_source(source);
    let bootstrap = McpGatewayHttpConfigBuilder::new(gateway).build_bootstrap(vec![
        ClusterBuilder::new("backend_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");

    let mut client = McpTestClient::new(arion.listener_addr().unwrap());
    client.initialize().await.expect("Failed to initialize");

    let tools = client.list_tools().await.expect("Failed to list tools");
    let names: Vec<&str> = tools.tools.iter().map(|t| t.name.as_str()).collect();
    assert!(names.contains(&"petstore.getPet"), "expected derived tool in {names:?}");
    assert!(names.contains(&"petstore.createPet"), "expected derived tool in {names:?}");
    assert!(!names.contains(&"petstore.dropDatabase"), "excluded operation must not be derived: {names:?}");

    let result = client
        .call_tool("petstore.getPet", json!({"petId": "42", "verbose": true}))
        .await
        .expect("Failed to call derived tool");
    assert!(!result.is_error.unwrap_or(false), "derived tool call should succeed");
    let request = backend.await_request().await.expect("No request received");
    assert_eq!(request.method, "GET");
    assert_eq!(request.path_and_query(), "/api/v3/pets/42?verbose=true");

    let result = client
        .call_tool("petstore.createPet", json!({"body": {"name": "Rex"}}))
        .await
        .expect("Failed to call derived tool");
    assert!(!result.is_error.unwrap_or(false), "derived tool call should succeed");
    let request = backend.await_request().await.expect("No request received");
    assert_eq!(request.method, "POST");
    assert_eq!(request.path(), "/api/v3/pets");
    let body = request.body_str().expect("Request has no body");
    let body_json: serde_json::Value = serde_json::from_str(body).expect("Invalid JSON body");
    assert_eq!(body_json, json!({"name": "Rex"}), "the body argument is serialized as the JSON request body");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}

#[tokio::test]
#[ignore]
async fn test_mcp_gateway_tools_mode_skills_extension() {
    const ORDER_REFUND_MD: &str = "---\nname: order-refund\ndescription: Verify an order and issue a refund.\nlicense: Apache-2.0\n---\n# Order Refund\n1. Fetch order with `test.get_order`.\n2. Issue refund with `test.refund_order`.";
    const ADMIN_AUDIT_MD: &str =
        "---\nname: admin-audit\ndescription: Internal admin audit checklist.\n---\nAudit all refunds.";

    let backend = TestBackend::start().await.expect("Failed to start test backend");
    backend.set_default_response(PreConfiguredResponse::with_body(r#"{"status": "ok"}"#)).await;

    let get_order = rest_tool("get_order", "Fetch an order", "orders_cluster", "GET", "/orders");
    let refund_order = rest_tool("refund_order", "Refund an order", "orders_cluster", "POST", "/refunds");
    let public_skill = McpSkillBuilder::new(inline_string_data_source(ORDER_REFUND_MD))
        .tool(TEST_TOOL_NAMESPACE, "get_order")
        .tool(TEST_TOOL_NAMESPACE, "refund_order")
        .file("references/policy.md", inline_string_data_source("Refunds allowed within 30 days."))
        .build();
    let restricted_skill = McpSkillBuilder::new(inline_string_data_source(ADMIN_AUDIT_MD))
        .rbac(McpToolRbacBuilder::allow().jwt_claim("role", "admin"))
        .build();

    let gateway = McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION)
        .tools(vec![get_order, refund_order])
        .skills([public_skill, restricted_skill]);
    let bootstrap = McpGatewayHttpConfigBuilder::new(gateway).build_bootstrap(vec![
        ClusterBuilder::new("orders_cluster").endpoint(EndpointBuilder::from_socket_addr(backend.addr())),
    ]);

    let config_path = bootstrap.build_to_temp().expect("Failed to build config");
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .expect("Failed to spawn Arion");
    let mut client = McpTestClient::new(arion.listener_addr().unwrap());

    let init = client.initialize_with_skills().await.expect("Failed to initialize with skills");
    assert_eq!(init["capabilities"]["extensions"]["io.modelcontextprotocol/skills"]["directoryRead"], json!(true));
    assert!(init["capabilities"]["resources"].is_object());
    assert!(init["capabilities"]["resources"]["listChanged"].is_null());

    let skills_list = client.call_method("skills/list", json!({})).await.expect("skills/list failed");
    assert_eq!(skills_list["skills"].as_array().map(Vec::len), Some(1));
    assert_eq!(skills_list["skills"][0]["uri"], json!("skill://order-refund/SKILL.md"));

    let skill_get = client.call_method("skills/get", json!({"uri": "skill://order-refund/SKILL.md"})).await.unwrap();
    assert_eq!(skill_get["skill"]["frontmatter"]["name"], json!("order-refund"));
    assert_eq!(skill_get["skill"]["frontmatter"]["license"], json!("Apache-2.0"));

    let read_md = client.call_method("resources/read", json!({"uri": "skill://order-refund/SKILL.md"})).await.unwrap();
    assert_eq!(read_md["contents"][0]["text"], json!(ORDER_REFUND_MD));
    let read_ref = client
        .call_method("resources/read", json!({"uri": "skill://order-refund/references/policy.md"}))
        .await
        .unwrap();
    assert_eq!(read_ref["contents"][0]["text"], json!("Refunds allowed within 30 days."));

    let dir_read =
        client.call_method("resources/directory/read", json!({"uri": "skill://order-refund"})).await.unwrap();
    let dir_uris: Vec<&str> =
        dir_read["resources"].as_array().unwrap().iter().filter_map(|e| e["uri"].as_str()).collect();
    assert!(
        dir_uris.contains(&"skill://order-refund/SKILL.md") && dir_uris.contains(&"skill://order-refund/references")
    );

    assert_eq!(client.call_method("resources/list", json!({})).await.unwrap()["resources"], json!([]));
    assert_eq!(
        client.call_method("resources/templates/list", json!({})).await.unwrap()["resourceTemplates"],
        json!([])
    );

    let err = client.call_method("skills/get", json!({"uri": "skill://admin-audit/SKILL.md"})).await.unwrap_err();
    assert!(err.to_string().contains("-32602"), "expected -32602, got: {err}");
    let err = client
        .call_method("resources/directory/read", json!({"uri": "skill://order-refund/missing"}))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("-32602"), "expected -32602, got: {err}");
    let err =
        client.call_method("resources/read", json!({"uri": "skill://order-refund/missing.md"})).await.unwrap_err();
    assert!(err.to_string().contains("-32002"), "expected -32002, got: {err}");

    arion.shutdown();
    let _ = std::fs::remove_file(&config_path);
}
