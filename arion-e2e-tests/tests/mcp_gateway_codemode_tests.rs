// Copyright 2026 The arion-gateway Authors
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

//! MCP Gateway Code Mode end-to-end tests.
//!
//! Requires the arion binary to be built with the codemode feature:
//! `cargo build --features codemode` (or point `ARION_BIN` at such a build).

use arion_data_plane_api::envoy_data_plane_api::arion::extensions::filters::http::mcp::mcp_gateway::v3::upstream_code;
use arion_e2e_tests::config_builder::{
    ClusterBuilder, DynamicMcpServerBuilder, EndpointBuilder, McpCodeModeBuilder, McpGatewayBuilder,
    McpGatewayHttpConfigBuilder, McpRestBackendBuilder, McpServerBackendBuilder, McpSkillBuilder, McpToolBuilder,
    UpstreamCodeBuilder, inline_string_data_source, mcp_resource_id,
};
use arion_e2e_tests::{
    ArionInstance, HarnessError, McpTestClient, McpTool, MockMcpServer, PreConfiguredResponse, SpawnOptions,
    TestBackend, XdsEnabledHarness,
};
use serde_json::json;

const SERVER_NAME: &str = "codemode-gateway";
const SERVER_VERSION: &str = "1.0.0";

#[tokio::test]
#[ignore]
async fn test_codemode_surface_and_skill_retrieval() {
    const SKILL_MD: &str = "\
---
name: open-customer-case
description: Find a customer and open a linked support case.
---
Find the customer first, then open a case using the returned customer ID.";

    let gateway = McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION)
        .tool(
            McpToolBuilder::new("crm", "find_customer", "Find a customer by email or account ID")
                .input_schema(inline_string_data_source(r#"{"type":"object","properties":{}}"#))
                .rest_backend(McpRestBackendBuilder::new("crm_cluster", "GET", "/customer")),
        )
        .tool(
            McpToolBuilder::new("support", "create_case", "Create a support case")
                .input_schema(inline_string_data_source(r#"{"type":"object","properties":{}}"#))
                .rest_backend(McpRestBackendBuilder::new("support_cluster", "GET", "/case")),
        )
        .skill(
            McpSkillBuilder::new(inline_string_data_source(SKILL_MD))
                .name("open-customer-case")
                .tool("crm", "find_customer")
                .tool("support", "create_case")
                .file("references/guide.md", inline_string_data_source("# Guide\nVerify account status.")),
        )
        .code_mode(McpCodeModeBuilder::new());
    let bootstrap = McpGatewayHttpConfigBuilder::new(gateway).build_bootstrap([
        ClusterBuilder::new("crm_cluster").endpoint(EndpointBuilder::new("127.0.0.1", 1)),
        ClusterBuilder::new("support_cluster").endpoint(EndpointBuilder::new("127.0.0.1", 1)),
    ]);
    let config_path = bootstrap.build_to_temp().unwrap_or_else(|error| panic!("Failed to build config: {error}"));
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .unwrap_or_else(|error| panic!("Failed to spawn Arion: {error}"));
    let listener_addr = arion.listener_addr().unwrap_or_else(|| panic!("Arion did not report its listener address"));
    let mut client = McpTestClient::new(listener_addr);
    let init = client
        .initialize_with_skills()
        .await
        .unwrap_or_else(|error| panic!("Failed to initialize MCP client: {error}"));
    assert_eq!(
        init.pointer("/capabilities/extensions/io.modelcontextprotocol~1skills/directoryRead"),
        Some(&json!(true))
    );

    let listed_skills = client
        .call_method("skills/list", json!({}))
        .await
        .unwrap_or_else(|error| panic!("skills/list failed: {error}"));
    assert_eq!(
        listed_skills.pointer("/skills/0/uri").and_then(serde_json::Value::as_str),
        Some("skill://open-customer-case/SKILL.md")
    );
    let read_resource = client
        .call_method("resources/read", json!({ "uri": "skill://open-customer-case/SKILL.md" }))
        .await
        .unwrap_or_else(|error| panic!("resources/read failed: {error}"));
    let resource_text = read_resource
        .pointer("/contents/0/text")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_else(|| panic!("missing resource text"));
    assert!(resource_text.contains("Find the customer first, then open a case using the returned customer ID."));

    let tools = client.list_tools().await.unwrap_or_else(|error| panic!("Failed to list tools: {error}"));
    assert_eq!(tools.tools.len(), 1);
    let execute_tool = tools.tools.first().unwrap_or_else(|| panic!("CodeMode did not expose the execute tool"));
    assert_eq!(execute_tool.name, "execute");
    let description = execute_tool.description.as_str();
    assert!(description.contains("open-customer-case"), "skill missing from description: {description}");
    assert!(description.contains("- crm"), "crm namespace missing from description: {description}");
    assert!(description.contains("- support"), "support namespace missing from description: {description}");

    let result = client
        .call_tool("execute", json!({ "code": "return await catalog.skills.read({name: 'open-customer-case'})" }))
        .await
        .unwrap_or_else(|error| panic!("Failed to execute skill retrieval: {error}"));
    let structured = result.structured_content.unwrap_or_else(|| panic!("execute did not return structured content"));
    assert_eq!(structured.get("status").and_then(serde_json::Value::as_str), Some("completed"));
    let skill = structured.pointer("/result/data").unwrap_or_else(|| panic!("execute did not return skill data"));
    assert_eq!(skill.get("uri").and_then(serde_json::Value::as_str), Some("skill://open-customer-case/SKILL.md"));
    let content = skill
        .get("content")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_else(|| panic!("skill content was not a string"));
    assert_eq!(content, SKILL_MD);

    arion.shutdown();
    std::fs::remove_file(config_path).unwrap_or_else(|error| panic!("Failed to remove temporary config: {error}"));
}

#[tokio::test]
#[ignore]
async fn test_codemode_composes_tools_and_records_calls() {
    let mut crm_backend =
        TestBackend::start().await.unwrap_or_else(|error| panic!("Failed to start CRM backend: {error}"));
    let support_backend =
        TestBackend::start().await.unwrap_or_else(|error| panic!("Failed to start support backend: {error}"));
    crm_backend.set_default_response(PreConfiguredResponse::with_body(r#"{"id": "c-1"}"#)).await;
    support_backend.set_default_response(PreConfiguredResponse::with_body(r#"{"case": "opened"}"#)).await;

    let gateway = McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION)
        .tool(
            McpToolBuilder::new("crm", "find_customer", "Find a customer by email or account ID")
                .input_schema(inline_string_data_source(r#"{"type":"object","properties":{}}"#))
                .rest_backend(McpRestBackendBuilder::new("crm_cluster", "GET", "/customer")),
        )
        .tool(
            McpToolBuilder::new("support", "create_case", "Create a support case")
                .input_schema(inline_string_data_source(r#"{"type":"object","properties":{}}"#))
                .rest_backend(McpRestBackendBuilder::new("support_cluster", "GET", "/case")),
        )
        .code_mode(McpCodeModeBuilder::new());
    let bootstrap = McpGatewayHttpConfigBuilder::new(gateway).build_bootstrap([
        ClusterBuilder::new("crm_cluster").endpoint(EndpointBuilder::from_socket_addr(crm_backend.addr())),
        ClusterBuilder::new("support_cluster").endpoint(EndpointBuilder::from_socket_addr(support_backend.addr())),
    ]);
    let config_path = bootstrap.build_to_temp().unwrap_or_else(|error| panic!("Failed to build config: {error}"));
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .unwrap_or_else(|error| panic!("Failed to spawn Arion: {error}"));
    let listener_addr = arion.listener_addr().unwrap_or_else(|| panic!("Arion did not report its listener address"));
    let mut client = McpTestClient::new(listener_addr);
    client.initialize().await.unwrap_or_else(|error| panic!("Failed to initialize MCP client: {error}"));

    let code = r#"
        const customer = await tools["crm.find_customer"]({});
        if (!customer.ok) return customer;
        const created = await tools.support.create_case({});
        if (!created.ok) return created;
        console.log("case opened for", customer.data);
        return { customer: customer.data, created: created.data };
    "#;
    let result = client
        .call_tool("execute", json!({ "code": code }))
        .await
        .unwrap_or_else(|error| panic!("Failed to execute composed tool calls: {error}"));
    let structured = result.structured_content.unwrap_or_else(|| panic!("execute did not return structured content"));

    assert_eq!(structured.get("status").and_then(serde_json::Value::as_str), Some("completed"), "{structured}");
    assert!(
        structured.pointer("/result/customer").and_then(serde_json::Value::as_str).is_some_and(|v| v.contains("c-1"))
    );
    assert!(
        structured.pointer("/result/created").and_then(serde_json::Value::as_str).is_some_and(|v| v.contains("opened"))
    );

    let tool_calls = structured
        .get("toolCalls")
        .and_then(serde_json::Value::as_array)
        .unwrap_or_else(|| panic!("execute did not return a toolCalls array"));
    assert_eq!(
        tool_calls.iter().filter_map(|call| call.get("tool").and_then(serde_json::Value::as_str)).collect::<Vec<_>>(),
        ["crm.find_customer", "support.create_case"]
    );
    assert!(
        tool_calls.iter().all(|call| call.get("ok").and_then(serde_json::Value::as_bool).unwrap_or_default()),
        "{tool_calls:?}"
    );

    let logs = structured
        .get("logs")
        .and_then(serde_json::Value::as_array)
        .unwrap_or_else(|| panic!("execute did not return a logs array"));
    assert_eq!(logs.len(), 1);
    let log =
        logs.first().and_then(serde_json::Value::as_str).unwrap_or_else(|| panic!("execute log was not a string"));
    assert!(log.starts_with("case opened for"), "{logs:?}");

    let request = crm_backend
        .await_request()
        .await
        .unwrap_or_else(|error| panic!("CRM backend did not receive a tool call: {error}"));
    assert_eq!(request.path(), "/customer");

    arion.shutdown();
    std::fs::remove_file(config_path).unwrap_or_else(|error| panic!("Failed to remove temporary config: {error}"));
}

#[tokio::test]
#[ignore]
async fn test_codemode_search_describe_call_flow() {
    let crm_backend = TestBackend::start().await.unwrap_or_else(|error| panic!("Failed to start CRM backend: {error}"));
    crm_backend.set_default_response(PreConfiguredResponse::with_body(r#"{"id": "c-1"}"#)).await;

    let gateway = McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION)
        .tool(
            McpToolBuilder::new("crm", "find_customer", "Find a customer by email or account ID")
                .input_schema(inline_string_data_source(r#"{"type":"object","properties":{}}"#))
                .rest_backend(McpRestBackendBuilder::new("crm_cluster", "GET", "/customer")),
        )
        .code_mode(McpCodeModeBuilder::new());
    let bootstrap = McpGatewayHttpConfigBuilder::new(gateway).build_bootstrap([
        ClusterBuilder::new("crm_cluster").endpoint(EndpointBuilder::from_socket_addr(crm_backend.addr()))
    ]);
    let config_path = bootstrap.build_to_temp().unwrap_or_else(|error| panic!("Failed to build config: {error}"));
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .unwrap_or_else(|error| panic!("Failed to spawn Arion: {error}"));
    let listener_addr = arion.listener_addr().unwrap_or_else(|| panic!("Arion did not report its listener address"));
    let mut client = McpTestClient::new(listener_addr);
    client.initialize().await.unwrap_or_else(|error| panic!("Failed to initialize MCP client: {error}"));

    let code = r#"
        const found = await catalog.tools.search({query: "find a customer", namespace: "crm", limit: 5});
        if (!found.ok) return found;
        const first = found.data.items[0];
        const described = await catalog.tools.describe({namespace: first.namespace, name: first.name});
        if (!described.ok) return described;
        const called = await tools[described.data.qualifiedName]({});
        return { qualifiedName: described.data.qualifiedName, hasSchema: !!described.data.inputSchema, ok: called.ok };
    "#;
    let result = client
        .call_tool("execute", json!({ "code": code }))
        .await
        .unwrap_or_else(|error| panic!("Failed to execute search/describe flow: {error}"));
    let structured = result.structured_content.unwrap_or_else(|| panic!("execute did not return structured content"));

    assert_eq!(structured.get("status").and_then(serde_json::Value::as_str), Some("completed"), "{structured}");
    assert_eq!(
        structured.pointer("/result/qualifiedName").and_then(serde_json::Value::as_str),
        Some("crm.find_customer")
    );
    assert!(structured.pointer("/result/hasSchema").and_then(serde_json::Value::as_bool).unwrap_or_default());
    assert!(structured.pointer("/result/ok").and_then(serde_json::Value::as_bool).unwrap_or_default());

    arion.shutdown();
    std::fs::remove_file(config_path).unwrap_or_else(|error| panic!("Failed to remove temporary config: {error}"));
}

async fn read_live_skill(client: &McpTestClient) -> serde_json::Value {
    let response = client
        .call_tool("execute", json!({"code": "return await catalog.skills.read({name: 'live-workflow'})"}))
        .await
        .unwrap_or_else(|error| panic!("Failed to query skill catalog: {error}"));
    let structured = response.structured_content.unwrap_or_else(|| panic!("execute returned no structured content"));
    assert_eq!(structured.get("status").and_then(serde_json::Value::as_str), Some("completed"));
    structured.get("result").cloned().unwrap_or_else(|| panic!("execute returned no catalog result"))
}

#[tokio::test]
#[ignore]
async fn test_codemode_xds_skill_add_update_reject_and_remove() {
    let mut harness =
        XdsEnabledHarness::start().await.unwrap_or_else(|error| panic!("Failed to start harness: {error}"));
    let port =
        harness.allocate_listener_port().unwrap_or_else(|error| panic!("Failed to allocate listener port: {error}"));
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let cluster = ClusterBuilder::new("catalog_backend").endpoint(EndpointBuilder::new("127.0.0.1", 1)).build();
    harness.push_cluster(&cluster).await.unwrap_or_else(|error| panic!("Failed to push cluster: {error}"));
    let gateway = McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION)
        .tds("catalog")
        .code_mode(McpCodeModeBuilder::new())
        .tools(["one", "two"].map(|name| {
            McpToolBuilder::new("catalog", name, "A skill target").rest_backend(McpRestBackendBuilder::new(
                "catalog_backend",
                "GET",
                "/target",
            ))
        }));
    let listener = McpGatewayHttpConfigBuilder::new(gateway).listener("codemode_xds", port).build_listener().build();
    harness.push_listener(&listener).await.unwrap_or_else(|error| panic!("Failed to push listener: {error}"));
    harness
        .arion_mut()
        .wait_for_listener_at(address, std::time::Duration::from_secs(10))
        .await
        .unwrap_or_else(|error| panic!("Listener did not become ready: {error}"));
    let mut client = McpTestClient::new(address);
    client.initialize().await.unwrap_or_else(|error| panic!("Failed to initialize client: {error}"));
    assert_eq!(
        read_live_skill(&client).await.pointer("/error/code").and_then(serde_json::Value::as_str),
        Some("not_found")
    );

    let resource_id = mcp_resource_id(SERVER_NAME, "catalog", "live-workflow");
    for instructions in ["First workflow instructions", "Updated workflow instructions"] {
        // The resource identity is authoritative even when its payload supplies another name.
        let skill_md = format!("---\nname: live-workflow\ndescription: A live workflow\n---\n{instructions}");
        let skill = McpSkillBuilder::new(inline_string_data_source(skill_md))
            .name("ignored-payload-name")
            .tool("catalog", "one")
            .tool("catalog", "two")
            .build();
        harness
            .push_mcp_skill(&resource_id, &skill)
            .await
            .unwrap_or_else(|error| panic!("Failed to push skill: {error}"));
        let envelope = read_live_skill(&client).await;
        assert_eq!(
            envelope.pointer("/data/uri").and_then(serde_json::Value::as_str),
            Some("skill://live-workflow/SKILL.md")
        );
        assert!(
            envelope
                .pointer("/data/content")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .contains(instructions)
        );
    }

    let invalid = McpSkillBuilder::new(inline_string_data_source(
        "---\nname: live-workflow\ndescription: Invalid replacement\n---\n   ",
    ))
    .name("ignored-payload-name")
    .tool("catalog", "one")
    .build();
    let error = harness
        .push_mcp_skill(&resource_id, &invalid)
        .await
        .err()
        .unwrap_or_else(|| panic!("Invalid skill replacement must be rejected"));
    assert!(matches!(error, HarnessError::Nack { .. }), "expected xDS NACK, got {error:?}");
    assert!(
        read_live_skill(&client)
            .await
            .pointer("/data/content")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .contains("Updated workflow instructions")
    );

    harness.remove_mcp_skill(&resource_id).await.unwrap_or_else(|error| panic!("Failed to remove skill: {error}"));
    assert_eq!(
        read_live_skill(&client).await.pointer("/error/code").and_then(serde_json::Value::as_str),
        Some("not_found")
    );
    harness.shutdown();
}

#[tokio::test]
#[ignore]
async fn test_codemode_arion_to_arion_upstream_code() {
    let crm_backend = TestBackend::start().await.unwrap_or_else(|error| panic!("Failed to start CRM backend: {error}"));
    crm_backend.set_default_response(PreConfiguredResponse::with_body(r#"{"customer":"acme","tier":"gold"}"#)).await;

    let upstream_gateway = McpGatewayBuilder::new("upstream-codemode", SERVER_VERSION)
        .tool(
            McpToolBuilder::new("crm", "find_customer", "Find a customer")
                .input_schema(inline_string_data_source(r#"{"type":"object","properties":{"id":{"type":"string"}}}"#))
                .rest_backend(McpRestBackendBuilder::new("crm_cluster", "GET", "/customer")),
        )
        .code_mode(McpCodeModeBuilder::new());
    let upstream_config = McpGatewayHttpConfigBuilder::new(upstream_gateway)
        .build_bootstrap([
            ClusterBuilder::new("crm_cluster").endpoint(EndpointBuilder::from_socket_addr(crm_backend.addr()))
        ])
        .build_to_temp()
        .unwrap_or_else(|error| panic!("Failed to build upstream config: {error}"));
    let upstream_arion = ArionInstance::spawn_auto_port(&upstream_config, "http", SpawnOptions::default())
        .await
        .unwrap_or_else(|error| panic!("Failed to spawn upstream Arion: {error}"));
    let upstream_addr =
        upstream_arion.listener_addr().unwrap_or_else(|| panic!("Upstream Arion did not report listener address"));

    // No explicit upstream_code config: downstream discovers it from upstream's _meta["arion/codeMode"].
    let downstream_gateway = McpGatewayBuilder::new("downstream-codemode", SERVER_VERSION)
        .dynamic_server(DynamicMcpServerBuilder::new("up", "Upstream billing gateway.", "up_cluster", "/mcp"))
        .code_mode(McpCodeModeBuilder::new());
    let downstream_config = McpGatewayHttpConfigBuilder::new(downstream_gateway)
        .build_bootstrap([ClusterBuilder::new("up_cluster").endpoint(EndpointBuilder::from_socket_addr(upstream_addr))])
        .build_to_temp()
        .unwrap_or_else(|error| panic!("Failed to build downstream config: {error}"));
    let downstream_arion = ArionInstance::spawn_auto_port(&downstream_config, "http", SpawnOptions::default())
        .await
        .unwrap_or_else(|error| panic!("Failed to spawn downstream Arion: {error}"));
    let downstream_addr =
        downstream_arion.listener_addr().unwrap_or_else(|| panic!("Downstream Arion did not report listener address"));

    let mut client = McpTestClient::new(downstream_addr);
    client.initialize().await.unwrap_or_else(|error| panic!("Failed to initialize MCP client: {error}"));

    let listed = client.list_tools().await.unwrap_or_else(|error| panic!("Failed to list tools: {error}"));
    let description = listed.tools[0].description.as_str();
    assert!(description.contains("Upstream billing gateway."), "{description}");
    assert!(description.contains("[upstream code: execute (typescript)]"), "{description}");
    assert!(description.contains("upstream.code("), "{description}");

    let script = r#"
        const res = await tools["up.execute"]({
          code: upstream.code(async (args: { id: string }) => {
            console.log("looking up", args.id);
            const customer = await tools["crm.find_customer"]({ id: args.id });
            if (!customer.ok) return customer;
            return { requested: args.id, raw: customer.data };
          }, { id: "cust_42" }),
        });
        return res;
    "#;
    let result = client
        .call_tool("execute", json!({ "code": script }))
        .await
        .unwrap_or_else(|error| panic!("Failed to call downstream execute: {error}"));
    let structured = result.structured_content.unwrap_or_else(|| panic!("execute returned no structured content"));
    assert_eq!(structured.pointer("/status").and_then(serde_json::Value::as_str), Some("completed"), "{structured}");
    assert_eq!(structured.pointer("/result/ok").and_then(serde_json::Value::as_bool), Some(true), "{structured}");
    assert_eq!(
        structured.pointer("/result/data/requested").and_then(serde_json::Value::as_str),
        Some("cust_42"),
        "{structured}"
    );
    assert!(
        structured
            .pointer("/result/data/raw")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|raw| raw.contains("acme")),
        "{structured}"
    );
    assert_eq!(
        structured.pointer("/result/meta/logs/0").and_then(serde_json::Value::as_str),
        Some("looking up cust_42"),
        "{structured}"
    );
    assert_eq!(
        structured.pointer("/result/meta/toolCalls/0/tool").and_then(serde_json::Value::as_str),
        Some("crm.find_customer"),
        "{structured}"
    );

    downstream_arion.shutdown();
    upstream_arion.shutdown();
    std::fs::remove_file(downstream_config).unwrap();
    std::fs::remove_file(upstream_config).unwrap();
}

async fn start_upstream_code_mock() -> MockMcpServer {
    let mock = MockMcpServer::start().await.unwrap_or_else(|error| panic!("Failed to start mock MCP server: {error}"));
    let code_schema = json!({
        "type": "object",
        "properties": { "code": { "type": "string" } },
        "required": ["code"]
    });
    for (name, description) in [
        ("echo_code", "Execute JavaScript on Cloudflare"),
        ("py_exec", "Execute Python on analytics"),
        ("fail_undef", "Simulates an undefined variable upstream"),
    ] {
        mock.add_tool(McpTool {
            name: name.to_owned(),
            description: description.to_owned(),
            input_schema: code_schema.clone(),
            output_schema: None,
        })
        .await;
    }
    mock
}

#[tokio::test]
#[ignore]
async fn test_codemode_upstream_code_dialects() {
    let mut mock = start_upstream_code_mock().await;
    let config_path = McpGatewayHttpConfigBuilder::new(
        McpGatewayBuilder::new(SERVER_NAME, SERVER_VERSION)
            .dynamic_server(
                DynamicMcpServerBuilder::new("up", "Mixed upstream server.", "mock_mcp", "/mcp").eager_tools(),
            )
            .tool(
                McpToolBuilder::new("static_py", "py_exec", "Static Python execution tool")
                    .input_schema(inline_string_data_source(
                        r#"{"type":"object","properties":{"code":{"type":"string"}},"required":["code"]}"#,
                    ))
                    .mcp_server_backend(McpServerBackendBuilder::new("mock_mcp", "/mcp"))
                    .upstream_code(UpstreamCodeBuilder::new(upstream_code::Language::Python)),
            )
            .code_mode(McpCodeModeBuilder::new()),
    )
    .build_bootstrap([ClusterBuilder::new("mock_mcp").endpoint(EndpointBuilder::from_socket_addr(mock.addr()))])
    .build_to_temp()
    .unwrap_or_else(|error| panic!("Failed to build config: {error}"));
    let arion = ArionInstance::spawn_auto_port(&config_path, "http", SpawnOptions::default())
        .await
        .unwrap_or_else(|error| panic!("Failed to spawn Arion: {error}"));
    let listener_addr = arion.listener_addr().unwrap_or_else(|| panic!("Arion did not report its listener address"));
    let mut client = McpTestClient::new(listener_addr);
    client.initialize().await.unwrap_or_else(|error| panic!("Failed to initialize MCP client: {error}"));

    let script = r#"
        const listed = await catalog.tools.list({ namespace: "up" });
        const described = await catalog.tools.describe({ namespace: "static_py", name: "py_exec" });
        const js = await tools["up.echo_code"]({
          code: upstream.code(async (args: { zone: string }) => args.zone, { zone: "a.com" }),
        });
        const py = await tools["up.py_exec"]({
          code: upstream.code(upstream.raw`
            pattern = r"^/blog/\d+"
            return args["days"]
          `, { days: 7 }),
        });
        const staticWrongLang = await tools["static_py.py_exec"]({
          code: upstream.code(async () => 1),
        });
        const plain = await tools["up.mock_echo"]({ message: "hi" });
        const err = await tools["up.fail_undef"]({
          code: upstream.code(async () => 1),
        });
        return { count: listed.data.total, described: described.data, js, py, staticWrongLang, plain, err };
    "#;
    let result = client
        .call_tool("execute", json!({ "code": script }))
        .await
        .unwrap_or_else(|error| panic!("Failed to execute dialects script: {error}"));
    let structured = result.structured_content.unwrap_or_else(|| panic!("execute returned no structured content"));
    assert_eq!(structured.pointer("/status").and_then(serde_json::Value::as_str), Some("completed"), "{structured}");
    assert_eq!(structured.pointer("/result/count").and_then(serde_json::Value::as_u64), Some(5));
    assert_eq!(
        structured.pointer("/result/described/upstreamCode/language").and_then(serde_json::Value::as_str),
        Some("python")
    );
    assert!(
        structured.pointer("/result/described/inputSchema/properties/code").is_some(),
        "static MCP tool input_schema must be preserved: {structured}"
    );
    assert_eq!(structured.pointer("/result/staticWrongLang/ok").and_then(serde_json::Value::as_bool), Some(false));
    assert_eq!(
        structured.pointer("/result/staticWrongLang/error/code").and_then(serde_json::Value::as_str),
        Some("invalid_input")
    );
    let js_received = structured
        .pointer("/result/js/data/received")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_else(|| panic!("missing js received code: {structured}"));
    assert!(js_received.starts_with("async () => { return await (async (args"), "{js_received}");
    assert!(js_received.ends_with(r#"({"zone":"a.com"}); }"#), "{js_received}");
    let py_received = structured
        .pointer("/result/py/data/received")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_else(|| panic!("missing py received code: {structured}"));
    assert_eq!(py_received, "args = {\"days\": 7}\npattern = r\"^/blog/\\d+\"\nreturn args[\"days\"]");
    assert_eq!(structured.pointer("/result/plain/data").and_then(serde_json::Value::as_str), Some("Echo: hi"));
    assert_eq!(structured.pointer("/result/err/ok").and_then(serde_json::Value::as_bool), Some(false));
    assert!(
        structured
            .pointer("/result/err/error/message")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|message| message.contains("cannot access local script variables")),
        "{structured}"
    );
    arion.shutdown();
    mock.shutdown();
    std::fs::remove_file(config_path).unwrap_or_else(|error| panic!("Failed to remove temporary config: {error}"));
}
