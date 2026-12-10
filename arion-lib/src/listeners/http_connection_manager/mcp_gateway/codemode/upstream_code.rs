// Copyright 2026 The arion-gateway Authors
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

//! Source assembly and result projection for upstream code-mode tools.

use arion_configuration::config::network_filters::http_connection_manager::http_filters::mcp_gateway::{
    UpstreamCodeConfig, UpstreamCodeLanguage, UpstreamCodeResultFormat, UpstreamCodeShape,
};
use rmcp::model::{CallToolResult, ContentBlock};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    dispatcher::{error_envelope, joined_text, tool_result_envelope},
    ts_strip,
};
use crate::listeners::http_connection_manager::mcp_gateway::tools::ToolEntry;

const SCOPE_HINT: &str = " (Hint: upstream code runs remotely and cannot access local script variables; pass values via upstream.code(..., args).)";

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub struct UpstreamCodePayload {
    pub argument: String,
    pub kind: UpstreamCodeKind,
    pub source: String,
    pub args: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UpstreamCodeKind {
    Function,
    Source,
}

/// Validates and splices an `upstream.code(...)` payload into the tool's JSON
/// arguments map before normal schema validation and invocation.
pub(super) fn prepare_arguments(
    entry: &ToolEntry,
    mut arguments: Value,
    payload: UpstreamCodePayload,
) -> Result<Value, String> {
    if !entry.is_mcp_server() {
        return Err(format!(
            "Tool '{}' is not an MCP server tool; pass normal JSON arguments",
            entry.id.qualified_name()
        ));
    }
    let UpstreamCodePayload { argument, kind, source, args } = payload;
    if let Some(config) = entry.upstream_code.as_ref()
        && argument != config.code_argument.as_str()
    {
        return Err(format!(
            "upstream.code(...) must be passed to argument '{}', not '{argument}'",
            config.code_argument
        ));
    }
    let Some(map) = arguments.as_object_mut() else {
        return Err("tool arguments must be an object".to_owned());
    };
    let assembled = assemble_source(entry.upstream_code.as_ref(), kind, source, args.as_ref())?;
    map.insert(argument, Value::String(assembled));
    Ok(arguments)
}

/// Wraps function or string source using configured `UpstreamCodeConfig` when
/// present, or zero-config defaults otherwise (JS function expression for
/// functions, Python `args = ...` literal binding for strings).
fn assemble_source(
    config: Option<&UpstreamCodeConfig>,
    kind: UpstreamCodeKind,
    source: String,
    args: Option<&Value>,
) -> Result<String, String> {
    match kind {
        UpstreamCodeKind::Function => assemble_function(config, &source, args),
        UpstreamCodeKind::Source => assemble_raw_source(config, source, args),
    }
}

fn assemble_function(
    config: Option<&UpstreamCodeConfig>,
    source: &str,
    args: Option<&Value>,
) -> Result<String, String> {
    if let Some(config) = config
        && !matches!(config.language, UpstreamCodeLanguage::Javascript | UpstreamCodeLanguage::Typescript)
    {
        return Err(format!(
            "upstream tool expects {} source; pass upstream.raw`...` instead of a JS function",
            config.language.as_str()
        ));
    }

    let trimmed = source.trim();
    if !is_function_expression(trimmed) {
        return Err(
            "upstream.code(fn, ...) requires an arrow function or function expression, e.g. async (args) => { ... }"
                .to_owned(),
        );
    }

    let call_args = args.map_or_else(|| "()".to_owned(), |value| format!("({value})"));
    let code_shape = config.map_or(UpstreamCodeShape::FunctionExpression, |c| c.code_shape);
    Ok(match code_shape {
        UpstreamCodeShape::FunctionExpression => format!("async () => {{ return await ({trimmed}){call_args}; }}"),
        UpstreamCodeShape::FunctionBody => format!("return await ({trimmed}){call_args};"),
    })
}

/// Expression-parsing rejects `[native code]` and ES6 method shorthand; class
/// expressions parse cleanly but cannot be called without `new`.
fn is_function_expression(source: &str) -> bool {
    let is_class = source
        .strip_prefix("class")
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(|ch: char| ch.is_whitespace() || ch == '{'));
    !source.is_empty() && !is_class && ts_strip::strip_types(format!("({source})")).is_ok()
}

fn assemble_raw_source(
    config: Option<&UpstreamCodeConfig>,
    source: String,
    args: Option<&Value>,
) -> Result<String, String> {
    let Some(args) = args else {
        return Ok(source);
    };

    match config.map(|c| (c.language, c.code_shape)) {
        None | Some((UpstreamCodeLanguage::Python, _)) => Ok(format!("args = {}\n{source}", python_literal(args))),
        Some((UpstreamCodeLanguage::Javascript | UpstreamCodeLanguage::Typescript, UpstreamCodeShape::FunctionBody)) => {
            Ok(format!("const args = {args};\n{source}"))
        },
        Some((
            UpstreamCodeLanguage::Javascript | UpstreamCodeLanguage::Typescript,
            UpstreamCodeShape::FunctionExpression,
        )) => Err(
            "pass a function to upstream.code(async (args) => ..., args) when binding args for a function-expression upstream"
                .to_owned(),
        ),
        Some((UpstreamCodeLanguage::Other, _)) => Err(
            "args binding is not supported for 'other' language upstreams; pass native tool arguments instead"
                .to_owned(),
        ),
    }
}

fn python_literal(value: &Value) -> String {
    match value {
        Value::Null => "None".to_owned(),
        Value::Bool(true) => "True".to_owned(),
        Value::Bool(false) => "False".to_owned(),
        Value::Number(_) | Value::String(_) => value.to_string(),
        Value::Array(items) => format!("[{}]", items.iter().map(python_literal).collect::<Vec<_>>().join(", ")),
        Value::Object(entries) => {
            let pairs = entries
                .iter()
                .map(|(k, v)| format!("{}: {}", Value::String(k.clone()), python_literal(v)))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{{{pairs}}}")
        },
    }
}

/// Projects an upstream code-tool result into the guest `{ok, ...}` envelope.
pub(super) fn project_result(result: CallToolResult, format: UpstreamCodeResultFormat) -> Value {
    let omitted = result.content.iter().filter(|content| !matches!(content, ContentBlock::Text(_))).count();

    match format {
        UpstreamCodeResultFormat::ArionExecute => project_arion_execute(result, omitted),
        UpstreamCodeResultFormat::Auto if result.is_error == Some(true) => {
            let mut envelope = tool_result_envelope(result);
            if let Some(Value::String(message)) = envelope.pointer_mut("/error/message") {
                append_scope_hint(message);
            }
            envelope
        },
        UpstreamCodeResultFormat::Auto => {
            let data = result
                .structured_content
                .or_else(|| {
                    joined_text(&result.content)
                        .map(|text| serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text)))
                })
                .unwrap_or(Value::Null);
            json!({ "ok": true, "data": data, "meta": { "omitted": omitted } })
        },
    }
}

fn project_arion_execute(result: CallToolResult, omitted: usize) -> Value {
    let text = joined_text(&result.content);
    let payload = result
        .structured_content
        .or_else(|| text.as_deref().and_then(|s| serde_json::from_str::<Value>(s).ok()));

    let Some(Value::Object(mut obj)) = payload else {
        let mut message = text.unwrap_or_else(|| "The upstream execute tool returned an invalid response".to_owned());
        append_scope_hint(&mut message);
        return error_envelope("upstream_error", &message, false);
    };

    let mut meta = serde_json::Map::from_iter([("omitted".to_owned(), Value::from(omitted))]);
    for key in ["logs", "toolCalls"] {
        if let Some(value) = obj.remove(key) {
            meta.insert(key.to_owned(), value);
        }
    }

    if result.is_error == Some(true) || obj.get("status").and_then(Value::as_str) == Some("error") {
        let error = obj.get("error");
        let (code, retryable) = match error.and_then(|e| e.get("kind")).and_then(Value::as_str) {
            Some("TimeoutExceeded") => ("upstream_timeout", true),
            _ => ("upstream_error", false),
        };
        let mut message = error
            .and_then(|e| e.get("message"))
            .and_then(Value::as_str)
            .map_or_else(|| "The upstream script failed".to_owned(), ToOwned::to_owned);
        append_scope_hint(&mut message);
        return json!({
            "ok": false,
            "error": { "code": code, "message": message, "retryable": retryable },
            "meta": meta
        });
    }

    let data = obj.remove("result").unwrap_or(Value::Null);
    json!({ "ok": true, "data": data, "meta": meta })
}

fn append_scope_hint(message: &mut String) {
    if message.contains("is not defined") && !message.contains(SCOPE_HINT) {
        message.push_str(SCOPE_HINT);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wraps_js_functions_with_zero_config_default_and_arion_body_config() {
        let expr = assemble_source(
            None,
            UpstreamCodeKind::Function,
            "async (args) => args.account".to_owned(),
            Some(&json!({ "account": "acc_1" })),
        )
        .unwrap();
        assert_eq!(expr, r#"async () => { return await (async (args) => args.account)({"account":"acc_1"}); }"#);

        let body = assemble_source(
            Some(&UpstreamCodeConfig::arion_execute()),
            UpstreamCodeKind::Function,
            "async () => 42".to_owned(),
            None,
        )
        .unwrap();
        assert_eq!(body, "return await (async () => 42)();");
    }

    #[test]
    fn rejects_invalid_function_forms_and_mismatched_config_language() {
        for bad in ["function () { [native code] }", "async code(args) { return 1; }", "class Foo {}", ""] {
            let err = assemble_source(None, UpstreamCodeKind::Function, bad.to_owned(), None).unwrap_err();
            assert!(err.contains("arrow function or function expression"), "{bad}: {err}");
        }

        let py_cfg = UpstreamCodeConfig {
            language: UpstreamCodeLanguage::Python,
            code_shape: UpstreamCodeShape::FunctionExpression,
            code_argument: UpstreamCodeConfig::default_code_argument(),
            result_format: UpstreamCodeResultFormat::Auto,
        };
        let err = assemble_source(Some(&py_cfg), UpstreamCodeKind::Function, "async () => 1".to_owned(), None)
            .unwrap_err();
        assert!(err.contains("python"), "{err}");
    }

    #[test]
    fn renders_python_args_literals_including_bools_none_and_nested_values() {
        let assembled = assemble_source(
            None,
            UpstreamCodeKind::Source,
            "return args[\"days\"]".to_owned(),
            Some(&json!({ "days": 7, "active": true, "deleted": false, "cursor": null, "tags": ["a\"b", "c\\d"] })),
        )
        .unwrap();
        assert_eq!(
            assembled,
            "args = {\"days\": 7, \"active\": True, \"deleted\": False, \"cursor\": None, \"tags\": [\"a\\\"b\", \"c\\\\d\"]}\nreturn args[\"days\"]"
        );
    }

    #[test]
    fn projects_each_result_format_and_adds_scope_hint() {
        let json_text = CallToolResult::success(vec![ContentBlock::text(r#"["a.com","b.com"]"#)]);
        assert_eq!(project_result(json_text, UpstreamCodeResultFormat::Auto)["data"], json!(["a.com", "b.com"]));

        let plain_text = CallToolResult::success(vec![ContentBlock::text("plain text")]);
        assert_eq!(project_result(plain_text, UpstreamCodeResultFormat::Auto)["data"], json!("plain text"));

        let arion_ok = CallToolResult::structured(json!({
            "status": "completed",
            "result": { "zones": 2 },
            "error": null,
            "diagnostics": [],
            "logs": ["fetched"],
            "toolCalls": [{ "tool": "dns.list", "ok": true, "durationMs": 4 }]
        }));
        let projected = project_result(arion_ok, UpstreamCodeResultFormat::ArionExecute);
        assert_eq!(projected["ok"], true);
        assert_eq!(projected["data"], json!({ "zones": 2 }));
        assert_eq!(projected["meta"]["logs"], json!(["fetched"]));
        assert_eq!(projected["meta"]["toolCalls"][0]["tool"], json!("dns.list"));

        let arion_err = CallToolResult::structured_error(json!({
            "status": "error",
            "result": null,
            "error": { "kind": "ExecutionFailure", "message": "ReferenceError: account is not defined" },
            "diagnostics": [],
            "logs": ["before fail"],
            "toolCalls": []
        }));
        let projected_err = project_result(arion_err, UpstreamCodeResultFormat::ArionExecute);
        assert_eq!(projected_err["ok"], false);
        assert!(projected_err["error"]["message"].as_str().unwrap().contains("cannot access local script variables"));
        assert_eq!(projected_err["meta"]["logs"], json!(["before fail"]));

        let py_err = CallToolResult::error(vec![ContentBlock::text("NameError: name 'days' is not defined")]);
        let projected_py_err = project_result(py_err, UpstreamCodeResultFormat::Auto);
        assert!(
            projected_py_err["error"]["message"].as_str().unwrap().contains("cannot access local script variables")
        );
    }
}
