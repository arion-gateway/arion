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

//! Agent Skills registry supporting `io.modelcontextprotocol/skills` (SEP-2640),
//! `resources/read`, `resources/directory/read`, and Code Mode SDK discovery.

use std::{collections::BTreeMap, fmt::Write as _, sync::Arc as StdArc};

use arion_configuration::config::network_filters::http_connection_manager::http_filters::mcp_gateway::McpSkill;
use arion_interner::{InternedStr, StringInterner};
use aws_lc_rs::digest::{SHA256, digest};
use papaya::HashMap as PapayaMap;
use rmcp::model::Resource;
use serde::Serialize;
use serde_json::{Map, Value};
use smol_str::SmolStr;

#[cfg(feature = "codemode")]
use super::tools::{CallToolError, CatalogPage, catalog_page};
use super::{
    rbac::ToolRbac,
    tools::{ToolId, ToolsRegistry, convert_config_rbac_to_runtime},
};

pub const SKILLS_EXTENSION_ID: &str = "io.modelcontextprotocol/skills";
pub const SKILL_MD_PATH: &str = "SKILL.md";
const INODE_DIRECTORY_MIME: &str = "inode/directory";
const MAX_SKILL_NAME_BYTES: usize = 64;
const MAX_SKILL_DESCRIPTION_BYTES: usize = 1024;
const MAX_SKILL_FILE_PATH_BYTES: usize = 256;

#[derive(Debug, thiserror::Error)]
pub enum SkillError {
    #[error("duplicate skill name: {0}")]
    DuplicateName(SmolStr),
    #[error("invalid skill '{name}': {reason}")]
    Invalid { name: SmolStr, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SkillResource {
    pub uri: String,
    pub digest: String,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct McpSkillEntry {
    pub uri: String,
    pub frontmatter: Map<String, Value>,
    pub resources: Vec<SkillResource>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ListSkillsResult {
    pub skills: Vec<McpSkillEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GetSkillResult {
    pub skill: McpSkillEntry,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ReadResourceDirectoryResult {
    pub resources: Vec<Resource>,
}

#[cfg(feature = "codemode")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillSummary {
    pub name: SmolStr,
    pub description: SmolStr,
    pub uri: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<SmolStr>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillFileContent {
    pub uri: String,
    pub path: SmolStr,
    pub mime_type: &'static str,
    pub content: String,
}

#[derive(Debug, Clone)]
struct StaticSkillFile {
    path: SmolStr,
    uri: String,
    mime_type: &'static str,
    content: SmolStr,
    digest: String,
}

#[derive(Debug)]
struct SkillEntry {
    name: InternedStr,
    root_uri: String,
    frontmatter: Map<String, Value>,
    tools: Vec<ToolId>,
    // `files[0]` is always `SKILL.md`, followed by sorted supporting files.
    files: Vec<StaticSkillFile>,
    rbac: Option<ToolRbac>,
}

#[derive(Debug)]
pub struct SkillRegistry {
    tools: StdArc<ToolsRegistry>,
    entries: PapayaMap<InternedStr, StdArc<SkillEntry>, ahash::RandomState>,
}

impl SkillRegistry {
    pub fn with_config(tools: StdArc<ToolsRegistry>, skills: Vec<McpSkill>) -> Result<Self, SkillError> {
        let registry = Self { tools, entries: PapayaMap::with_hasher(ahash::RandomState::new()) };
        for skill in skills {
            let entry = StdArc::new(SkillEntry::try_from(skill)?);
            if registry.entries.pin().insert(entry.name, StdArc::clone(&entry)).is_some() {
                return Err(SkillError::DuplicateName(entry.name.as_str().into()));
            }
        }
        Ok(registry)
    }

    pub fn add(&self, skill: McpSkill) -> Result<(), SkillError> {
        let entry = StdArc::new(SkillEntry::try_from(skill)?);
        self.entries.pin().insert(entry.name, entry);
        Ok(())
    }

    pub fn remove(&self, name: &str) -> bool {
        self.entries.pin().remove(name).is_some()
    }

    fn sorted_entries(&self) -> Vec<StdArc<SkillEntry>> {
        let mut entries = {
            let pinned = self.entries.pin();
            pinned.iter().map(|(_, entry)| StdArc::clone(entry)).collect::<Vec<_>>()
        };
        entries.sort_by_key(|entry| entry.name);
        entries
    }

    fn is_permitted(&self, entry: &SkillEntry, req_ext: &http::Extensions) -> bool {
        if entry.rbac.as_ref().is_some_and(|rbac| !rbac.is_permitted(req_ext)) {
            return false;
        }
        self.tools.are_tools_permitted(req_ext, &entry.tools)
    }

    fn lookup_permitted(&self, req_ext: &http::Extensions, name: &str) -> Option<StdArc<SkillEntry>> {
        let entry = self.entries.pin().get(name).map(StdArc::clone)?;
        self.is_permitted(&entry, req_ext).then_some(entry)
    }

    #[cfg(feature = "codemode")]
    pub fn visible_summaries(&self, req_ext: &http::Extensions) -> Vec<SkillSummary> {
        self.sorted_entries()
            .into_iter()
            .filter(|entry| self.is_permitted(entry, req_ext))
            .map(|entry| SkillSummary {
                name: entry.name.as_str().into(),
                description: entry.frontmatter.get("description").and_then(Value::as_str).unwrap_or_default().into(),
                uri: entry.root_uri.clone(),
                files: entry.files.iter().skip(1).map(|f| f.path.clone()).collect(),
            })
            .collect()
    }

    #[cfg(feature = "codemode")]
    pub fn catalog_list(
        &self,
        req_ext: &http::Extensions,
        limit: Option<usize>,
        offset: Option<usize>,
    ) -> Result<CatalogPage<SkillSummary>, CallToolError> {
        catalog_page(self.visible_summaries(req_ext), limit, offset)
    }

    pub fn read_file(&self, req_ext: &http::Extensions, name: &str, path: &str) -> Option<SkillFileContent> {
        self.lookup_permitted(req_ext, name)?.read_path(path)
    }

    pub fn mcp_list(&self, req_ext: &http::Extensions) -> ListSkillsResult {
        let skills = self
            .sorted_entries()
            .into_iter()
            .filter(|entry| self.is_permitted(entry, req_ext))
            .map(|entry| entry.to_mcp_entry())
            .collect();
        ListSkillsResult { skills }
    }

    pub fn mcp_get(&self, req_ext: &http::Extensions, uri: &str) -> Option<GetSkillResult> {
        let (name, path) = split_skill_uri(uri)?;
        if path != SKILL_MD_PATH {
            return None;
        }
        let skill = self.lookup_permitted(req_ext, name)?.to_mcp_entry();
        Some(GetSkillResult { skill })
    }

    pub fn mcp_read_resource(&self, req_ext: &http::Extensions, uri: &str) -> Option<SkillFileContent> {
        let (name, path) = split_skill_uri(uri)?;
        self.read_file(req_ext, name, path)
    }

    pub fn mcp_read_directory(&self, req_ext: &http::Extensions, uri: &str) -> Option<ReadResourceDirectoryResult> {
        let (name, dir_prefix) = split_skill_uri(uri)?;
        let resources = self.lookup_permitted(req_ext, name)?.list_directory_children(dir_prefix)?;
        Some(ReadResourceDirectoryResult { resources })
    }
}

impl TryFrom<McpSkill> for SkillEntry {
    type Error = SkillError;

    fn try_from(skill: McpSkill) -> Result<Self, Self::Error> {
        let invalid = |name: SmolStr, reason: String| SkillError::Invalid { name, reason };
        let (fm_name, frontmatter) = parse_skill_md(&skill.skill_md).map_err(|reason| {
            invalid(skill.name.map_or_else(|| SmolStr::new_static("<unnamed>"), |n| n.as_str().into()), reason)
        })?;

        validate_skill_name(&fm_name).map_err(|reason| invalid(fm_name.clone(), reason.to_owned()))?;
        let name = match skill.name {
            Some(explicit) if explicit.as_str() != fm_name.as_str() => {
                return Err(invalid(
                    explicit.as_str().into(),
                    format!("SKILL.md frontmatter name '{fm_name}' does not match Skill.name '{explicit}'"),
                ));
            },
            Some(explicit) => explicit,
            None => fm_name
                .as_str()
                .try_to_interned_str()
                .ok_or_else(|| invalid(fm_name, "string interner is full".to_owned()))?,
        };
        let invalid = |reason: String| invalid(name.as_str().into(), reason);

        let tools = skill
            .tools
            .into_iter()
            .map(|tool| {
                ToolId::new(tool.namespace.as_str(), tool.name.as_str()).map_err(|err| invalid(err.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;

        let root_uri = format!("skill://{name}/{SKILL_MD_PATH}");
        let mut files_by_path = BTreeMap::new();
        for file in skill.files {
            validate_skill_file_path(&file.path)
                .map_err(|reason| invalid(format!("file '{}': {reason}", file.path)))?;
            let uri = format!("skill://{name}/{}", file.path);
            let mime_type = infer_mime_type(&file.path);
            let digest = sha256_prefixed(file.content.as_bytes());
            if files_by_path
                .insert(
                    file.path.clone(),
                    StaticSkillFile { path: file.path.clone(), uri, mime_type, content: file.content, digest },
                )
                .is_some()
            {
                return Err(invalid(format!("duplicate supporting file '{}'", file.path)));
            }
        }
        let mut files = Vec::with_capacity(1 + files_by_path.len());
        files.push(StaticSkillFile {
            path: SKILL_MD_PATH.into(),
            uri: root_uri.clone(),
            mime_type: infer_mime_type(SKILL_MD_PATH),
            digest: sha256_prefixed(skill.skill_md.as_bytes()),
            content: skill.skill_md,
        });
        files.extend(files_by_path.into_values());

        let rbac = skill.rbac.as_ref().map(convert_config_rbac_to_runtime);
        Ok(Self { name, root_uri, frontmatter, tools, files, rbac })
    }
}

impl SkillEntry {
    fn to_mcp_entry(&self) -> McpSkillEntry {
        let resources = self
            .files
            .iter()
            .map(|file| SkillResource {
                uri: file.uri.clone(),
                digest: file.digest.clone(),
                size: file.content.len() as u64,
            })
            .collect();
        McpSkillEntry { uri: self.root_uri.clone(), frontmatter: self.frontmatter.clone(), resources }
    }

    fn read_path(&self, path: &str) -> Option<SkillFileContent> {
        let file = self.files.iter().find(|f| f.path == path)?;
        Some(SkillFileContent {
            uri: file.uri.clone(),
            path: file.path.clone(),
            mime_type: file.mime_type,
            content: file.content.to_string(),
        })
    }

    fn list_directory_children(&self, dir_prefix: &str) -> Option<Vec<Resource>> {
        let mut children = BTreeMap::<String, Resource>::new();
        let prefix = if dir_prefix.is_empty() { String::new() } else { format!("{dir_prefix}/") };
        for file in &self.files {
            let Some(rel) = file.path.strip_prefix(prefix.as_str()) else { continue };
            match rel.split_once('/') {
                None => {
                    children.insert(
                        file.uri.clone(),
                        Resource::new(file.uri.clone(), rel)
                            .with_mime_type(file.mime_type)
                            .with_size(file.content.len() as u64),
                    );
                },
                Some((subdir, _)) => {
                    let dir_uri = format!("skill://{}/{prefix}{subdir}", self.name);
                    children
                        .entry(dir_uri.clone())
                        .or_insert_with(|| Resource::new(dir_uri, subdir).with_mime_type(INODE_DIRECTORY_MIME));
                },
            }
        }
        (!children.is_empty()).then(|| children.into_values().collect())
    }
}

#[allow(clippy::string_slice)]
fn split_frontmatter_end(s: &str) -> Option<(&str, &str)> {
    let mut offset = 0;
    for line in s.split_inclusive('\n') {
        let trimmed = line.strip_suffix('\n').unwrap_or(line);
        let trimmed = trimmed.strip_suffix('\r').unwrap_or(trimmed);
        if trimmed == "---" {
            return Some((&s[..offset], &s[offset + line.len()..]));
        }
        offset += line.len();
    }
    None
}

fn parse_skill_md(raw: &str) -> Result<(SmolStr, Map<String, Value>), String> {
    let raw = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let after_open = raw
        .strip_prefix("---\n")
        .or_else(|| raw.strip_prefix("---\r\n"))
        .ok_or_else(|| "SKILL.md must begin with YAML frontmatter delimited by '---'".to_owned())?;
    let (yaml, body) = split_frontmatter_end(after_open)
        .ok_or_else(|| "SKILL.md YAML frontmatter is missing a closing '---' line".to_owned())?;
    let frontmatter: Map<String, Value> =
        serde_yaml::from_str(yaml).map_err(|err| format!("invalid SKILL.md YAML frontmatter: {err}"))?;

    let name = match frontmatter.get("name") {
        Some(Value::String(name)) if !name.is_empty() => SmolStr::from(name.as_str()),
        _ => return Err("SKILL.md frontmatter requires a non-empty string 'name'".to_owned()),
    };
    let description = match frontmatter.get("description") {
        Some(Value::String(desc)) if !desc.trim().is_empty() => desc.as_str(),
        _ => return Err("SKILL.md frontmatter requires a non-empty string 'description'".to_owned()),
    };
    if description.len() > MAX_SKILL_DESCRIPTION_BYTES {
        return Err(format!("skill description exceeds {MAX_SKILL_DESCRIPTION_BYTES} bytes"));
    }
    if body.trim().is_empty() {
        return Err("SKILL.md Markdown body must be non-empty".to_owned());
    }
    Ok((name, frontmatter))
}

fn validate_skill_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() || name.len() > MAX_SKILL_NAME_BYTES {
        return Err("name must be 1..=64 bytes");
    }
    if name.starts_with('-') || name.ends_with('-') || name.contains("--") {
        return Err("name must not start or end with '-' or contain '--'");
    }
    if !name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') {
        return Err("name must contain only lowercase ASCII letters, digits, or '-'");
    }
    Ok(())
}

fn validate_skill_file_path(path: &str) -> Result<(), &'static str> {
    if path.is_empty() || path.len() > MAX_SKILL_FILE_PATH_BYTES {
        return Err("file path must be 1..=256 bytes");
    }
    if path == SKILL_MD_PATH {
        return Err("file path 'SKILL.md' is reserved for the root skill document");
    }
    if path.starts_with('/') || path.ends_with('/') || path.contains('\\') {
        return Err("file path must be a relative forward-slash path");
    }
    for segment in path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err("file path contains an empty or '.'/'..' segment");
        }
        if !segment.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')) {
            return Err("file path segments must contain only ASCII letters, digits, '_', '-', or '.'");
        }
    }
    Ok(())
}

fn split_skill_uri(uri: &str) -> Option<(&str, &str)> {
    let rest = uri.strip_prefix("skill://")?;
    Some(rest.split_once('/').unwrap_or((rest, "")))
}

fn infer_mime_type(path: &str) -> &'static str {
    match path.rsplit_once('.').map(|(_, ext)| ext) {
        Some("md" | "markdown") => "text/markdown",
        Some("json") => "application/json",
        Some("yaml" | "yml") => "application/yaml",
        Some("ts" | "mts") => "text/typescript",
        Some("js" | "mjs") => "text/javascript",
        Some("py") => "text/x-python",
        Some("sh") => "text/x-shellscript",
        _ => "text/plain",
    }
}

fn sha256_prefixed(bytes: &[u8]) -> String {
    let hash = digest(&SHA256, bytes);
    let mut out = String::with_capacity(7 + 64);
    out.push_str("sha256:");
    for byte in hash.as_ref() {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use arion_configuration::config::network_filters::http_connection_manager::http_filters::mcp_gateway::{
        DisclosureMode, EmbeddingVector, HttpUpstreamPolicy, McpSkillFile, McpSkillToolRef, McpTool, McpToolSearch,
        UpstreamBackend, UpstreamLimits,
    };

    use super::*;

    const SAMPLE_SKILL_MD: &str = "\
---
name: support-flow
description: Resolve a customer support request
license: Apache-2.0
---
Find the customer with `crm.find`, then create a ticket with `tickets.create`.";

    fn tool_ref(namespace: &str, name: &str) -> McpSkillToolRef {
        McpSkillToolRef { namespace: namespace.to_interned_str(), name: name.to_interned_str() }
    }

    fn sample_skill() -> McpSkill {
        McpSkill {
            name: Some("support-flow".to_interned_str()),
            skill_md: SAMPLE_SKILL_MD.into(),
            tools: vec![tool_ref("crm", "find"), tool_ref("tickets", "create")],
            files: vec![McpSkillFile {
                path: "references/escalation.md".into(),
                content: "# Escalation\nPage on-call for P0.".into(),
            }],
            rbac: None,
        }
    }

    fn tool(namespace: &str, name: &str) -> McpTool {
        McpTool {
            namespace: namespace.to_interned_str(),
            name: name.into(),
            description: format!("{namespace} {name}").into(),
            input_schema: serde_json::from_value(serde_json::json!({
                "type": "object",
                "properties": { "id": { "type": "string" } }
            }))
            .unwrap(),
            output_schema: Map::new(),
            backend: UpstreamBackend::Rest {
                method: http::Method::POST,
                path: format!("/{name}").into(),
                query_params: Vec::new(),
                cluster: "test".into(),
                upstream_policy: Box::new(HttpUpstreamPolicy::default()),
                body_template: None,
                body_json: None,
            },
            rbac: None,
            embedding: EmbeddingVector::default(),
            disclosure_mode: DisclosureMode::Progressive,
            upstream_code: None,
        }
    }

    #[test]
    fn validates_skill_entries_names_paths_and_frontmatter() {
        SkillEntry::try_from(sample_skill()).unwrap();

        let standalone = McpSkill {
            name: None,
            skill_md: "---\nname: runbook\ndescription: General runbook\n---\nFollow the checklist.".into(),
            tools: Vec::new(),
            files: Vec::new(),
            rbac: None,
        };
        assert_eq!(SkillEntry::try_from(standalone).unwrap().name.as_str(), "runbook");

        let mut mismatch = sample_skill();
        mismatch.name = Some("other-name".to_interned_str());
        assert!(SkillEntry::try_from(mismatch).is_err());

        for bad_md in [
            "no frontmatter",
            "---\ndescription: d\n---\nbody",
            "---\nname: s\n---\nbody",
            "---\nname: s\ndescription: d\n---\n   ",
        ] {
            assert!(parse_skill_md(bad_md).is_err(), "{bad_md:?} should be rejected");
        }
        for bad in ["", "Upper", "has_underscore", "-leading", "trailing-", "double--dash"] {
            assert!(validate_skill_name(bad).is_err(), "{bad} should be rejected");
        }
        for bad in ["", "SKILL.md", "/abs.md", "dir/", "../escape.md", "a//b.md", "a\\b.md"] {
            assert!(validate_skill_file_path(bad).is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn skill_visibility_verbatim_content_digests_and_directory_listing() {
        let tools = StdArc::new(
            ToolsRegistry::with_config(
                vec![tool("tickets", "create")],
                Vec::new(),
                McpToolSearch::default(),
                UpstreamLimits::default(),
                None,
            )
            .unwrap(),
        );
        let skills = SkillRegistry::with_config(StdArc::clone(&tools), vec![sample_skill()]).unwrap();
        let req_ext = http::Extensions::new();

        assert_eq!(skills.mcp_list(&req_ext).skills, []);

        tools.add_tool(tool("crm", "find")).unwrap();

        let listed = skills.mcp_list(&req_ext);
        assert_eq!(listed.skills.len(), 1);
        let entry = &listed.skills[0];
        assert_eq!(entry.uri, "skill://support-flow/SKILL.md");
        assert_eq!(entry.frontmatter.get("license"), Some(&Value::String("Apache-2.0".to_owned())));
        assert_eq!(entry.resources.len(), 2);

        let root_file = skills.mcp_read_resource(&req_ext, "skill://support-flow/SKILL.md").unwrap();
        assert_eq!(root_file.content, SAMPLE_SKILL_MD);
        assert_eq!(entry.resources[0].size, SAMPLE_SKILL_MD.len() as u64);
        assert_eq!(entry.resources[0].digest, sha256_prefixed(SAMPLE_SKILL_MD.as_bytes()));

        let root_dir = skills.mcp_read_directory(&req_ext, "skill://support-flow").unwrap();
        assert_eq!(root_dir.resources.len(), 2);
        assert_eq!(skills.mcp_read_directory(&req_ext, "skill://support-flow/").unwrap().resources.len(), 2);
        assert!(skills.mcp_read_directory(&req_ext, "skill://support-flow//").is_none());
        assert!(root_dir.resources.iter().any(
            |r| r.uri == "skill://support-flow/references" && r.mime_type.as_deref() == Some(INODE_DIRECTORY_MIME)
        ));

        let sub_dir = skills.mcp_read_directory(&req_ext, "skill://support-flow/references").unwrap();
        assert_eq!(sub_dir.resources.len(), 1);
        assert_eq!(sub_dir.resources[0].uri, "skill://support-flow/references/escalation.md");
        assert!(skills.mcp_read_directory(&req_ext, "skill://support-flow/missing").is_none());

        tools.remove_tool(&ToolId::new("crm", "find").unwrap());
        assert!(skills.mcp_get(&req_ext, "skill://support-flow/SKILL.md").is_none());
    }
}
