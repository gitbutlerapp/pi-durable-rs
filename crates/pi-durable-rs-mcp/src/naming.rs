//! Names of MCP tools and of their servers' namespaces, and the servers' one-line summaries, as models
//! and code mode scripts see them. Applications that name tools the same way rank and group them the
//! same way in tool search and code mode.
//!
//! - `createMcpToolName`'s optional `isTaken` is an `Option`; `None` means no name is taken.

use sha2::{Digest, Sha256};

/// Provider tool names are limited to 64 characters of `[A-Za-z0-9_-]`.
const MAX_TOOL_NAME_LENGTH: usize = 64;

/// `mcp__<server>__<tool>`, sanitized and shortened with a hash suffix when too long. Like Codex,
/// everything but `[A-Za-z0-9_]` becomes `_`, so the name is also the identifier code mode scripts
/// call it by. `is_taken` reports names used by a different MCP tool: sanitizing can map two tools to
/// one name (`a-b` and `a_b`), which then get the hash suffix.
pub fn create_mcp_tool_name(
    server: &str,
    tool: &str,
    is_taken: Option<&dyn Fn(&str) -> bool>,
) -> String {
    let name = sanitize(&format!("mcp__{server}__{tool}"));
    if name.len() <= MAX_TOOL_NAME_LENGTH && !is_taken.is_some_and(|is_taken| is_taken(&name)) {
        return name;
    }
    let digest = Sha256::digest(format!("{server}\0{tool}").as_bytes());
    // The first 8 hex digits of the digest.
    let hash: String = digest[..4]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    // The sanitized name is ASCII, so bytes are characters.
    format!(
        "{}_{hash}",
        &name[..name.len().min(MAX_TOOL_NAME_LENGTH - hash.len() - 1)]
    )
}

/// `.replace(/[^A-Za-z0-9_]/g, "_")`: the regex has no `u` flag, so it replaces each UTF-16 code unit, and a
/// character outside the Basic Multilingual Plane becomes two `_`.
fn sanitize(name: &str) -> String {
    let mut sanitized = String::with_capacity(name.len());
    for c in name.chars() {
        if c.is_ascii_alphanumeric() || c == '_' {
            sanitized.push(c);
        } else {
            for _ in 0..c.len_utf16() {
                sanitized.push('_');
            }
        }
    }
    sanitized
}

/// Namespace of a server's tools: `mcp__<server>` with `-` replaced by `_`, like the tool names. Server
/// names that differ only in `-` and `_` share a namespace, so a configuration must not have both.
pub fn mcp_namespace(server: &str) -> String {
    format!("mcp__{}", server.replace('-', "_"))
}

/// A server's one-line summary for the system prompt: the first line of its configured `description`,
/// else of the instructions it sent in `initialize`; empty when it has neither. Heading lines that end
/// in `:` ("Azure MCP server usage rules:") are skipped when a line follows.
pub fn mcp_server_summary(description: Option<&str>, instructions: Option<&str>) -> String {
    let description = description
        .map(pi_durable_rs_js::trim)
        .filter(|text| !text.is_empty());
    let instructions = instructions
        .map(pi_durable_rs_js::trim)
        .filter(|text| !text.is_empty());
    let text = description.or(instructions).unwrap_or_default();
    let lines: Vec<&str> = text.split('\n').map(pi_durable_rs_js::trim).collect();
    lines
        .iter()
        .find(|line| !line.is_empty() && !line.ends_with(':'))
        .or(lines.first())
        .copied()
        .unwrap_or_default()
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::create_mcp_tool_name;

    #[test]
    fn replaces_astral_characters_with_two_underscores() {
        assert_eq!(create_mcp_tool_name("s", "a😀b", None), "mcp__s__a__b");
    }
}
