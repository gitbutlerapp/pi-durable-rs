//! Port of packages/coding-agent/src/core/skills.ts at upstream 867444aa6.
//!
//! Not ported: `copyString`: upstream copies a skill's name and description so that V8 does not keep the whole
//! SKILL.md alive behind a sliced string (#12649). A Rust `String` owns its bytes, and `loadSkillFromFile` already
//! builds the name and description as owned copies of the parsed frontmatter.
//!
//! Deviations from upstream:
//! - The `ignore` package is the `ignore` crate's gitignore matcher, case insensitive as `ignore()` is by default.
//!   [`IgnoreMatcher`] keeps the patterns added so far and rebuilds the matcher on each `add`; patterns the crate
//!   rejects are left out where `ignore` would keep them.
//! - `readdirSync` lists entries sorted by name, as libuv's scandir returns them.
//! - Errors that upstream turns into diagnostics carry Node's message (`ENOENT: no such file or directory, stat
//!   '<path>'`), made by [`ErrnoException`].
//! - `path.basename` and `path.dirname` are small helpers here for the normalized paths this file passes; the
//!   `node:path` port in utils/paths.rs has neither.
//! - `loadSkills` returns the error `resolvePath` and `getAgentDir` throw for a file URL Node rejects.

use std::collections::HashSet;
use std::path::Path;

use ignore::gitignore::{Gitignore, GitignoreBuilder};
use indexmap::IndexMap;
use pi_yaml::Property;
use serde::{Deserialize, Serialize};

use super::auth_storage::ErrnoException;
use super::diagnostics::{
    ResourceCollision, ResourceDiagnostic, ResourceDiagnosticType, ResourceType,
};
use super::source_info::{
    SourceInfo, SourceScope, SyntheticSourceInfoOptions, create_synthetic_source_info,
    get_resource_path_key,
};
use crate::config::{CONFIG_DIR_NAME, get_agent_dir};
use crate::utils::frontmatter::parse_frontmatter;
use crate::utils::paths::{
    FileUrlToPathError, PathInputOptions, is_path_within, native, resolve_path,
};

/// Max name length per spec
const MAX_NAME_LENGTH: usize = 64;

/// Max description length per spec
const MAX_DESCRIPTION_LENGTH: usize = 1024;

const IGNORE_FILE_NAMES: [&str; 3] = [".gitignore", ".ignore", ".fdignore"];

/// `ReturnType<typeof ignore>`: gitignore rules for paths relative to the directory a scan starts in.
struct IgnoreMatcher {
    patterns: Vec<String>,
    matcher: Gitignore,
}

impl IgnoreMatcher {
    /// `ignore()`.
    fn new() -> Self {
        Self {
            patterns: Vec::new(),
            matcher: Gitignore::empty(),
        }
    }

    fn add(&mut self, patterns: Vec<String>) {
        self.patterns.extend(patterns);
        let mut builder = GitignoreBuilder::new("");
        builder.case_insensitive(true).ok();
        for pattern in &self.patterns {
            // A pattern the crate rejects (an invalid glob) is left out.
            builder.add_line(None, pattern).ok();
        }
        self.matcher = builder.build().unwrap_or_else(|_| Gitignore::empty());
    }

    /// `ig.ignores(path)`: a path ending in `/` is a directory. A path is ignored when it or a parent directory
    /// matches.
    fn ignores(&self, path: &str) -> bool {
        let (path, is_dir) = match path.strip_suffix('/') {
            Some(dir) => (dir, true),
            None => (path, false),
        };
        if path.is_empty() || Path::new(path).has_root() {
            return false;
        }
        self.matcher
            .matched_path_or_any_parents(path, is_dir)
            .is_ignore()
    }
}

/// Node's `path.basename(path)` for the joined, normalized paths this file passes: the part after the last
/// separator, without trailing separators.
fn basename(path: &str) -> String {
    let trimmed = path.trim_end_matches(is_separator);
    match trimmed.rfind(is_separator) {
        Some(index) => trimmed[index + 1..].to_owned(),
        None => trimmed.to_owned(),
    }
}

/// Node's `path.dirname(path)` for the joined, normalized paths this file passes: the part before the last
/// separator, the root for a path directly under it, `.` for a path without one.
fn dirname(path: &str) -> String {
    let trimmed = path.trim_end_matches(is_separator);
    match trimmed.rfind(is_separator) {
        Some(0) => path[..1].to_owned(),
        Some(index) => trimmed[..index].to_owned(),
        None if path.starts_with(is_separator) => path[..1].to_owned(),
        None => ".".to_owned(),
    }
}

fn is_separator(c: char) -> bool {
    c == native::SEP || c == '/'
}

fn to_posix_path(p: &str) -> String {
    p.split(native::SEP).collect::<Vec<_>>().join("/")
}

fn prefix_ignore_pattern(line: &str, prefix: &str) -> Option<String> {
    let trimmed = pi_js::trim(line);
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('#') && !trimmed.starts_with("\\#") {
        return None;
    }

    let mut pattern = line;
    let mut negated = false;

    if let Some(rest) = pattern.strip_prefix('!') {
        negated = true;
        pattern = rest;
    } else if pattern.starts_with("\\!") {
        pattern = &pattern[1..];
    }

    if let Some(rest) = pattern.strip_prefix('/') {
        pattern = rest;
    }

    let prefixed = if prefix.is_empty() {
        pattern.to_owned()
    } else {
        format!("{prefix}{pattern}")
    };
    Some(if negated {
        format!("!{prefixed}")
    } else {
        prefixed
    })
}

fn add_ignore_rules(ig: &mut IgnoreMatcher, dir: &str, root_dir: &str) {
    let relative_dir = native::relative(root_dir, dir);
    let prefix = if relative_dir.is_empty() {
        String::new()
    } else {
        format!("{}/", to_posix_path(&relative_dir))
    };

    for filename in IGNORE_FILE_NAMES {
        let ignore_path = native::join(&[dir, filename]);
        if !Path::new(&ignore_path).exists() {
            continue;
        }
        let Ok(bytes) = std::fs::read(&ignore_path) else {
            continue;
        };
        let content = String::from_utf8_lossy(&bytes);
        // `content.split(/\r?\n/)`
        let patterns: Vec<String> = content
            .split('\n')
            .map(|line| line.strip_suffix('\r').unwrap_or(line))
            .filter_map(|line| prefix_ignore_pattern(line, &prefix))
            .filter(|line| !line.is_empty())
            .collect();
        if !patterns.is_empty() {
            ig.add(patterns);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Skill {
    pub name: String,
    pub description: String,
    pub file_path: String,
    pub base_dir: String,
    pub source_info: SourceInfo,
    pub disable_model_invocation: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LoadSkillsResult {
    pub skills: Vec<Skill>,
    pub diagnostics: Vec<ResourceDiagnostic>,
}

/// Validate skill name per Agent Skills spec.
/// Returns array of validation error messages (empty if valid).
fn validate_name(name: &str) -> Vec<String> {
    let mut errors = Vec::new();

    let length = pi_js::utf16_len(name);
    if length > MAX_NAME_LENGTH {
        errors.push(format!(
            "name exceeds {MAX_NAME_LENGTH} characters ({length})"
        ));
    }

    // `/^[a-z0-9-]+$/`
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        errors.push(
            "name contains invalid characters (must be lowercase a-z, 0-9, hyphens only)"
                .to_owned(),
        );
    }

    if name.starts_with('-') || name.ends_with('-') {
        errors.push("name must not start or end with a hyphen".to_owned());
    }

    if name.contains("--") {
        errors.push("name must not contain consecutive hyphens".to_owned());
    }

    errors
}

/// Validate description per Agent Skills spec.
fn validate_description(description: Property<'_>) -> Vec<String> {
    let mut errors = Vec::new();

    match description.as_str() {
        Some(description) if !pi_js::trim(description).is_empty() => {
            let length = pi_js::utf16_len(description);
            if length > MAX_DESCRIPTION_LENGTH {
                errors.push(format!(
                    "description exceeds {MAX_DESCRIPTION_LENGTH} characters ({length})"
                ));
            }
        }
        _ => errors.push("description is required".to_owned()),
    }

    errors
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadSkillsFromDirOptions {
    /// Directory to scan for skills
    pub dir: String,
    /// Source identifier for these skills
    pub source: String,
}

fn create_skill_source_info(file_path: &str, base_dir: &str, source: &str) -> SourceInfo {
    let base_dir = Some(base_dir.to_owned());
    match source {
        "user" => create_synthetic_source_info(
            file_path,
            SyntheticSourceInfoOptions {
                source: "local".to_owned(),
                scope: Some(SourceScope::User),
                base_dir,
                ..Default::default()
            },
        ),
        "project" => create_synthetic_source_info(
            file_path,
            SyntheticSourceInfoOptions {
                source: "local".to_owned(),
                scope: Some(SourceScope::Project),
                base_dir,
                ..Default::default()
            },
        ),
        "path" => create_synthetic_source_info(
            file_path,
            SyntheticSourceInfoOptions {
                source: "local".to_owned(),
                base_dir,
                ..Default::default()
            },
        ),
        _ => create_synthetic_source_info(
            file_path,
            SyntheticSourceInfoOptions {
                source: source.to_owned(),
                base_dir,
                ..Default::default()
            },
        ),
    }
}

/// Load skills from a directory.
///
/// Discovery rules:
/// - if a directory contains SKILL.md, treat it as a skill root and do not recurse further
/// - otherwise, load direct .md children in the root
/// - recurse into subdirectories to find SKILL.md
pub fn load_skills_from_dir(options: &LoadSkillsFromDirOptions) -> LoadSkillsResult {
    let LoadSkillsFromDirOptions { dir, source } = options;
    load_skills_from_dir_internal(dir, source, true, None, None)
}

/// A directory entry as `readdirSync(dir, { withFileTypes: true })` gives it: the name and the type of the entry
/// itself, not of a symlink's target.
struct DirEntry {
    name: String,
    is_file: bool,
    is_directory: bool,
    is_symbolic_link: bool,
}

fn read_dir_entries(dir: &str) -> std::io::Result<Vec<DirEntry>> {
    let mut entries = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        entries.push(DirEntry {
            name: entry.file_name().to_string_lossy().into_owned(),
            is_file: file_type.is_file(),
            is_directory: file_type.is_dir(),
            is_symbolic_link: file_type.is_symlink(),
        });
    }
    entries.sort_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
    Ok(entries)
}

fn load_skills_from_dir_internal(
    dir: &str,
    source: &str,
    include_root_files: bool,
    ignore_matcher: Option<&mut IgnoreMatcher>,
    root_dir: Option<&str>,
) -> LoadSkillsResult {
    let mut skills = Vec::new();
    let mut diagnostics = Vec::new();

    if !Path::new(dir).exists() {
        return LoadSkillsResult {
            skills,
            diagnostics,
        };
    }

    let root = root_dir.unwrap_or(dir);
    let mut own_matcher;
    let ig = match ignore_matcher {
        Some(ig) => ig,
        None => {
            own_matcher = IgnoreMatcher::new();
            &mut own_matcher
        }
    };
    add_ignore_rules(ig, dir, root);

    // `try { ... } catch {}`: a directory that cannot be listed gives what was found so far.
    let Ok(entries) = read_dir_entries(dir) else {
        return LoadSkillsResult {
            skills,
            diagnostics,
        };
    };

    for entry in &entries {
        if entry.name != "SKILL.md" {
            continue;
        }

        let full_path = native::join(&[dir, &entry.name]);

        let mut is_file = entry.is_file;
        if entry.is_symbolic_link {
            match std::fs::metadata(&full_path) {
                Ok(stats) => is_file = stats.is_file(),
                Err(_) => continue,
            }
        }

        let rel_path = to_posix_path(&native::relative(root, &full_path));
        if !is_file || ig.ignores(&rel_path) {
            continue;
        }

        let result = load_skill_from_file(&full_path, source);
        if let Some(skill) = result.skill {
            skills.push(skill);
        }
        diagnostics.extend(result.diagnostics);
        return LoadSkillsResult {
            skills,
            diagnostics,
        };
    }

    for entry in &entries {
        if entry.name.starts_with('.') {
            continue;
        }

        // Skip node_modules to avoid scanning dependencies
        if entry.name == "node_modules" {
            continue;
        }

        let full_path = native::join(&[dir, &entry.name]);

        // For symlinks, check if they point to a directory and follow them
        let mut is_directory = entry.is_directory;
        let mut is_file = entry.is_file;
        if entry.is_symbolic_link {
            match std::fs::metadata(&full_path) {
                Ok(stats) => {
                    is_directory = stats.is_dir();
                    is_file = stats.is_file();
                }
                // Broken symlink, skip it
                Err(_) => continue,
            }
        }

        let rel_path = to_posix_path(&native::relative(root, &full_path));
        let ignore_path = if is_directory {
            format!("{rel_path}/")
        } else {
            rel_path
        };
        if ig.ignores(&ignore_path) {
            continue;
        }

        if is_directory {
            let sub_result =
                load_skills_from_dir_internal(&full_path, source, false, Some(ig), Some(root));
            skills.extend(sub_result.skills);
            diagnostics.extend(sub_result.diagnostics);
            continue;
        }

        if !is_file || !include_root_files || !entry.name.ends_with(".md") {
            continue;
        }

        let result = load_skill_from_file(&full_path, source);
        if let Some(skill) = result.skill {
            skills.push(skill);
        }
        diagnostics.extend(result.diagnostics);
    }

    LoadSkillsResult {
        skills,
        diagnostics,
    }
}

struct LoadSkillFromFileResult {
    skill: Option<Skill>,
    diagnostics: Vec<ResourceDiagnostic>,
}

fn warning(message: String, path: &str) -> ResourceDiagnostic {
    ResourceDiagnostic {
        r#type: ResourceDiagnosticType::Warning,
        message,
        path: Some(path.to_owned()),
        collision: None,
    }
}

/// `readFileSync(path, "utf-8")`, with the error Node throws.
fn read_file_utf8(path: &str) -> Result<String, ErrnoException> {
    let bytes = std::fs::read(path).map_err(|error| {
        if Path::new(path).is_dir() {
            ErrnoException::from_io_syscall(&error, "read")
        } else {
            ErrnoException::from_io(&error, "open", path)
        }
    })?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn load_skill_from_file(file_path: &str, source: &str) -> LoadSkillFromFileResult {
    let mut diagnostics = Vec::new();
    let is_declared_skill = basename(file_path) == "SKILL.md";

    let raw_content = match read_file_utf8(file_path) {
        Ok(content) => content,
        Err(error) => {
            diagnostics.push(warning(error.message, file_path));
            return LoadSkillFromFileResult {
                skill: None,
                diagnostics,
            };
        }
    };

    let frontmatter = match parse_frontmatter(&raw_content) {
        Ok(parsed) => parsed.frontmatter,
        Err(error) => {
            if is_declared_skill {
                diagnostics.push(warning(error.message, file_path));
            }
            return LoadSkillFromFileResult {
                skill: None,
                diagnostics,
            };
        }
    };

    let description = frontmatter.get("description");
    let has_description = description
        .as_str()
        .is_some_and(|description| !pi_js::trim(description).is_empty());
    if !is_declared_skill && !has_description {
        return LoadSkillFromFileResult {
            skill: None,
            diagnostics,
        };
    }

    let skill_dir = dirname(file_path);
    let parent_dir_name = basename(&skill_dir);

    // Validate description
    let desc_errors = validate_description(description);
    for error in desc_errors {
        diagnostics.push(warning(error, file_path));
    }

    // Use name from frontmatter, or fall back to parent directory name
    let frontmatter_name = frontmatter.get("name").as_str();
    let name = frontmatter_name
        .filter(|name| !name.is_empty())
        .map_or(parent_dir_name, str::to_owned);

    // Validate name
    let name_errors = validate_name(&name);
    for error in name_errors {
        diagnostics.push(warning(error, file_path));
    }

    // Still load the skill even with warnings, unless description is missing or empty.
    let Some(description) = description.as_str().filter(|_| has_description) else {
        return LoadSkillFromFileResult {
            skill: None,
            diagnostics,
        };
    };

    LoadSkillFromFileResult {
        skill: Some(Skill {
            name,
            description: description.to_owned(),
            file_path: file_path.to_owned(),
            base_dir: skill_dir.clone(),
            source_info: create_skill_source_info(file_path, &skill_dir, source),
            disable_model_invocation: frontmatter.get("disable-model-invocation").is_true(),
        }),
        diagnostics,
    }
}

/// The tool that loads skill files, for [`format_skills_for_prompt`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FileReadTool {
    #[default]
    Read,
    Bash,
    /// No tool: the reader is reachable only through another tool.
    Indirect,
}

/// Format skills for inclusion in a system prompt.
/// Uses XML format per Agent Skills standard.
/// See: https://agentskills.io/integrate-skills
///
/// Skills with disableModelInvocation=true are excluded from the prompt
/// (they can only be invoked explicitly via /skill:name commands).
///
/// `file_read_tool` names the tool that loads skill files; `Indirect` names none, for a reader that
/// is reachable only through another tool. Upstream's default is `Read`.
pub fn format_skills_for_prompt(skills: &[Skill], file_read_tool: FileReadTool) -> String {
    let visible_skills: Vec<&Skill> = skills
        .iter()
        .filter(|s| !s.disable_model_invocation)
        .collect();

    if visible_skills.is_empty() {
        return String::new();
    }

    let mut lines: Vec<String> = vec![
        "\n\nThe following skills provide specialized instructions for specific tasks.".to_owned(),
        match file_read_tool {
            FileReadTool::Read => {
                "Use the read tool to load a skill's file when the task matches its description."
            }
            FileReadTool::Bash => {
                "Use bash to load a skill's file when the task matches its description."
            }
            FileReadTool::Indirect => "Load a skill's file when the task matches its description.",
        }
        .to_owned(),
        "Resolve relative paths against the skill's directory (parent of SKILL.md). Use absolute paths in tool calls."
            .to_owned(),
        String::new(),
        "<available_skills>".to_owned(),
    ];

    for skill in visible_skills {
        lines.push("  <skill>".to_owned());
        lines.push(format!("    <name>{}</name>", escape_xml(&skill.name)));
        lines.push(format!(
            "    <description>{}</description>",
            escape_xml(&skill.description)
        ));
        lines.push(format!(
            "    <location>{}</location>",
            escape_xml(&skill.file_path)
        ));
        lines.push("  </skill>".to_owned());
    }

    lines.push("</available_skills>".to_owned());

    lines.join("\n")
}

fn escape_xml(str: &str) -> String {
    str.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadSkillsOptions {
    /// Working directory for project-local skills.
    pub cwd: String,
    /// Agent config directory for global skills. `None` uses `getAgentDir()`, as upstream does for a missing value.
    pub agent_dir: Option<String>,
    /// Explicit skill paths (files or directories)
    pub skill_paths: Vec<String>,
    /// Include default skills directories.
    pub include_defaults: bool,
}

#[derive(Clone, Copy)]
enum SkillPathSource {
    User,
    Project,
    Path,
}

impl SkillPathSource {
    fn as_str(self) -> &'static str {
        match self {
            SkillPathSource::User => "user",
            SkillPathSource::Project => "project",
            SkillPathSource::Path => "path",
        }
    }
}

/// Load skills from all configured locations.
/// Returns skills and any validation diagnostics.
pub fn load_skills(options: &LoadSkillsOptions) -> Result<LoadSkillsResult, FileUrlToPathError> {
    let LoadSkillsOptions {
        agent_dir,
        skill_paths,
        include_defaults,
        ..
    } = options;
    let include_defaults = *include_defaults;

    // Resolve agentDir - if not provided, use default from config
    let resolved_cwd = resolve_path(&options.cwd, None, &PathInputOptions::default())?;
    let agent_dir = match agent_dir {
        Some(agent_dir) => agent_dir.clone(),
        None => get_agent_dir()?,
    };
    let resolved_agent_dir = resolve_path(&agent_dir, None, &PathInputOptions::default())?;

    let mut skill_map: IndexMap<String, Skill> = IndexMap::new();
    let mut real_path_set: HashSet<String> = HashSet::new();
    let mut all_diagnostics: Vec<ResourceDiagnostic> = Vec::new();
    let mut collision_diagnostics: Vec<ResourceDiagnostic> = Vec::new();

    let mut add_skills = |result: LoadSkillsResult,
                          all_diagnostics: &mut Vec<ResourceDiagnostic>| {
        all_diagnostics.extend(result.diagnostics);
        for skill in result.skills {
            // Resolve symlinks to detect duplicate files
            let real_path = get_resource_path_key(&skill.file_path);

            // Skip silently if we've already loaded this exact file (via symlink)
            if real_path_set.contains(&real_path) {
                continue;
            }

            if let Some(existing) = skill_map.get(&skill.name) {
                collision_diagnostics.push(ResourceDiagnostic {
                    r#type: ResourceDiagnosticType::Collision,
                    message: format!("name \"{}\" collision", skill.name),
                    path: Some(skill.file_path.clone()),
                    collision: Some(ResourceCollision {
                        resource_type: ResourceType::Skill,
                        name: skill.name.clone(),
                        winner_path: existing.file_path.clone(),
                        loser_path: skill.file_path.clone(),
                        winner_source: None,
                        loser_source: None,
                    }),
                });
            } else {
                skill_map.insert(skill.name.clone(), skill);
                real_path_set.insert(real_path);
            }
        }
    };

    let user_skills_dir = native::join(&[&resolved_agent_dir, "skills"]);
    let project_skills_dir = native::resolve(&[&resolved_cwd, CONFIG_DIR_NAME, "skills"]);

    if include_defaults {
        add_skills(
            load_skills_from_dir_internal(&user_skills_dir, "user", true, None, None),
            &mut all_diagnostics,
        );
        add_skills(
            load_skills_from_dir_internal(&project_skills_dir, "project", true, None, None),
            &mut all_diagnostics,
        );
    }

    let get_source = |resolved_path: &str| -> SkillPathSource {
        if !include_defaults {
            if is_path_within(&user_skills_dir, resolved_path) {
                return SkillPathSource::User;
            }
            if is_path_within(&project_skills_dir, resolved_path) {
                return SkillPathSource::Project;
            }
        }
        SkillPathSource::Path
    };

    for raw_path in skill_paths {
        let resolved_path = resolve_path(
            raw_path,
            Some(&resolved_cwd),
            &PathInputOptions {
                trim: true,
                ..Default::default()
            },
        )?;
        if !Path::new(&resolved_path).exists() {
            all_diagnostics.push(warning(
                "skill path does not exist".to_owned(),
                &resolved_path,
            ));
            continue;
        }

        let stats = match std::fs::metadata(&resolved_path) {
            Ok(stats) => stats,
            Err(error) => {
                let message = ErrnoException::from_io(&error, "stat", &resolved_path).message;
                all_diagnostics.push(warning(message, &resolved_path));
                continue;
            }
        };
        let source = get_source(&resolved_path).as_str();
        if stats.is_dir() {
            add_skills(
                load_skills_from_dir_internal(&resolved_path, source, true, None, None),
                &mut all_diagnostics,
            );
        } else if stats.is_file() && resolved_path.ends_with(".md") {
            let result = load_skill_from_file(&resolved_path, source);
            if let Some(skill) = result.skill {
                add_skills(
                    LoadSkillsResult {
                        skills: vec![skill],
                        diagnostics: result.diagnostics,
                    },
                    &mut all_diagnostics,
                );
            } else {
                all_diagnostics.extend(result.diagnostics);
            }
        } else {
            all_diagnostics.push(warning(
                "skill path is not a markdown file".to_owned(),
                &resolved_path,
            ));
        }
    }

    all_diagnostics.extend(collision_diagnostics);
    Ok(LoadSkillsResult {
        skills: skill_map.into_values().collect(),
        diagnostics: all_diagnostics,
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    fn write(root: &Path, path: &str, content: &str) {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    /// The same tree upstream's `loadSkillsFromDir` loads as `a/SKILL.md`, `b/deep/SKILL.md`, `c/link/SKILL.md` and
    /// `root.md` (checked against the TypeScript at the pin).
    #[test]
    fn follows_ignore_files_symlinks_and_skill_roots() {
        let temp = tempfile::tempdir().unwrap();
        let root = &temp.path().join("tree");
        write(root, ".gitignore", "ign/\n*.tmp.md\n");
        write(root, "root.md", "---\ndescription: root md\n---\n");
        write(root, "x.tmp.md", "---\ndescription: tmp\n---\n");
        write(root, "plain.md", "no fm");
        write(
            root,
            "a/SKILL.md",
            "---\nname: Bad--Name-\ndescription: a\n---\n",
        );
        write(root, "b/deep/SKILL.md", "---\ndescription: deep\n---\n");
        write(root, "b/deep/other.md", "---\ndescription: \"\n---\n");
        write(root, "b/nodesc.md", "---\nfoo: [x\n---\n");
        write(root, "ign/SKILL.md", "---\ndescription: ign\n---\n");
        write(root, "c/.gitignore", "sub/\n");
        write(root, "c/sub/SKILL.md", "---\ndescription: sub\n---\n");
        write(
            root,
            "node_modules/x/SKILL.md",
            "---\ndescription: nm\n---\n",
        );
        write(root, ".hidden/SKILL.md", "---\ndescription: hid\n---\n");
        #[cfg(unix)]
        std::os::unix::fs::symlink("../a", root.join("c/link")).unwrap();

        let dir = root.to_string_lossy().into_owned();
        let result = load_skills_from_dir(&LoadSkillsFromDirOptions {
            dir: dir.clone(),
            source: "test".to_owned(),
        });
        let paths: Vec<String> = result
            .skills
            .iter()
            .map(|skill| skill.file_path[dir.len() + 1..].to_owned())
            .collect();
        let mut expected = vec!["a/SKILL.md", "b/deep/SKILL.md"];
        if cfg!(unix) {
            expected.push("c/link/SKILL.md");
        }
        expected.push("root.md");
        assert_eq!(paths, expected);
        assert_eq!(result.skills[0].name, "Bad--Name-");
        assert_eq!(result.diagnostics.len(), if cfg!(unix) { 6 } else { 3 });
    }

    #[test]
    fn paths_split_as_node_path_does() {
        assert_eq!(basename("/a/b/SKILL.md"), "SKILL.md");
        assert_eq!(dirname("/a/b/SKILL.md"), "/a/b");
        assert_eq!(dirname("/SKILL.md"), "/");
        assert_eq!(dirname("SKILL.md"), ".");
        assert_eq!(basename(&dirname("/a/b/SKILL.md")), "b");
    }
}
