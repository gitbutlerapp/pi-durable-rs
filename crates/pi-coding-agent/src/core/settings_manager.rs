//! Port of packages/coding-agent/src/core/settings-manager.ts at upstream 0b251093e.
//!
//! Partly ported: loading, migrating and merging the global and project settings files, project trust, `reload`,
//! `applyOverrides`, `drainErrors` and `getSkillPaths`, which the app calls (PLAN.md section 2). The getters the
//! ported reading cases of settings-manager.test.ts assert through are ported with them: `getDefaultModel`,
//! `getThemeSetting`, `getTheme`, `getDefaultProjectTrust`, `getPackages`, `getExtensionPaths`, `getDefaultTools` and
//! `getNotices`.
//!
//! Not ported: every setter, `save`, `persistScopedSettings`, `saveProjectSettings`, `updateProjectSettings`,
//! `enqueueWrite`, `flush`, `markModified`, `markProjectModified`, `clearModifiedScope`,
//! `cloneModifiedNestedFields`, `assertProjectTrustedForWrite`, the modified-field sets, `writeQueue`,
//! `globalSettingsLoadError` and `projectSettingsLoadError` (only `save` reads them), and `getOrCreateDeviceId`:
//! writing settings is out of scope.
//! Not ported: `FileSettingsStorage.acquireLockSyncWithRetry` and the proper-lockfile lock `withLock` takes: locking
//! is out of scope. [`FileSettingsStorage::with_lock`] reads the file without a lock and does not write.
//! Not ported: the other getters (`getSessionDir`, `getShellPath`, `getRetrySettings`, `getHttpIdleTimeoutMs`,
//! `getCacheWarmingMode`, `getExternalEditorCommand`, `getTuiMode`, `getTerminalCapabilityOverrides` and the rest),
//! `parseTimeoutSetting`, `getToolListError`, `CACHE_WARMING_MODES` and `DEFAULT_COMPACTION_TOKEN_SETTINGS`: the app
//! reads no other setting.
//!
//! Deviations from upstream:
//! - [`Settings`] is the JSON object of the file (settings_schema.rs). Getters that upstream types as a string return
//!   `None` for a value of another type, where upstream returns the value as it is.
//! - `[...(value ?? [])]` in `getSkillPaths`, `getExtensionPaths` and `getPackages`: an array gives its entries (the
//!   string entries, for the string lists), a string its characters, and any other value an empty list where the
//!   spread throws a `TypeError`.
//! - Object spreads of a settings value (`{ ...notices }`) copy the members of an object and the entries of an array
//!   under their indexes; a string value copies nothing, where JavaScript copies its characters under their indexes.
//! - A settings file whose JSON is not an object fails to load with the `TypeError` the first `in` check of
//!   `migrateSettings` throws; an array loads as an object keyed by its indexes, as JavaScript reads it.
//! - Errors are [`SettingsLoadError`]s with the message upstream's `Error` has.
//! - `reload` is async as upstream's is, though with no write queue it never waits.

use std::path::Path;

use parking_lot::Mutex;
use serde_json::{Map, Value};

pub use super::settings_schema::{DefaultProjectTrust, PackageSource, Settings};

use super::auth_storage::ErrnoException;
use super::settings_defaults::SETTINGS_DEFAULTS;
use crate::config::{CONFIG_DIR_NAME, get_agent_dir};
use crate::utils::paths::{FileUrlToPathError, PathInputOptions, native, resolve_path};
use crate::utils::text::strip_bom;

fn deep_merge_objects(
    base: &Map<String, Value>,
    overrides: &Map<String, Value>,
) -> Map<String, Value> {
    let mut result = base.clone();

    for (key, override_value) in overrides {
        let merged = match (base.get(key), override_value) {
            (Some(Value::Object(base_value)), Value::Object(override_value)) => {
                Value::Object(deep_merge_objects(base_value, override_value))
            }
            _ => override_value.clone(),
        };
        result.insert(key.clone(), merged);
    }

    result
}

/// Tools enabled at startup when `defaultTools` does not change them.
pub const DEFAULT_TOOL_NAMES: &[&str] = &["read", "bash", "edit", "write"];

/// Whether a tool selection entry is a `+name` or `-name` modifier.
pub fn is_tool_modifier(entry: &str) -> bool {
    entry.starts_with('+') || entry.starts_with('-')
}

fn is_tool_modifier_value(entry: &Value) -> bool {
    entry.as_str().is_some_and(is_tool_modifier)
}

/// Apply the `+name` and `-name` entries of `entries` to `base` in order: `+name` adds a tool and
/// `-name` removes one. Other entries are ignored.
pub fn apply_tool_modifiers<S: AsRef<str>>(base: &[S], entries: &[String]) -> Vec<String> {
    let mut tools: Vec<String> = base.iter().map(|tool| tool.as_ref().to_owned()).collect();
    for entry in entries {
        if !is_tool_modifier(entry) {
            continue;
        }
        let name = &entry[1..];
        let index = tools.iter().position(|tool| tool == name);
        if entry.starts_with('+') && index.is_none() && !name.is_empty() {
            tools.push(name.to_owned());
        } else if let (true, Some(index)) = (entry.starts_with('-'), index) {
            tools.remove(index);
        }
    }
    tools
}

/// Merge `defaultTools` of two settings layers. A list with plain tool names replaces the inherited
/// one; a list of only `+name`/`-name` entries is appended, so it modifies the inherited selection.
fn merge_default_tools(base: Option<&Value>, overrides: Option<&Value>) -> Option<Value> {
    let Some(overrides) = overrides else {
        return base.cloned();
    };
    // Settings files are not validated; a malformed value replaces instead of throwing here.
    match (base, overrides) {
        (Some(Value::Array(base)), Value::Array(entries))
            if entries.iter().all(is_tool_modifier_value) =>
        {
            Some(Value::Array(base.iter().chain(entries).cloned().collect()))
        }
        _ => Some(overrides.clone()),
    }
}

/// Resolve a merged `defaultTools` list: plain names replace `DEFAULT_TOOL_NAMES`, then `+name` adds
/// and `-name` removes a tool, in list order.
fn resolve_default_tools(entries: &[String]) -> Vec<String> {
    let plain: Vec<&String> = entries
        .iter()
        .filter(|entry| !is_tool_modifier(entry))
        .collect();
    if !plain.is_empty() || entries.is_empty() {
        apply_tool_modifiers(&plain, entries)
    } else {
        apply_tool_modifiers(DEFAULT_TOOL_NAMES, entries)
    }
}

/// Deep merge settings: project/overrides take precedence, nested objects merge recursively
fn deep_merge_settings(base: &Settings, overrides: &Settings) -> Settings {
    let mut merged = deep_merge_objects(base, overrides);
    if let Some(default_tools) =
        merge_default_tools(base.get("defaultTools"), overrides.get("defaultTools"))
    {
        merged.insert("defaultTools".to_owned(), default_tools);
    }
    merged
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingsScope {
    Global,
    Project,
}

impl SettingsScope {
    pub fn as_str(self) -> &'static str {
        match self {
            SettingsScope::Global => "global",
            SettingsScope::Project => "project",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SettingsManagerCreateOptions {
    pub project_trusted: Option<bool>,
}

/// Why a settings file did not load: what `readFileSync`, `JSON.parse` or `migrateSettings` throws.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SettingsLoadError {
    #[error(transparent)]
    Fs(#[from] ErrnoException),
    #[error(transparent)]
    Syntax(#[from] pi_js::JsonSyntaxError),
    /// A `TypeError`, with its message.
    #[error("{0}")]
    Type(String),
}

/// What a [`SettingsStorage::with_lock`] callback gets: the scope's current content, if any. It returns the new
/// content to store, or `None` to leave it.
pub type WithLockFn<'a> = dyn FnMut(Option<&str>) -> Option<String> + 'a;

pub trait SettingsStorage: Send + Sync {
    fn with_lock(
        &self,
        scope: SettingsScope,
        f: &mut WithLockFn<'_>,
    ) -> Result<(), SettingsLoadError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsError {
    pub scope: SettingsScope,
    pub path: Option<String>,
    pub error: SettingsLoadError,
}

/// `Partial<Record<SettingsScope, string>>`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct SettingsPaths {
    global: Option<String>,
    project: Option<String>,
}

impl SettingsPaths {
    fn get(&self, scope: SettingsScope) -> Option<&String> {
        match scope {
            SettingsScope::Global => self.global.as_ref(),
            SettingsScope::Project => self.project.as_ref(),
        }
    }
}

fn to_settings_error(
    scope: SettingsScope,
    error: SettingsLoadError,
    path: Option<&String>,
) -> SettingsError {
    SettingsError {
        scope,
        path: path.filter(|path| !path.is_empty()).cloned(),
        error,
    }
}

/// `readFileSync(path, "utf-8")`: invalid UTF-8 becomes U+FFFD, as Node's decoder writes it.
fn read_file_utf8(path: &str) -> Result<String, ErrnoException> {
    use std::io::Read;
    let mut file =
        std::fs::File::open(path).map_err(|error| ErrnoException::from_io(&error, "open", path))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| ErrnoException::from_io_syscall(&error, "read"))?;
    Ok(match String::from_utf8(bytes) {
        Ok(text) => text,
        Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
    })
}

pub struct FileSettingsStorage {
    global_settings_path: String,
    project_settings_path: String,
}

impl FileSettingsStorage {
    pub fn new(cwd: &str, agent_dir: &str) -> Result<Self, FileUrlToPathError> {
        let resolved_cwd = resolve_path(cwd, None, &PathInputOptions::default())?;
        let resolved_agent_dir = resolve_path(agent_dir, None, &PathInputOptions::default())?;
        Ok(Self {
            global_settings_path: native::join(&[&resolved_agent_dir, "settings.json"]),
            project_settings_path: native::join(&[&resolved_cwd, CONFIG_DIR_NAME, "settings.json"]),
        })
    }
}

impl SettingsStorage for FileSettingsStorage {
    fn with_lock(
        &self,
        scope: SettingsScope,
        f: &mut WithLockFn<'_>,
    ) -> Result<(), SettingsLoadError> {
        let path = match scope {
            SettingsScope::Global => &self.global_settings_path,
            SettingsScope::Project => &self.project_settings_path,
        };

        let file_exists = Path::new(path).exists();
        let current = if file_exists {
            Some(read_file_utf8(path)?)
        } else {
            None
        };
        let next = f(current.as_deref());
        assert!(
            next.is_none(),
            "writing settings files is not ported (settings_manager.rs, task ca-skills-context)"
        );
        Ok(())
    }
}

#[derive(Default)]
pub struct InMemorySettingsStorage {
    global: Mutex<Option<String>>,
    project: Mutex<Option<String>>,
}

impl InMemorySettingsStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

impl SettingsStorage for InMemorySettingsStorage {
    fn with_lock(
        &self,
        scope: SettingsScope,
        f: &mut WithLockFn<'_>,
    ) -> Result<(), SettingsLoadError> {
        let slot = match scope {
            SettingsScope::Global => &self.global,
            SettingsScope::Project => &self.project,
        };
        let current = slot.lock().clone();
        if let Some(next) = f(current.as_deref()) {
            *slot.lock() = Some(next);
        }
        Ok(())
    }
}

/// `String(value)` for the JSON values a settings file can hold.
fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(value) => value.to_string(),
        Value::Number(number) => pi_js::number_to_string(number.as_f64().unwrap_or(f64::NAN)),
        Value::String(text) => text.clone(),
        Value::Array(_) | Value::Object(_) => "[object Object]".to_owned(),
    }
}

/// The members `{ ...value }` copies from a JSON value: an object's members, an array's entries under their indexes.
fn spread_object(value: Option<&Value>) -> Map<String, Value> {
    match value {
        Some(Value::Object(members)) => members.clone(),
        Some(Value::Array(items)) => items
            .iter()
            .enumerate()
            .map(|(index, item)| (index.to_string(), item.clone()))
            .collect(),
        _ => Map::new(),
    }
}

/// `[...(value ?? [])]` for a list of strings.
fn spread_strings(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_owned))
            .collect(),
        Some(Value::String(text)) => text.chars().map(String::from).collect(),
        _ => Vec::new(),
    }
}

pub struct SettingsManager {
    storage: Box<dyn SettingsStorage>,
    global_settings: Settings,
    project_settings: Settings,
    settings: Settings,
    project_trusted: bool,
    errors: Vec<SettingsError>,
    settings_paths: SettingsPaths,
}

impl SettingsManager {
    fn new(
        storage: Box<dyn SettingsStorage>,
        initial_global: Settings,
        initial_project: Settings,
        initial_errors: Vec<SettingsError>,
        project_trusted: bool,
        settings_paths: SettingsPaths,
    ) -> Self {
        let settings = deep_merge_settings(&initial_global, &initial_project);
        Self {
            storage,
            global_settings: initial_global,
            project_settings: initial_project,
            settings,
            project_trusted,
            errors: initial_errors,
            settings_paths,
        }
    }

    /// Create a SettingsManager that loads from files. `agent_dir` defaults to `getAgentDir()`.
    pub fn create(
        cwd: &str,
        agent_dir: Option<&str>,
        options: SettingsManagerCreateOptions,
    ) -> Result<Self, FileUrlToPathError> {
        let agent_dir = match agent_dir {
            Some(agent_dir) => agent_dir.to_owned(),
            None => get_agent_dir()?,
        };
        let resolved_cwd = resolve_path(cwd, None, &PathInputOptions::default())?;
        let resolved_agent_dir = resolve_path(&agent_dir, None, &PathInputOptions::default())?;
        let storage = FileSettingsStorage::new(&resolved_cwd, &resolved_agent_dir)?;
        Ok(Self::from_storage_with_paths(
            Box::new(storage),
            options,
            SettingsPaths {
                global: Some(native::join(&[&resolved_agent_dir, "settings.json"])),
                project: Some(native::join(&[
                    &resolved_cwd,
                    CONFIG_DIR_NAME,
                    "settings.json",
                ])),
            },
        ))
    }

    /// Create a SettingsManager from an arbitrary storage backend
    pub fn from_storage(
        storage: Box<dyn SettingsStorage>,
        options: SettingsManagerCreateOptions,
    ) -> Self {
        Self::from_storage_with_paths(storage, options, SettingsPaths::default())
    }

    /// Create a manager while retaining optional file paths for reported storage errors.
    fn from_storage_with_paths(
        storage: Box<dyn SettingsStorage>,
        options: SettingsManagerCreateOptions,
        settings_paths: SettingsPaths,
    ) -> Self {
        let project_trusted = options.project_trusted.unwrap_or(true);
        let global_load = Self::try_load_from_storage(&*storage, SettingsScope::Global, true);
        let project_load =
            Self::try_load_from_storage(&*storage, SettingsScope::Project, project_trusted);
        let mut initial_errors = Vec::new();
        let global_settings = global_load.unwrap_or_else(|error| {
            initial_errors.push(to_settings_error(
                SettingsScope::Global,
                error,
                settings_paths.global.as_ref(),
            ));
            Settings::new()
        });
        let project_settings = project_load.unwrap_or_else(|error| {
            initial_errors.push(to_settings_error(
                SettingsScope::Project,
                error,
                settings_paths.project.as_ref(),
            ));
            Settings::new()
        });

        Self::new(
            storage,
            global_settings,
            project_settings,
            initial_errors,
            project_trusted,
            settings_paths,
        )
    }

    /// Create an in-memory SettingsManager (no file I/O)
    pub fn in_memory(settings: Settings, options: SettingsManagerCreateOptions) -> Self {
        let storage = InMemorySettingsStorage::new();
        let initial_settings = Self::migrate_settings(settings);
        let text = pi_js::stringify_pretty(&Value::Object(initial_settings), 2);
        storage
            .with_lock(SettingsScope::Global, &mut |_| Some(text.clone()))
            .expect("in-memory settings storage does not fail");
        Self::from_storage(Box::new(storage), options)
    }

    fn load_from_storage(
        storage: &dyn SettingsStorage,
        scope: SettingsScope,
        project_trusted: bool,
    ) -> Result<Settings, SettingsLoadError> {
        if scope == SettingsScope::Project && !project_trusted {
            return Ok(Settings::new());
        }

        let mut content: Option<String> = None;
        storage.with_lock(scope, &mut |current| {
            content = current.map(str::to_owned);
            None
        })?;

        let Some(content) = content.filter(|content| !content.is_empty()) else {
            return Ok(Settings::new());
        };
        let settings = pi_js::json_parse(strip_bom(&content))?;
        Ok(Self::migrate_settings(Self::settings_object(settings)?))
    }

    /// The object `migrateSettings` works on: its first `"queueMode" in settings` throws for a primitive, and an
    /// array reads as an object keyed by its indexes.
    fn settings_object(settings: Value) -> Result<Settings, SettingsLoadError> {
        match settings {
            Value::Object(settings) => Ok(settings),
            Value::Array(_) => Ok(spread_object(Some(&settings))),
            primitive => Err(SettingsLoadError::Type(format!(
                "Cannot use 'in' operator to search for 'queueMode' in {}",
                js_string(&primitive)
            ))),
        }
    }

    fn try_load_from_storage(
        storage: &dyn SettingsStorage,
        scope: SettingsScope,
        project_trusted: bool,
    ) -> Result<Settings, SettingsLoadError> {
        Self::load_from_storage(storage, scope, project_trusted)
    }

    /// Migrate old settings format to new format
    fn migrate_settings(mut settings: Settings) -> Settings {
        // Migrate queueMode -> steeringMode
        if settings.contains_key("queueMode") && !settings.contains_key("steeringMode") {
            let queue_mode = settings.shift_remove("queueMode").unwrap_or(Value::Null);
            settings.insert("steeringMode".to_owned(), queue_mode);
        }

        // Migrate legacy websockets boolean -> transport enum
        if !settings.contains_key("transport")
            && let Some(Value::Bool(websockets)) = settings.get("websockets")
        {
            let transport = if *websockets { "websocket" } else { "sse" };
            settings.insert("transport".to_owned(), Value::from(transport));
            settings.shift_remove("websockets");
        }

        // Migrate showCacheMissNotices -> notices.*; keys already set in notices win
        if let Some(Value::Bool(shown)) = settings.get("showCacheMissNotices") {
            let shown = *shown;
            let mut notices = Map::new();
            for key in [
                "cacheMisses",
                "cacheWarming",
                "compactionCosts",
                "reasoningDrops",
            ] {
                notices.insert(key.to_owned(), Value::Bool(shown));
            }
            notices.extend(spread_object(settings.get("notices")));
            settings.insert("notices".to_owned(), Value::Object(notices));
        }
        settings.shift_remove("showCacheMissNotices");

        // Migrate old skills object format to new array format
        if let Some(Value::Object(skills_settings)) = settings.get("skills") {
            let skills_settings = skills_settings.clone();
            if let Some(enable_skill_commands) = skills_settings.get("enableSkillCommands")
                && !settings.contains_key("enableSkillCommands")
            {
                settings.insert(
                    "enableSkillCommands".to_owned(),
                    enable_skill_commands.clone(),
                );
            }
            match skills_settings.get("customDirectories") {
                Some(Value::Array(custom_directories)) if !custom_directories.is_empty() => {
                    settings.insert(
                        "skills".to_owned(),
                        Value::Array(custom_directories.clone()),
                    );
                }
                _ => {
                    settings.shift_remove("skills");
                }
            }
        }

        // Migrate retry.maxDelayMs -> retry.provider.maxRetryDelayMs
        if let Some(Value::Object(retry_settings)) = settings.get_mut("retry") {
            let provider_settings = match retry_settings.get("provider") {
                Some(provider @ (Value::Object(_) | Value::Array(_))) => {
                    Some(spread_object(Some(provider)))
                }
                _ => None,
            };
            if let Some(max_delay_ms @ Value::Number(_)) = retry_settings.get("maxDelayMs").cloned()
                && provider_settings
                    .as_ref()
                    .and_then(|provider| provider.get("maxRetryDelayMs"))
                    .is_none_or(Value::is_null)
            {
                let mut provider = provider_settings.unwrap_or_default();
                provider.insert("maxRetryDelayMs".to_owned(), max_delay_ms);
                retry_settings.insert("provider".to_owned(), Value::Object(provider));
            }
            retry_settings.shift_remove("maxDelayMs");
        }

        settings
    }

    /// A copy of the effective settings: global and project settings merged, with overrides.
    pub fn get_settings(&self) -> Settings {
        self.settings.clone()
    }

    pub fn get_global_settings(&self) -> Settings {
        self.global_settings.clone()
    }

    pub fn get_project_settings(&self) -> Settings {
        self.project_settings.clone()
    }

    pub fn is_project_trusted(&self) -> bool {
        self.project_trusted
    }

    pub fn set_project_trusted(&mut self, trusted: bool) {
        if self.project_trusted == trusted {
            return;
        }

        self.project_trusted = trusted;

        if !trusted {
            self.project_settings = Settings::new();
            self.settings = deep_merge_settings(&self.global_settings, &self.project_settings);
            return;
        }

        match Self::try_load_from_storage(&*self.storage, SettingsScope::Project, trusted) {
            Ok(settings) => self.project_settings = settings,
            Err(error) => {
                self.project_settings = Settings::new();
                self.record_error(SettingsScope::Project, error);
            }
        }
        self.settings = deep_merge_settings(&self.global_settings, &self.project_settings);
    }

    pub async fn reload(&mut self) {
        match Self::try_load_from_storage(&*self.storage, SettingsScope::Global, true) {
            Ok(settings) => self.global_settings = settings,
            Err(error) => self.record_error(SettingsScope::Global, error),
        }

        match Self::try_load_from_storage(
            &*self.storage,
            SettingsScope::Project,
            self.project_trusted,
        ) {
            Ok(settings) => self.project_settings = settings,
            Err(error) => self.record_error(SettingsScope::Project, error),
        }

        self.settings = deep_merge_settings(&self.global_settings, &self.project_settings);
    }

    /// Apply additional overrides on top of current settings
    pub fn apply_overrides(&mut self, overrides: &Settings) {
        self.settings = deep_merge_settings(&self.settings, overrides);
    }

    fn record_error(&mut self, scope: SettingsScope, error: SettingsLoadError) {
        let path = self.settings_paths.get(scope).cloned();
        self.errors
            .push(to_settings_error(scope, error, path.as_ref()));
    }

    pub fn drain_errors(&mut self) -> Vec<SettingsError> {
        std::mem::take(&mut self.errors)
    }

    pub fn get_default_model(&self) -> Option<String> {
        self.settings
            .get("defaultModel")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    pub fn get_theme_setting(&self) -> Option<String> {
        self.settings
            .get("theme")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    pub fn get_theme(&self) -> Option<String> {
        self.get_theme_setting()
            .filter(|theme| !theme.contains('/'))
    }

    pub fn get_default_project_trust(&self) -> DefaultProjectTrust {
        match self
            .global_settings
            .get("defaultProjectTrust")
            .and_then(Value::as_str)
        {
            Some("always") => DefaultProjectTrust::Always,
            Some("never") => DefaultProjectTrust::Never,
            _ => SETTINGS_DEFAULTS.default_project_trust,
        }
    }

    pub fn get_packages(&self) -> Vec<PackageSource> {
        match self.settings.get("packages") {
            Some(Value::Array(packages)) => packages.clone(),
            Some(Value::String(text)) => text.chars().map(|c| Value::from(c.to_string())).collect(),
            _ => Vec::new(),
        }
    }

    pub fn get_extension_paths(&self) -> Vec<String> {
        spread_strings(self.settings.get("extensions"))
    }

    pub fn get_skill_paths(&self) -> Vec<String> {
        spread_strings(self.settings.get("skills"))
    }

    /// The resolved `defaultTools` selection, or `None` when no settings layer sets it.
    pub fn get_default_tools(&self) -> Option<Vec<String>> {
        let tools = self.settings.get("defaultTools")?;
        let entries: Vec<String> = match tools {
            Value::Array(tools) => tools
                .iter()
                .filter_map(|tool| tool.as_str().map(str::to_owned))
                .collect(),
            _ => Vec::new(),
        };
        Some(resolve_default_tools(&entries))
    }

    /// Which transcript notices to show, with defaults filled in.
    pub fn get_notices(&self) -> Map<String, Value> {
        let mut notices: Map<String, Value> = SETTINGS_DEFAULTS
            .notices
            .iter()
            .map(|(key, shown)| ((*key).to_owned(), Value::Bool(*shown)))
            .collect();
        notices.extend(spread_object(self.settings.get("notices")));
        notices
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn object(value: Value) -> Settings {
        match value {
            Value::Object(map) => map,
            _ => unreachable!(),
        }
    }

    #[test]
    fn migrates_legacy_fields() {
        let migrated = SettingsManager::migrate_settings(object(json!({
            "queueMode": "all",
            "websockets": true,
            "skills": { "enableSkillCommands": false, "customDirectories": ["/skills"] },
            "retry": { "maxDelayMs": 5000 },
        })));
        assert_eq!(
            Value::Object(migrated),
            json!({
                "skills": ["/skills"],
                "retry": { "provider": { "maxRetryDelayMs": 5000 } },
                "steeringMode": "all",
                "transport": "websocket",
                "enableSkillCommands": false,
            })
        );
    }

    #[test]
    fn reports_a_primitive_settings_file_as_a_type_error() {
        assert_eq!(
            SettingsManager::settings_object(json!(null)),
            Err(SettingsLoadError::Type(
                "Cannot use 'in' operator to search for 'queueMode' in null".to_owned()
            ))
        );
    }

    #[test]
    fn reads_skill_paths_from_the_merged_settings() {
        let manager = SettingsManager::in_memory(
            object(json!({ "skills": ["~/skills", "./local"] })),
            SettingsManagerCreateOptions::default(),
        );
        assert_eq!(manager.get_skill_paths(), ["~/skills", "./local"]);
    }
}
