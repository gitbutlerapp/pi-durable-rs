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
//! [`FileSettingsStorage::with_lock`] reads an existing settings file under upstream's proper-lockfile lock (the
//! `settings.json.lock` directory, auth_storage.rs's `lockfile` port, `realpath: false`), taken with
//! `acquireLockSyncWithRetry`'s 10 attempts 20 ms apart, so a pi process that writes the file under the same lock is
//! never read half way. Threads of one process that read the same file wait for each other in
//! `lockfile::sync_section` before they lock, since Node's single thread never runs two reads at once and so never
//! fails a read with ELOCKED because of its own process. It fails with [`SettingsLoadError::WriteNotPorted`] when its callback asks it to write.
//! Not ported: the other getters (`getSessionDir`, `getShellPath`, `getRetrySettings`, `getHttpIdleTimeoutMs`,
//! `getCacheWarmingMode`, `getExternalEditorCommand`, `getTuiMode`, `getTerminalCapabilityOverrides` and the rest),
//! `parseTimeoutSetting`, `getToolListError`, `CACHE_WARMING_MODES` and `DEFAULT_COMPACTION_TOKEN_SETTINGS`: the app
//! reads no other setting.
//!
//! Deviations from upstream:
//! - [`Settings`] is the JSON object of the file (settings_schema.rs). Getters that upstream types as a string return
//!   `None` for a value of another type, where upstream returns the value as it is.
//! - `[...(value ?? [])]` in `getSkillPaths`, `getExtensionPaths` and `getPackages`: an array gives its entries (the
//!   string entries, for the string lists), a string its characters, and any other value fails with the `TypeError`
//!   V8 throws ([`NotIterable`]). The other array spreads of the ported code spread values upstream has checked to be
//!   arrays, so they never throw.
//! - A settings file may nest as deep as `JSON.parse` reads (`pi_js::json_parse`). The manager holds its settings in
//!   `pi_js::DropDeep`s and copies values with `pi_js::depth::clone_value`, so no depth overflows the stack. Where
//!   upstream recurses and V8's stack runs out, Rust fails with `pi_js::StackOverflow` ("Maximum call stack size
//!   exceeded") past `pi_js::MAX_DEPTH` levels: the merge of two settings layers (`deepMergeObjects`, which fails
//!   `create`, `fromStorage`, `reload`, `setProjectTrusted` and `applyOverrides` as upstream's throw does) and the
//!   `structuredClone` of `getSettings`, `getGlobalSettings`, `getProjectSettings` and `inMemory`. Upstream's limit
//!   depends on the stack: Node 24 merges two files nested 2,000 levels and throws at 5,000.
//! - `getPackages` entries and `getNotices` are held in `pi_js::DropDeep`s, since a settings value may nest deeper
//!   than `Value`'s own drop fits on the stack.
//! - Object spreads of a settings value (`{ ...notices }`) copy the members of an object and the entries of an array
//!   under their indexes; a string value copies nothing, where JavaScript copies its characters under their indexes.
//! - A settings file whose JSON is not an object fails to load with the `TypeError` the first `in` check of
//!   `migrateSettings` throws; an array loads as an object keyed by its indexes, as JavaScript reads it.
//! - Errors are [`SettingsLoadError`]s with the message upstream's `Error` has.
//! - `reload` is async as upstream's is, though with no write queue it never waits.

use std::path::Path;

use parking_lot::Mutex;
use pi_js::depth::{clone_object, clone_value, grow};
use pi_js::{DropDeep, MAX_DEPTH, StackOverflow, drop_deep};
use serde_json::{Map, Value};

pub use super::settings_schema::{DefaultProjectTrust, PackageSource, Settings};

use super::auth_storage::{ErrnoException, lockfile};
use super::settings_defaults::SETTINGS_DEFAULTS;
use crate::config::{CONFIG_DIR_NAME, get_agent_dir};
use crate::utils::paths::{FileUrlToPathError, PathInputOptions, native, resolve_path};
use crate::utils::text::strip_bom;

/// `deepMergeObjects`, whose recursion throws `RangeError` once V8's stack runs out: here past [`MAX_DEPTH`] levels of
/// objects merged inside one another. `depth` is how deep `base` and `overrides` sit, 1 for the settings themselves.
fn deep_merge_objects(
    base: &Map<String, Value>,
    overrides: &Map<String, Value>,
    depth: usize,
) -> Result<Map<String, Value>, StackOverflow> {
    if depth > MAX_DEPTH {
        return Err(StackOverflow);
    }
    // `{ ...base }`, without copying the members the loop replaces.
    let mut result = DropDeep(
        base.iter()
            .map(|(key, value)| {
                let copy = if overrides.contains_key(key) {
                    Value::Null
                } else {
                    clone_value(value)
                };
                (key.clone(), copy)
            })
            .collect::<Map<String, Value>>(),
    );

    for (key, override_value) in overrides {
        let merged = match (base.get(key), override_value) {
            (Some(Value::Object(base_value)), Value::Object(override_value)) => {
                Value::Object(grow(|| {
                    deep_merge_objects(base_value, override_value, depth + 1)
                })?)
            }
            _ => clone_value(override_value),
        };
        if let Some(replaced) = result.insert(key.clone(), merged) {
            drop_deep(replaced);
        }
    }

    Ok(result.into_inner())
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
        return base.map(clone_value);
    };
    // Settings files are not validated; a malformed value replaces instead of throwing here.
    match (base, overrides) {
        (Some(Value::Array(base)), Value::Array(entries))
            if entries.iter().all(is_tool_modifier_value) =>
        {
            Some(Value::Array(
                base.iter().chain(entries).map(clone_value).collect(),
            ))
        }
        _ => Some(clone_value(overrides)),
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
fn deep_merge_settings(
    base: &Settings,
    overrides: &Settings,
) -> Result<DropDeep<Settings>, StackOverflow> {
    let mut merged = DropDeep(deep_merge_objects(base, overrides, 1)?);
    if let Some(default_tools) =
        merge_default_tools(base.get("defaultTools"), overrides.get("defaultTools"))
        && let Some(replaced) = merged.insert("defaultTools".to_owned(), default_tools)
    {
        drop_deep(replaced);
    }
    Ok(merged)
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

/// Why a settings file did not load: what the settings lock, `readFileSync`, `JSON.parse` or `migrateSettings` throws.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SettingsLoadError {
    #[error(transparent)]
    Fs(#[from] ErrnoException),
    #[error(transparent)]
    Syntax(#[from] pi_js::JsonSyntaxError),
    /// A `TypeError`, with its message.
    #[error("{0}")]
    Type(String),
    /// A [`SettingsStorage::with_lock`] callback of [`FileSettingsStorage`] returned content to write: writing
    /// settings files is not ported.
    #[error("writing settings files is not ported (settings_manager.rs)")]
    WriteNotPorted,
}

/// The `TypeError` V8 throws for `[...(value ?? [])]` of a value that is not iterable, such as `"skills": 5`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{expression} is not iterable")]
pub struct NotIterable {
    /// The spread expression as V8 prints it, such as `(this.settings.skills ?? [])`.
    pub expression: &'static str,
}

impl NotIterable {
    /// The error's name, as JavaScript's `error.name` gives it.
    pub fn name(&self) -> &'static str {
        "TypeError"
    }
}

/// What [`SettingsManager::create`] throws.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CreateError {
    /// `resolvePath` of `cwd` or `agentDir`.
    #[error(transparent)]
    Path(#[from] FileUrlToPathError),
    /// The merge of the global and project settings ran out of stack (see the module docs).
    #[error(transparent)]
    StackOverflow(#[from] StackOverflow),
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

    fn acquire_lock_sync_with_retry(path: &str) -> Result<lockfile::ReleaseSync, ErrnoException> {
        let max_attempts = 10;
        let delay = std::time::Duration::from_millis(20);
        let mut attempt = 1;
        loop {
            match lockfile::lock_sync(
                path,
                lockfile::LockOptions {
                    realpath: Some(false),
                    ..lockfile::LockOptions::default()
                },
            ) {
                Ok(release) => return Ok(release),
                Err(error) => {
                    if error.code.as_deref() != Some("ELOCKED") || attempt == max_attempts {
                        return Err(error);
                    }
                    // Sleep synchronously to avoid changing callers to async.
                    std::thread::sleep(delay);
                }
            }
            attempt += 1;
        }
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

        // Node runs this whole method without yielding; other threads of this process wait (`sync_section`).
        lockfile::sync_section(path, || {
            // Only create directory and lock if file exists or we need to write
            let file_exists = Path::new(path).exists();
            let release = if file_exists {
                Some(Self::acquire_lock_sync_with_retry(path)?)
            } else {
                None
            };
            let result = (|| -> Result<(), SettingsLoadError> {
                let current = if file_exists {
                    Some(read_file_utf8(path)?)
                } else {
                    None
                };
                match f(current.as_deref()) {
                    None => Ok(()),
                    Some(_) => Err(SettingsLoadError::WriteNotPorted),
                }
            })();
            // `finally`: an error releasing the lock replaces the result, as a throw in `finally` does.
            if let Some(release) = release {
                release()?;
            }
            result
        })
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

/// The members `{ ...value }` copies from a JSON value it owns: an object's members, an array's entries under their
/// indexes.
fn spread_object(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(members) => members,
        Value::Array(items) => items
            .into_iter()
            .enumerate()
            .map(|(index, item)| (index.to_string(), item))
            .collect(),
        _ => Map::new(),
    }
}

/// `[...(value ?? [])]` for a list of strings, with `expression` the spread as V8 prints it in its `TypeError`.
fn spread_strings(
    value: Option<&Value>,
    expression: &'static str,
) -> Result<Vec<String>, NotIterable> {
    match value {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => Ok(items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_owned))
            .collect()),
        Some(Value::String(text)) => Ok(text.chars().map(String::from).collect()),
        Some(_) => Err(NotIterable { expression }),
    }
}

/// `structuredClone(settings)`, which throws `RangeError` for settings nested deeper than V8's stack holds: here
/// more than [`MAX_DEPTH`] levels, the settings object included.
fn structured_clone(settings: &Settings) -> Result<Settings, StackOverflow> {
    if pi_js::depth::DeepJson::deeper_than(settings, MAX_DEPTH) {
        return Err(StackOverflow);
    }
    Ok(clone_object(settings))
}

pub struct SettingsManager {
    storage: Box<dyn SettingsStorage>,
    global_settings: DropDeep<Settings>,
    project_settings: DropDeep<Settings>,
    settings: DropDeep<Settings>,
    project_trusted: bool,
    errors: Vec<SettingsError>,
    settings_paths: SettingsPaths,
}

impl SettingsManager {
    fn new(
        storage: Box<dyn SettingsStorage>,
        initial_global: DropDeep<Settings>,
        initial_project: DropDeep<Settings>,
        initial_errors: Vec<SettingsError>,
        project_trusted: bool,
        settings_paths: SettingsPaths,
    ) -> Result<Self, StackOverflow> {
        let settings = deep_merge_settings(&initial_global, &initial_project)?;
        Ok(Self {
            storage,
            global_settings: initial_global,
            project_settings: initial_project,
            settings,
            project_trusted,
            errors: initial_errors,
            settings_paths,
        })
    }

    /// Create a SettingsManager that loads from files. `agent_dir` defaults to `getAgentDir()`.
    pub fn create(
        cwd: &str,
        agent_dir: Option<&str>,
        options: SettingsManagerCreateOptions,
    ) -> Result<Self, CreateError> {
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
        )?)
    }

    /// Create a SettingsManager from an arbitrary storage backend
    pub fn from_storage(
        storage: Box<dyn SettingsStorage>,
        options: SettingsManagerCreateOptions,
    ) -> Result<Self, StackOverflow> {
        Self::from_storage_with_paths(storage, options, SettingsPaths::default())
    }

    /// Create a manager while retaining optional file paths for reported storage errors.
    fn from_storage_with_paths(
        storage: Box<dyn SettingsStorage>,
        options: SettingsManagerCreateOptions,
        settings_paths: SettingsPaths,
    ) -> Result<Self, StackOverflow> {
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
            DropDeep::default()
        });
        let project_settings = project_load.unwrap_or_else(|error| {
            initial_errors.push(to_settings_error(
                SettingsScope::Project,
                error,
                settings_paths.project.as_ref(),
            ));
            DropDeep::default()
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
    pub fn in_memory(
        settings: Settings,
        options: SettingsManagerCreateOptions,
    ) -> Result<Self, StackOverflow> {
        let settings = DropDeep(settings);
        let mut initial_settings = DropDeep(structured_clone(&settings)?);
        Self::migrate_settings(&mut initial_settings);
        let storage = InMemorySettingsStorage::new();
        let text = pi_js::stringify_pretty(&Value::Object(initial_settings.into_inner()), 2);
        storage
            .with_lock(SettingsScope::Global, &mut |_| Some(text.clone()))
            .expect("in-memory settings storage does not fail");
        Self::from_storage(Box::new(storage), options)
    }

    fn load_from_storage(
        storage: &dyn SettingsStorage,
        scope: SettingsScope,
        project_trusted: bool,
    ) -> Result<DropDeep<Settings>, SettingsLoadError> {
        if scope == SettingsScope::Project && !project_trusted {
            return Ok(DropDeep::default());
        }

        let mut content: Option<String> = None;
        storage.with_lock(scope, &mut |current| {
            content = current.map(str::to_owned);
            None
        })?;

        let Some(content) = content.filter(|content| !content.is_empty()) else {
            return Ok(DropDeep::default());
        };
        let settings = DropDeep(pi_js::json_parse(strip_bom(&content))?);
        let mut settings = DropDeep(Self::settings_object(settings.into_inner())?);
        Self::migrate_settings(&mut settings);
        Ok(settings)
    }

    /// The object `migrateSettings` works on: its first `"queueMode" in settings` throws for a primitive, and an
    /// array reads as an object keyed by its indexes.
    fn settings_object(settings: Value) -> Result<Settings, SettingsLoadError> {
        match settings {
            settings @ (Value::Object(_) | Value::Array(_)) => Ok(spread_object(settings)),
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
    ) -> Result<DropDeep<Settings>, SettingsLoadError> {
        Self::load_from_storage(storage, scope, project_trusted)
    }

    /// Migrate old settings format to new format. Values it removes or replaces are dropped with `drop_deep`, since
    /// any of them may nest deeply.
    fn migrate_settings(settings: &mut Settings) {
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
            let mut notices = DropDeep(Map::new());
            for key in [
                "cacheMisses",
                "cacheWarming",
                "compactionCosts",
                "reasoningDrops",
            ] {
                notices.insert(key.to_owned(), Value::Bool(shown));
            }
            // `notices` keeps its place: the old value is taken out and the new one written over it.
            if let Some(old) = settings.get_mut("notices").map(std::mem::take) {
                for (key, value) in spread_object(old) {
                    if let Some(replaced) = notices.insert(key, value) {
                        drop_deep(replaced);
                    }
                }
            }
            settings.insert("notices".to_owned(), Value::Object(notices.into_inner()));
        }
        if let Some(removed) = settings.shift_remove("showCacheMissNotices") {
            drop_deep(removed);
        }

        // Migrate old skills object format to new array format
        if let Some(skills @ Value::Object(_)) = settings.get_mut("skills") {
            let Value::Object(skills_settings) = std::mem::take(skills) else {
                unreachable!("matched an object above");
            };
            let mut skills_settings = DropDeep(skills_settings);
            if let Some(enable_skill_commands) = skills_settings.get("enableSkillCommands")
                && !settings.contains_key("enableSkillCommands")
            {
                settings.insert(
                    "enableSkillCommands".to_owned(),
                    clone_value(enable_skill_commands),
                );
            }
            match skills_settings.shift_remove("customDirectories") {
                Some(custom_directories @ Value::Array(_))
                    if custom_directories
                        .as_array()
                        .is_some_and(|directories| !directories.is_empty()) =>
                {
                    settings.insert("skills".to_owned(), custom_directories);
                }
                other => {
                    if let Some(other) = other {
                        drop_deep(other);
                    }
                    settings.shift_remove("skills");
                }
            }
        }

        // Migrate retry.maxDelayMs -> retry.provider.maxRetryDelayMs
        if let Some(Value::Object(retry_settings)) = settings.get_mut("retry") {
            if let Some(Value::Number(max_delay_ms)) = retry_settings.get("maxDelayMs") {
                let max_delay_ms = Value::Number(max_delay_ms.clone());
                // `providerSettings`: the provider value when it is an object or an array.
                let provider_retry_delay_unset = match retry_settings.get("provider") {
                    Some(Value::Object(provider)) => {
                        provider.get("maxRetryDelayMs").is_none_or(Value::is_null)
                    }
                    // An array's spread has only index keys.
                    _ => true,
                };
                if provider_retry_delay_unset {
                    let mut provider = match retry_settings.get_mut("provider") {
                        Some(provider_settings @ (Value::Object(_) | Value::Array(_))) => {
                            DropDeep(spread_object(std::mem::take(provider_settings)))
                        }
                        _ => DropDeep(Map::new()),
                    };
                    provider.insert("maxRetryDelayMs".to_owned(), max_delay_ms);
                    if let Some(replaced) = retry_settings
                        .insert("provider".to_owned(), Value::Object(provider.into_inner()))
                    {
                        drop_deep(replaced);
                    }
                }
            }
            if let Some(removed) = retry_settings.shift_remove("maxDelayMs") {
                drop_deep(removed);
            }
        }
    }

    /// A copy of the effective settings: global and project settings merged, with overrides.
    pub fn get_settings(&self) -> Result<Settings, StackOverflow> {
        structured_clone(&self.settings)
    }

    pub fn get_global_settings(&self) -> Result<Settings, StackOverflow> {
        structured_clone(&self.global_settings)
    }

    pub fn get_project_settings(&self) -> Result<Settings, StackOverflow> {
        structured_clone(&self.project_settings)
    }

    pub fn is_project_trusted(&self) -> bool {
        self.project_trusted
    }

    /// Fails as upstream's throws when the merge runs out of stack, after the trust and the project settings have
    /// changed and before the effective settings do.
    pub fn set_project_trusted(&mut self, trusted: bool) -> Result<(), StackOverflow> {
        if self.project_trusted == trusted {
            return Ok(());
        }

        self.project_trusted = trusted;

        if !trusted {
            self.project_settings = DropDeep::default();
            self.settings = deep_merge_settings(&self.global_settings, &self.project_settings)?;
            return Ok(());
        }

        match Self::try_load_from_storage(&*self.storage, SettingsScope::Project, trusted) {
            Ok(settings) => self.project_settings = settings,
            Err(error) => {
                self.project_settings = DropDeep::default();
                self.record_error(SettingsScope::Project, error);
            }
        }
        self.settings = deep_merge_settings(&self.global_settings, &self.project_settings)?;
        Ok(())
    }

    /// Rejects as upstream's does when the merge runs out of stack, after the global and project settings have
    /// reloaded and before the effective settings change.
    pub async fn reload(&mut self) -> Result<(), StackOverflow> {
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

        self.settings = deep_merge_settings(&self.global_settings, &self.project_settings)?;
        Ok(())
    }

    /// Apply additional overrides on top of current settings. Fails, leaving the settings as they were, when the
    /// merge runs out of stack.
    pub fn apply_overrides(&mut self, overrides: &Settings) -> Result<(), StackOverflow> {
        self.settings = deep_merge_settings(&self.settings, overrides)?;
        Ok(())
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

    pub fn get_packages(&self) -> Result<Vec<PackageSource>, NotIterable> {
        match self.settings.get("packages") {
            None | Some(Value::Null) => Ok(Vec::new()),
            Some(Value::Array(packages)) => Ok(packages
                .iter()
                .map(|package| DropDeep(clone_value(package)))
                .collect()),
            Some(Value::String(text)) => Ok(text
                .chars()
                .map(|c| DropDeep(Value::from(c.to_string())))
                .collect()),
            Some(_) => Err(NotIterable {
                expression: "(this.settings.packages ?? [])",
            }),
        }
    }

    pub fn get_extension_paths(&self) -> Result<Vec<String>, NotIterable> {
        spread_strings(
            self.settings.get("extensions"),
            "(this.settings.extensions ?? [])",
        )
    }

    pub fn get_skill_paths(&self) -> Result<Vec<String>, NotIterable> {
        spread_strings(self.settings.get("skills"), "(this.settings.skills ?? [])")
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
    pub fn get_notices(&self) -> DropDeep<Map<String, Value>> {
        let mut notices = DropDeep(
            SETTINGS_DEFAULTS
                .notices
                .iter()
                .map(|(key, shown)| ((*key).to_owned(), Value::Bool(*shown)))
                .collect::<Map<String, Value>>(),
        );
        let spread = match self.settings.get("notices") {
            Some(value @ (Value::Object(_) | Value::Array(_))) => spread_object(clone_value(value)),
            _ => Map::new(),
        };
        for (key, value) in spread {
            if let Some(replaced) = notices.insert(key, value) {
                drop_deep(replaced);
            }
        }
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
        let mut migrated = object(json!({
            "queueMode": "all",
            "websockets": true,
            "skills": { "enableSkillCommands": false, "customDirectories": ["/skills"] },
            "retry": { "maxDelayMs": 5000 },
        }));
        SettingsManager::migrate_settings(&mut migrated);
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
        )
        .unwrap();
        assert_eq!(manager.get_skill_paths().unwrap(), ["~/skills", "./local"]);
    }

    /// A settings file `{"a": {"a": ... {}}}` of `levels` objects nested inside one another, the outer one included.
    fn nested_objects(levels: usize) -> String {
        format!(
            "{}{{}}{}",
            "{\"a\":".repeat(levels - 1),
            "}".repeat(levels - 1)
        )
    }

    /// `agent/settings.json` and `project/.pi/settings.json` under a temp dir, each written when given.
    struct Files {
        dir: tempfile::TempDir,
    }

    impl Files {
        fn new(global: Option<&str>, project: Option<&str>) -> Files {
            let dir = tempfile::tempdir().unwrap();
            let files = Files { dir };
            std::fs::create_dir_all(files.agent_dir()).unwrap();
            std::fs::create_dir_all(format!("{}/.pi", files.project_dir())).unwrap();
            files.write(global, project);
            files
        }

        fn write(&self, global: Option<&str>, project: Option<&str>) {
            if let Some(global) = global {
                std::fs::write(format!("{}/settings.json", self.agent_dir()), global).unwrap();
            }
            if let Some(project) = project {
                std::fs::write(format!("{}/.pi/settings.json", self.project_dir()), project)
                    .unwrap();
            }
        }

        fn agent_dir(&self) -> String {
            format!("{}/agent", self.dir.path().display())
        }

        fn project_dir(&self) -> String {
            format!("{}/project", self.dir.path().display())
        }

        fn create(&self, project_trusted: bool) -> Result<SettingsManager, CreateError> {
            SettingsManager::create(
                &self.project_dir(),
                Some(&self.agent_dir()),
                SettingsManagerCreateOptions {
                    project_trusted: Some(project_trusted),
                },
            )
        }
    }

    /// Runs `f` on a thread with a 2 MiB stack, the size of a tokio worker's.
    fn on_small_stack(f: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(f)
            .unwrap()
            .join()
            .unwrap();
    }

    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
    }

    const RANGE_ERROR: &str = "Maximum call stack size exceeded";

    /// Node 24 at the pin loads either file alone, nested 100,000 levels: `JSON.parse` reads any depth and merging
    /// with an empty layer does not recurse. Only `getSettings`'s `structuredClone` throws.
    #[test]
    fn a_settings_file_nested_100_000_levels_loads_and_drops_without_overflowing() {
        on_small_stack(|| {
            let deep = format!(
                "{{\"skills\":[\"/skills\"],\"deep\":{}}}",
                nested_objects(100_000)
            );
            for (global, project) in [(Some(deep.as_str()), None), (None, Some(deep.as_str()))] {
                let files = Files::new(global, project);
                let mut manager = files.create(true).unwrap();
                assert_eq!(manager.drain_errors(), []);
                assert_eq!(manager.get_skill_paths().unwrap(), ["/skills"]);
                assert_eq!(manager.get_settings().unwrap_err().to_string(), RANGE_ERROR);
                let scope = if global.is_some() {
                    manager.get_global_settings()
                } else {
                    manager.get_project_settings()
                };
                assert_eq!(scope.unwrap_err(), StackOverflow);
                block_on(manager.reload()).unwrap();
                manager.set_project_trusted(false).unwrap();
                manager.set_project_trusted(true).unwrap();
                assert_eq!(manager.get_skill_paths().unwrap(), ["/skills"]);
            }
        });
    }

    /// Node 24 at the pin merges two files nested 2,000 levels and throws `RangeError` from `create` at 5,000.
    #[test]
    fn merging_two_files_nested_past_the_depth_limit_fails_with_a_range_error() {
        on_small_stack(|| {
            let limit = nested_objects(MAX_DEPTH);
            let files = Files::new(Some(&limit), Some(&limit));
            let manager = files.create(true).unwrap();
            assert!(manager.get_settings().is_ok());

            let deep = nested_objects(100_000);
            for deep in [nested_objects(MAX_DEPTH + 1), deep] {
                let files = Files::new(Some(&deep), Some(&deep));
                let error = files.create(true).err().unwrap();
                assert_eq!(error, CreateError::StackOverflow(StackOverflow));
                assert_eq!(error.to_string(), RANGE_ERROR);

                // Trusting the project merges the deep project file; reloading merges both again.
                let mut manager = files.create(false).unwrap();
                assert_eq!(manager.set_project_trusted(true), Err(StackOverflow));
                assert!(manager.is_project_trusted());
                assert_eq!(block_on(manager.reload()), Err(StackOverflow));
                assert_eq!(manager.drain_errors(), []);

                let files = Files::new(Some(&deep), None);
                let mut manager = files.create(true).unwrap();
                let overrides = DropDeep(
                    SettingsManager::settings_object(pi_js::json_parse(&deep).unwrap()).unwrap(),
                );
                assert_eq!(manager.apply_overrides(&overrides), Err(StackOverflow));
                files.write(None, Some(&deep));
                assert_eq!(block_on(manager.reload()), Err(StackOverflow));
            }
        });
    }

    #[test]
    fn migrating_deeply_nested_legacy_values_drops_them_without_overflowing() {
        on_small_stack(|| {
            let deep = nested_objects(100_000);
            let text = format!(
                "{{\"queueMode\":{deep},\"showCacheMissNotices\":true,\"notices\":{{\"x\":{deep}}},\
                 \"skills\":{{\"enableSkillCommands\":{deep},\"customDirectories\":{deep}}},\
                 \"retry\":{{\"maxDelayMs\":{deep},\"provider\":{{\"a\":{deep}}}}}}}"
            );
            let files = Files::new(Some(&text), Some("{\"showCacheMissNotices\":[{\"a\":[]}]}"));
            let mut manager = files.create(true).unwrap();
            assert_eq!(manager.drain_errors(), []);
            assert!(manager.get_notices().contains_key("x"));
            assert_eq!(manager.get_skill_paths().unwrap(), Vec::<String>::new());

            let text = format!(
                "{{\"retry\":{{\"maxDelayMs\":5,\"provider\":[{deep}]}},\"packages\":[{deep}]}}"
            );
            files.write(Some(&text), Some("{}"));
            block_on(manager.reload()).unwrap();
            assert_eq!(manager.get_packages().unwrap().len(), 1);
            assert_eq!(
                manager.settings["retry"]["provider"]["maxRetryDelayMs"],
                json!(5)
            );
            assert!(manager.settings["retry"]["provider"]["0"].is_object());
        });
    }

    #[test]
    fn in_memory_settings_nested_past_the_depth_limit_fail_with_a_range_error() {
        on_small_stack(|| {
            let deep = SettingsManager::settings_object(
                pi_js::json_parse(&nested_objects(100_000)).unwrap(),
            )
            .unwrap();
            let error = SettingsManager::in_memory(deep, SettingsManagerCreateOptions::default())
                .err()
                .unwrap();
            assert_eq!(error.to_string(), RANGE_ERROR);
        });
    }

    /// The messages Node 24 at the pin gives for these files.
    #[test]
    fn spreading_a_list_setting_that_is_not_iterable_throws_a_type_error() {
        let cases = [
            (
                "{\"packages\":5}",
                "packages",
                "(this.settings.packages ?? []) is not iterable",
            ),
            (
                "{\"packages\":{}}",
                "packages",
                "(this.settings.packages ?? []) is not iterable",
            ),
            (
                "{\"skills\":5}",
                "skills",
                "(this.settings.skills ?? []) is not iterable",
            ),
            (
                "{\"skills\":true}",
                "skills",
                "(this.settings.skills ?? []) is not iterable",
            ),
            (
                "{\"extensions\":5}",
                "extensions",
                "(this.settings.extensions ?? []) is not iterable",
            ),
        ];
        for (text, field, message) in cases {
            let files = Files::new(Some(text), None);
            let manager = files.create(true).unwrap();
            let error = match field {
                "packages" => manager.get_packages().err().unwrap(),
                "skills" => manager.get_skill_paths().unwrap_err(),
                _ => manager.get_extension_paths().unwrap_err(),
            };
            assert_eq!(error.name(), "TypeError");
            assert_eq!(error.to_string(), message, "{text}");
        }

        // `null` spreads as `[]`, a string as its characters, and a skills object is migrated away.
        for (text, skills) in [
            ("{\"skills\":null}", vec![]),
            ("{\"skills\":\"ab\"}", vec!["a", "b"]),
            ("{\"skills\":{\"x\":1}}", vec![]),
        ] {
            let files = Files::new(Some(text), None);
            let manager = files.create(true).unwrap();
            assert_eq!(manager.get_skill_paths().unwrap(), skills, "{text}");
        }

        // An override is not migrated, so a skills object reaches the spread.
        let mut manager =
            SettingsManager::in_memory(Settings::new(), SettingsManagerCreateOptions::default())
                .unwrap();
        manager
            .apply_overrides(&object(json!({ "skills": { "x": 1 } })))
            .unwrap();
        assert_eq!(
            manager.get_skill_paths().unwrap_err().to_string(),
            "(this.settings.skills ?? []) is not iterable"
        );
    }

    /// Node never fails a settings read with ELOCKED because of its own process. 32 threads that each read the same
    /// two files 20 times give the 10 lock attempts of a read, 20 ms apart, every chance to run out if the threads
    /// raced each other for the lock directory.
    #[test]
    fn threads_reading_the_same_settings_files_at_once_never_fail() {
        let files = Files::new(
            Some("{\"skills\":[\"/global\"]}"),
            Some("{\"theme\":\"project\"}"),
        );
        let barrier = std::sync::Barrier::new(32);
        std::thread::scope(|scope| {
            for _ in 0..32 {
                scope.spawn(|| {
                    barrier.wait();
                    for _ in 0..20 {
                        let mut manager = files.create(true).unwrap();
                        assert_eq!(manager.drain_errors(), []);
                        assert_eq!(manager.get_skill_paths().unwrap(), ["/global"]);
                        assert_eq!(manager.get_theme_setting().as_deref(), Some("project"));
                    }
                });
            }
        });
        let global = format!("{}/settings.json.lock", files.agent_dir());
        let project = format!("{}/.pi/settings.json.lock", files.project_dir());
        assert!(!Path::new(&global).exists());
        assert!(!Path::new(&project).exists());
    }

    #[test]
    fn file_storage_refuses_to_write() {
        let files = Files::new(Some("{}"), None);
        let storage = FileSettingsStorage::new(&files.project_dir(), &files.agent_dir()).unwrap();
        let result = storage.with_lock(SettingsScope::Global, &mut |_| Some("{}".to_owned()));
        assert_eq!(result, Err(SettingsLoadError::WriteNotPorted));
        assert_eq!(
            SettingsLoadError::WriteNotPorted.to_string(),
            "writing settings files is not ported (settings_manager.rs)"
        );
        assert!(
            storage
                .with_lock(SettingsScope::Global, &mut |current| {
                    assert_eq!(current, Some("{}"));
                    None
                })
                .is_ok()
        );
    }
}
