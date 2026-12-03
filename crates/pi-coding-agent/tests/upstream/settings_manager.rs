//! Port of packages/coding-agent/test/settings-manager.test.ts at upstream 0b251093e.
//!
//! Partly ported: the cases that read settings (loading, migration, merging, project trust, reload and load errors).
//! The cases that write settings or read through a getter other than the ported ones are out of scope
//! (tasks.toml, ca-skills-context); each has a skip line below. The Rust-only `settings_lock` cases at the end check
//! the settings.json lock against upstream run by the oracle; no upstream case covers it.
//!
//! Upstream's tests share `<process.cwd()>/test-settings-tmp`; each Rust test has a temp dir of its own, so they run
//! in parallel.

use std::fs;

use pi_coding_agent::core::settings_defaults::SETTINGS_DEFAULTS;
use pi_coding_agent::core::settings_manager::{
    DefaultProjectTrust, PackageSource, Settings, SettingsManager, SettingsManagerCreateOptions,
    SettingsScope,
};
use serde_json::{Map, Value, json};

fn join(dir: &str, name: &str) -> String {
    format!("{dir}/{name}")
}

fn write(path: &str, content: &Value) {
    fs::write(path, pi_js::stringify(content)).unwrap();
}

fn object(value: Value) -> Settings {
    match value {
        Value::Object(map) => map,
        other => panic!("not an object: {other}"),
    }
}

fn notice_defaults() -> Map<String, Value> {
    SETTINGS_DEFAULTS
        .notices
        .iter()
        .map(|(key, shown)| ((*key).to_owned(), Value::Bool(*shown)))
        .collect()
}

mod settingsmanager {
    use super::*;

    /// `beforeEach`: fresh `agent` and `project/.pi` directories.
    pub(super) struct Fixture {
        _dir: tempfile::TempDir,
        pub agent_dir: String,
        pub project_dir: String,
    }

    pub(super) fn setup() -> Fixture {
        let dir = tempfile::Builder::new()
            .prefix("test-settings-tmp")
            .tempdir()
            .unwrap();
        let test_dir = dir.path().to_str().unwrap().to_owned();
        let agent_dir = join(&test_dir, "agent");
        let project_dir = join(&test_dir, "project");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::create_dir_all(join(&project_dir, ".pi")).unwrap();
        Fixture {
            _dir: dir,
            agent_dir,
            project_dir,
        }
    }

    impl Fixture {
        pub fn global_settings_path(&self) -> String {
            join(&self.agent_dir, "settings.json")
        }

        pub fn project_settings_path(&self) -> String {
            join(&join(&self.project_dir, ".pi"), "settings.json")
        }

        pub fn create(&self) -> SettingsManager {
            self.create_with(SettingsManagerCreateOptions::default())
        }

        pub fn create_with(&self, options: SettingsManagerCreateOptions) -> SettingsManager {
            SettingsManager::create(&self.project_dir, Some(&self.agent_dir), options).unwrap()
        }
    }

    fn untrusted() -> SettingsManagerCreateOptions {
        SettingsManagerCreateOptions {
            project_trusted: Some(false),
        }
    }

    mod preserves_externally_added_settings {
        // skip: should preserve enabledModels when changing thinking level: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
        // skip: should preserve custom settings when changing theme: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
        // skip: should let in-memory changes override file changes for same key: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
    }

    mod deviceid {
        // skip: creates one global device ID and reuses it in later processes: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
    }

    mod packages_migration {
        use super::*;

        #[test]
        fn should_keep_local_only_extensions_in_extensions_array() {
            let f = setup();
            write(
                &f.global_settings_path(),
                &json!({ "extensions": ["/local/ext.ts", "./relative/ext.ts"] }),
            );

            let manager = f.create();

            assert_eq!(manager.get_packages().unwrap(), Vec::<PackageSource>::new());
            assert_eq!(
                manager.get_extension_paths().unwrap(),
                ["/local/ext.ts", "./relative/ext.ts"]
            );
        }

        #[test]
        fn should_handle_packages_with_filtering_objects() {
            let f = setup();
            write(
                &f.global_settings_path(),
                &json!({
                    "packages": [
                        "npm:simple-pkg",
                        {
                            "source": "npm:shitty-extensions",
                            "extensions": ["extensions/oracle.ts"],
                            "skills": [],
                        },
                    ],
                }),
            );

            let manager = f.create();

            let packages = manager.get_packages().unwrap();
            assert_eq!(packages.len(), 2);
            assert_eq!(*packages[0], "npm:simple-pkg");
            assert_eq!(
                *packages[1],
                json!({
                    "source": "npm:shitty-extensions",
                    "extensions": ["extensions/oracle.ts"],
                    "skills": [],
                })
            );
        }
    }

    mod notices {
        use super::*;

        #[test]
        fn fills_in_defaults_for_unset_notices() {
            let manager = SettingsManager::in_memory(
                object(json!({ "notices": { "cacheMisses": true } })),
                SettingsManagerCreateOptions::default(),
            )
            .unwrap();

            let mut expected = notice_defaults();
            expected.insert("cacheMisses".to_owned(), Value::Bool(true));
            assert_eq!(manager.get_notices().into_inner(), expected);
        }

        // skip: migrates showCacheMissNotices to every notice and drops it on save: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
        // skip: writes only the toggled notice to global settings: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes

        #[test]
        fn keeps_notices_already_set_over_the_legacy_setting() {
            let f = setup();
            write(
                &f.global_settings_path(),
                &json!({ "showCacheMissNotices": true, "notices": { "cacheWarming": false } }),
            );

            let manager = f.create();

            assert_eq!(
                Value::Object(manager.get_notices().into_inner()),
                json!({
                    "cacheMisses": true,
                    "cacheWarming": false,
                    "compactionCosts": true,
                    "reasoningDrops": true,
                })
            );
        }
    }

    mod reload {
        use super::*;

        #[tokio::test]
        async fn should_reload_global_settings_from_disk() {
            let f = setup();
            let settings_path = f.global_settings_path();
            write(
                &settings_path,
                &json!({ "theme": "dark", "extensions": ["/before.ts"] }),
            );

            let mut manager = f.create();

            write(
                &settings_path,
                &json!({
                    "theme": "light",
                    "extensions": ["/after.ts"],
                    "defaultModel": "claude-sonnet",
                }),
            );

            manager.reload().await.unwrap();

            assert_eq!(manager.get_theme().as_deref(), Some("light"));
            assert_eq!(manager.get_extension_paths().unwrap(), ["/after.ts"]);
            assert_eq!(
                manager.get_default_model().as_deref(),
                Some("claude-sonnet")
            );
        }

        #[tokio::test]
        async fn should_keep_previous_settings_and_report_the_file_path_when_the_file_is_invalid() {
            let f = setup();
            let settings_path = f.global_settings_path();
            write(&settings_path, &json!({ "theme": "dark" }));

            let mut manager = f.create();

            fs::write(&settings_path, "{ invalid json").unwrap();
            manager.reload().await.unwrap();

            assert_eq!(manager.get_theme().as_deref(), Some("dark"));
            let errors = manager.drain_errors();
            assert_eq!(errors.len(), 1);
            assert_eq!(errors[0].scope, SettingsScope::Global);
            assert_eq!(errors[0].path.as_deref(), Some(settings_path.as_str()));
        }
    }

    mod theme_setting {
        // skip: stores slash-separated automatic theme settings separately from fixed theme names: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
    }

    mod error_tracking {
        use super::*;

        #[test]
        fn should_collect_and_clear_load_errors_via_drainerrors() {
            let f = setup();
            let global_settings_path = f.global_settings_path();
            let project_settings_path = f.project_settings_path();
            fs::write(&global_settings_path, "{ invalid global json").unwrap();
            fs::write(&project_settings_path, "{ invalid project json").unwrap();

            let mut manager = f.create();
            let errors = manager.drain_errors();

            assert_eq!(errors.len(), 2);
            assert_eq!(errors[0].scope, SettingsScope::Global);
            assert_eq!(
                errors[0].path.as_deref(),
                Some(global_settings_path.as_str())
            );
            assert_eq!(errors[1].scope, SettingsScope::Project);
            assert_eq!(
                errors[1].path.as_deref(),
                Some(project_settings_path.as_str())
            );
            assert_eq!(manager.drain_errors(), []);
        }
    }

    mod project_trust {
        use super::*;

        #[test]
        fn should_skip_project_settings_when_project_is_not_trusted() {
            let f = setup();
            write(&f.global_settings_path(), &json!({ "theme": "global" }));
            write(&f.project_settings_path(), &json!({ "theme": "project" }));

            let manager = f.create_with(untrusted());

            assert!(!manager.is_project_trusted());
            assert_eq!(manager.get_theme().as_deref(), Some("global"));
            assert_eq!(manager.get_project_settings().unwrap(), Settings::new());
        }

        #[test]
        fn should_reload_project_settings_after_trust_changes_to_true() {
            let f = setup();
            write(&f.global_settings_path(), &json!({ "theme": "global" }));
            write(&f.project_settings_path(), &json!({ "theme": "project" }));
            let mut manager = f.create_with(untrusted());

            manager.set_project_trusted(true).unwrap();

            assert!(manager.is_project_trusted());
            assert_eq!(manager.get_theme().as_deref(), Some("project"));
        }

        // skip: should fail project settings writes when project is not trusted: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes

        #[test]
        fn should_read_default_project_trust_from_global_settings_only() {
            let f = setup();
            write(
                &f.global_settings_path(),
                &json!({ "defaultProjectTrust": "always" }),
            );
            write(
                &f.project_settings_path(),
                &json!({ "defaultProjectTrust": "never" }),
            );

            let manager = f.create();

            assert_eq!(
                manager.get_default_project_trust(),
                DefaultProjectTrust::Always
            );
        }

        #[test]
        fn should_default_invalid_project_trust_settings_to_ask() {
            let f = setup();
            write(
                &f.global_settings_path(),
                &json!({ "defaultProjectTrust": "sometimes" }),
            );

            let manager = f.create();

            assert_eq!(
                manager.get_default_project_trust(),
                DefaultProjectTrust::Ask
            );
        }
    }

    mod project_settings_directory_creation {
        use super::*;

        #[test]
        fn should_not_create_pi_folder_when_only_reading_project_settings() {
            // Create agent dir with global settings, but NO .pi folder in project
            let f = setup();
            write(&f.global_settings_path(), &json!({ "theme": "dark" }));

            // Delete the .pi folder that beforeEach created
            fs::remove_dir_all(join(&f.project_dir, ".pi")).unwrap();

            // Create SettingsManager (reads both global and project settings)
            let manager = f.create();

            // .pi folder should NOT have been created just from reading
            assert!(!std::path::Path::new(&join(&f.project_dir, ".pi")).exists());

            // Settings should still be loaded from global
            assert_eq!(manager.get_theme().as_deref(), Some("dark"));
        }

        // skip: should create .pi folder when writing project settings: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
    }

    mod terminal_capability_overrides {
        // skip: maps explicit values and omits auto values: out-of-scope: getTerminalCapabilityOverrides is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
    }

    mod retry_settings {
        // skip: defaults and overrides agent retry delay cap: out-of-scope: getRetrySettings is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
    }

    mod httpidletimeoutms {
        // skip: should default to 5 minutes: out-of-scope: getHttpIdleTimeoutMs is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should use merged global and project settings: out-of-scope: getHttpIdleTimeoutMs is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should reject invalid timeout values: out-of-scope: getHttpIdleTimeoutMs is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
    }

    mod cachewarming {
        // skip: defaults to idle and ignores project settings: out-of-scope: getCacheWarmingMode is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: persists the mode globally: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
    }

    mod externaleditor {
        // skip: should resolve editor commands by precedence: out-of-scope: getExternalEditorCommand is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should fall back to platform defaults: out-of-scope: getExternalEditorCommand is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
    }

    mod tui_mode {
        // skip: defaults to fullscreen and persists regular mode: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
        // skip: falls back to fullscreen for unsupported values: out-of-scope: getTuiMode is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: does not recognize the old uiMode setting: out-of-scope: getTuiMode is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
    }

    // skip: validates and persists fullscreen settings: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes

    // #9758: wheel scrolling defaults to auto, persists line counts, and ignores invalid values.
    // skip: persists fullscreen wheel scroll lines: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes

    mod outputpad {
        // skip: should default to 1 and persist binary values: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
        // skip: should treat unsupported outputPad values as default padding: out-of-scope: getOutputPad is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
    }

    mod markdown_mermaid {
        // skip: defaults to streaming and persists rendering modes: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
        // skip: falls back to streaming for unsupported values: out-of-scope: getMermaidRenderingMode is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
    }

    mod shellcommandprefix {
        // skip: should load shellCommandPrefix from settings: out-of-scope: getShellCommandPrefix is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should return undefined when shellCommandPrefix is not set: out-of-scope: getShellCommandPrefix is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should preserve shellCommandPrefix when saving unrelated settings: out-of-scope: writes settings, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts, which never writes
    }

    mod defaulttools {
        use super::*;

        fn strings(values: &[&str]) -> Option<Vec<String>> {
            Some(values.iter().map(|value| (*value).to_owned()).collect())
        }

        fn in_memory(settings: Value) -> SettingsManager {
            SettingsManager::in_memory(object(settings), SettingsManagerCreateOptions::default())
                .unwrap()
        }

        #[test]
        fn loads_global_defaults_and_lets_project_settings_replace_them() {
            let f = setup();
            write(
                &f.global_settings_path(),
                &json!({ "defaultTools": ["read", "bash"] }),
            );

            assert_eq!(f.create().get_default_tools(), strings(&["read", "bash"]));

            write(
                &f.project_settings_path(),
                &json!({ "defaultTools": ["grep"] }),
            );

            assert_eq!(f.create().get_default_tools(), strings(&["grep"]));
        }

        #[test]
        fn preserves_an_empty_tool_list() {
            assert_eq!(
                in_memory(json!({ "defaultTools": [] })).get_default_tools(),
                strings(&[])
            );
            assert_eq!(in_memory(json!({})).get_default_tools(), None);
        }

        #[test]
        fn applies_name_and_name_to_the_default_selection() {
            assert_eq!(
                in_memory(json!({ "defaultTools": ["+codemode", "-write"] })).get_default_tools(),
                strings(&["read", "bash", "edit", "codemode"])
            );
            assert_eq!(
                in_memory(json!({ "defaultTools": ["read", "+grep", "+read"] }))
                    .get_default_tools(),
                strings(&["read", "grep"])
            );
        }

        #[test]
        fn layers_project_modifiers_on_top_of_the_global_selection() {
            let f = setup();
            write(
                &f.global_settings_path(),
                &json!({ "defaultTools": ["read", "bash", "+codemode"] }),
            );
            write(
                &f.project_settings_path(),
                &json!({ "defaultTools": ["-codemode", "+tool_search"] }),
            );

            let mut manager = f.create();
            assert_eq!(
                manager.get_default_tools(),
                strings(&["read", "bash", "tool_search"])
            );

            manager
                .apply_overrides(&object(json!({ "defaultTools": ["+codemode"] })))
                .unwrap();
            assert_eq!(
                manager.get_default_tools(),
                strings(&["read", "bash", "tool_search", "codemode"])
            );
        }

        #[test]
        fn applies_project_modifiers_to_the_built_in_defaults_without_a_global_setting() {
            let f = setup();
            write(
                &f.project_settings_path(),
                &json!({ "defaultTools": ["+codemode"] }),
            );

            assert_eq!(
                f.create().get_default_tools(),
                strings(&["read", "bash", "edit", "write", "codemode"])
            );
        }
    }

    mod getsessiondir {
        // skip: should return undefined when not set: out-of-scope: getSessionDir is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should return global sessionDir: out-of-scope: getSessionDir is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should return project sessionDir, overriding global: out-of-scope: getSessionDir is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should expand ~ in sessionDir: out-of-scope: getSessionDir is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
    }

    mod getshellpath {
        // skip: should return undefined when not set: out-of-scope: getShellPath is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should return an absolute shellPath unchanged: out-of-scope: getShellPath is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should expand ~ in shellPath: out-of-scope: getShellPath is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
        // skip: should expand a bare ~ in shellPath: out-of-scope: getShellPath is not ported, and the app calls only SettingsManager.create(cwd, agentDir).getSkillPaths() in server/src/agent.ts
    }
}

/// Rust-only cases: no upstream case covers the proper-lockfile lock `FileSettingsStorage.withLock` takes before it
/// reads a settings file. Each compares Rust with upstream's `SettingsManager.create` run by the oracle on the same
/// files, and the locks cross between the two processes as `settings.json.lock` directories.
mod settings_lock {
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant, UNIX_EPOCH};

    use pi_coding_agent::core::auth_storage::lockfile::{self, LockOptions, ReleaseSync};
    use pi_coding_agent::core::settings_manager::{SettingsError, SettingsLoadError};

    use super::settingsmanager::{Fixture, setup};
    use super::*;

    const SETTINGS_MANAGER: &str = "packages/coding-agent/src/core/settings-manager.ts";

    fn no_realpath() -> LockOptions {
        LockOptions {
            realpath: Some(false),
            ..LockOptions::default()
        }
    }

    /// `lockfile.lockSync(path, { realpath: false })` in the oracle's Node process, which holds it until
    /// [`node_unlock`].
    fn node_lock(path: &str) {
        pi_oracle::Oracle::shared()
            .call(
                "proper-lockfile",
                "lockSync",
                &[json!(path), json!({ "realpath": false })],
            )
            .unwrap();
    }

    fn node_unlock(path: &str) {
        pi_oracle::Oracle::shared()
            .call(
                "proper-lockfile",
                "unlockSync",
                &[json!(path), json!({ "realpath": false })],
            )
            .unwrap();
    }

    /// Upstream's `SettingsManager.create(projectDir, agentDir)` in the oracle: its merged settings and the errors it
    /// recorded, as [`rust_result`] gives Rust's.
    fn node_result(f: &Fixture) -> Value {
        let manager = pi_oracle::Oracle::shared()
            .call(
                SETTINGS_MANAGER,
                "SettingsManager.create",
                &[json!(f.project_dir), json!(f.agent_dir)],
            )
            .unwrap();
        let errors: Vec<Value> = manager["errors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| {
                let error = &entry["error"];
                json!({
                    "scope": entry["scope"],
                    "path": entry["path"],
                    "name": error["name"],
                    "message": error["message"],
                    "code": error["props"]["code"],
                })
            })
            .collect();
        json!({
            "settings": manager["settings"],
            "errors": errors,
        })
    }

    fn rust_error(error: &SettingsError) -> Value {
        let SettingsLoadError::Fs(errno) = &error.error else {
            panic!("not a file system error: {:?}", error.error);
        };
        json!({
            "scope": error.scope.as_str(),
            "path": error.path,
            "name": "Error",
            "message": errno.message,
            "code": errno.code,
        })
    }

    fn rust_result(f: &Fixture) -> Value {
        let mut manager = f.create();
        let errors: Vec<Value> = manager.drain_errors().iter().map(rust_error).collect();
        json!({ "settings": manager.get_settings().unwrap(), "errors": errors })
    }

    fn write_both(f: &Fixture) {
        write(&f.global_settings_path(), &json!({ "theme": "global" }));
        write(
            &f.project_settings_path(),
            &json!({ "skills": ["project"] }),
        );
    }

    fn lock_dir(path: &str) -> String {
        format!("{path}.lock")
    }

    #[test]
    fn a_lock_held_by_node_makes_the_read_leave_out_that_file_with_upstreams_error() {
        let f = setup();
        write_both(&f);
        let global = f.global_settings_path();
        node_lock(&global);

        let started = Instant::now();
        let rust = rust_result(&f);
        let waited = started.elapsed();
        let node = node_result(&f);
        node_unlock(&global);

        assert_eq!(
            rust,
            json!({
                "settings": { "skills": ["project"] },
                "errors": [{
                    "scope": "global",
                    "path": global,
                    "name": "Error",
                    "message": "Lock file is already being held",
                    "code": "ELOCKED",
                }],
            })
        );
        assert_eq!(rust, node);
        // 10 attempts, 20 ms apart.
        assert!(
            waited >= Duration::from_millis(180),
            "gave up after {waited:?}"
        );
        assert!(!fs::exists(lock_dir(&global)).unwrap());
    }

    #[test]
    fn a_lock_held_by_rust_makes_node_leave_out_that_file() {
        let f = setup();
        write_both(&f);
        let project = f.project_settings_path();
        let release = lockfile::lock_sync(&project, no_realpath()).unwrap();

        let node = node_result(&f);
        let rust = rust_result(&f);
        release().unwrap();

        assert_eq!(
            node,
            json!({
                "settings": { "theme": "global" },
                "errors": [{
                    "scope": "project",
                    "path": project,
                    "name": "Error",
                    "message": "Lock file is already being held",
                    "code": "ELOCKED",
                }],
            })
        );
        assert_eq!(rust, node);
        assert!(!fs::exists(lock_dir(&project)).unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn an_unwritable_settings_folder_gives_upstreams_result() {
        use std::os::unix::fs::PermissionsExt;

        let f = setup();
        write_both(&f);
        let global = f.global_settings_path();
        fs::set_permissions(&f.agent_dir, fs::Permissions::from_mode(0o555)).unwrap();

        let rust = rust_result(&f);
        let node = node_result(&f);
        fs::set_permissions(&f.agent_dir, fs::Permissions::from_mode(0o755)).unwrap();

        assert_eq!(
            rust,
            json!({
                "settings": { "skills": ["project"] },
                "errors": [{
                    "scope": "global",
                    "path": global,
                    "name": "Error",
                    "message": format!("EACCES: permission denied, mkdir '{global}.lock'"),
                    "code": "EACCES",
                }],
            })
        );
        assert_eq!(rust, node);
    }

    #[test]
    fn the_lock_directory_is_gone_after_a_normal_read() {
        let f = setup();
        write_both(&f);

        let rust = rust_result(&f);

        assert_eq!(
            rust,
            json!({ "settings": { "theme": "global", "skills": ["project"] }, "errors": [] })
        );
        assert_eq!(rust, node_result(&f));
        assert!(!fs::exists(lock_dir(&f.global_settings_path())).unwrap());
        assert!(!fs::exists(lock_dir(&f.project_settings_path())).unwrap());
    }

    #[test]
    fn a_missing_settings_file_takes_no_lock() {
        let f = setup();
        // Only create directory and lock if file exists: a lock held on a missing file is not waited for.
        let global = f.global_settings_path();
        fs::create_dir(lock_dir(&global)).unwrap();
        let rust = rust_result(&f);
        assert_eq!(rust, json!({ "settings": {}, "errors": [] }));
        assert_eq!(rust, node_result(&f));
        assert!(fs::exists(lock_dir(&global)).unwrap());
    }

    #[test]
    fn the_read_waits_for_a_lock_released_during_its_retries() {
        let f = setup();
        write_both(&f);
        let global = f.global_settings_path();
        let release = lockfile::lock_sync(&global, no_realpath()).unwrap();
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(60));
            release().unwrap();
        });

        let rust = rust_result(&f);
        releaser.join().unwrap();

        assert_eq!(
            rust,
            json!({ "settings": { "theme": "global", "skills": ["project"] }, "errors": [] })
        );
    }

    #[test]
    fn a_stale_lock_is_taken_over() {
        let f = setup();
        write_both(&f);
        let global = f.global_settings_path();
        // A lock not updated for more than proper-lockfile's default 10 seconds, as a crashed process leaves it.
        let make_stale_lock = || {
            fs::create_dir(lock_dir(&global)).unwrap();
            let old = std::time::SystemTime::now() - Duration::from_secs(20);
            fs::File::open(lock_dir(&global))
                .unwrap()
                .set_modified(old)
                .unwrap();
        };

        make_stale_lock();
        let rust = rust_result(&f);
        assert!(!fs::exists(lock_dir(&global)).unwrap());
        make_stale_lock();
        let node = node_result(&f);
        assert!(!fs::exists(lock_dir(&global)).unwrap());

        assert_eq!(
            rust,
            json!({ "settings": { "theme": "global", "skills": ["project"] }, "errors": [] })
        );
        assert_eq!(rust, node);
    }

    #[test]
    fn the_read_holds_the_lock_with_the_probed_mtime_until_it_has_read() {
        let f = setup();
        write_both(&f);
        // What the stub saw of each lock: the file, `realpath`, and the milliseconds of the lock directory's mtime
        // when the read released it.
        let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
        let record = seen.clone();
        lockfile::stub_lock_sync(Some(Arc::new(move |file: &str, options: LockOptions| {
            let realpath = options.realpath;
            let release = lockfile::original_lock_sync(file, options)?;
            let file = file.to_owned();
            let record = record.clone();
            let wrapped: ReleaseSync = Box::new(move || {
                let mtime = fs::metadata(lock_dir(&file))
                    .unwrap()
                    .modified()
                    .unwrap()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis();
                record.lock().unwrap().push(json!({
                    "file": file,
                    "realpath": realpath,
                    "mtimeMs": (mtime % 1000) as u64,
                }));
                release()
            });
            Ok(wrapped)
        })));

        let rust = rust_result(&f);
        lockfile::stub_lock_sync(None);

        assert_eq!(
            rust,
            json!({ "settings": { "theme": "global", "skills": ["project"] }, "errors": [] })
        );
        // `lockSync` probes the mtime precision on every lock: it sets the mtime to the next second plus 5 ms.
        assert_eq!(
            *seen.lock().unwrap(),
            [
                json!({ "file": f.global_settings_path(), "realpath": false, "mtimeMs": 5 }),
                json!({ "file": f.project_settings_path(), "realpath": false, "mtimeMs": 5 }),
            ]
        );
    }
}
