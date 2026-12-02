//! Port of packages/coding-agent/src/config.ts at upstream 0b251093e.
//!
//! Not ported: `isBunBinary`, `isBunRuntime`, `isBundledNode`: there is no JavaScript runtime to detect.
//! Not ported: `InstallMethod`, `SelfUpdateCommand`, `SelfUpdatePackageTarget`, `detectInstallMethod`,
//! `getSelfUpdateCommand`, `getConfiguredSelfUpdateArgv`, `makeConfiguredSelfUpdateCommand`,
//! `getSelfUpdateUnavailableInstruction`, `getUpdateInstruction` and their helpers: self-update of the npm package is
//! out of scope (PLAN.md section 2, "Modules of pi-coding-agent").
//! Not ported: `findNodePackageDir`, `getPackageDir`, `getThemesDir`, `getExportTemplateDir`, `getPackageJsonPath`,
//! `getReadmePath`, `getDocsPath`, `getExamplesPath`, `getChangelogPath`, `getInteractiveAssetsDir`,
//! `getBundledInteractiveAssetPath`: assets of the npm package, which the Rust port does not ship.
//! Not ported: `setEmbeddedQuickJSWasmPath`, `getQuickJSWasmPath`, `resolveCodemodeWorkerSpecifier`,
//! `getCodemodeWorkerSpecifier`: pi-codemode embeds its VM.
//! Not ported: `InstallChange`, `detectInstallChange`: they watch the npm package's package.json.
//! Not ported: `getShareViewerUrl`: sharing is out of scope.
//!
//! Deviations from upstream:
//! - Upstream reads `name`, `version` and `piConfig` from the package.json of the running package. The Rust port
//!   has no package.json: the constants are the values packages/coding-agent/package.json has at the pin
//!   (`@earendil-works/pi-coding-agent`, `1.7.0`, `piConfig.configDir` `.pi`, no `piConfig.name`).
//! - `normalizePath` throws for an invalid file URL, so [`expand_tilde_path`], [`get_agent_dir`] and the paths under
//!   it return its [`FileUrlToPathError`].
//! - `os.homedir()` is `std::env::home_dir()`, which reads `HOME` first as Node does.

use crate::utils::paths::{
    FileUrlToPathError, PathInputOptions, homedir, native, normalize_path, paths_equal,
};

// =============================================================================
// App Config (from package.json piConfig)
// =============================================================================

pub const PACKAGE_NAME: &str = "@earendil-works/pi-coding-agent";
/// `piConfig.name`, else `"pi"`.
pub const APP_NAME: &str = "pi";
/// `APP_NAME` when `piConfig.name` is set, else `"π"`.
pub const APP_TITLE: &str = "π";
pub const CONFIG_DIR_NAME: &str = ".pi";
pub const VERSION: &str = "1.7.0";

// e.g., PI_CODING_AGENT_DIR or TAU_CODING_AGENT_DIR
/// `${APP_NAME.toUpperCase()}_CODING_AGENT_DIR`.
pub const ENV_AGENT_DIR: &str = "PI_CODING_AGENT_DIR";
/// `${APP_NAME.toUpperCase()}_CODING_AGENT_SESSION_DIR`.
pub const ENV_SESSION_DIR: &str = "PI_CODING_AGENT_SESSION_DIR";

pub fn expand_tilde_path(path: &str) -> Result<String, FileUrlToPathError> {
    normalize_path(path, &PathInputOptions::default())
}

// =============================================================================
// User Config Paths (~/.pi/agent/*)
// Read these when needed, never into a static. main() applies --agent-dir by setting
// PI_CODING_AGENT_DIR after every module has loaded, so a value cached at load silently keeps ~/.pi/agent with the
// flag, and pi mixes two profiles (for example credentials from the wrong auth.json). With the variable set before
// pi starts it works, so tests that only set the variable do not catch it.
// =============================================================================

/// Get the agent config directory (e.g., ~/.pi/agent/). `--agent-dir` sets PI_CODING_AGENT_DIR at startup, so this
/// reads both. Do not cache the result at module load (see above).
pub fn get_agent_dir() -> Result<String, FileUrlToPathError> {
    if let Some(env_dir) = std::env::var(ENV_AGENT_DIR)
        .ok()
        .filter(|dir| !dir.is_empty())
    {
        return expand_tilde_path(&env_dir);
    }
    Ok(get_home_agent_dir())
}

/// True unless `--agent-dir` or PI_CODING_AGENT_DIR moved the agent config directory away from ~/.pi/agent/
pub fn uses_default_agent_dir() -> Result<bool, FileUrlToPathError> {
    Ok(paths_equal(&get_agent_dir()?, &get_home_agent_dir()))
}

fn get_home_agent_dir() -> String {
    native::join(&[&homedir(), CONFIG_DIR_NAME, "agent"])
}

/// Get path to user's custom themes directory
pub fn get_custom_themes_dir() -> Result<String, FileUrlToPathError> {
    Ok(native::join(&[&get_agent_dir()?, "themes"]))
}

/// Get path to models.json
pub fn get_models_path() -> Result<String, FileUrlToPathError> {
    Ok(native::join(&[&get_agent_dir()?, "models.json"]))
}

/// Get path to auth.json
pub fn get_auth_path() -> Result<String, FileUrlToPathError> {
    Ok(native::join(&[&get_agent_dir()?, "auth.json"]))
}

/// Get path to settings.json
pub fn get_settings_path() -> Result<String, FileUrlToPathError> {
    Ok(native::join(&[&get_agent_dir()?, "settings.json"]))
}

/// Get path to tools directory
pub fn get_tools_dir() -> Result<String, FileUrlToPathError> {
    Ok(native::join(&[&get_agent_dir()?, "tools"]))
}

/// Get path to managed binaries directory (fd, rg)
pub fn get_bin_dir() -> Result<String, FileUrlToPathError> {
    Ok(native::join(&[&get_agent_dir()?, "bin"]))
}

/// Get path to prompt templates directory
pub fn get_prompts_dir() -> Result<String, FileUrlToPathError> {
    Ok(native::join(&[&get_agent_dir()?, "prompts"]))
}

/// Get path to sessions directory
pub fn get_sessions_dir() -> Result<String, FileUrlToPathError> {
    Ok(native::join(&[&get_agent_dir()?, "sessions"]))
}

/// Get path to debug log file
pub fn get_debug_log_path() -> Result<String, FileUrlToPathError> {
    Ok(native::join(&[
        &get_agent_dir()?,
        &format!("{APP_NAME}-debug.log"),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `getAgentDir` reads, without changing the environment that tests running in parallel share.
    fn expected_agent_dir() -> String {
        match std::env::var(ENV_AGENT_DIR) {
            Ok(dir) if !dir.is_empty() => expand_tilde_path(&dir).unwrap(),
            _ => native::join(&[&homedir(), ".pi", "agent"]),
        }
    }

    #[test]
    fn names_follow_the_package_json_at_the_pin() {
        assert_eq!(
            ENV_AGENT_DIR,
            format!("{}_CODING_AGENT_DIR", APP_NAME.to_uppercase())
        );
        assert_eq!(
            ENV_SESSION_DIR,
            format!("{}_CODING_AGENT_SESSION_DIR", APP_NAME.to_uppercase())
        );
        assert_eq!(CONFIG_DIR_NAME, ".pi");
        assert_eq!(APP_TITLE, "π");
    }

    #[test]
    fn the_agent_dir_follows_the_environment_or_the_home_directory() {
        let agent_dir = expected_agent_dir();
        assert_eq!(get_agent_dir().unwrap(), agent_dir);
        assert_eq!(
            uses_default_agent_dir().unwrap(),
            paths_equal(&agent_dir, &get_home_agent_dir())
        );
    }

    #[test]
    fn user_config_paths_are_inside_the_agent_dir() {
        let agent_dir = expected_agent_dir();
        let inside = |name: &str| native::join(&[&agent_dir, name]);
        assert_eq!(get_custom_themes_dir().unwrap(), inside("themes"));
        assert_eq!(get_models_path().unwrap(), inside("models.json"));
        assert_eq!(get_auth_path().unwrap(), inside("auth.json"));
        assert_eq!(get_settings_path().unwrap(), inside("settings.json"));
        assert_eq!(get_tools_dir().unwrap(), inside("tools"));
        assert_eq!(get_bin_dir().unwrap(), inside("bin"));
        assert_eq!(get_prompts_dir().unwrap(), inside("prompts"));
        assert_eq!(get_sessions_dir().unwrap(), inside("sessions"));
        assert_eq!(get_debug_log_path().unwrap(), inside("pi-debug.log"));
    }

    #[test]
    fn expand_tilde_path_expands_the_home_directory() {
        assert_eq!(expand_tilde_path("~").unwrap(), homedir());
        assert_eq!(
            expand_tilde_path("~/agent").unwrap(),
            native::join(&[&homedir(), "agent"])
        );
        assert_eq!(expand_tilde_path("/srv/agent").unwrap(), "/srv/agent");
    }
}
