//! Port of packages/coding-agent/src/core/resolve-config-value.ts at upstream 0b251093e.
//!
//! Resolve configuration values that may be shell commands, environment variables, or literals.
//! Used by auth_storage.rs and model-registry.ts.
//!
//! Deviations from upstream:
//! - `execSync(command)` is `/bin/sh -c command` through [`spawn_process_sync`], which is what Node runs off Windows.
//!   On Windows it is `cmd.exe /d /s /c command`, Node's default shell there.
//! - `process.platform` is [`platform`], which tests replace as upstream's tests do.
//! - `vi.spyOn(shellModule, "getShellConfig")` is [`stub_get_shell_config`]: a replacement for the shell
//!   configuration this file reads, for the calling thread only. It exists only with the `test-hooks` feature, which
//!   pi-coding-agent's own tests turn on.
//! - Where upstream throws, [`resolve_config_value_or_throw`] and [`resolve_headers_or_throw`] return a
//!   [`ResolveConfigValueError`] with upstream's message.
//! - The command cache is process wide, as upstream's module state is. It is not locked while a command runs, so
//!   two threads that resolve the same uncached command at once may both run it.

#[cfg(feature = "test-hooks")]
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::Duration;

use parking_lot::Mutex;
use pi_ai::types::ProviderEnv;

use crate::utils::child_process::{SpawnSyncOptions, StdioOption, spawn_process_sync};
use crate::utils::paths::platform;
use crate::utils::shell::{
    CommandTransport, SHELL_COMMAND_ENV_VAR, ShellConfig, ShellConfigError, get_shell_config,
};

// Cache for shell command results (persists for process lifetime)
static COMMAND_RESULT_CACHE: LazyLock<Mutex<HashMap<String, Option<String>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// `/^[A-Za-z_][A-Za-z0-9_]*$/`.
fn is_env_var_name(name: &str) -> bool {
    env_var_name_prefix_len(name) == name.len() && !name.is_empty()
}

/// The length of the match of `/^[A-Za-z_][A-Za-z0-9_]*/`, 0 for none.
fn env_var_name_prefix_len(value: &str) -> usize {
    let bytes = value.as_bytes();
    match bytes.first() {
        Some(first) if first.is_ascii_alphabetic() || *first == b'_' => {}
        _ => return 0,
    }
    1 + bytes[1..]
        .iter()
        .take_while(|byte| byte.is_ascii_alphanumeric() || **byte == b'_')
        .count()
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TemplatePart {
    Literal { value: String },
    Env { name: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ConfigValueReference {
    Command { config: String },
    Template { parts: Vec<TemplatePart> },
}

fn append_literal(parts: &mut Vec<TemplatePart>, value: &str) {
    if value.is_empty() {
        return;
    }
    if let Some(TemplatePart::Literal { value: previous }) = parts.last_mut() {
        previous.push_str(value);
        return;
    }
    parts.push(TemplatePart::Literal {
        value: value.to_owned(),
    });
}

/// Indices are byte offsets: every character the parser looks for (`$`, `{`, `}`, `!`) is ASCII, so each slice
/// starts and ends at a character boundary.
fn parse_config_value_template(config: &str) -> Vec<TemplatePart> {
    let mut parts = Vec::new();
    let bytes = config.as_bytes();
    let mut index = 0;

    while index < config.len() {
        let Some(dollar_index) = config[index..].find('$').map(|offset| index + offset) else {
            append_literal(&mut parts, &config[index..]);
            break;
        };

        append_literal(&mut parts, &config[index..dollar_index]);
        let next_char = bytes.get(dollar_index + 1).copied();

        if next_char == Some(b'$') || next_char == Some(b'!') {
            append_literal(&mut parts, &config[dollar_index + 1..dollar_index + 2]);
            index = dollar_index + 2;
            continue;
        }

        if next_char == Some(b'{') {
            let Some(end_index) = config[dollar_index + 2..]
                .find('}')
                .map(|offset| dollar_index + 2 + offset)
            else {
                append_literal(&mut parts, "$");
                index = dollar_index + 1;
                continue;
            };

            let name = &config[dollar_index + 2..end_index];
            if is_env_var_name(name) {
                parts.push(TemplatePart::Env {
                    name: name.to_owned(),
                });
            } else {
                append_literal(&mut parts, &config[dollar_index..end_index + 1]);
            }
            index = end_index + 1;
            continue;
        }

        let matched = env_var_name_prefix_len(&config[dollar_index + 1..]);
        if matched > 0 {
            parts.push(TemplatePart::Env {
                name: config[dollar_index + 1..dollar_index + 1 + matched].to_owned(),
            });
            index = dollar_index + 1 + matched;
            continue;
        }

        append_literal(&mut parts, "$");
        index = dollar_index + 1;
    }

    parts
}

fn parse_config_value_reference(config: &str) -> ConfigValueReference {
    if config.starts_with('!') {
        return ConfigValueReference::Command {
            config: config.to_owned(),
        };
    }

    ConfigValueReference::Template {
        parts: parse_config_value_template(config),
    }
}

/// `env?.[name] || process.env[name] || undefined`: empty values count as unset.
fn resolve_env_config_value(name: &str, env: Option<&ProviderEnv>) -> Option<String> {
    if let Some(value) = env
        .and_then(|env| env.get(name))
        .filter(|value| !value.is_empty())
    {
        return Some(value.clone());
    }
    std::env::var_os(name)
        .map(|value| value.to_string_lossy().into_owned())
        .filter(|value| !value.is_empty())
}

fn get_template_env_var_names(parts: &[TemplatePart]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for part in parts {
        let TemplatePart::Env { name } = part else {
            continue;
        };
        if names.contains(name) {
            continue;
        }
        names.push(name.clone());
    }
    names
}

fn resolve_template(parts: &[TemplatePart], env: Option<&ProviderEnv>) -> Option<String> {
    let mut resolved = String::new();
    for part in parts {
        match part {
            TemplatePart::Literal { value } => resolved.push_str(value),
            TemplatePart::Env { name } => resolved.push_str(&resolve_env_config_value(name, env)?),
        }
    }
    Some(resolved)
}

pub fn get_config_value_env_var_name(config: &str) -> Option<String> {
    let ConfigValueReference::Template { parts } = parse_config_value_reference(config) else {
        return None;
    };
    match parts.as_slice() {
        [TemplatePart::Env { name }] => Some(name.clone()),
        _ => None,
    }
}

pub fn get_config_value_env_var_names(config: &str) -> Vec<String> {
    match parse_config_value_reference(config) {
        ConfigValueReference::Template { parts } => get_template_env_var_names(&parts),
        ConfigValueReference::Command { .. } => Vec::new(),
    }
}

pub fn get_missing_config_value_env_var_names(
    config: &str,
    env: Option<&ProviderEnv>,
) -> Vec<String> {
    get_config_value_env_var_names(config)
        .into_iter()
        .filter(|name| resolve_env_config_value(name, env).is_none())
        .collect()
}

pub fn is_command_config_value(config: &str) -> bool {
    matches!(
        parse_config_value_reference(config),
        ConfigValueReference::Command { .. }
    )
}

pub fn is_config_value_configured(config: &str, env: Option<&ProviderEnv>) -> bool {
    get_missing_config_value_env_var_names(config, env).is_empty()
}

/// Resolve a config value (API key, header value, etc.) to an actual value.
/// - If starts with "!", executes the rest as a shell command and uses stdout (cached)
/// - Interpolates "$ENV_VAR" or "${ENV_VAR}" references with the named environment variable
/// - In non-command values, "$$" escapes a literal "$" and "$!" escapes a literal "!"
/// - Otherwise treats the value as a literal
pub fn resolve_config_value(config: &str, env: Option<&ProviderEnv>) -> Option<String> {
    match parse_config_value_reference(config) {
        ConfigValueReference::Command { config } => execute_command(&config),
        ConfigValueReference::Template { parts } => resolve_template(&parts, env),
    }
}

#[cfg(feature = "test-hooks")]
thread_local! {
    /// What `getShellConfig` returns on this thread instead, as upstream's tests mock it.
    static SHELL_CONFIG_STUB: RefCell<Option<ShellConfig>> = const { RefCell::new(None) };
}

#[cfg(feature = "test-hooks")]
/// Replaces `getShellConfig()` for the calling thread, as upstream's tests do with
/// `vi.spyOn(shellModule, "getShellConfig").mockReturnValue(config)`; `None` restores it.
#[doc(hidden)]
pub fn stub_get_shell_config(config: Option<ShellConfig>) {
    SHELL_CONFIG_STUB.with(|stub| *stub.borrow_mut() = config);
}

fn shell_config() -> Result<ShellConfig, ShellConfigError> {
    #[cfg(feature = "test-hooks")]
    if let Some(config) = SHELL_CONFIG_STUB.with(|stub| stub.borrow().clone()) {
        return Ok(config);
    }
    get_shell_config(None)
}

struct ExecutionResult {
    executed: bool,
    value: Option<String>,
}

fn execute_with_configured_shell(command: &str) -> ExecutionResult {
    let Ok(ShellConfig {
        shell,
        args,
        command_transport,
    }) = shell_config()
    else {
        return ExecutionResult {
            executed: false,
            value: None,
        };
    };
    let transport = command_transport.unwrap_or(CommandTransport::Argv);
    let command_from_stdin = transport == CommandTransport::Stdin;
    let mut spawn_args: Vec<&str> = args.iter().map(String::as_str).collect();
    if transport == CommandTransport::Argv {
        spawn_args.push(command);
    }
    let env = (transport == CommandTransport::Env).then(|| {
        let mut env: Vec<(String, String)> = std::env::vars_os()
            .map(|(key, value)| {
                (
                    key.to_string_lossy().into_owned(),
                    value.to_string_lossy().into_owned(),
                )
            })
            .filter(|(key, _)| key != SHELL_COMMAND_ENV_VAR)
            .collect();
        env.push((SHELL_COMMAND_ENV_VAR.to_owned(), command.to_owned()));
        env
    });
    let result = spawn_process_sync(
        &shell,
        &spawn_args,
        &SpawnSyncOptions {
            stdio: [
                if command_from_stdin {
                    StdioOption::Pipe
                } else {
                    StdioOption::Ignore
                },
                StdioOption::Pipe,
                StdioOption::Ignore,
            ],
            env,
            input: command_from_stdin.then(|| command.to_owned()),
            timeout: Some(Duration::from_millis(10000)),
            ..SpawnSyncOptions::default()
        },
    );

    if let Some(error) = &result.error {
        if error.code == "ENOENT" {
            return ExecutionResult {
                executed: false,
                value: None,
            };
        }
        return ExecutionResult {
            executed: true,
            value: None,
        };
    }

    if result.status != Some(0) {
        return ExecutionResult {
            executed: true,
            value: None,
        };
    }

    let value = pi_js::trim(&result.stdout);
    ExecutionResult {
        executed: true,
        value: (!value.is_empty()).then(|| value.to_owned()),
    }
}

/// `execSync(command, { encoding: "utf-8", timeout: 10000, stdio: ["ignore", "pipe", "ignore"] })`, which throws
/// when the command cannot start, fails, or times out.
fn execute_with_default_shell(command: &str) -> Option<String> {
    let (shell, args): (&str, Vec<&str>) = if cfg!(windows) {
        ("cmd.exe", vec!["/d", "/s", "/c", command])
    } else {
        ("/bin/sh", vec!["-c", command])
    };
    let result = spawn_process_sync(
        shell,
        &args,
        &SpawnSyncOptions {
            stdio: [StdioOption::Ignore, StdioOption::Pipe, StdioOption::Ignore],
            timeout: Some(Duration::from_millis(10000)),
            ..SpawnSyncOptions::default()
        },
    );
    if result.error.is_some() || result.status != Some(0) {
        return None;
    }
    let output = pi_js::trim(&result.stdout);
    (!output.is_empty()).then(|| output.to_owned())
}

fn execute_command_uncached(command_config: &str) -> Option<String> {
    let command = &command_config[1..];
    if platform() == "win32" {
        let configured_result = execute_with_configured_shell(command);
        if configured_result.executed {
            configured_result.value
        } else {
            execute_with_default_shell(command)
        }
    } else {
        execute_with_default_shell(command)
    }
}

fn execute_command(command_config: &str) -> Option<String> {
    if let Some(cached) = COMMAND_RESULT_CACHE.lock().get(command_config) {
        return cached.clone();
    }

    let result = execute_command_uncached(command_config);
    COMMAND_RESULT_CACHE
        .lock()
        .insert(command_config.to_owned(), result.clone());
    result
}

/// Resolve all header values using the same resolution logic as API keys.
pub fn resolve_config_value_uncached(config: &str, env: Option<&ProviderEnv>) -> Option<String> {
    match parse_config_value_reference(config) {
        ConfigValueReference::Command { config } => execute_command_uncached(&config),
        ConfigValueReference::Template { parts } => resolve_template(&parts, env),
    }
}

/// What [`resolve_config_value_or_throw`] throws: `new Error(message)`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ResolveConfigValueError(pub String);

pub fn resolve_config_value_or_throw(
    config: &str,
    description: &str,
    env: Option<&ProviderEnv>,
) -> Result<String, ResolveConfigValueError> {
    if let Some(resolved_value) = resolve_config_value_uncached(config, env) {
        return Ok(resolved_value);
    }

    match parse_config_value_reference(config) {
        ConfigValueReference::Command { config } => {
            return Err(ResolveConfigValueError(format!(
                "Failed to resolve {description} from shell command: {}",
                &config[1..]
            )));
        }
        ConfigValueReference::Template { .. } => {
            let missing_env_vars = get_missing_config_value_env_var_names(config, env);
            if missing_env_vars.len() == 1 {
                return Err(ResolveConfigValueError(format!(
                    "Failed to resolve {description} from environment variable: {}",
                    missing_env_vars[0]
                )));
            }
            if missing_env_vars.len() > 1 {
                return Err(ResolveConfigValueError(format!(
                    "Failed to resolve {description} from environment variables: {}",
                    missing_env_vars.join(", ")
                )));
            }
        }
    }

    Err(ResolveConfigValueError(format!(
        "Failed to resolve {description}"
    )))
}

/// Resolve all header values using the same resolution logic as API keys.
pub fn resolve_headers(
    headers: Option<&ProviderEnv>,
    env: Option<&ProviderEnv>,
) -> Option<ProviderEnv> {
    let headers = headers?;
    let mut resolved = ProviderEnv::new();
    for (key, value) in headers {
        if let Some(resolved_value) =
            resolve_config_value(value, env).filter(|value| !value.is_empty())
        {
            resolved.insert(key.clone(), resolved_value);
        }
    }
    (!resolved.is_empty()).then_some(resolved)
}

pub fn resolve_headers_or_throw(
    headers: Option<&ProviderEnv>,
    description: &str,
    env: Option<&ProviderEnv>,
) -> Result<Option<ProviderEnv>, ResolveConfigValueError> {
    let Some(headers) = headers else {
        return Ok(None);
    };
    let mut resolved = ProviderEnv::new();
    for (key, value) in headers {
        resolved.insert(
            key.clone(),
            resolve_config_value_or_throw(value, &format!("{description} header \"{key}\""), env)?,
        );
    }
    Ok((!resolved.is_empty()).then_some(resolved))
}

/// Forget the cached result of one config value, so its next resolution runs the command again.
pub fn clear_config_value_cache_entry(config: &str) {
    COMMAND_RESULT_CACHE.lock().remove(config);
}

/// Clear the config value command cache. Exported for testing.
pub fn clear_config_value_cache() {
    COMMAND_RESULT_CACHE.lock().clear();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_templates_like_upstream() {
        assert_eq!(
            parse_config_value_template("a${B}c$D-$$x$!y${1}${E"),
            vec![
                TemplatePart::Literal { value: "a".into() },
                TemplatePart::Env { name: "B".into() },
                TemplatePart::Literal { value: "c".into() },
                TemplatePart::Env { name: "D".into() },
                TemplatePart::Literal {
                    value: "-$x!y${1}${E".into()
                },
            ]
        );
        assert_eq!(get_config_value_env_var_name("$ONLY"), Some("ONLY".into()));
        assert_eq!(get_config_value_env_var_name("x$ONLY"), None);
        assert_eq!(
            get_config_value_env_var_names("$A$B$A"),
            vec!["A".to_owned(), "B".to_owned()]
        );
        assert!(get_config_value_env_var_names("!echo $A").is_empty());
        assert!(is_command_config_value("!echo"));
    }

    #[test]
    fn or_throw_names_what_is_missing() {
        let error =
            resolve_config_value_or_throw("$PI_TEST_MISSING_ONE$PI_TEST_MISSING_TWO", "key", None)
                .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Failed to resolve key from environment variables: PI_TEST_MISSING_ONE, PI_TEST_MISSING_TWO"
        );
        let env = ProviderEnv::from([("PI_TEST_MISSING_ONE".to_owned(), "x".to_owned())]);
        assert_eq!(
            resolve_config_value_or_throw("$PI_TEST_MISSING_ONE", "key", Some(&env)).unwrap(),
            "x"
        );
        let headers = ProviderEnv::from([("X-Key".to_owned(), "$PI_TEST_MISSING_TWO".to_owned())]);
        assert_eq!(
            resolve_headers_or_throw(Some(&headers), "provider", None)
                .unwrap_err()
                .to_string(),
            "Failed to resolve provider header \"X-Key\" from environment variable: PI_TEST_MISSING_TWO"
        );
        assert_eq!(resolve_headers(Some(&headers), None), None);
    }
}
