//! - `getShellConfig` returns a [`ShellConfigError`] with the TypeScript pi's message where it throws.
//! - `spawnSync` is [`spawn_process_sync`], which is Node's `spawnSync` off Windows. `windowsHide` has no
//!   counterpart: std starts console programs without a new window.
//! - `shellPathExists` is `access(F_OK)` on Unix. Elsewhere it reads the path's own metadata without following a
//!   reparse point, as libuv's `access` does.
//! - `process.platform` is [`platform`], which tests replace.

use super::child_process::{SpawnSyncOptions, spawn_process_sync};
use super::paths::{platform, win32};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShellConfig {
    pub shell: String,
    pub args: Vec<String>,
    /// How the command reaches the shell: appended to `args` (default), written to stdin, or set in `SHELL_COMMAND_ENV_VAR`.
    pub command_transport: Option<CommandTransport>,
}

/// `ShellConfig["commandTransport"]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandTransport {
    /// `"argv"`
    Argv,
    /// `"stdin"`
    Stdin,
    /// `"env"`
    Env,
}

/// What `getShellConfig` throws.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ShellConfigError {
    #[error("Custom shell path not found: {0}")]
    CustomShellPathNotFound(String),
    /// No bash on Windows; the message lists the Git Bash paths searched.
    #[error("{0}")]
    NoBashShellFound(String),
}

/// Environment variable that carries the command when `commandTransport` is `"env"`.
pub const SHELL_COMMAND_ENV_VAR: &str = "PI_BASH_COMMAND";

// Keep in sync with crates/pi-durable-rs/src/env/node.rs.
fn is_legacy_wsl_bash_path(path: &str) -> bool {
    let system_root = std::env::var("SystemRoot")
        .ok()
        .filter(|root| !root.is_empty());
    is_legacy_wsl_bash_path_with(path, system_root.as_deref())
}

/// `isLegacyWslBashPath` with `process.env.SystemRoot` passed in.
fn is_legacy_wsl_bash_path_with(path: &str, system_root: Option<&str>) -> bool {
    let normalized = win32::normalize(path).to_lowercase();
    if let Some(system_root) = system_root {
        if !has_drive_root(system_root) {
            return false;
        }
        return ["System32", "Sysnative"].iter().any(|directory| {
            normalized == win32::join(&[system_root, directory, "bash.exe"]).to_lowercase()
        });
    }
    // Fall back to conventional launcher paths only when the Windows directory is unknown.
    // `/^[a-z]:\\windows\\(?:system32|sysnative)\\bash\.exe$/`
    let bytes = normalized.as_bytes();
    bytes.len() > 3
        && bytes[0].is_ascii_lowercase()
        && bytes[1] == b':'
        && matches!(
            &normalized[2..],
            "\\windows\\system32\\bash.exe" | "\\windows\\sysnative\\bash.exe"
        )
}

/// `/^[a-z]:[\\/]/i`.
fn has_drive_root(path: &str) -> bool {
    let bytes = path.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'\\' | b'/')
}

// Keep in sync with crates/pi-durable-rs/src/env/node.rs.
// Bash builds for Windows (Git Bash, MSYS2, Cygwin) parse their command line with the Cygwin
// runtime, which silently cuts quoted arguments after about 8 KB and splits unquoted ones at
// newlines (#12340), so `bash -c <command>` can run only part of a command. The command goes in
// an environment variable instead, which arrives whole or not at all. The runner drops the
// variable before the command runs so child processes do not inherit it, and fails if it is
// missing, for callers that still append the command to `args`. The `unset` shares the
// command's first line, so `$LINENO` and error line numbers match `bash -c`; `--` keeps a
// command that starts with `-` from being read as an option of `eval`.
fn windows_env_command_runner() -> String {
    format!(
        ": \"${{{SHELL_COMMAND_ENV_VAR}?pi: the command was not passed in {SHELL_COMMAND_ENV_VAR}}}\"; eval -- \"unset {SHELL_COMMAND_ENV_VAR}; ${SHELL_COMMAND_ENV_VAR}\""
    )
}

fn get_bash_shell_config(shell: &str) -> ShellConfig {
    if is_legacy_wsl_bash_path(shell) {
        return ShellConfig {
            shell: shell.to_owned(),
            args: vec!["-s".to_owned()],
            command_transport: Some(CommandTransport::Stdin),
        };
    }
    if platform() == "win32" && is_windows_bash_path(shell) {
        return ShellConfig {
            shell: shell.to_owned(),
            args: vec!["-c".to_owned(), windows_env_command_runner()],
            command_transport: Some(CommandTransport::Env),
        };
    }
    ShellConfig {
        shell: shell.to_owned(),
        args: vec!["-c".to_owned()],
        command_transport: None,
    }
}

// Other custom shells keep argv. Launchers under WindowsApps (the `bash.exe` alias and its
// package directories) start WSL, which does not receive Windows environment variables.
fn is_windows_bash_path(path: &str) -> bool {
    let normalized = win32::normalize(path).to_lowercase();
    let mut segments: Vec<&str> = normalized.split('\\').collect();
    let name = segments.pop();
    matches!(name, Some("bash.exe" | "bash")) && !segments.contains(&"windowsapps")
}

// Matches `path_exists` in crates/pi-durable-rs/src/env/node.rs.
// The check is access(F_OK) on Unix. On Windows it reads the attributes of the path itself without following a
// reparse point: following a Store (MSIX) app execution alias fails, yet the alias runs.
fn shell_path_exists(path: &str) -> bool {
    #[cfg(unix)]
    {
        let Ok(path) = std::ffi::CString::new(path) else {
            return false;
        };
        // SAFETY: `path` is a valid NUL-terminated string that outlives the call.
        unsafe { libc::access(path.as_ptr(), libc::F_OK) == 0 }
    }
    #[cfg(not(unix))]
    {
        std::fs::symlink_metadata(path).is_ok()
    }
}

fn lookup_options() -> SpawnSyncOptions {
    SpawnSyncOptions {
        timeout: Some(Duration::from_millis(5000)),
        ..SpawnSyncOptions::default()
    }
}

/// The first line of a lookup's output, as `stdout.trim().split(/\r?\n/)[0]` gives it.
fn first_line(stdout: &str) -> &str {
    let first = pi_durable_rs_js::trim(stdout)
        .split('\n')
        .next()
        .unwrap_or("");
    first.strip_suffix('\r').unwrap_or(first)
}

fn find_executable_on_path(executable: &str) -> Option<String> {
    if platform() == "win32" {
        // Windows: use 'where' and check the returned path.
        let result = spawn_process_sync("where", &[executable], &lookup_options());
        if result.status == Some(0) && !result.stdout.is_empty() {
            let first_match = first_line(&result.stdout);
            if !first_match.is_empty() && shell_path_exists(first_match) {
                return Some(first_match.to_owned());
            }
        }
        return None;
    }

    // Unix: Use 'which' and trust its output (handles Termux and special filesystems)
    let result = spawn_process_sync("which", &[executable], &lookup_options());
    if result.status == Some(0) && !result.stdout.is_empty() {
        let first_match = first_line(&result.stdout);
        if !first_match.is_empty() {
            return Some(first_match.to_owned());
        }
    }
    None
}

// Keep in sync with crates/pi-durable-rs/src/env/node.rs.
// Git for Windows reports its POSIX shell as `<root>/usr/bin/sh.exe`.
fn git_for_windows_shell_suffix() -> String {
    win32::join(&["usr", "bin", "sh.exe"])
}

/// Find Git Bash of the Git for Windows installation whose git.exe is on PATH. Git itself reports
/// where it is installed (`git var GIT_SHELL_PATH`, Git 2.47+), so this works for any install
/// directory and any PATH layout (`cmd`, `bin`, `mingw64\bin`, `ucrt64\bin`, package-manager shims).
/// It returns `<root>\bin\bash.exe`, not the shell Git reports: that launcher sets up MSYSTEM and
/// PATH, without which `usr\bin\bash.exe` cannot find tools like `ls`.
fn find_git_bash_of_git_on_path() -> Option<String> {
    let git = find_executable_on_path("git.exe")?;
    let result = spawn_process_sync(&git, &["var", "GIT_SHELL_PATH"], &lookup_options());
    if result.status != Some(0) {
        return None;
    }
    let git_shell = win32::normalize(pi_durable_rs_js::trim(&result.stdout));
    let suffix = git_for_windows_shell_suffix();
    if !git_shell.to_lowercase().ends_with(&format!("\\{suffix}")) {
        return None;
    }
    let root = &git_shell[..git_shell.len() - suffix.len()];
    let bash = win32::join(&[root, "bin", "bash.exe"]);
    shell_path_exists(&bash).then_some(bash)
}

/// Resolve shell configuration based on platform and an optional explicit shell path.
/// Resolution order:
/// 1. User-specified shellPath
/// 2. On Windows: Git Bash in known locations, then Git Bash of git on PATH, then bash on PATH
/// 3. On Unix: /bin/bash, then bash on PATH, then fallback to sh
pub fn get_shell_config(custom_shell_path: Option<&str>) -> Result<ShellConfig, ShellConfigError> {
    // 1. Check user-specified shell path
    if let Some(custom_shell_path) = custom_shell_path.filter(|path| !path.is_empty()) {
        if shell_path_exists(custom_shell_path) {
            return Ok(get_bash_shell_config(custom_shell_path));
        }
        return Err(ShellConfigError::CustomShellPathNotFound(
            custom_shell_path.to_owned(),
        ));
    }

    if platform() == "win32" {
        // 2. Try Git Bash in known locations
        let mut paths: Vec<String> = Vec::new();
        if let Some(program_files) = env_var("ProgramFiles") {
            paths.push(format!("{program_files}\\Git\\bin\\bash.exe"));
        }
        if let Some(program_files_x86) = env_var("ProgramFiles(x86)") {
            paths.push(format!("{program_files_x86}\\Git\\bin\\bash.exe"));
        }

        for path in &paths {
            if shell_path_exists(path) {
                return Ok(get_bash_shell_config(path));
            }
        }

        // 3. Git Bash installed elsewhere, found through git on PATH. This must precede the generic
        // bash.exe lookup, which usually finds the WSL launcher in System32 first.
        if let Some(git_bash) = find_git_bash_of_git_on_path() {
            return Ok(get_bash_shell_config(&git_bash));
        }

        // 4. Fallback: search bash.exe on PATH (Cygwin, MSYS2, WSL, etc.)
        if let Some(bash_on_path) = find_executable_on_path("bash.exe") {
            return Ok(get_bash_shell_config(&bash_on_path));
        }

        let searched = paths
            .iter()
            .map(|path| format!("  {path}"))
            .collect::<Vec<_>>()
            .join("\n");
        return Err(ShellConfigError::NoBashShellFound(format!(
            "No bash shell found. Options:\n\
             \x20 1. Install Git for Windows: https://git-scm.com/download/win\n\
             \x20 2. Add your bash to PATH (Cygwin, MSYS2, etc.)\n\
             \x20 3. Set shellPath in settings.json\n\n\
             Searched Git Bash in:\n{searched}\n\
             \x20 the Git for Windows installation of git.exe on PATH"
        )));
    }

    // Unix: try /bin/bash, then bash on PATH, then fallback to sh
    if shell_path_exists("/bin/bash") {
        return Ok(get_bash_shell_config("/bin/bash"));
    }

    if let Some(bash_on_path) = find_executable_on_path("bash") {
        return Ok(get_bash_shell_config(&bash_on_path));
    }

    Ok(ShellConfig {
        shell: "sh".to_owned(),
        args: vec!["-c".to_owned()],
        command_transport: None,
    })
}

/// On Windows, wrap a shell lookup so it runs again only when the shell it found is gone; elsewhere call it each time,
/// as without the wrapper. A Windows lookup may start `where.exe` and `git` synchronously (~100 to 250 ms); checking
/// the found file reads its attributes without following a reparse point (~50 us), so it also accepts Store (MSIX)
/// app execution aliases such as `WindowsApps\Microsoft.PowerShell_8wekyb3d8bbwe\pwsh.exe`. A failed lookup returns
/// its error and is not kept.
pub fn cache_shell_config<E>(
    resolve: impl Fn() -> Result<ShellConfig, E> + Send + Sync,
) -> impl Fn() -> Result<ShellConfig, E> + Send + Sync {
    // Unix lookups are already one access() call for /bin/bash; keep them exactly as they are.
    let windows = platform() == "win32";
    let cached = parking_lot::Mutex::new(None::<ShellConfig>);
    move || {
        if !windows {
            return resolve();
        }
        let mut cached = cached.lock();
        if let Some(config) = cached.as_ref()
            && shell_path_exists(&config.shell)
        {
            return Ok(config.clone());
        }
        let config = resolve()?;
        *cached = Some(config.clone());
        Ok(config)
    }
}

/// `process.env[name]` where it is set and not empty.
fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

#[cfg(test)]
mod tests {
    use super::super::paths::stub_platform;
    use super::*;

    struct SimulatedPlatform;

    fn simulate_platform(platform: &'static str) -> SimulatedPlatform {
        stub_platform(Some(platform));
        SimulatedPlatform
    }

    impl Drop for SimulatedPlatform {
        fn drop(&mut self) {
            stub_platform(None);
        }
    }

    /// The transport `getBashShellConfig` picks on Windows, with `SystemRoot` passed in instead of read from the
    /// environment, which tests running in parallel share.
    fn windows_transport(shell: &str, system_root: Option<&str>) -> Option<CommandTransport> {
        if is_legacy_wsl_bash_path_with(shell, system_root) {
            return Some(CommandTransport::Stdin);
        }
        is_windows_bash_path(shell).then_some(CommandTransport::Env)
    }

    #[test]
    fn uses_the_env_transport_for_windows_bash() {
        let _platform = simulate_platform("win32");
        let config = get_bash_shell_config("C:\\Program Files\\Git\\bin\\bash.exe");
        assert_eq!(config.args, ["-c".to_owned(), windows_env_command_runner()]);
        assert_eq!(config.command_transport, Some(CommandTransport::Env));
    }

    #[test]
    fn legacy_wsl_bash_detection() {
        for (system_root, shell, legacy_wsl) in [
            (Some("D:\\WinNT\\"), "d:/WINNT/System32/BASH.EXE", true),
            (Some("D:\\WinNT"), "D:\\WinNT\\Sysnative\\bash.exe", true),
            (None, "E:\\Windows\\System32\\bash.exe", true),
            (Some("D:\\WinNT"), "D:\\Git\\bin\\bash.exe", false),
            (Some("D:\\WinNT"), "E:\\Windows\\System32\\bash.exe", false),
            (Some("WinNT"), "C:\\Windows\\System32\\bash.exe", false),
        ] {
            let expected = if legacy_wsl {
                CommandTransport::Stdin
            } else {
                CommandTransport::Env
            };
            assert_eq!(
                windows_transport(shell, system_root),
                Some(expected),
                "{system_root:?} / {shell:?}"
            );
        }
    }

    #[test]
    fn windows_bash_command_transport() {
        for (shell, transport) in [
            (
                "C:\\Program Files\\Git\\bin\\bash.exe",
                Some(CommandTransport::Env),
            ),
            ("C:\\msys64\\usr\\bin\\bash", Some(CommandTransport::Env)),
            (
                "C:\\Users\\me\\AppData\\Local\\Microsoft\\WindowsApps\\bash.exe",
                None,
            ),
            (
                "C:\\Users\\me\\AppData\\Local\\Microsoft\\WindowsApps\\CanonicalGroupLimited.Ubuntu_79rhkp1fndgsc\\bash.exe",
                None,
            ),
            ("C:\\Program Files\\Git\\usr\\bin\\dash.exe", None),
            ("C:\\Program Files\\PowerShell\\7\\pwsh.exe", None),
        ] {
            assert_eq!(
                windows_transport(shell, Some("C:\\Windows")),
                transport,
                "{shell}"
            );
        }
    }

    #[test]
    fn the_env_runner_reads_and_unsets_the_command_variable() {
        assert_eq!(
            windows_env_command_runner(),
            ": \"${PI_BASH_COMMAND?pi: the command was not passed in PI_BASH_COMMAND}\"; eval -- \"unset PI_BASH_COMMAND; $PI_BASH_COMMAND\""
        );
        assert_eq!(git_for_windows_shell_suffix(), "usr\\bin\\sh.exe");
    }

    mod cache_shell_config_on_windows {
        use super::*;

        /// A lookup that finds `shell` and counts its calls.
        fn counting_lookup(
            shell: &str,
            calls: &std::sync::atomic::AtomicUsize,
        ) -> impl Fn() -> Result<ShellConfig, ShellConfigError> + Send + Sync {
            move || {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(ShellConfig {
                    shell: shell.to_owned(),
                    args: vec!["-c".to_owned()],
                    command_transport: None,
                })
            }
        }

        fn create_shell_file(dir: &tempfile::TempDir) -> String {
            let shell = dir.path().join("shell");
            std::fs::write(&shell, "").unwrap();
            shell.to_string_lossy().into_owned()
        }

        #[test]
        fn looks_up_once_while_the_found_shell_exists() {
            let _platform = simulate_platform("win32");
            let dir = tempfile::tempdir().unwrap();
            let shell = create_shell_file(&dir);
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let resolve = cache_shell_config(counting_lookup(&shell, &calls));

            assert_eq!(resolve().unwrap(), resolve().unwrap());
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        }

        #[test]
        fn looks_up_again_once_the_found_shell_is_gone() {
            let _platform = simulate_platform("win32");
            let dir = tempfile::tempdir().unwrap();
            let shell = create_shell_file(&dir);
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let resolve = cache_shell_config(counting_lookup(&shell, &calls));
            resolve().unwrap();

            std::fs::remove_file(&shell).unwrap();
            resolve().unwrap();
            resolve().unwrap();
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
        }

        #[test]
        fn does_not_keep_a_failed_lookup() {
            let _platform = simulate_platform("win32");
            let dir = tempfile::tempdir().unwrap();
            let shell = create_shell_file(&dir);
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let resolve = cache_shell_config(|| {
                if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    return Err("No shell found");
                }
                Ok(ShellConfig {
                    shell: shell.clone(),
                    args: vec!["-c".to_owned()],
                    command_transport: None,
                })
            });

            assert_eq!(resolve().unwrap_err(), "No shell found");
            assert_eq!(resolve().unwrap().shell, shell);
            resolve().unwrap();
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        }

        // The Store (MSIX) PowerShell is an app execution alias: a reparse point that a stat-based existence check
        // rejects but that runs.
        #[cfg(windows)]
        #[test]
        fn keeps_a_store_msix_powershell_alias() {
            let msix_pwsh = win32::join(&[
                &std::env::var("LOCALAPPDATA").unwrap_or_default(),
                "Microsoft",
                "WindowsApps",
                "Microsoft.PowerShell_8wekyb3d8bbwe",
                "pwsh.exe",
            ]);
            if std::fs::symlink_metadata(&msix_pwsh).is_err() {
                return;
            }
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let resolve = cache_shell_config(counting_lookup(&msix_pwsh, &calls));

            resolve().unwrap();
            resolve().unwrap();
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        }
    }

    mod cache_shell_config_elsewhere {
        use super::*;

        fn looks_up_on_every_call(platform: &'static str) {
            let _platform = simulate_platform(platform);
            let dir = tempfile::tempdir().unwrap();
            let shell = dir.path().join("shell");
            std::fs::write(&shell, "").unwrap();
            let calls = std::sync::atomic::AtomicUsize::new(0);
            let resolve = cache_shell_config(|| {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok::<_, ShellConfigError>(ShellConfig {
                    shell: shell.to_string_lossy().into_owned(),
                    args: vec!["-c".to_owned()],
                    command_transport: None,
                })
            });

            resolve().unwrap();
            resolve().unwrap();
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        }

        #[test]
        fn looks_up_on_every_call_on_linux() {
            looks_up_on_every_call("linux");
        }

        #[test]
        fn looks_up_on_every_call_on_darwin() {
            looks_up_on_every_call("darwin");
        }
    }

    #[cfg(unix)]
    #[test]
    fn keeps_argv_transport_off_windows() {
        assert_eq!(
            get_bash_shell_config("/usr/bin/bash"),
            ShellConfig {
                shell: "/usr/bin/bash".to_owned(),
                args: vec!["-c".to_owned()],
                command_transport: None,
            }
        );
    }

    #[cfg(unix)]
    #[test]
    fn resolves_a_custom_shell_or_reports_it_missing() {
        let config = get_shell_config(Some("/bin/sh")).unwrap();
        assert_eq!(config.shell, "/bin/sh");
        assert_eq!(config.args, ["-c"]);
        let error = get_shell_config(Some("/no/such/shell")).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Custom shell path not found: /no/such/shell"
        );
    }

    #[cfg(unix)]
    #[test]
    fn finds_bash_on_unix() {
        let config = get_shell_config(None).unwrap();
        if shell_path_exists("/bin/bash") {
            assert_eq!(config.shell, "/bin/bash");
        }
        assert_eq!(config.args, ["-c"]);
        assert_eq!(config.command_transport, None);
    }

    #[cfg(unix)]
    #[test]
    fn finds_executables_on_path() {
        let sh = find_executable_on_path("sh").unwrap();
        assert!(sh.ends_with("/sh"), "{sh}");
        assert_eq!(find_executable_on_path("pi-no-such-executable-xyz"), None);
    }

    /// On Unix there is no `where`, so a simulated Windows finds no bash.
    #[cfg(unix)]
    #[test]
    fn reports_no_bash_on_windows() {
        let _platform = simulate_platform("win32");
        if env_var("ProgramFiles").is_some() || env_var("ProgramFiles(x86)").is_some() {
            return;
        }
        assert_eq!(
            get_shell_config(None).unwrap_err().to_string(),
            "No bash shell found. Options:\n  1. Install Git for Windows: https://git-scm.com/download/win\n  2. Add your bash to PATH (Cygwin, MSYS2, etc.)\n  3. Set shellPath in settings.json\n\nSearched Git Bash in:\n\n  the Git for Windows installation of git.exe on PATH"
        );
    }

    #[test]
    fn first_line_matches_trim_and_split() {
        assert_eq!(
            first_line("  C:\\a\\bash.exe\r\nC:\\b\\bash.exe\r\n"),
            "C:\\a\\bash.exe"
        );
        assert_eq!(first_line("/usr/bin/bash\n"), "/usr/bin/bash");
    }
}
