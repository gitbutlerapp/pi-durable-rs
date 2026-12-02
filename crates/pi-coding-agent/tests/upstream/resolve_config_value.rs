//! Port of packages/coding-agent/test/resolve-config-value.test.ts at upstream 0b251093e.
//!
//! The command cache is process wide, so the cases of this file run one at a time: `beforeEach` takes a lock that
//! the case holds until it ends. `process.env` is the real environment; every variable a case sets has a name of
//! its own. `vi.spyOn(shellModule, "getShellConfig")` is `stub_get_shell_config` and `process.platform` is
//! `stub_platform`, both for the calling thread.

use std::sync::{Mutex, MutexGuard};

static SERIAL: Mutex<()> = Mutex::new(());

/// Holds the command cache for one case: the cases of this file and auth_storage's that depend on the cache.
pub(crate) fn serial() -> MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

mod resolveconfigvalue {
    use std::path::Path;
    use std::sync::MutexGuard;

    use pi_ai::types::ProviderEnv;
    use pi_coding_agent::core::resolve_config_value::{
        clear_config_value_cache, resolve_config_value, resolve_config_value_uncached,
        stub_get_shell_config,
    };
    use pi_coding_agent::utils::paths::stub_platform;
    use pi_coding_agent::utils::shell::{CommandTransport, ShellConfig, get_shell_config};

    /// `beforeEach` and `afterEach`.
    struct Fixture {
        temp_dir: tempfile::TempDir,
        _serial: MutexGuard<'static, ()>,
    }

    impl Fixture {
        fn new() -> Self {
            let serial = super::serial();
            let temp_dir = tempfile::Builder::new()
                .prefix("pi-config-value-")
                .tempdir()
                .unwrap();
            clear_config_value_cache();
            Self {
                temp_dir,
                _serial: serial,
            }
        }

        fn path(&self, name: &str) -> String {
            self.temp_dir
                .path()
                .join(name)
                .to_string_lossy()
                .into_owned()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            clear_config_value_cache();
            stub_get_shell_config(None);
            stub_platform(None);
        }
    }

    fn set_env(name: &str, value: &str) {
        // SAFETY: the variables these cases set are their own; nothing else reads or writes them meanwhile.
        unsafe { std::env::set_var(name, value) };
    }

    fn remove_env(name: &str) {
        // SAFETY: as in `set_env`.
        unsafe { std::env::remove_var(name) };
    }

    fn read_counter(path: &str) -> String {
        std::fs::read_to_string(path).unwrap().trim().to_owned()
    }

    #[test]
    fn resolves_literals_environment_templates_and_escapes() {
        let _fixture = Fixture::new();
        set_env("TEST_CONFIG_LEFT", "left");
        set_env("TEST_CONFIG_RIGHT", "right");
        assert_eq!(
            resolve_config_value("literal-key", None).as_deref(),
            Some("literal-key")
        );
        assert_eq!(
            resolve_config_value("$TEST_CONFIG_LEFT", None).as_deref(),
            Some("left")
        );
        assert_eq!(
            resolve_config_value("${TEST_CONFIG_LEFT}_$TEST_CONFIG_RIGHT", None).as_deref(),
            Some("left_right")
        );
        assert_eq!(
            resolve_config_value("$$TEST_CONFIG_LEFT", None).as_deref(),
            Some("$TEST_CONFIG_LEFT")
        );
        assert_eq!(
            resolve_config_value("$!literal-$TEST_CONFIG_RIGHT", None).as_deref(),
            Some("!literal-right")
        );
        remove_env("TEST_CONFIG_LEFT");
        remove_env("TEST_CONFIG_RIGHT");
    }

    #[test]
    fn uses_credential_scoped_environment_before_process_env() {
        let _fixture = Fixture::new();
        set_env("TEST_CONFIG_SCOPED", "process");
        let env = ProviderEnv::from([("TEST_CONFIG_SCOPED".to_owned(), "credential".to_owned())]);
        assert_eq!(
            resolve_config_value("$TEST_CONFIG_SCOPED", Some(&env)).as_deref(),
            Some("credential")
        );
        remove_env("TEST_CONFIG_SCOPED");
    }

    #[test]
    fn executes_shell_commands_and_trims_their_output() {
        let _fixture = Fixture::new();
        assert_eq!(
            resolve_config_value("!echo '  spaced-key  '", None).as_deref(),
            Some("spaced-key")
        );
        assert_eq!(
            resolve_config_value("!printf 'line1\\nline2'", None).as_deref(),
            Some("line1\nline2")
        );
        assert_eq!(
            resolve_config_value("!echo 'hello world' | tr ' ' '-'", None).as_deref(),
            Some("hello-world")
        );
    }

    // test.each(["!exit 1", "!nonexistent-command-12345", "!printf ''"])
    //     ("returns undefined when command resolution fails: %s")
    #[test]
    fn returns_undefined_when_command_resolution_fails_exit_1() {
        let _fixture = Fixture::new();
        assert_eq!(resolve_config_value("!exit 1", None), None);
    }

    #[test]
    fn returns_undefined_when_command_resolution_fails_nonexistent_command_12345() {
        let _fixture = Fixture::new();
        assert_eq!(
            resolve_config_value("!nonexistent-command-12345", None),
            None
        );
    }

    #[test]
    fn returns_undefined_when_command_resolution_fails_printf_empty() {
        let _fixture = Fixture::new();
        assert_eq!(resolve_config_value("!printf ''", None), None);
    }

    #[test]
    fn caches_successful_and_failed_commands_until_explicitly_cleared() {
        let fixture = Fixture::new();
        let counter_file = fixture.path("counter");
        std::fs::write(&counter_file, "0").unwrap();
        let escaped_path = counter_file.replace('\\', "/").replace('"', "\\\"");
        let success = format!(
            "!sh -c 'count=$(cat \"{escaped_path}\"); echo $((count + 1)) > \"{escaped_path}\"; echo value'"
        );

        assert_eq!(
            resolve_config_value(&success, None).as_deref(),
            Some("value")
        );
        assert_eq!(
            resolve_config_value(&success, None).as_deref(),
            Some("value")
        );
        assert_eq!(read_counter(&counter_file), "1");

        clear_config_value_cache();
        assert_eq!(
            resolve_config_value(&success, None).as_deref(),
            Some("value")
        );
        assert_eq!(read_counter(&counter_file), "2");

        let failure = format!(
            "!sh -c 'count=$(cat \"{escaped_path}\"); echo $((count + 1)) > \"{escaped_path}\"; exit 1'"
        );
        assert_eq!(resolve_config_value(&failure, None), None);
        assert_eq!(resolve_config_value(&failure, None), None);
        assert_eq!(read_counter(&counter_file), "3");
    }

    #[test]
    fn does_not_cache_environment_values() {
        let _fixture = Fixture::new();
        set_env("TEST_CONFIG_DYNAMIC", "first");
        assert_eq!(
            resolve_config_value("$TEST_CONFIG_DYNAMIC", None).as_deref(),
            Some("first")
        );
        set_env("TEST_CONFIG_DYNAMIC", "second");
        assert_eq!(
            resolve_config_value("$TEST_CONFIG_DYNAMIC", None).as_deref(),
            Some("second")
        );
        remove_env("TEST_CONFIG_DYNAMIC");
    }

    #[test]
    fn uncached_resolution_executes_a_command_on_every_call() {
        let fixture = Fixture::new();
        let counter_file = fixture.path("uncached-counter");
        std::fs::write(&counter_file, "0").unwrap();
        let escaped_path = counter_file.replace('\\', "/").replace('"', "\\\"");
        let command = format!(
            "!sh -c 'count=$(cat \"{escaped_path}\"); echo $((count + 1)) > \"{escaped_path}\"; echo value'"
        );
        assert_eq!(
            resolve_config_value_uncached(&command, None).as_deref(),
            Some("value")
        );
        assert_eq!(
            resolve_config_value_uncached(&command, None).as_deref(),
            Some("value")
        );
        assert_eq!(read_counter(&counter_file), "2");
    }

    #[test]
    fn uses_stdin_when_the_configured_windows_shell_requires_it() {
        let _fixture = Fixture::new();
        if cfg!(windows) {
            return;
        }
        stub_get_shell_config(Some(ShellConfig {
            shell: "/bin/bash".to_owned(),
            args: vec!["-s".to_owned()],
            command_transport: Some(CommandTransport::Stdin),
        }));
        stub_platform(Some("win32"));
        let expansion = "${name}";
        let result = resolve_config_value_uncached(
            &format!("!name='World'; echo \"Hello, {expansion}!\""),
            None,
        );
        stub_platform(None);
        assert_eq!(result.as_deref(), Some("Hello, World!"));
    }

    // #12340: Git Bash cuts quoted arguments after about 8 KB and splits unquoted ones at newlines.
    #[test]
    fn passes_the_command_in_an_environment_variable_to_windows_bash() {
        let _fixture = Fixture::new();
        let host_bash = if cfg!(windows) {
            format!(
                "{}\\Git\\bin\\bash.exe",
                std::env::var("ProgramFiles").unwrap_or_default()
            )
        } else {
            "/bin/bash".to_owned()
        };
        // test.skipIf(!existsSync(hostBash))
        if !Path::new(&host_bash).exists() {
            return;
        }
        stub_platform(Some("win32"));
        let config = get_shell_config(Some(&host_bash)).unwrap();
        stub_platform(None);
        assert_eq!(config.command_transport, Some(CommandTransport::Env));
        stub_get_shell_config(Some(config));

        assert_eq!(
            resolve_config_value_uncached(&format!("!# {}\necho value", "a ".repeat(10_000)), None)
                .as_deref(),
            Some("value")
        );
        assert_eq!(resolve_config_value_uncached("!true\nfalse", None), None);
    }
}
