//! Port of packages/coding-agent/src/utils/child-process.ts at upstream 0b251093e.
//!
//! Not ported: `spawnProcess`: callers that stream a child's output are out of scope (PLAN.md section 2, "Modules of pi-coding-agent").
//! Not ported: `waitForChildProcess`, `EXIT_STDIO_GRACE_MS`: they wait on a `spawnProcess` child.
//!
//! Deviations from upstream:
//! - Node's `spawnSync` options and result become [`SpawnSyncOptions`] and [`SpawnSyncReturns`], with the fields
//!   callers in scope use. Output is always decoded as UTF-8 (the `encoding: "utf-8"` every caller passes), with
//!   invalid bytes replaced by U+FFFD as Node's decoder does. A stream that is not piped reads as an empty string
//!   where Node gives `null`. `maxBuffer` is not ported: output is never cut.
//! - `cross-spawn` on Windows is not ported. It finds `.cmd` shims and shebang scripts on PATH; std's `Command`
//!   finds `.exe` files on PATH itself.
//! - The child starts through pi-spawn, which on macOS gives it only its stdio and no socket or pipe another thread
//!   is making (Rust-only, PORTING.md, "Deviations from upstream"; upstream relies on Node running JavaScript on one
//!   thread).
//! - A timeout sends SIGTERM, Node's default `killSignal`, on Unix and kills the process elsewhere. The result's
//!   `signal` names the signal that ended the child, as Node's does.

use std::io::{self, Read, Write};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use pi_spawn::{BlockingChild, Command, Stdio};

/// One entry of Node's `stdio` option.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StdioOption {
    /// `"pipe"`: the parent reads the stream, or writes `input` to stdin.
    #[default]
    Pipe,
    /// `"ignore"`: the stream is connected to the null device.
    Ignore,
    /// `"inherit"`: the child shares the parent's stream.
    Inherit,
}

/// Node's `SpawnSyncOptionsWithStringEncoding`, as far as callers in scope use it.
#[derive(Debug, Clone, Default)]
pub struct SpawnSyncOptions {
    /// `stdio` as `[stdin, stdout, stderr]`. Node's default is `"pipe"` for all three.
    pub stdio: [StdioOption; 3],
    /// `cwd`: the child's working directory, the parent's when `None`.
    pub cwd: Option<String>,
    /// `env`: the child's whole environment, the parent's when `None`.
    pub env: Option<Vec<(String, String)>>,
    /// `input`: written to a piped stdin, which is then closed.
    pub input: Option<String>,
    /// `timeout` in milliseconds: the child is killed when it runs longer.
    pub timeout: Option<Duration>,
}

/// The `error` of a [`SpawnSyncReturns`]: the child could not start, or it timed out.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct SpawnSyncError {
    /// Node's `error.code`, such as `ENOENT` or `ETIMEDOUT`.
    pub code: String,
    /// Node's message, `spawnSync <command> <code>`.
    pub message: String,
}

impl SpawnSyncError {
    fn new(command: &str, code: &str) -> Self {
        Self {
            code: code.to_owned(),
            message: format!("spawnSync {command} {code}"),
        }
    }
}

/// Node's `SpawnSyncReturns<string>`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SpawnSyncReturns {
    /// The child's process id, 0 when it did not start.
    pub pid: u32,
    pub stdout: String,
    pub stderr: String,
    /// The exit code, `None` when a signal ended the child or it did not start.
    pub status: Option<i32>,
    /// The name of the signal that ended the child, such as `SIGTERM`.
    pub signal: Option<String>,
    pub error: Option<SpawnSyncError>,
}

pub fn spawn_process_sync(
    command: &str,
    args: &[&str],
    options: &SpawnSyncOptions,
) -> SpawnSyncReturns {
    node_spawn_sync(command, args, options)
}

/// Node's `child_process.spawnSync` with a string encoding.
fn node_spawn_sync(command: &str, args: &[&str], options: &SpawnSyncOptions) -> SpawnSyncReturns {
    let mut child_command = Command::new(command);
    child_command.args(args);
    if let Some(cwd) = &options.cwd {
        child_command.current_dir(cwd);
    }
    if let Some(env) = &options.env {
        child_command.env_clear();
        child_command.envs(env.iter().map(|(key, value)| (key, value)));
    }
    let [stdin, stdout, stderr] = options.stdio;
    child_command.stdin(to_stdio(stdin));
    child_command.stdout(to_stdio(stdout));
    child_command.stderr(to_stdio(stderr));

    let mut child = match child_command.spawn_blocking() {
        Ok(child) => child,
        Err(error) => {
            return SpawnSyncReturns {
                error: Some(SpawnSyncError::new(command, errno_code(&error))),
                ..SpawnSyncReturns::default()
            };
        }
    };
    let pid = child.id();

    let stdin_writer = child.stdin.take().map(|mut pipe| {
        let input = options.input.clone().unwrap_or_default();
        thread::spawn(move || {
            // A child that exits without reading its input closes the pipe; Node ignores that EPIPE too.
            let _ = pipe.write_all(input.as_bytes());
        })
    });
    let stdout_reader = child.stdout.take().map(read_to_end);
    let stderr_reader = child.stderr.take().map(read_to_end);

    let (exit, timed_out) = wait_with_timeout(&mut child, options.timeout);

    if let Some(writer) = stdin_writer {
        let _ = writer.join();
    }
    let stdout = join_output(stdout_reader);
    let stderr = join_output(stderr_reader);

    let (status, signal) = match &exit {
        Ok(status) => (status.code(), exit_signal(status)),
        Err(_) => (None, None),
    };
    let error = if timed_out {
        Some(SpawnSyncError::new(command, "ETIMEDOUT"))
    } else {
        exit.err()
            .map(|error| SpawnSyncError::new(command, errno_code(&error)))
    };
    SpawnSyncReturns {
        pid,
        stdout,
        stderr,
        status,
        signal,
        error,
    }
}

fn to_stdio(option: StdioOption) -> Stdio {
    match option {
        StdioOption::Pipe => Stdio::piped(),
        StdioOption::Ignore => Stdio::null(),
        StdioOption::Inherit => Stdio::inherit(),
    }
}

fn read_to_end(mut pipe: impl Read + Send + 'static) -> JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = pipe.read_to_end(&mut bytes);
        bytes
    })
}

fn join_output(reader: Option<JoinHandle<Vec<u8>>>) -> String {
    reader
        .and_then(|reader| reader.join().ok())
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_default()
}

/// Waits for the child, killing it once `timeout` passed. Returns its exit status and whether it timed out.
fn wait_with_timeout(
    child: &mut BlockingChild,
    timeout: Option<Duration>,
) -> (io::Result<std::process::ExitStatus>, bool) {
    let Some(timeout) = timeout else {
        return (child.wait(), false);
    };
    let deadline = Instant::now() + timeout;
    let mut interval = Duration::from_millis(1);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return (Ok(status), false),
            Ok(None) => {}
            Err(error) => return (Err(error), false),
        }
        let now = Instant::now();
        if now >= deadline {
            kill_on_timeout(child);
            return (child.wait(), true);
        }
        thread::sleep(interval.min(deadline - now));
        interval = (interval * 2).min(Duration::from_millis(10));
    }
}

#[cfg(unix)]
fn kill_on_timeout(child: &mut BlockingChild) {
    let Ok(pid) = libc::pid_t::try_from(child.id()) else {
        let _ = child.kill();
        return;
    };
    // SAFETY: `kill` takes plain integers; the child has not been reaped yet, so its pid is still its own.
    unsafe {
        libc::kill(pid, libc::SIGTERM);
    }
}

#[cfg(not(unix))]
fn kill_on_timeout(child: &mut BlockingChild) {
    let _ = child.kill();
}

#[cfg(unix)]
fn exit_signal(status: &std::process::ExitStatus) -> Option<String> {
    use std::os::unix::process::ExitStatusExt;
    status.signal().map(signal_name)
}

#[cfg(not(unix))]
fn exit_signal(_status: &std::process::ExitStatus) -> Option<String> {
    None
}

/// Node's name for a signal number, as `os.constants.signals` has it.
#[cfg(unix)]
fn signal_name(signal: i32) -> String {
    let name = match signal {
        libc::SIGHUP => "SIGHUP",
        libc::SIGINT => "SIGINT",
        libc::SIGQUIT => "SIGQUIT",
        libc::SIGILL => "SIGILL",
        libc::SIGTRAP => "SIGTRAP",
        libc::SIGABRT => "SIGABRT",
        libc::SIGBUS => "SIGBUS",
        libc::SIGFPE => "SIGFPE",
        libc::SIGKILL => "SIGKILL",
        libc::SIGUSR1 => "SIGUSR1",
        libc::SIGSEGV => "SIGSEGV",
        libc::SIGUSR2 => "SIGUSR2",
        libc::SIGPIPE => "SIGPIPE",
        libc::SIGALRM => "SIGALRM",
        libc::SIGTERM => "SIGTERM",
        libc::SIGCHLD => "SIGCHLD",
        libc::SIGCONT => "SIGCONT",
        libc::SIGSTOP => "SIGSTOP",
        libc::SIGTSTP => "SIGTSTP",
        libc::SIGTTIN => "SIGTTIN",
        libc::SIGTTOU => "SIGTTOU",
        libc::SIGURG => "SIGURG",
        libc::SIGXCPU => "SIGXCPU",
        libc::SIGXFSZ => "SIGXFSZ",
        libc::SIGVTALRM => "SIGVTALRM",
        libc::SIGPROF => "SIGPROF",
        libc::SIGWINCH => "SIGWINCH",
        libc::SIGIO => "SIGIO",
        libc::SIGSYS => "SIGSYS",
        other => return other.to_string(),
    };
    name.to_owned()
}

/// Node's errno name for a failed spawn or wait, such as `ENOENT`.
fn errno_code(error: &io::Error) -> &'static str {
    #[cfg(unix)]
    if let Some(errno) = error.raw_os_error() {
        match errno {
            libc::ENOENT => return "ENOENT",
            libc::EACCES => return "EACCES",
            libc::EPERM => return "EPERM",
            libc::ENOTDIR => return "ENOTDIR",
            libc::ENOEXEC => return "ENOEXEC",
            libc::E2BIG => return "E2BIG",
            libc::EMFILE => return "EMFILE",
            libc::ENFILE => return "ENFILE",
            libc::EAGAIN => return "EAGAIN",
            libc::ENOMEM => return "ENOMEM",
            libc::EINVAL => return "EINVAL",
            _ => {}
        }
    }
    match error.kind() {
        io::ErrorKind::NotFound => "ENOENT",
        io::ErrorKind::PermissionDenied => "EACCES",
        io::ErrorKind::InvalidInput => "EINVAL",
        _ => "UNKNOWN",
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn piped() -> SpawnSyncOptions {
        SpawnSyncOptions {
            stdio: [StdioOption::Ignore, StdioOption::Pipe, StdioOption::Pipe],
            ..SpawnSyncOptions::default()
        }
    }

    #[test]
    fn returns_output_and_status() {
        let result = spawn_process_sync(
            "/bin/sh",
            &["-c", "printf out; printf err >&2; exit 3"],
            &piped(),
        );
        assert_eq!(result.stdout, "out");
        assert_eq!(result.stderr, "err");
        assert_eq!(result.status, Some(3));
        assert_eq!(result.signal, None);
        assert_eq!(result.error, None);
        assert!(result.pid > 0);
    }

    #[test]
    fn reports_a_missing_command_as_enoent() {
        let result = spawn_process_sync("pi-no-such-command-xyz", &[], &piped());
        assert_eq!(result.status, None);
        assert_eq!(
            result.error,
            Some(SpawnSyncError {
                code: "ENOENT".to_owned(),
                message: "spawnSync pi-no-such-command-xyz ENOENT".to_owned(),
            })
        );
    }

    #[test]
    fn writes_input_to_a_piped_stdin() {
        let options = SpawnSyncOptions {
            input: Some("hello\n".to_owned()),
            ..SpawnSyncOptions::default()
        };
        let result = spawn_process_sync("/bin/cat", &[], &options);
        assert_eq!(result.stdout, "hello\n");
        assert_eq!(result.status, Some(0));
    }

    #[test]
    fn passes_cwd_and_env() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = std::fs::canonicalize(dir.path())
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let options = SpawnSyncOptions {
            cwd: Some(cwd.clone()),
            env: Some(vec![("PI_TEST_VALUE".to_owned(), "42".to_owned())]),
            ..piped()
        };
        let result = spawn_process_sync(
            "/bin/sh",
            &["-c", "pwd; printf '%s' \"$PI_TEST_VALUE\""],
            &options,
        );
        assert_eq!(result.stdout, format!("{cwd}\n42"));
    }

    #[test]
    fn kills_a_child_that_runs_past_its_timeout() {
        let options = SpawnSyncOptions {
            timeout: Some(Duration::from_millis(50)),
            ..piped()
        };
        let started = Instant::now();
        let result = spawn_process_sync("/bin/sleep", &["60"], &options);
        // The signal shows the timeout killed the child. The limit, half the child's minute, catches a wait for it to
        // exit and leaves a loaded machine plenty of time.
        assert!(started.elapsed() < Duration::from_secs(30));
        assert_eq!(result.status, None);
        assert_eq!(result.signal.as_deref(), Some("SIGTERM"));
        assert_eq!(
            result.error.map(|error| error.message),
            Some("spawnSync /bin/sleep ETIMEDOUT".to_owned())
        );
    }
}
