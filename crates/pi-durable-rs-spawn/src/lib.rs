//! Starts child processes that get only the descriptors they are given.
//!
//! On macOS a socket or pipe gets close-on-exec only after it is made (there is no `SOCK_CLOEXEC` or `pipe2`), so a
//! child that std or tokio starts on another thread in that moment inherits it and holds it until it exits. A git
//! child held an OAuth callback server's port that way in the agent app.
//!
//! On macOS this crate starts a child with `posix_spawn` and Apple's `POSIX_SPAWN_CLOEXEC_DEFAULT`, through nix's
//! safe wrapper, so the child gets only its three standard streams. It finds and starts the program as libuv does for
//! Node on macOS: `posix_spawn` on each candidate path, so the errors a spawn fails with (EACCES for a directory
//! that cannot be entered, ENOEXEC for a file without `#!`, ELOOP) are libuv's. A child with a working directory
//! changes to it with `posix_spawn_file_actions_addchdir_np`, as libuv does. nix has no wrapper for that function,
//! so `posix_spawn.rs` calls it through libc in `add_chdir`, the crate's one `unsafe` block; the crate denies
//! `unsafe_code` everywhere else. A child starts with every signal at its default and none blocked, as libuv's
//! `POSIX_SPAWN_SETSIGDEF` with a full set gives Node's children, so a signal the parent ignores (SIGHUP under nohup)
//! is not ignored in the child. A child is waited for on `SIGCHLD`, as tokio does. On other systems the child starts
//! through std's and tokio's `Command`, since Linux sets close-on-exec in the same call that makes a descriptor.
//! There std resets only SIGPIPE to its default.
//!
//! A child still holds a copy of every descriptor while `posix_spawn` runs, so a port bound right then can look taken
//! for a moment. Code that binds a fixed port that must be free does it inside [`while_no_child_is_starting`], a lock
//! under which no child starts, as Go's `ForkLock` does. A listener on port 0 needs no lock.
//!
//! Modeled on the agent app's `crates/spawn`. The differences: [`Child::id`] returns `Option<u32>`, `None` once the
//! child was reaped, [`Command::kill_on_drop`] takes a `bool` and [`Command::process_group`] a group id, as tokio's do,
//! and [`Command::spawn_blocking`] gives a [`BlockingChild`] for code that runs outside a tokio runtime. The app's
//! crate changes directory with `/usr/bin/env -C`; this one uses `addchdir`, since `env` reads a program path with `=`
//! in it as a variable and runs a file without `#!` through `sh`.
//!
//! [`Command::pass_fd`] hands a child a descriptor at a fixed number above 2, as Node's extra `stdio` entries do. On
//! macOS it is one more dup2 file action, from a source moved above every target number first; elsewhere the
//! command-fds crate does the dup2 between fork and exec, with its `unsafe` inside that crate.

#![deny(unsafe_code)]
#![warn(missing_docs)]

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Output};
use std::sync::{PoisonError, RwLock};

#[cfg(target_vendor = "apple")]
#[path = "posix_spawn.rs"]
mod imp;
#[cfg(not(target_vendor = "apple"))]
#[path = "std_spawn.rs"]
mod imp;
// The tests start `sh` and check Unix descriptors, signals and process groups.
#[cfg(all(test, unix))]
mod tests;

pub use imp::{
    BlockingChild, BlockingChildStderr, BlockingChildStdin, BlockingChildStdout, Child,
    ChildStderr, ChildStdin, ChildStdout,
};

/// Held for reading while a child starts, for writing by [`while_no_child_is_starting`].
static STARTING_CHILDREN: RwLock<()> = RwLock::new(());

/// Runs `work` while no child starts, so no child holds a copy of a descriptor `work` closes or of a socket it binds.
/// Bind a fixed port that must be free in here; port 0 needs no lock.
pub fn while_no_child_is_starting<T>(work: impl FnOnce() -> T) -> T {
    let _no_child_starts = STARTING_CHILDREN
        .write()
        .unwrap_or_else(PoisonError::into_inner);
    work()
}

/// Binds a TCP listener on `host` and `port`, as tokio's `TcpListener::bind((host, port))` does. A fixed port is bound
/// inside [`while_no_child_is_starting`], so no child that is starting holds a copy of a socket that was on the port;
/// port 0 is bound without the lock.
pub async fn bind_tcp_listener(host: &str, port: u16) -> io::Result<tokio::net::TcpListener> {
    if port == 0 {
        return tokio::net::TcpListener::bind((host, port)).await;
    }
    let addresses: Vec<std::net::SocketAddr> =
        tokio::net::lookup_host((host, port)).await?.collect();
    let bound = while_no_child_is_starting(|| std::net::TcpListener::bind(&addresses[..]))?;
    bound.set_nonblocking(true)?;
    tokio::net::TcpListener::from_std(bound)
}

/// Runs `start` while no [`while_no_child_is_starting`] runs.
fn while_starting<T>(start: impl FnOnce() -> T) -> T {
    let _starting = STARTING_CHILDREN
        .read()
        .unwrap_or_else(PoisonError::into_inner);
    start()
}

/// Where a child's standard stream goes, as std's and tokio's `Stdio`.
pub struct Stdio(Source);

enum Source {
    Null,
    Inherit,
    Piped,
    Given(File),
}

impl Stdio {
    /// The stream is connected to the null device.
    pub fn null() -> Stdio {
        Stdio(Source::Null)
    }

    /// The child shares the parent's stream.
    pub fn inherit() -> Stdio {
        Stdio(Source::Inherit)
    }

    /// A new pipe connects the stream to the parent, on [`Child`] or [`BlockingChild`].
    pub fn piped() -> Stdio {
        Stdio(Source::Piped)
    }
}

impl From<File> for Stdio {
    fn from(file: File) -> Stdio {
        Stdio(Source::Given(file))
    }
}

#[cfg(unix)]
impl From<std::os::fd::OwnedFd> for Stdio {
    fn from(fd: std::os::fd::OwnedFd) -> Stdio {
        Stdio(Source::Given(File::from(fd)))
    }
}

#[derive(Clone, Copy)]
enum Stream {
    Input,
    Output,
    Error,
}

/// What a stream that was not set gets: `spawn` and `status` inherit all three, `output` reads nothing and collects
/// the two outputs, as std and tokio do.
#[derive(Clone, Copy)]
enum Unset {
    Inherited,
    Collected,
}

impl Unset {
    fn source(self, stream: Stream) -> Source {
        match (self, stream) {
            (Unset::Inherited, _) => Source::Inherit,
            (Unset::Collected, Stream::Input) => Source::Null,
            (Unset::Collected, Stream::Output | Stream::Error) => Source::Piped,
        }
    }
}

enum Env {
    /// The parent's environment with these changes; `None` removes a variable.
    Inherited(BTreeMap<OsString, Option<OsString>>),
    /// Only these variables.
    Cleared(BTreeMap<OsString, OsString>),
}

impl Env {
    fn set(&mut self, key: &OsStr, value: &OsStr) {
        match self {
            Env::Inherited(changes) => {
                changes.insert(key.to_owned(), Some(value.to_owned()));
            }
            Env::Cleared(vars) => {
                vars.insert(key.to_owned(), value.to_owned());
            }
        }
    }

    fn remove(&mut self, key: &OsStr) {
        match self {
            Env::Inherited(changes) => {
                changes.insert(key.to_owned(), None);
            }
            Env::Cleared(vars) => {
                vars.remove(key);
            }
        }
    }
}

#[derive(Clone, Copy)]
enum WhenDropped {
    KeepsRunning,
    Killed,
}

/// A child process to start, as tokio's `Command`.
pub struct Command {
    program: OsString,
    args: Vec<OsString>,
    directory: Option<PathBuf>,
    env: Env,
    stdin: Option<Stdio>,
    stdout: Option<Stdio>,
    stderr: Option<Stdio>,
    #[cfg(unix)]
    process_group: Option<i32>,
    /// Descriptors the child gets at these numbers, from [`Command::pass_fd`].
    #[cfg(unix)]
    passed: Vec<(std::os::fd::RawFd, std::os::fd::OwnedFd)>,
    #[cfg(windows)]
    creation_flags: u32,
    when_dropped: WhenDropped,
}

impl Command {
    /// A command that runs `program`, without arguments, in the parent's directory and environment, with the three
    /// standard streams inherited.
    pub fn new(program: impl AsRef<OsStr>) -> Command {
        Command {
            program: program.as_ref().to_owned(),
            args: Vec::new(),
            directory: None,
            env: Env::Inherited(BTreeMap::new()),
            stdin: None,
            stdout: None,
            stderr: None,
            #[cfg(unix)]
            process_group: None,
            #[cfg(unix)]
            passed: Vec::new(),
            #[cfg(windows)]
            creation_flags: 0,
            when_dropped: WhenDropped::KeepsRunning,
        }
    }

    /// Adds an argument.
    pub fn arg(&mut self, arg: impl AsRef<OsStr>) -> &mut Command {
        self.args.push(arg.as_ref().to_owned());
        self
    }

    /// Adds arguments.
    pub fn args(&mut self, args: impl IntoIterator<Item = impl AsRef<OsStr>>) -> &mut Command {
        self.args
            .extend(args.into_iter().map(|arg| arg.as_ref().to_owned()));
        self
    }

    /// The child's working directory. A relative program path is resolved against it, as std does on Unix.
    pub fn current_dir(&mut self, directory: impl AsRef<Path>) -> &mut Command {
        self.directory = Some(directory.as_ref().to_owned());
        self
    }

    /// Sets an environment variable of the child.
    pub fn env(&mut self, key: impl AsRef<OsStr>, value: impl AsRef<OsStr>) -> &mut Command {
        self.env.set(key.as_ref(), value.as_ref());
        self
    }

    /// Sets environment variables of the child.
    pub fn envs(
        &mut self,
        vars: impl IntoIterator<Item = (impl AsRef<OsStr>, impl AsRef<OsStr>)>,
    ) -> &mut Command {
        for (key, value) in vars {
            self.env.set(key.as_ref(), value.as_ref());
        }
        self
    }

    /// Removes an environment variable from the child's environment.
    pub fn env_remove(&mut self, key: impl AsRef<OsStr>) -> &mut Command {
        self.env.remove(key.as_ref());
        self
    }

    /// Starts the child with only the variables set after this call.
    pub fn env_clear(&mut self) -> &mut Command {
        self.env = Env::Cleared(BTreeMap::new());
        self
    }

    /// The value of `key` set on this command with [`Command::env`] or [`Command::envs`]. `None` for a variable the
    /// command did not set, removed or cleared, even one the child inherits from the parent.
    pub fn get_env(&self, key: impl AsRef<OsStr>) -> Option<&OsStr> {
        match &self.env {
            Env::Inherited(changes) => changes.get(key.as_ref())?.as_deref(),
            Env::Cleared(vars) => vars.get(key.as_ref()).map(OsString::as_os_str),
        }
    }

    /// The child's standard input. [`Command::spawn`] inherits it when unset.
    pub fn stdin(&mut self, stdio: impl Into<Stdio>) -> &mut Command {
        self.stdin = Some(stdio.into());
        self
    }

    /// The child's standard output. [`Command::spawn`] inherits it when unset, and [`Command::output`] pipes it.
    pub fn stdout(&mut self, stdio: impl Into<Stdio>) -> &mut Command {
        self.stdout = Some(stdio.into());
        self
    }

    /// The child's standard error. [`Command::spawn`] inherits it when unset, and [`Command::output`] pipes it.
    pub fn stderr(&mut self, stdio: impl Into<Stdio>) -> &mut Command {
        self.stderr = Some(stdio.into());
        self
    }

    /// Hands the child `fd` as descriptor `number`, which must be above 2, as an extra entry in Node's
    /// `child_process` `stdio` array does: Chromium's `--remote-debugging-pipe` reads fd 3 and writes fd 4. Every
    /// child the command starts gets a copy; the command keeps `fd` open until it is dropped. Starting a child fails
    /// with `InvalidInput` when a number is 2 or below or passed twice.
    #[cfg(unix)]
    pub fn pass_fd(
        &mut self,
        fd: impl Into<std::os::fd::OwnedFd>,
        number: std::os::fd::RawFd,
    ) -> &mut Command {
        self.passed.push((number, fd.into()));
        self
    }

    /// Puts the child in process group `group`; 0 makes a new group led by the child, as `setpgid(0, 0)` does.
    #[cfg(unix)]
    pub fn process_group(&mut self, group: i32) -> &mut Command {
        self.process_group = Some(group);
        self
    }

    /// Windows process creation flags, as std's `CommandExt::creation_flags`.
    #[cfg(windows)]
    pub fn creation_flags(&mut self, flags: u32) -> &mut Command {
        self.creation_flags = flags;
        self
    }

    /// Whether dropping the [`Child`] or [`BlockingChild`] kills the child with SIGKILL. Either way a dropped child
    /// is reaped once it exits.
    pub fn kill_on_drop(&mut self, kill_on_drop: bool) -> &mut Command {
        self.when_dropped = if kill_on_drop {
            WhenDropped::Killed
        } else {
            WhenDropped::KeepsRunning
        };
        self
    }

    /// Starts the child. Its pipes are tokio pipes, so this runs inside a tokio runtime.
    pub fn spawn(&mut self) -> io::Result<Child> {
        imp::spawn(self, Unset::Inherited)
    }

    /// Starts the child with pipes that block, for code outside a tokio runtime.
    pub fn spawn_blocking(&mut self) -> io::Result<BlockingChild> {
        imp::spawn_blocking(self, Unset::Inherited)
    }

    /// Starts the child, waits for it to exit and collects its output. Standard output and error are piped unless
    /// set, and standard input is the null device unless set, as tokio's `Command::output` does.
    pub fn output(&mut self) -> impl Future<Output = io::Result<Output>> + use<> {
        let child = imp::spawn(self, Unset::Collected);
        async move { child?.wait_with_output().await }
    }

    /// Starts the child and waits for it to exit.
    pub fn status(&mut self) -> impl Future<Output = io::Result<ExitStatus>> + use<> {
        let child = self.spawn();
        async move { child?.wait().await }
    }

    /// [`Command::output`] for code outside a tokio runtime.
    pub fn output_blocking(&mut self) -> io::Result<Output> {
        imp::spawn_blocking(self, Unset::Collected)?.wait_with_output()
    }

    /// [`Command::status`] for code outside a tokio runtime.
    pub fn status_blocking(&mut self) -> io::Result<ExitStatus> {
        self.spawn_blocking()?.wait()
    }

    /// The descriptors from [`Command::pass_fd`], checked: every number above 2 and none twice.
    #[cfg(unix)]
    fn passed_fds(
        &self,
    ) -> io::Result<impl Iterator<Item = (std::os::fd::RawFd, std::os::fd::BorrowedFd<'_>)>> {
        use std::os::fd::AsFd as _;
        let mut numbers = std::collections::BTreeSet::new();
        for (number, _) in &self.passed {
            if *number <= 2 || !numbers.insert(*number) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("descriptor {number} is a standard stream or passed twice"),
                ));
            }
        }
        Ok(self.passed.iter().map(|(number, fd)| (*number, fd.as_fd())))
    }

    /// Where `stream` goes. A given file is a copy, so the command can start more children.
    fn source(&self, stream: Stream, unset: Unset) -> io::Result<Source> {
        let set = match stream {
            Stream::Input => &self.stdin,
            Stream::Output => &self.stdout,
            Stream::Error => &self.stderr,
        };
        Ok(match set.as_ref().map(|stdio| &stdio.0) {
            None => unset.source(stream),
            Some(Source::Null) => Source::Null,
            Some(Source::Inherit) => Source::Inherit,
            Some(Source::Piped) => Source::Piped,
            Some(Source::Given(file)) => Source::Given(file.try_clone()?),
        })
    }
}

/// Runs the README's example as a doctest.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
