//! macOS: children start through `posix_spawn` with `POSIX_SPAWN_CLOEXEC_DEFAULT`, so they get only their standard
//! streams. See the crate's header.

use std::collections::BTreeMap;
use std::ffi::{CStr, CString, OsStr, OsString};
use std::fs::{File, OpenOptions};
use std::io::{self, Read as _};
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::Path;
use std::process::{ExitStatus, Output};

use nix::errno::Errno;
use nix::spawn::{PosixSpawnAttr, PosixSpawnFileActions, PosixSpawnFlags, posix_spawn};
use nix::sys::signal::SigSet;
use rustix::process::{Pid, Signal, WaitOptions};
use tokio::io::AsyncReadExt as _;
use tokio::net::unix::pipe;
use tokio::signal::unix::{SignalKind, signal};

use crate::{Command, Env, Source, Stream, Unset, WhenDropped, while_starting};

/// The write end of a piped standard input of a [`Child`].
pub type ChildStdin = pipe::Sender;
/// The read end of a piped standard output of a [`Child`].
pub type ChildStdout = pipe::Receiver;
/// The read end of a piped standard error of a [`Child`].
pub type ChildStderr = pipe::Receiver;
/// The write end of a piped standard input of a [`BlockingChild`].
pub type BlockingChildStdin = io::PipeWriter;
/// The read end of a piped standard output of a [`BlockingChild`].
pub type BlockingChildStdout = io::PipeReader;
/// The read end of a piped standard error of a [`BlockingChild`].
pub type BlockingChildStderr = io::PipeReader;

/// Closes every descriptor the file actions do not name in the child.
const GIVEN_DESCRIPTORS_ONLY: PosixSpawnFlags =
    PosixSpawnFlags::from_bits_retain(nix::libc::POSIX_SPAWN_CLOEXEC_DEFAULT);
/// The search path when the child has no `PATH`: libuv's `_PATH_DEFPATH`.
const SEARCHED_WITHOUT_A_PATH: &str = "/usr/bin:/bin";
/// The longest program name libuv looks up on the `PATH`, macOS's `NAME_MAX`; a longer one fails with ENAMETOOLONG.
const NAME_MAX: usize = 255;
/// macOS's `PATH_MAX`: libuv skips a `PATH` entry this long or longer.
const PATH_MAX: usize = 1024;
const NULL_DEVICE: &str = "/dev/null";

pub(crate) fn spawn(command: &Command, unset: Unset) -> io::Result<Child> {
    Child::new(start(command, unset)?)
}

pub(crate) fn spawn_blocking(command: &Command, unset: Unset) -> io::Result<BlockingChild> {
    Ok(BlockingChild::new(start(command, unset)?))
}

impl Stream {
    fn number(self) -> RawFd {
        match self {
            Stream::Input => 0,
            Stream::Output => 1,
            Stream::Error => 2,
        }
    }

    fn null(self) -> io::Result<File> {
        match self {
            Stream::Input => File::open(NULL_DEVICE),
            Stream::Output | Stream::Error => OpenOptions::new().write(true).open(NULL_DEVICE),
        }
    }
}

impl Env {
    fn vars(&self) -> BTreeMap<OsString, OsString> {
        match self {
            Env::Cleared(vars) => vars.clone(),
            Env::Inherited(changes) => {
                let mut vars: BTreeMap<OsString, OsString> = std::env::vars_os().collect();
                for (key, value) in changes {
                    match value {
                        Some(value) => vars.insert(key.clone(), value.clone()),
                        None => vars.remove(key),
                    };
                }
                vars
            }
        }
    }
}

/// A child that started, with the parent's ends of its pipes.
struct Started {
    process: Process,
    stdin: Option<OwnedFd>,
    stdout: Option<OwnedFd>,
    stderr: Option<OwnedFd>,
    when_dropped: WhenDropped,
}

fn start(command: &Command, unset: Unset) -> io::Result<Started> {
    let vars = command.env.vars();
    let argv = std::iter::once(command.program.as_os_str())
        .chain(command.args.iter().map(OsString::as_os_str))
        .map(c_string)
        .collect::<io::Result<Vec<_>>>()?;
    let envp = vars
        .iter()
        .map(|(key, value)| {
            let mut pair = key.clone();
            pair.push("=");
            pair.push(value);
            c_string(&pair)
        })
        .collect::<io::Result<Vec<_>>>()?;
    let passed = command.passed_fds()?.collect::<Vec<_>>();
    let mut wiring = Wiring::new(passed.iter().map(|(number, _)| *number))?;
    let stdin = wiring.connect(Stream::Input, command, unset)?;
    let stdout = wiring.connect(Stream::Output, command, unset)?;
    let stderr = wiring.connect(Stream::Error, command, unset)?;
    for (number, fd) in passed {
        wiring.dup(fd, number)?;
    }
    if let Some(directory) = &command.directory {
        add_chdir(&mut wiring.actions, &c_string(directory.as_os_str())?)?;
    }
    let attributes = attributes(command)?;
    let pid = while_starting(|| {
        resolve_and_spawn(command, &vars, |path| {
            posix_spawn(path, &wiring.actions, &attributes, &argv, &envp)
        })
    })?;
    drop(wiring);
    Ok(Started {
        process: Process::running(pid)?,
        stdin,
        stdout,
        stderr,
        when_dropped: command.when_dropped,
    })
}

/// Has the child change to `directory` before it runs its program, as libuv does on macOS. nix has no wrapper for
/// `posix_spawn_file_actions_addchdir_np`, so this is the crate's one `unsafe` call.
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
fn add_chdir(actions: &mut PosixSpawnFileActions, directory: &CStr) -> io::Result<()> {
    const _: () = assert!(
        size_of::<PosixSpawnFileActions>() == size_of::<libc::posix_spawn_file_actions_t>()
    );
    let raw = std::ptr::from_mut(actions).cast::<libc::posix_spawn_file_actions_t>();
    // SAFETY: nix declares `PosixSpawnFileActions` `#[repr(transparent)]` over the `posix_spawn_file_actions_t` its
    // `init` set up, so `raw` points to an initialized one that `actions` borrows mutably for the call. `directory`
    // is NUL-terminated and outlives the call, which copies it.
    match unsafe { libc::posix_spawn_file_actions_addchdir_np(raw, directory.as_ptr()) } {
        0 => Ok(()),
        error => Err(io::Error::from_raw_os_error(error)),
    }
}

/// Fails with ENOTSUP: of Apple's systems, only macOS has `posix_spawn_file_actions_addchdir_np`.
#[cfg(not(target_os = "macos"))]
fn add_chdir(_: &mut PosixSpawnFileActions, _: &CStr) -> io::Result<()> {
    Err(io::Error::from(Errno::ENOTSUP))
}

/// Starts the program with `spawn` as libuv's `uv__spawn_resolve_and_spawn` does on macOS: a program with a slash
/// as it is, relative to the child's directory, and one without in each entry of the child's `PATH` in turn
/// (`/usr/bin:/bin` without one). An entry where `posix_spawn` fails with EACCES, ENOENT or ENOTDIR moves on to the
/// next; any other error, such as ENOEXEC or ELOOP, ends the search. After the last entry, EACCES from any entry
/// wins over ENOENT and ENOTDIR.
fn resolve_and_spawn(
    command: &Command,
    vars: &BTreeMap<OsString, OsString>,
    mut spawn: impl FnMut(&Path) -> nix::Result<nix::unistd::Pid>,
) -> io::Result<nix::unistd::Pid> {
    let mut spawn_retried = |path: &Path| loop {
        match spawn(path) {
            Err(Errno::EINTR) => {}
            result => return result,
        }
    };
    let program = command.program.as_bytes();
    if program.contains(&b'/') {
        return Ok(spawn_retried(Path::new(&command.program))?);
    }
    if program.len() > NAME_MAX {
        return Err(io::Error::from(Errno::ENAMETOOLONG));
    }
    let searched = vars
        .get(OsStr::new("PATH"))
        .map_or(SEARCHED_WITHOUT_A_PATH.as_bytes(), |path| path.as_bytes());
    let mut seen_eacces = false;
    let mut error = Errno::ENOENT;
    for entry in searched.split(|byte| *byte == b':') {
        if entry.len() >= PATH_MAX {
            continue;
        }
        let mut candidate = entry.to_vec();
        if !entry.is_empty() {
            candidate.push(b'/');
        }
        candidate.extend_from_slice(program);
        match spawn_retried(Path::new(OsStr::from_bytes(&candidate))) {
            Ok(pid) => return Ok(pid),
            Err(Errno::EACCES) => seen_eacces = true,
            Err(skipped @ (Errno::ENOENT | Errno::ENOTDIR)) => error = skipped,
            Err(other) => return Err(io::Error::from(other)),
        }
    }
    Err(io::Error::from(if seen_eacces {
        Errno::EACCES
    } else {
        error
    }))
}

fn attributes(command: &Command) -> io::Result<PosixSpawnAttr> {
    let mut attributes = PosixSpawnAttr::init()?;
    // As libuv's `uv__spawn_set_posix_spawn_attrs` does: every signal at its default and none blocked. A signal the
    // parent ignores, such as SIGPIPE, which Rust ignores, or SIGHUP under nohup, is not ignored in the child.
    attributes.set_sigdefault(&SigSet::all())?;
    attributes.set_sigmask(&SigSet::empty())?;
    let mut flags = GIVEN_DESCRIPTORS_ONLY
        | PosixSpawnFlags::POSIX_SPAWN_SETSIGDEF
        | PosixSpawnFlags::POSIX_SPAWN_SETSIGMASK;
    if let Some(group) = command.process_group {
        attributes.set_pgroup(nix::unistd::Pid::from_raw(group))?;
        flags |= PosixSpawnFlags::POSIX_SPAWN_SETPGROUP;
    }
    attributes.set_flags(flags)?;
    Ok(attributes)
}

/// The file actions that give the child its descriptors, and the parent's descriptors they read from, closed here
/// once the child started.
struct Wiring {
    actions: PosixSpawnFileActions,
    held: Vec<OwnedFd>,
    /// The highest number the child gets a descriptor at. A source at this number or below moves above it first,
    /// so no dup2 overwrites a source a later one reads, such as two passed descriptors at each other's numbers.
    highest_target: RawFd,
}

impl Wiring {
    fn new(passed: impl Iterator<Item = RawFd>) -> io::Result<Wiring> {
        Ok(Wiring {
            actions: PosixSpawnFileActions::init()?,
            held: Vec::new(),
            highest_target: passed.fold(Stream::Error.number(), RawFd::max),
        })
    }

    /// Connects `stream` in the child and returns the parent's end of its pipe, if it is piped.
    fn connect(
        &mut self,
        stream: Stream,
        command: &Command,
        unset: Unset,
    ) -> io::Result<Option<OwnedFd>> {
        let target = stream.number();
        match command.source(stream, unset)? {
            Source::Inherit => {
                // With POSIX_SPAWN_CLOEXEC_DEFAULT, a dup2 onto itself keeps the descriptor open in the child.
                self.actions.add_dup2(target, target)?;
                Ok(None)
            }
            Source::Given(file) => {
                self.hold(OwnedFd::from(file), target)?;
                Ok(None)
            }
            Source::Null => {
                self.hold(OwnedFd::from(stream.null()?), target)?;
                Ok(None)
            }
            Source::Piped => {
                let (reader, writer) = io::pipe()?;
                let (childs, ours) = match stream {
                    Stream::Input => (OwnedFd::from(reader), OwnedFd::from(writer)),
                    Stream::Output | Stream::Error => {
                        (OwnedFd::from(writer), OwnedFd::from(reader))
                    }
                };
                self.hold(childs, target)?;
                Ok(Some(ours))
            }
        }
    }

    fn hold(&mut self, fd: OwnedFd, target: RawFd) -> io::Result<()> {
        self.dup(fd.as_fd(), target)?;
        self.held.push(fd);
        Ok(())
    }

    /// Gives the child `fd` at `target`, from a copy above every target if `fd` is at one or below.
    fn dup(&mut self, fd: BorrowedFd<'_>, target: RawFd) -> io::Result<()> {
        let source = if fd.as_raw_fd() > self.highest_target {
            fd.as_raw_fd()
        } else {
            let clear_of_every_target =
                rustix::io::fcntl_dupfd_cloexec(fd, self.highest_target + 1)?;
            let raw = clear_of_every_target.as_raw_fd();
            self.held.push(clear_of_every_target);
            raw
        };
        self.actions.add_dup2(source, target)?;
        Ok(())
    }
}

fn c_string(text: &OsStr) -> io::Result<CString> {
    CString::new(text.as_bytes())
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
}

#[derive(Clone, Copy)]
enum State {
    Running,
    Exited(ExitStatus),
}

/// A child's pid and whether it was reaped. Only this crate reaps it, with `waitpid` on its pid.
struct Process {
    pid: Pid,
    state: State,
}

impl Process {
    fn running(pid: nix::unistd::Pid) -> io::Result<Process> {
        let pid =
            Pid::from_raw(pid.as_raw()).ok_or_else(|| io::Error::from(rustix::io::Errno::SRCH))?;
        Ok(Process {
            pid,
            state: State::Running,
        })
    }

    fn id(&self) -> u32 {
        self.pid.as_raw_nonzero().get().unsigned_abs()
    }

    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        match self.state {
            State::Exited(status) => Ok(Some(status)),
            State::Running => {
                let reaped = rustix::process::waitpid(Some(self.pid), WaitOptions::NOHANG)?;
                Ok(reaped.map(|(_, status)| self.exited(status)))
            }
        }
    }

    /// Waits on SIGCHLD, as tokio does. The signal stream exists before each check, so an exit between the check
    /// and the wait still wakes it.
    async fn wait(&mut self) -> io::Result<ExitStatus> {
        let mut exits = signal(SignalKind::child())?;
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(status);
            }
            if exits.recv().await.is_none() {
                return Err(io::Error::other(
                    "the runtime stopped telling when children exit",
                ));
            }
        }
    }

    fn wait_blocking(&mut self) -> io::Result<ExitStatus> {
        loop {
            match self.state {
                State::Exited(status) => return Ok(status),
                State::Running => {
                    match rustix::process::waitpid(Some(self.pid), WaitOptions::empty()) {
                        Ok(Some((_, status))) => return Ok(self.exited(status)),
                        Ok(None) | Err(rustix::io::Errno::INTR) => {}
                        Err(error) => return Err(io::Error::from(error)),
                    }
                }
            }
        }
    }

    fn exited(&mut self, status: rustix::process::WaitStatus) -> ExitStatus {
        let status = ExitStatus::from_raw(status.as_raw());
        self.state = State::Exited(status);
        status
    }

    fn kill(&self) -> io::Result<()> {
        match self.state {
            State::Exited(_) => Ok(()),
            State::Running => Ok(rustix::process::kill_process(self.pid, Signal::KILL)?),
        }
    }

    /// Called when the child's handle is dropped: kills it if asked, and reaps it once it exits, on the runtime if
    /// there is one and on a thread otherwise.
    fn dropped(&mut self, when_dropped: WhenDropped) {
        let State::Running = self.state else {
            return;
        };
        if let WhenDropped::Killed = when_dropped {
            let _gone = self.kill();
        }
        let mut process = Process {
            pid: self.pid,
            state: self.state,
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move { process.wait().await });
            }
            Err(_) => {
                std::thread::spawn(move || process.wait_blocking());
            }
        }
    }
}

/// A started child with tokio pipes, as tokio's `Child`.
pub struct Child {
    /// The child's standard input, when it is piped and not taken yet.
    pub stdin: Option<ChildStdin>,
    /// The child's standard output, when it is piped and not taken yet.
    pub stdout: Option<ChildStdout>,
    /// The child's standard error, when it is piped and not taken yet.
    pub stderr: Option<ChildStderr>,
    process: Process,
    when_dropped: WhenDropped,
}

impl Child {
    fn new(started: Started) -> io::Result<Child> {
        let mut child = Child {
            stdin: None,
            stdout: None,
            stderr: None,
            process: started.process,
            when_dropped: started.when_dropped,
        };
        child.stdin = started.stdin.map(pipe::Sender::from_owned_fd).transpose()?;
        child.stdout = started
            .stdout
            .map(pipe::Receiver::from_owned_fd)
            .transpose()?;
        child.stderr = started
            .stderr
            .map(pipe::Receiver::from_owned_fd)
            .transpose()?;
        Ok(child)
    }

    /// The child's pid, `None` once it was reaped, as tokio's `Child::id`.
    pub fn id(&self) -> Option<u32> {
        match self.process.state {
            State::Running => Some(self.process.id()),
            State::Exited(_) => None,
        }
    }

    /// The child's exit status if it has exited, without waiting.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.process.try_wait()
    }

    /// Closes stdin, then waits for the child to exit.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        drop(self.stdin.take());
        self.process.wait().await
    }

    /// Sends SIGKILL without waiting.
    pub fn start_kill(&mut self) -> io::Result<()> {
        self.process.kill()
    }

    /// Sends SIGKILL and waits for the child to exit.
    pub async fn kill(&mut self) -> io::Result<()> {
        self.start_kill()?;
        self.wait().await.map(drop)
    }

    /// Closes stdin, reads the piped standard output and error to their end and waits for the child to exit.
    pub async fn wait_with_output(mut self) -> io::Result<Output> {
        drop(self.stdin.take());
        let (stdout, stderr) =
            tokio::try_join!(read_all(self.stdout.take()), read_all(self.stderr.take()))?;
        let status = self.wait().await?;
        Ok(Output {
            status,
            stdout,
            stderr,
        })
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        self.process.dropped(self.when_dropped);
    }
}

async fn read_all(pipe: Option<pipe::Receiver>) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    if let Some(mut pipe) = pipe {
        pipe.read_to_end(&mut bytes).await?;
    }
    Ok(bytes)
}

/// A started child with pipes that block, as std's `Child`.
pub struct BlockingChild {
    /// The child's standard input, when it is piped and not taken yet.
    pub stdin: Option<BlockingChildStdin>,
    /// The child's standard output, when it is piped and not taken yet.
    pub stdout: Option<BlockingChildStdout>,
    /// The child's standard error, when it is piped and not taken yet.
    pub stderr: Option<BlockingChildStderr>,
    process: Process,
    when_dropped: WhenDropped,
}

impl BlockingChild {
    fn new(started: Started) -> BlockingChild {
        BlockingChild {
            stdin: started.stdin.map(io::PipeWriter::from),
            stdout: started.stdout.map(io::PipeReader::from),
            stderr: started.stderr.map(io::PipeReader::from),
            process: started.process,
            when_dropped: started.when_dropped,
        }
    }

    /// The child's pid.
    pub fn id(&self) -> u32 {
        self.process.id()
    }

    /// The child's exit status if it has exited, without waiting.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.process.try_wait()
    }

    /// Closes stdin, then waits for the child to exit.
    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        drop(self.stdin.take());
        self.process.wait_blocking()
    }

    /// Sends SIGKILL without waiting.
    pub fn kill(&mut self) -> io::Result<()> {
        self.process.kill()
    }

    /// Closes stdin, reads the piped standard output and error to their end and waits for the child to exit.
    pub fn wait_with_output(mut self) -> io::Result<Output> {
        drop(self.stdin.take());
        let stdout = self.stdout.take();
        let stderr = self.stderr.take();
        let (stdout, stderr) = std::thread::scope(|scope| {
            let errors = scope.spawn(|| read_all_blocking(stderr));
            let output = read_all_blocking(stdout);
            let errors = errors
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            (output, errors)
        });
        let status = self.wait()?;
        Ok(Output {
            status,
            stdout: stdout?,
            stderr: stderr?,
        })
    }
}

impl Drop for BlockingChild {
    fn drop(&mut self) {
        self.process.dropped(self.when_dropped);
    }
}

fn read_all_blocking(pipe: Option<io::PipeReader>) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    if let Some(mut pipe) = pipe {
        pipe.read_to_end(&mut bytes)?;
    }
    Ok(bytes)
}
