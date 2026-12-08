//! Everywhere but macOS: children start through std's and tokio's `Command`. Linux makes every socket and pipe with
//! close-on-exec in the same call, so no child inherits one another thread is making. See the crate's header.

use std::io;
use std::process::{ExitStatus, Output};

use crate::{Command, Env, Source, Stream, Unset, WhenDropped, while_starting};

/// The write end of a piped standard input of a [`Child`].
pub type ChildStdin = tokio::process::ChildStdin;
/// The read end of a piped standard output of a [`Child`].
pub type ChildStdout = tokio::process::ChildStdout;
/// The read end of a piped standard error of a [`Child`].
pub type ChildStderr = tokio::process::ChildStderr;
/// The write end of a piped standard input of a [`BlockingChild`].
pub type BlockingChildStdin = std::process::ChildStdin;
/// The read end of a piped standard output of a [`BlockingChild`].
pub type BlockingChildStdout = std::process::ChildStdout;
/// The read end of a piped standard error of a [`BlockingChild`].
pub type BlockingChildStderr = std::process::ChildStderr;

fn std_command(command: &Command, unset: Unset) -> io::Result<std::process::Command> {
    let mut std = std::process::Command::new(&command.program);
    std.args(&command.args);
    if let Some(directory) = &command.directory {
        std.current_dir(directory);
    }
    match &command.env {
        Env::Inherited(changes) => {
            for (key, value) in changes {
                match value {
                    Some(value) => std.env(key, value),
                    None => std.env_remove(key),
                };
            }
        }
        Env::Cleared(vars) => {
            std.env_clear().envs(vars);
        }
    }
    std.stdin(stdio(command.source(Stream::Input, unset)?));
    std.stdout(stdio(command.source(Stream::Output, unset)?));
    std.stderr(stdio(command.source(Stream::Error, unset)?));
    #[cfg(unix)]
    {
        use std::os::fd::BorrowedFd;

        let mappings = command
            .passed_fds()?
            .map(|(child_fd, fd): (_, BorrowedFd<'_>)| {
                Ok(command_fds::FdMapping {
                    parent_fd: fd.try_clone_to_owned()?,
                    child_fd,
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        if !mappings.is_empty() {
            command_fds::CommandFdExt::fd_mappings(&mut std, mappings)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        }
    }
    #[cfg(unix)]
    if let Some(group) = command.process_group {
        std::os::unix::process::CommandExt::process_group(&mut std, group);
    }
    #[cfg(windows)]
    std::os::windows::process::CommandExt::creation_flags(&mut std, command.creation_flags);
    Ok(std)
}

fn stdio(source: Source) -> std::process::Stdio {
    match source {
        Source::Null => std::process::Stdio::null(),
        Source::Inherit => std::process::Stdio::inherit(),
        Source::Piped => std::process::Stdio::piped(),
        Source::Given(file) => std::process::Stdio::from(file),
    }
}

pub(crate) fn spawn(command: &Command, unset: Unset) -> io::Result<Child> {
    let mut tokio = tokio::process::Command::from(std_command(command, unset)?);
    tokio.kill_on_drop(matches!(command.when_dropped, WhenDropped::Killed));
    let mut inner = while_starting(|| tokio.spawn())?;
    Ok(Child {
        stdin: inner.stdin.take(),
        stdout: inner.stdout.take(),
        stderr: inner.stderr.take(),
        inner,
    })
}

pub(crate) fn spawn_blocking(command: &Command, unset: Unset) -> io::Result<BlockingChild> {
    let mut std = std_command(command, unset)?;
    let mut inner = while_starting(|| std.spawn())?;
    Ok(BlockingChild {
        stdin: inner.stdin.take(),
        stdout: inner.stdout.take(),
        stderr: inner.stderr.take(),
        inner: Some(inner),
        when_dropped: command.when_dropped,
    })
}

/// A started child, as tokio's `Child`.
pub struct Child {
    /// The child's standard input, when it is piped and not taken yet.
    pub stdin: Option<ChildStdin>,
    /// The child's standard output, when it is piped and not taken yet.
    pub stdout: Option<ChildStdout>,
    /// The child's standard error, when it is piped and not taken yet.
    pub stderr: Option<ChildStderr>,
    inner: tokio::process::Child,
}

impl Child {
    /// The child's pid, `None` once it was reaped, as tokio's `Child::id`.
    pub fn id(&self) -> Option<u32> {
        self.inner.id()
    }

    /// The child's exit status if it has exited, without waiting.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.inner.try_wait()
    }

    /// Closes stdin, then waits for the child to exit.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        drop(self.stdin.take());
        self.inner.wait().await
    }

    /// Kills the child without waiting.
    pub fn start_kill(&mut self) -> io::Result<()> {
        self.inner.start_kill()
    }

    /// Kills the child and waits for it to exit.
    pub async fn kill(&mut self) -> io::Result<()> {
        self.inner.kill().await
    }

    /// Closes stdin, reads the piped standard output and error to their end and waits for the child to exit.
    pub async fn wait_with_output(mut self) -> io::Result<Output> {
        self.inner.stdout = self.stdout.take();
        self.inner.stderr = self.stderr.take();
        drop(self.stdin.take());
        self.inner.wait_with_output().await
    }
}

/// A started child with pipes that block, as std's `Child`.
pub struct BlockingChild {
    /// The child's standard input, when it is piped and not taken yet.
    pub stdin: Option<BlockingChildStdin>,
    /// The child's standard output, when it is piped and not taken yet.
    pub stdout: Option<BlockingChildStdout>,
    /// The child's standard error, when it is piped and not taken yet.
    pub stderr: Option<BlockingChildStderr>,
    inner: Option<std::process::Child>,
    when_dropped: WhenDropped,
}

impl BlockingChild {
    fn inner(&mut self) -> &mut std::process::Child {
        self.inner
            .as_mut()
            .expect("the child is taken only when it is dropped or collected")
    }

    /// The child's pid.
    pub fn id(&self) -> u32 {
        self.inner.as_ref().map_or(0, std::process::Child::id)
    }

    /// The child's exit status if it has exited, without waiting.
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.inner().try_wait()
    }

    /// Closes stdin, then waits for the child to exit.
    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        drop(self.stdin.take());
        self.inner().wait()
    }

    /// Kills the child without waiting.
    pub fn kill(&mut self) -> io::Result<()> {
        self.inner().kill()
    }

    /// Closes stdin, reads the piped standard output and error to their end and waits for the child to exit.
    pub fn wait_with_output(mut self) -> io::Result<Output> {
        drop(self.stdin.take());
        let mut inner = self.inner.take().expect("the child is still here");
        inner.stdout = self.stdout.take();
        inner.stderr = self.stderr.take();
        inner.wait_with_output()
    }
}

impl Drop for BlockingChild {
    /// Kills the child if asked, and reaps it once it exits, as the macOS backend and tokio do.
    fn drop(&mut self) {
        let Some(mut inner) = self.inner.take() else {
            return;
        };
        if let Ok(Some(_)) = inner.try_wait() {
            return;
        }
        if let WhenDropped::Killed = self.when_dropped {
            let _gone = inner.kill();
        }
        std::thread::spawn(move || inner.wait());
    }
}
