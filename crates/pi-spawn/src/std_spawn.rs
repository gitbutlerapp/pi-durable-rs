//! Everywhere but macOS: children start through std's and tokio's `Command`. Linux makes every socket and pipe with
//! close-on-exec in the same call, so no child inherits one another thread is making. See the crate's header.

use std::io;
use std::process::{ExitStatus, Output};

use crate::{Command, Env, Source, Stream, Unset, WhenDropped, while_starting};

pub type ChildStdin = tokio::process::ChildStdin;
pub type ChildStdout = tokio::process::ChildStdout;
pub type ChildStderr = tokio::process::ChildStderr;
pub type BlockingChildStdin = std::process::ChildStdin;
pub type BlockingChildStdout = std::process::ChildStdout;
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
    pub stdin: Option<ChildStdin>,
    pub stdout: Option<ChildStdout>,
    pub stderr: Option<ChildStderr>,
    inner: tokio::process::Child,
}

impl Child {
    pub fn id(&self) -> Option<u32> {
        self.inner.id()
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.inner.try_wait()
    }

    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        drop(self.stdin.take());
        self.inner.wait().await
    }

    pub fn start_kill(&mut self) -> io::Result<()> {
        self.inner.start_kill()
    }

    pub async fn kill(&mut self) -> io::Result<()> {
        self.inner.kill().await
    }

    pub async fn wait_with_output(mut self) -> io::Result<Output> {
        self.inner.stdout = self.stdout.take();
        self.inner.stderr = self.stderr.take();
        drop(self.stdin.take());
        self.inner.wait_with_output().await
    }
}

/// A started child with pipes that block, as std's `Child`.
pub struct BlockingChild {
    pub stdin: Option<BlockingChildStdin>,
    pub stdout: Option<BlockingChildStdout>,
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

    pub fn id(&self) -> u32 {
        self.inner.as_ref().map_or(0, std::process::Child::id)
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.inner().try_wait()
    }

    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        drop(self.stdin.take());
        self.inner().wait()
    }

    pub fn kill(&mut self) -> io::Result<()> {
        self.inner().kill()
    }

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
